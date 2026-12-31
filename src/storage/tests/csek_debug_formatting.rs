// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#[path = "common/csek.rs"]
mod csek_helpers;

use csek_helpers::{
    TEST_CSEK_KEY, assert_debug_omits_key, assert_error_omits_key, assert_key_absent,
    assert_span_request_omits_key, assert_telemetry_omits_key, default_debug_targets,
    summarize_events, summarize_spans,
};
use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult, Status as TonicStatus};
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::retry_policy::NeverRetry;
use google_cloud_storage::client::Storage;
use google_cloud_storage::model_ext::{KeyAes256, ReadRange};
use google_cloud_test_utils::test_layer::{TestLayer, TestLayerGuard};
use httptest::{
    Expectation, Server, all_of,
    matchers::*,
    responders::{json_encoded, status_code},
};
use mockall::Sequence;
use storage_grpc_mock::google::storage::v2::{BidiReadObjectResponse, Object as ProtoObject};
use storage_grpc_mock::{MockStorage, start};

enum CallOutcome {
    Ok,
    Err,
}

/// Captures and checks telemetry for one CSEK-instrumented call.
///
/// Capturing drains the layer, so each call only sees the spans and events
/// from the preceding operation.
#[track_caller]
fn check_csek_call(guard: &TestLayerGuard, span_name: &'static str, outcome: CallOutcome) {
    let spans = TestLayer::capture(guard);
    let events = TestLayer::capture_events(guard);

    assert!(
        events.iter().all(|e| e.level != tracing::Level::ERROR),
        "unexpected ERROR event for `{span_name}`: {:?}",
        summarize_events(&events)
    );

    // Match by target or name so a wrong target on `span_name` or an extra
    // storage span still fails below.
    let matching: Vec<_> = spans
        .iter()
        .filter(|s| s.target == "google_cloud_storage::tracing" || s.name == span_name)
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "expected one `{span_name}` span in {:?}",
        summarize_spans(&spans)
    );
    let span = matching[0];
    assert_eq!(span.name, span_name, "{span:#?}");
    assert_eq!(span.target, "google_cloud_storage::tracing", "{span:#?}");
    assert_eq!(span.level, tracing::Level::DEBUG, "{span:#?}");

    // Match by target or outcome field so a wrong target or extra outcome
    // event still fails below.
    let outcome_events: Vec<_> = events
        .iter()
        .filter(|e| {
            e.target == "google_cloud_storage::tracing"
                || e.attributes.contains_key("return")
                || e.attributes.contains_key("error")
        })
        .collect();
    assert_eq!(
        outcome_events.len(),
        1,
        "expected one outcome event for `{span_name}` in {:?}",
        summarize_events(&events)
    );
    let event = outcome_events[0];
    assert_eq!(event.target, "google_cloud_storage::tracing", "{event:#?}");
    assert_eq!(event.level, tracing::Level::DEBUG, "{event:#?}");
    let expected_field = match outcome {
        CallOutcome::Ok => "return",
        CallOutcome::Err => "error",
    };
    assert!(
        event.attributes.contains_key(expected_field),
        "expected `{expected_field}` field on `{span_name}` event: {event:#?}"
    );

    assert_telemetry_omits_key(&spans, &events);
    assert_span_request_omits_key(span);
}

#[tokio::test]
async fn http_spans_format_csek_and_set_target() -> anyhow::Result<()> {
    // Arrange: mock HTTP endpoints that require the CSEK algorithm header.
    let key = KeyAes256::new(&TEST_CSEK_KEY)?;
    let upload_body = serde_json::json!({
        "name": "test-object",
        "bucket": "test-bucket",
        "generation": "123456",
    });
    let http_server = Server::run();
    http_server.expect(
        Expectation::matching(all_of![
            request::method_path("GET", "/storage/v1/b/test-bucket/o/test-object"),
            request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
        ])
        .times(1)
        .respond_with(
            status_code(200)
                .body("hello world")
                .append_header("x-goog-generation", 123456),
        ),
    );
    http_server.expect(
        Expectation::matching(all_of![
            request::method_path("GET", "/storage/v1/b/test-bucket/o/missing-object"),
            request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
        ])
        .times(1)
        .respond_with(status_code(404)),
    );
    http_server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
        ])
        .times(2)
        .respond_with(json_encoded(upload_body).append_header("content-type", "application/json")),
    );
    http_server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/missing-bucket/o"),
            request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
        ])
        .times(2)
        .respond_with(status_code(404)),
    );

    let http_client = Storage::builder()
        .with_endpoint(format!("http://{}", http_server.addr()))
        .with_credentials(Anonymous::new().build())
        // httptest answers unmatched requests with a 500; don't retry it.
        .with_retry_policy(NeverRetry)
        .with_tracing()
        .build()
        .await?;

    // Start capturing after setup so only RPC telemetry is recorded.
    let guard = TestLayer::initialize_with_filter(default_debug_targets());

    // Act & Assert: HTTP read and write paths.
    let response = http_client
        .read_object("projects/_/buckets/test-bucket", "test-object")
        .set_key(key.clone())
        .send()
        .await?;
    assert_debug_omits_key(&response);
    check_csek_call(&guard, "read_object", CallOutcome::Ok);

    let err = http_client
        .read_object("projects/_/buckets/test-bucket", "missing-object")
        .set_key(key.clone())
        .send()
        .await
        .unwrap_err();
    assert_eq!(err.http_status_code(), Some(404), "{err:?}");
    assert_error_omits_key(&err);
    check_csek_call(&guard, "read_object", CallOutcome::Err);

    let obj = http_client
        .write_object("projects/_/buckets/test-bucket", "test-object", "payload")
        .set_key(key.clone())
        .send_buffered()
        .await?;
    assert_eq!(obj.name, "test-object", "{obj:?}");
    assert_key_absent(&format!("{obj:?}"));
    check_csek_call(&guard, "write_object_buffered", CallOutcome::Ok);

    let obj = http_client
        .write_object("projects/_/buckets/test-bucket", "test-object", "payload")
        .set_key(key.clone())
        .send_unbuffered()
        .await?;
    assert_eq!(obj.name, "test-object", "{obj:?}");
    assert_key_absent(&format!("{obj:?}"));
    check_csek_call(&guard, "write_object_unbuffered", CallOutcome::Ok);

    let err = http_client
        .write_object(
            "projects/_/buckets/missing-bucket",
            "test-object",
            "payload",
        )
        .set_key(key.clone())
        .send_buffered()
        .await
        .unwrap_err();
    assert_eq!(err.http_status_code(), Some(404), "{err:?}");
    assert_error_omits_key(&err);
    check_csek_call(&guard, "write_object_buffered", CallOutcome::Err);

    let err = http_client
        .write_object(
            "projects/_/buckets/missing-bucket",
            "test-object",
            "payload",
        )
        .set_key(key)
        .send_unbuffered()
        .await
        .unwrap_err();
    assert_eq!(err.http_status_code(), Some(404), "{err:?}");
    assert_error_omits_key(&err);
    check_csek_call(&guard, "write_object_unbuffered", CallOutcome::Err);

    Ok(())
}

#[tokio::test]
async fn grpc_spans_format_csek_and_set_target() -> anyhow::Result<()> {
    // Arrange: mock gRPC bidi read streams.
    let key = KeyAes256::new(&TEST_CSEK_KEY)?;
    // Keep tx alive so the first stream stays open.
    let (tx, rx) = tokio::sync::mpsc::channel::<TonicResult<BidiReadObjectResponse>>(4);
    tx.send(Ok(BidiReadObjectResponse {
        metadata: Some(ProtoObject {
            bucket: "projects/_/buckets/test-bucket".into(),
            name: "test-object".into(),
            generation: 7,
            ..ProtoObject::default()
        }),
        ..BidiReadObjectResponse::default()
    }))
    .await?;

    // The first open succeeds and the second returns NOT_FOUND.
    let mut read_seq = Sequence::new();
    let mut mock = MockStorage::new();
    mock.expect_bidi_read_object()
        .times(1)
        .in_sequence(&mut read_seq)
        .return_once(|_| Ok(TonicResponse::from(rx)));
    mock.expect_bidi_read_object()
        .times(1)
        .in_sequence(&mut read_seq)
        .return_once(|_| Err(TonicStatus::not_found("not here")));
    let (endpoint, _server) = start("127.0.0.1:0", mock).await?;

    let grpc_client = Storage::builder()
        .with_endpoint(endpoint)
        .with_credentials(Anonymous::new().build())
        .with_retry_policy(NeverRetry)
        .with_tracing()
        .build()
        .await?;

    // Start capturing after setup so only RPC telemetry is recorded.
    let guard = TestLayer::initialize_with_filter(default_debug_targets());

    // Act & Assert: gRPC bidirectional read paths.
    let _ = grpc_client
        .open_object("projects/_/buckets/test-bucket", "test-object")
        .set_key(key.clone())
        .send_and_read(ReadRange::all())
        .await?;
    check_csek_call(&guard, "open_object", CallOutcome::Ok);

    let err = grpc_client
        .open_object("projects/_/buckets/test-bucket", "missing-object")
        .set_key(key)
        .send()
        .await
        .unwrap_err();
    assert!(
        err.status().is_some_and(|s| s.code == Code::NotFound),
        "{err:?}"
    );
    assert_error_omits_key(&err);
    check_csek_call(&guard, "open_object", CallOutcome::Err);

    Ok(())
}
