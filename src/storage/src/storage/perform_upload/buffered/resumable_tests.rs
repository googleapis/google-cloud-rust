// Copyright 2025 Google LLC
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

//! Unit tests for resumable and buffered uploads.
//!
//! A separate module eases navigation and provides some structure to explain
//! the testing strategy.
//!
//! When the upload source does **not** implement [Seek] single-shot uploads are
//! only suitable for relatively small sources. To handle failures in the upload
//! all the data needs to be buffered in memory, as the source offers no
//! "rewind" feature.
//!
//! Resumable uploads can be used for arbitrarily large uploads (up to the
//! service limit), but we need to perform some amount of buffering. Recall that
//! resumable uploads consist of a POST request to create the resumable upload
//! session, followed by a number of PUT requests with the data.
//!
//! The POST request may fail. We use the normal retry loop to handle the
//! failure.
//!
//! The PUT requests may fail, in which case the client library needs to resend
//! any portion of the data not persisted by the service.
//!
//! If the client keeps the last PUT request in a buffer it can handle failures
//! gracefully. After a failure the client can query the status of the upload,
//! discard any data successfully received (potentially all the data) and then
//! continue sending data from that point.
//!
//! The upload quantum adds a bit of complication as the client may pull more
//! data than desired from the upload source. Any extra data needs to be kept
//! until the next `PUT` request.
//!
//! In general the algorithm for a resumable upload is:
//!
//! 1. Try to create a resumable upload session.
//!    - If that fails with a non-retryable error, return immediately.
//!    - If that fails with a retryable error, try again until the retry
//!      policy is exhausted.
//! 2. Collect enough data from the source to fill a `PUT` request of the
//!    desired size.
//!    - If the data pulled from the source is too large, save it for the next
//!      `PUT` request.
//!    - If the data source is done, update the expected size of the upload to
//!      finalize the upload.
//! 3. Start a PUT request to send the buffer data using the upload session.
//!    - If the request succeeds with a 200 status code, return the object.
//!    - If the request fails with 308, go to step 4.
//!    - If the request fails with a non-retryable error return immediately.
//!    - If the request fails with a retryable error and the retry policy is
//!      **not** exhausted, go to step 5.
//!    - If the request fails with a retryable error and the retry policy
//!      **is** exhausted, return immediately.
//! 4. A 308 response indicates that all or at least part of the `PUT` request
//!    was successful.
//!    - Discard the portion of the buffer successfully persisted.
//!    - Add the remaining portion of the buffer to any data saved in step 2.
//!    - Go back to step 2.
//! 5. Query the resumable upload session to find the persisted size.
//!    - If that succeeds, go to step 4.
//!    - If that fails with a non-retryable error, return immediately.
//!    - If that fails with a retryable error, try step 3 again until the
//!      retry policy is exhausted.
//!
//! When the size of the data is not known the upload may require two PUT
//! requests. The first PUT request finalizes the upload **IF** the upload is
//! not a multiple of the upload quantum (256 KiB). In other cases the upload
//! will return a 308, the client library queries the status of the upload and
//! sends a second PUT for 0 bytes, which does finish the upload.
//!
//! We need tests to verify the client library correctly handles multiple
//! scenarios, in particular:
//!
//! - A successful upload where the size of the data is known.
//! - A successful upload where the size of the data is not known.
//! - A successful upload with CSEK encryption.
//! - An upload that fails due to a permanent error while creating the upload
//!   session.
//! - An upload that fails due to too many transients creating the upload
//!   session.
//! - An upload that fails due to a permanent error while sending data.
//! - An upload that fails due to too many transients while sending data.
//! - An upload that fails due to a permanent error while querying the
//!   upload status.
//! - An upload that fails due to too many transients while querying the
//!   upload status.
//!
//! - An upload that partially fails: the PUT request returns an error, querying
//!   the status reveals that only part of the data was uploaded, the upload
//!   should continue with the remaining data.
//! - An upload that succeeds despite a PUT error. The data may arrive to the
//!   service but the PUT request fails to read the response or otherwise fails.
//!   The next query returns a finalized upload status.
//!
//! [Seek]: crate::streaming_source::Seek

use super::RESUMABLE_UPLOAD_QUANTUM;
use crate::error::WriteError;
use crate::model_ext::{KeyAes256, tests::create_key_helper};
use crate::storage::client::tests::{
    MockBackoffPolicy, MockCredentials, MockRetryPolicy, MockRetryThrottler, test_builder,
};
use crate::streaming_source::{BytesSource, SizeHint, tests::UnknownSize};
use base64::{Engine as _, prelude::BASE64_STANDARD};
use google_cloud_auth::credentials::{
    CacheableResource, Credentials, EntityTag, anonymous::Builder as Anonymous,
    testing::error_credentials,
};
use google_cloud_gax::error::CredentialsError;
use google_cloud_gax::retry_policy::RetryPolicyExt;
use google_cloud_gax::retry_result::RetryResult;
use httptest::{Expectation, Server, matchers::*, responders::*};
use serde_json::{Value, json};
use std::error::Error as _;
use std::time::Duration;
use test_case::test_case;

type Result = anyhow::Result<()>;

fn response_body() -> Value {
    json!({
        "name": "test-object",
        "bucket": "test-bucket",
        "metadata": {
            "is-test-object": "true",
        }
    })
}

#[tokio::test]
async fn empty_success() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    let path = session.path().to_string();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(200).append_header("location", session.to_string()),
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */0")))
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(200)
                .append_header("content-type", "application/json")
                .body(response_body().to_string())
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(1)
        .respond_with(status_code(308)),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "")
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await?;
    assert_eq!(response.name, "test-object");
    assert_eq!(response.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        response.metadata.get("is-test-object").map(String::as_str),
        Some("true")
    );

    Ok(())
}

#[tokio::test]
async fn resumable_empty_unknown() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    let path = session.path().to_string();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(200).append_header("location", session.to_string()),
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */0")))
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(200)
                .append_header("content-type", "application/json")
                .body(response_body().to_string())
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(1)
        .respond_with(status_code(308)),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object(
            "projects/_/buckets/test-bucket",
            "test-object",
            UnknownSize::new(BytesSource::new(bytes::Bytes::from_static(b""))),
        )
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await?;
    assert_eq!(response.name, "test-object");
    assert_eq!(response.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        response.metadata.get("is-test-object").map(String::as_str),
        Some("true")
    );

    Ok(())
}

#[tokio::test]
async fn empty_csek() -> Result {
    let (key, key_base64, _, key_sha256_base64) = create_key_helper();

    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    let path = session.path().to_string();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
            request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
            request::headers(contains(("x-goog-encryption-key", key_base64.clone()))),
            request::headers(contains((
                "x-goog-encryption-key-sha256",
                key_sha256_base64.clone()
            ))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(200).append_header("location", session.to_string()),
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */0"))),
            request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
            request::headers(contains(("x-goog-encryption-key", key_base64.clone()))),
            request::headers(contains((
                "x-goog-encryption-key-sha256",
                key_sha256_base64.clone()
            ))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(200)
                .append_header("content-type", "application/json")
                .body(response_body().to_string())
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(1)
        .respond_with(status_code(308)),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "")
        .set_if_generation_match(0_i64)
        .set_key(KeyAes256::new(&key)?)
        .send_buffered()
        .await?;
    assert_eq!(response.name, "test-object");
    assert_eq!(response.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        response.metadata.get("is-test-object").map(String::as_str),
        Some("true")
    );

    Ok(())
}

#[tokio::test]
async fn source_next_error() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .times(1)
        .respond_with(cycle![
            status_code(200).append_header("location", session.to_string()),
        ]),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;
    use crate::streaming_source::tests::MockSimpleSource;
    use std::io::{Error as IoError, ErrorKind};
    let mut source = MockSimpleSource::new();
    source
        .expect_next()
        .once()
        .returning(|| Some(Err(IoError::new(ErrorKind::ConnectionAborted, "test-only"))));
    source
        .expect_size_hint()
        .once()
        .returning(|| Ok(SizeHint::with_exact(1024)));
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .send_buffered()
        .await
        .expect_err("expected a serialization error");
    assert!(err.is_serialization(), "{err:?}");

    Ok(())
}

#[tokio::test]
async fn start_permanent_error() -> Result {
    let server = Server::run();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(403).body("uh-oh"),
        ]),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "")
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(403), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn start_too_many_transients() -> Result {
    let server = Server::run();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .times(3)
        .respond_with(status_code(429).body("try-again")),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "")
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(429), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn put_permanent_error() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    let path = session.path().to_string();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */0")))
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(412).body("precondition"),
        ]),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(1)
        .respond_with(status_code(308)),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "")
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(412), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn put_too_many_transients() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */0")))
        ])
        .times(3)
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
        .respond_with(status_code(308)),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "")
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(429), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn put_partial_and_recover() -> Result {
    // Test with a buffer size that allows partial progress and multiple attempts.
    const QUANTUM: usize = RESUMABLE_UPLOAD_QUANTUM;
    const TARGET: usize = 2 * QUANTUM;
    const FULL: usize = 3 * QUANTUM + QUANTUM / 2;

    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");

    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains((
                "content-range",
                format!("bytes 0-{}/*", TARGET - 1)
            )))
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains((
                "content-range",
                format!("bytes {QUANTUM}-{}/*", QUANTUM + TARGET - 1)
            )))
        ])
        .respond_with(
            status_code(308).append_header("range", format!("bytes=0-{}", 3 * QUANTUM - 1)),
        ),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains((
                "content-range",
                format!("bytes {}-{}/{FULL}", QUANTUM + TARGET, FULL - 1)
            )))
        ])
        .respond_with(status_code(200).body(response_body().to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .respond_with(status_code(308).append_header("range", format!("bytes=0-{}", QUANTUM - 1))),
    );

    let payload = bytes::Bytes::from_owner(vec![0_u8; FULL]);
    let payload = UnknownSize::new(BytesSource::new(payload));
    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .with_resumable_upload_buffer_size(TARGET)
        .build()
        .await?;
    let upload = client
        .write_object("projects/_/buckets/test-bucket", "test-object", payload)
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .set_if_generation_match(0_i64)
        .with_resumable_upload_buffer_size(TARGET);
    let response = upload.send_buffered().await?;
    assert_eq!(response.name, "test-object");
    assert_eq!(response.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        response.metadata.get("is-test-object").map(String::as_str),
        Some("true")
    );

    Ok(())
}

#[tokio::test]
async fn put_error_and_finalized() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes 0-999/1000")))
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(1)
        .respond_with(cycle![status_code(200).body(response_body().to_string()),]),
    );

    let payload = bytes::Bytes::from_owner(vec![0_u8; 1_000]);
    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", payload)
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await?;
    assert_eq!(response.name, "test-object");
    assert_eq!(response.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        response.metadata.get("is-test-object").map(String::as_str),
        Some("true")
    );

    Ok(())
}

// Verify the retry options are used and that exhausted policies result in
// errors.
#[tokio::test]
async fn start_resumable_upload_request_retry_options() -> Result {
    let server = Server::run();
    let matching = || {
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/bucket/o"),
            request::query(url_decoded(contains(("name", "object")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
    };
    server.expect(
        matching()
            .times(3)
            .respond_with(status_code(503).body("try-again")),
    );

    let mut retry = MockRetryPolicy::new();
    retry
        .expect_on_error()
        .times(1..)
        .returning(|_, e| RetryResult::Continue(e));

    let mut backoff = MockBackoffPolicy::new();
    backoff
        .expect_on_failure()
        .times(1..)
        .return_const(Duration::from_micros(1));

    let mut throttler = MockRetryThrottler::new();
    throttler
        .expect_throttle_retry_attempt()
        .times(1..)
        .return_const(false);
    throttler
        .expect_on_retry_failure()
        .times(1..)
        .return_const(());
    throttler.expect_on_success().never().return_const(());

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let err = client
        .write_object("projects/_/buckets/bucket", "object", "hello")
        .with_retry_policy(retry.with_attempt_limit(3))
        .with_backoff_policy(backoff)
        .with_retry_throttler(throttler)
        .send_buffered()
        .await
        .expect_err("request should fail after 3 retry attempts");
    assert_eq!(err.http_status_code(), Some(503), "{err:?}");

    Ok(())
}

// Verify the client retry options are used and that exhausted policies
// result in errors.
#[tokio::test]
async fn start_resumable_upload_client_retry_options() -> Result {
    use google_cloud_gax::retry_policy::RetryPolicyExt;
    let server = Server::run();
    let matching = || {
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/bucket/o"),
            request::query(url_decoded(contains(("name", "object")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
    };
    server.expect(
        matching()
            .times(3)
            .respond_with(status_code(503).body("try-again")),
    );

    let mut retry = MockRetryPolicy::new();
    retry
        .expect_on_error()
        .times(1..)
        .returning(|_, e| RetryResult::Continue(e));

    let mut backoff = MockBackoffPolicy::new();
    backoff
        .expect_on_failure()
        .times(1..)
        .return_const(Duration::from_micros(1));

    let mut throttler = MockRetryThrottler::new();
    throttler
        .expect_throttle_retry_attempt()
        .times(1..)
        .return_const(false);
    throttler
        .expect_on_retry_failure()
        .times(1..)
        .return_const(());
    throttler.expect_on_success().never().return_const(());

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_retry_policy(retry.with_attempt_limit(3))
        .with_backoff_policy(backoff)
        .with_retry_throttler(throttler)
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let err = client
        .write_object("projects/_/buckets/bucket", "object", "hello")
        .send_buffered()
        .await
        .expect_err("request should fail after 3 retry attempts");
    assert_eq!(err.http_status_code(), Some(503), "{err:?}");

    Ok(())
}

#[test_case(false)]
#[test_case(true)]
#[tokio::test]
async fn put_error_and_finalized_validates_checksum(bad_checksum: bool) -> Result {
    // Arrange
    // Resume after chunk 1 so the finalizing PUT omits `x-goog-hash` and
    // relies on client-side validation.
    let mut data = vec![b'a'; RESUMABLE_UPLOAD_QUANTUM];
    data.extend_from_slice(b"how vexingly quick daft zebras jump");
    let full_len = data.len();
    let crc = if bad_checksum {
        0
    } else {
        crc32c::crc32c(&data)
    };
    let final_body = json!({
        "bucket": "projects/_/buckets/test-bucket",
        "name": "test-object",
        "crc32c": BASE64_STANDARD.encode(crc.to_be_bytes()),
        "md5Hash": BASE64_STANDARD.encode(md5::compute(&data).0),
        "size": full_len,
    })
    .to_string();

    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    let path = session.path().to_string();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    // 1. Fail chunk 1, then fail the resumed finalizing PUT.
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains((
                "content-range",
                format!("bytes 0-{}/*", RESUMABLE_UPLOAD_QUANTUM - 1)
            ))),
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains((
                "content-range",
                format!(
                    "bytes {RESUMABLE_UPLOAD_QUANTUM}-{}/{full_len}",
                    full_len - 1
                )
            ))),
            not(request::headers(contains(key("x-goog-hash")))),
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    // 2. Report chunk 1 persisted, then return the finalized object.
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(308)
                .append_header("range", format!("bytes=0-{}", RESUMABLE_UPLOAD_QUANTUM - 1)),
            status_code(200)
                .append_header("content-type", "application/json")
                .body(final_body),
        ]),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .with_resumable_upload_buffer_size(RESUMABLE_UPLOAD_QUANTUM)
        .build()
        .await?;
    let payload = UnknownSize::new(BytesSource::new(bytes::Bytes::from(data)));

    // Act
    let result = client
        .write_object("projects/_/buckets/test-bucket", "test-object", payload)
        .compute_md5()
        .send_buffered()
        .await;

    // Assert
    if bad_checksum {
        let err = result.expect_err("mismatched checksum should fail");
        assert!(err.is_serialization(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<WriteError>());
        assert!(
            matches!(source, Some(WriteError::ChecksumMismatch { .. })),
            "{err:?}"
        );
    } else {
        let object = result?;
        assert_eq!(object.name, "test-object");
    }
    Ok(())
}

#[test_case(false, 1)]
#[test_case(true, 3)]
#[tokio::test]
async fn start_credentials_error(retryable: bool, expected_attempts: usize) -> Result {
    // Arrange
    // Credential errors fail before HTTP I/O, so pin the attempt count via the
    // retry policies.
    let server = Server::run();
    let mut backoff = MockBackoffPolicy::new();
    backoff
        .expect_on_failure()
        .times(expected_attempts)
        .return_const(Duration::from_micros(1));

    let mut throttler_seq = mockall::Sequence::new();
    let mut throttler = MockRetryThrottler::new();
    throttler
        .expect_throttle_retry_attempt()
        .times(expected_attempts - 1)
        .return_const(false);
    if retryable {
        throttler
            .expect_on_retry_failure()
            .times(expected_attempts - 1)
            .in_sequence(&mut throttler_seq)
            .withf(RetryResult::is_continue)
            .return_const(());
    }
    throttler
        .expect_on_retry_failure()
        .once()
        .in_sequence(&mut throttler_seq)
        .withf(move |flow| {
            if retryable {
                flow.is_exhausted()
            } else {
                flow.is_permanent()
            }
        })
        .return_const(());
    throttler.expect_on_success().never();

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(error_credentials(retryable))
        .with_resumable_upload_threshold(0_usize)
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .build()
        .await?;

    // Act
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "hello")
        .with_backoff_policy(backoff)
        .with_retry_throttler(throttler)
        .send_buffered()
        .await
        .expect_err("credentials error should fail upload");

    // Assert
    assert!(err.is_authentication(), "{err:?}");
    Ok(())
}

#[test_case(false, 1)]
#[test_case(true, 3)]
#[tokio::test]
async fn query_credentials_error(retryable: bool, expected_query_attempts: usize) -> Result {
    // Arrange
    // Fail the initial PUT with 429 so the next attempt queries session status.
    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes 0-4/5"))),
        ])
        .respond_with(status_code(429).body("try-again")),
    );

    // Succeed on session start and the initial PUT, then fail on status
    // queries.
    let mut seq = mockall::Sequence::new();
    let mut mock = MockCredentials::new();
    mock.expect_universe_domain().returning(|| None);
    mock.expect_headers()
        .times(2)
        .in_sequence(&mut seq)
        .returning(|_| {
            Ok(CacheableResource::New {
                data: http::HeaderMap::new(),
                entity_tag: EntityTag::default(),
            })
        });
    mock.expect_headers()
        .times(expected_query_attempts)
        .in_sequence(&mut seq)
        .returning(move |_| Err(CredentialsError::from_msg(retryable, "test-only")));

    // Attempt 1 is spent on the 429 PUT, leaving up to 3 status-query attempts.
    let mut backoff = MockBackoffPolicy::new();
    backoff
        .expect_on_failure()
        .times(1 + expected_query_attempts)
        .return_const(Duration::from_micros(1));

    // The first `Continue` comes from the 429 PUT, not from a status query.
    let mut throttler_seq = mockall::Sequence::new();
    let mut throttler = MockRetryThrottler::new();
    throttler
        .expect_throttle_retry_attempt()
        .times(expected_query_attempts)
        .return_const(false);
    throttler
        .expect_on_retry_failure()
        .once()
        .in_sequence(&mut throttler_seq)
        .withf(RetryResult::is_continue)
        .return_const(());
    if retryable {
        throttler
            .expect_on_retry_failure()
            .times(expected_query_attempts - 1)
            .in_sequence(&mut throttler_seq)
            .withf(RetryResult::is_continue)
            .return_const(());
    }
    throttler
        .expect_on_retry_failure()
        .once()
        .in_sequence(&mut throttler_seq)
        .withf(move |flow| {
            if retryable {
                flow.is_exhausted()
            } else {
                flow.is_permanent()
            }
        })
        .return_const(());
    throttler.expect_on_success().never();

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Credentials::from(mock))
        .with_resumable_upload_threshold(0_usize)
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(4))
        .build()
        .await?;

    // Act
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "hello")
        .with_backoff_policy(backoff)
        .with_retry_throttler(throttler)
        .send_buffered()
        .await
        .expect_err("credentials error on status query should fail upload");

    // Assert
    assert!(err.is_authentication(), "{err:?}");
    Ok(())
}

#[tokio::test]
async fn invalid_location_header_is_rejected_before_upload() -> Result {
    // Arrange
    let (key, _, _, _) = create_key_helper();
    let server = Server::run();
    let other_server = Server::run();
    other_server.expect(
        Expectation::matching(any())
            .times(0)
            .respond_with(status_code(500)),
    );
    let other_location = other_server.url("/upload?upload_id=session-123");

    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .times(1)
        .respond_with(status_code(200).append_header("location", other_location.to_string())),
    );

    let mut mock = MockCredentials::new();
    mock.expect_universe_domain().returning(|| None);
    // Credentials should only be fetched for the start request, not for a follow-up PUT.
    mock.expect_headers().times(1).returning(|_| {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer test-token"),
        );
        Ok(CacheableResource::New {
            data: headers,
            entity_tag: EntityTag::default(),
        })
    });

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Credentials::from(mock))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;

    // Act
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", "hello")
        .set_key(KeyAes256::new(&key)?)
        .send_buffered()
        .await
        .expect_err("invalid Location header should fail upload");

    // Assert
    assert!(err.is_deserialization(), "{err:?}");
    assert!(
        !err.to_string().contains("session-123"),
        "error should omit query parameters: {err}"
    );
    Ok(())
}

#[tokio::test]
async fn put_timeout_and_recover() -> Result {
    // Arrange
    const QUANTUM: usize = RESUMABLE_UPLOAD_QUANTUM;
    const TARGET: usize = 3 * QUANTUM;
    const FULL: usize = 4 * QUANTUM + QUANTUM / 2;

    let data: Vec<u8> = (0..FULL).map(|i| (i % 251) as u8).collect();
    let payload = bytes::Bytes::from_owner(data);
    let want_crc_u32 = crc32c::crc32c(&payload);
    let want_crc = BASE64_STANDARD.encode(want_crc_u32.to_be_bytes());
    let final_body = json!({
        "name": "test-object",
        "bucket": "test-bucket",
        "crc32c": want_crc,
        "metadata": {
            "is-test-object": "true",
        }
    });

    let server = Server::run();
    let session = server.url("/upload/session/test-timeout-001");

    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("name", "test-object")))),
            request::query(url_decoded(contains(("ifGenerationMatch", "0")))),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    // First chunk PUT stalls past read_timeout (1s), so builder.send() returns Err(timeout).
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains((
                "content-range",
                format!("bytes 0-{}/*", TARGET - 1)
            ))),
            request::body(payload.slice(0..TARGET).to_vec()),
        ])
        .respond_with(delay_and_then(Duration::from_secs(5), status_code(200))),
    );
    // Retry must query persisted bytes instead of overwriting the unpersisted buffer.
    // Persisting 1 of 3 quanta makes the buffer split uneven so slice direction is verified.
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .respond_with(status_code(308).append_header("range", format!("bytes=0-{}", QUANTUM - 1))),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains((
                "content-range",
                format!("bytes {QUANTUM}-{}/*", QUANTUM + TARGET - 1)
            ))),
            request::body(payload.slice(QUANTUM..QUANTUM + TARGET).to_vec()),
        ])
        .respond_with(
            status_code(308).append_header("range", format!("bytes=0-{}", QUANTUM + TARGET - 1)),
        ),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains((
                "content-range",
                format!("bytes {}-{}/{FULL}", QUANTUM + TARGET, FULL - 1)
            ))),
            request::body(payload.slice(QUANTUM + TARGET..FULL).to_vec()),
        ])
        .respond_with(status_code(200).body(final_body.to_string())),
    );

    let payload = UnknownSize::new(BytesSource::new(payload));
    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_read_timeout(Duration::from_secs(1))
        .with_resumable_upload_threshold(0_usize)
        .with_resumable_upload_buffer_size(TARGET)
        .build()
        .await?;

    // Act
    let response = client
        .write_object("projects/_/buckets/test-bucket", "test-object", payload)
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .set_if_generation_match(0_i64)
        .send_buffered()
        .await?;

    // Assert
    assert_eq!(response.name, "test-object");
    assert_eq!(response.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        response.checksums.and_then(|c| c.crc32c),
        Some(want_crc_u32)
    );
    Ok(())
}
