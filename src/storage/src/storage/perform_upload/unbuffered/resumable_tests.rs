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

//! Unit tests for resumable uploads and unbuffered uploads.
//!
//! A separate module eases navigation and provides some structure to explain
//! the testing strategy. When the upload source implements [Seek] the client
//! library does not need to buffer any data to retry or resume uploads. In the
//! case of resumable uploads, on a recoverable error the client library can
//! rewind the source to the last byte successfully received by the service and
//! send the data from that point.
//!
//! In general the algorithm for a resumable upload is:
//! 1. Try to create a resumable upload session.
//!    - If that fails with a non-retryable error, return immediately.
//!    - If that fails with a retryable error, try again until the retry
//!      policy is exhausted.
//! 2. Start a PUT request to send all the data using the upload session.
//!    - If the request succeeds with a 200 status code, return the object.
//!    - If the request fails with 308, go to step 3.
//!    - If the request fails with a non-retryable error return immediately.
//!    - If the request fails with a retryable error and the retry policy is
//!      **not** exhausted, go to step 3.
//!    - If the request fails with a retryable error and the retry policy
//!      **is** exhausted, return immediately.
//! 3. Query the resumable upload session to find the persisted size.
//!    - If that succeeds, go to 4.
//!    - If that fails with a non-retryable error, return immediately.
//!    - If that fails with a retryable error, try step 3 again until the
//!      retry policy is exhausted.
//! 4. Rewind the data source to the new offset.
//! 5. Go to step 2.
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
//! - An upload where the source returns errors on seek().
//! - An upload where the source returns errors on next().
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

use crate::error::WriteError;
use crate::model_ext::{KeyAes256, tests::create_key_helper};
use crate::storage::client::{
    Storage,
    tests::{MockBackoffPolicy, MockCredentials, MockRetryThrottler, test_builder},
};
use crate::streaming_source::{BytesSource, SizeHint, tests::UnknownSize};
use base64::{Engine as _, prelude::BASE64_STANDARD};
use gaxi::http::reqwest::Response;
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
async fn resumable_empty_success() -> Result {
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
        .send_unbuffered()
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
            request::headers(contains(("content-range", "bytes 0-*/*")))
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
        .send_unbuffered()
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
async fn resumable_empty_csek() -> Result {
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
        .send_unbuffered()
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
async fn source_seek_error() -> Result {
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

    let client = Storage::builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;
    use crate::streaming_source::tests::MockSeekSource;
    use std::io::{Error as IoError, ErrorKind};
    let mut source = MockSeekSource::new();
    source.expect_next().never();
    source
        .expect_seek()
        .once()
        .returning(|_| Err(IoError::new(ErrorKind::ConnectionAborted, "test-only")));
    source
        .expect_size_hint()
        .once()
        .returning(|| Ok(SizeHint::with_exact(1024)));
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .with_checksum_precomputation(false)
        .send_unbuffered()
        .await
        .expect_err("expected a serialization error");
    assert!(err.is_serialization(), "{err:?}");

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

    let client = Storage::builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;
    use crate::streaming_source::tests::MockSeekSource;
    use std::io::{Error as IoError, ErrorKind};
    let mut source = MockSeekSource::new();
    source
        .expect_next()
        .once()
        .returning(|| Some(Err(IoError::new(ErrorKind::ConnectionAborted, "test-only"))));
    source.expect_seek().times(1..).returning(|_| Ok(()));
    source
        .expect_size_hint()
        .returning(|| Ok(SizeHint::with_exact(1024)));
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .with_checksum_precomputation(false)
        .send_unbuffered()
        .await
        .expect_err("expected a serialization error");
    assert!(err.is_serialization(), "{err:?}");

    Ok(())
}

#[tokio::test]
async fn precompute_source_seek_error() -> Result {
    let server = Server::run();
    let client = Storage::builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;
    use crate::streaming_source::tests::MockSeekSource;
    use std::io::{Error as IoError, ErrorKind};
    let mut source = MockSeekSource::new();
    source.expect_next().never();
    source
        .expect_seek()
        .once()
        .returning(|_| Err(IoError::new(ErrorKind::ConnectionAborted, "test-only")));
    source
        .expect_size_hint()
        .once()
        .returning(|| Ok(SizeHint::with_exact(1024)));
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .send_unbuffered()
        .await
        .expect_err("expected a serialization error");
    assert!(err.is_serialization(), "{err:?}");

    Ok(())
}

#[tokio::test]
async fn precompute_source_next_error() -> Result {
    let server = Server::run();
    let client = Storage::builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;
    use crate::streaming_source::tests::MockSeekSource;
    use std::io::{Error as IoError, ErrorKind};
    let mut source = MockSeekSource::new();
    source.expect_seek().once().returning(|_| Ok(()));
    source
        .expect_next()
        .once()
        .returning(|| Some(Err(IoError::new(ErrorKind::ConnectionAborted, "test-only"))));
    source
        .expect_size_hint()
        .returning(|| Ok(SizeHint::with_exact(1024)));
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .send_unbuffered()
        .await
        .expect_err("expected a serialization error");
    assert!(err.is_serialization(), "{err:?}");

    Ok(())
}

#[tokio::test]
async fn precompute_rewind_seek_error() -> Result {
    let server = Server::run();
    let client = Storage::builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;
    use crate::streaming_source::tests::MockSeekSource;
    use std::io::{Error as IoError, ErrorKind};
    let mut source = MockSeekSource::new();
    source.expect_seek().times(1).returning(|_| Ok(()));
    source.expect_next().times(1).returning(|| None);
    source
        .expect_seek()
        .times(1)
        .returning(|_| Err(IoError::new(ErrorKind::ConnectionAborted, "test-only")));
    source
        .expect_size_hint()
        .returning(|| Ok(SizeHint::with_exact(1024)));
    let err = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .send_unbuffered()
        .await
        .expect_err("expected a serialization error");
    assert!(err.is_serialization(), "{err:?}");

    Ok(())
}

#[tokio::test]
async fn precompute_not_retriggered_on_retry() -> Result {
    let server = Server::run();
    let session = server.url("/upload/session/test-only-retry");
    let path = session.path().to_string();

    use base64::{Engine, prelude::BASE64_STANDARD};
    let expected_crc = crc32c::crc32c(b"retry-test-data");
    let expected_crc_b64 = BASE64_STANDARD.encode(expected_crc.to_be_bytes());

    // Expect 2 POST requests (first fails with transient 503, second succeeds with 200).
    // Both requests must contain the precomputed crc32c.
    let expected_crc_clone = expected_crc_b64.clone();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
            request::body(json_decoded(move |body: &serde_json::Value| {
                body.get("crc32c").and_then(|v| v.as_str()) == Some(&expected_crc_clone)
            })),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(503).body("transient-error"),
            status_code(200).append_header("location", session.to_string()),
        ]),
    );

    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path),
            request::body("retry-test-data"),
        ])
        .times(1)
        .respond_with(
            status_code(200)
                .append_header(http::header::CONTENT_TYPE, "application/json")
                .body(serde_json::to_string(&response_body()).unwrap()),
        ),
    );

    use crate::streaming_source::tests::MockSeekSource;
    let mut source = MockSeekSource::new();
    // Exactly 3 seeks occur:
    // 1. Precomputation step 1: seek(0) before hashing the stream.
    // 2. Precomputation step 3: seek(0) to rewind the stream after hashing.
    // 3. Upload attempt (PUT): seek(0) before streaming the PUT body.
    // If precomputation were re-triggered on retry, seek(0) would be called 5 times.
    source.expect_seek().times(3).returning(|_| Ok(()));
    let mut chunks = vec![
        Some(Ok(bytes::Bytes::from_static(b"retry-test-data"))),
        None,
        Some(Ok(bytes::Bytes::from_static(b"retry-test-data"))),
        None,
    ]
    .into_iter();
    source
        .expect_next()
        .times(4)
        .returning(move || chunks.next().unwrap_or(None));
    source
        .expect_size_hint()
        .returning(|| Ok(SizeHint::with_exact(15)));

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .build()
        .await?;

    let _ = client
        .write_object("projects/_/buckets/test-bucket", "test-object", source)
        .set_if_generation_match(0)
        .with_resumable_upload_threshold(0_usize)
        .send_unbuffered()
        .await?;

    Ok(())
}

#[tokio::test]
async fn resumable_start_permanent_error() -> Result {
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
        .send_unbuffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(403), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn resumable_start_too_many_transients() -> Result {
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
        .send_unbuffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(429), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn resumable_query_permanent_error() -> Result {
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
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(429).body("try-again"),
            status_code(404).body("not found"),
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
        .send_unbuffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(404), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn resumable_query_too_many_transients() -> Result {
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
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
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
        .send_unbuffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(429), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn resumable_put_permanent_error() -> Result {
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
        .send_unbuffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(412), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn resumable_put_too_many_transients() -> Result {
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
        .send_unbuffered()
        .await
        .expect_err("request should fail");
    assert_eq!(response.http_status_code(), Some(429), "{response:?}");

    Ok(())
}

#[tokio::test]
async fn resumable_put_partial_and_recover_unknown_size() -> Result {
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
            request::headers(contains(("content-range", "bytes 0-*/*")))
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes 256-*/*")))
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes 512-*/*")))
        ])
        .respond_with(status_code(200).body(response_body().to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(308).append_header("range", "bytes=0-255"),
            status_code(308).append_header("range", "bytes=0-511"),
        ]),
    );

    let payload = bytes::Bytes::from_owner(vec![0_u8; 1_000]);
    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;
    let response = client
        .write_object(
            "projects/_/buckets/test-bucket",
            "test-object",
            UnknownSize::new(BytesSource::new(payload)),
        )
        .with_retry_policy(crate::retry_policy::RetryableErrors.with_attempt_limit(3))
        .set_if_generation_match(0_i64)
        .send_unbuffered()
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
async fn resumable_put_partial_and_recover_known_size() -> Result {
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
            request::headers(contains(("content-range", "bytes 256-999/1000")))
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes 512-999/1000")))
        ])
        .respond_with(status_code(200).body(response_body().to_string())),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", session.path().to_string()),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(308).append_header("range", "bytes=0-255"),
            status_code(308).append_header("range", "bytes=0-511"),
        ]),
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
        .send_unbuffered()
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
async fn resumable_put_error_and_finalized() -> Result {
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
        .send_unbuffered()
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
async fn resumable_upload_handle_response_success() -> Result {
    let response = http::Response::builder()
        .status(200)
        .body(response_body().to_string())?;
    let response = Response::from(response);
    let object = super::handle_object_response(response).await?;
    assert_eq!(object.name, "test-object");
    assert_eq!(object.bucket, "projects/_/buckets/test-bucket");
    assert_eq!(
        object.metadata.get("is-test-object").map(String::as_str),
        Some("true")
    );
    Ok(())
}

#[tokio::test]
async fn resumable_upload_handle_response_http_error() -> Result {
    let response = http::Response::builder().status(429).body("try-again")?;
    let response = Response::from(response);
    let err = super::handle_object_response(response)
        .await
        .expect_err("HTTP error should return errors");
    assert_eq!(err.http_status_code(), Some(429), "{err:?}");
    Ok(())
}

#[tokio::test]
async fn resumable_upload_handle_response_deser() -> Result {
    let response = http::Response::builder()
        .status(200)
        .body("a string is not an object")?;
    let response = Response::from(response);
    let err = super::handle_object_response(response)
        .await
        .expect_err("bad format should return errors");
    assert!(err.is_deserialization(), "{err:?}");
    Ok(())
}

#[test_case(false)]
#[test_case(true)]
#[tokio::test]
async fn resumable_put_error_and_finalized_validates_checksum(bad_checksum: bool) -> Result {
    // Arrange
    // Disable upfront checksum precomputation so `validate_response_object`
    // is the only checksum check.
    const PAYLOAD: &str = "how vexingly quick daft zebras jump";
    let crc = if bad_checksum {
        0
    } else {
        crc32c::crc32c(PAYLOAD.as_bytes())
    };
    let final_body = json!({
        "bucket": "projects/_/buckets/test-bucket",
        "name": "test-object",
        "crc32c": BASE64_STANDARD.encode(crc.to_be_bytes()),
        "md5Hash": BASE64_STANDARD.encode(md5::compute(PAYLOAD.as_bytes()).0),
        "size": PAYLOAD.len(),
    })
    .to_string();

    let server = Server::run();
    let session = server.url("/upload/session/test-only-001");
    let path = session.path().to_string();
    server.expect(
        Expectation::matching(all_of![
            request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
            request::query(url_decoded(contains(("uploadType", "resumable")))),
            request::body(json_decoded(|body: &Value| body.get("crc32c").is_none())),
        ])
        .respond_with(status_code(200).append_header("location", session.to_string())),
    );
    // 1. Fail the initial PUT, then fail the resumed PUT after `seek(16)`.
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes 0-34/35"))),
            request::body(PAYLOAD),
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path.clone()),
            request::headers(contains(("content-range", "bytes 16-34/35"))),
            request::body(&PAYLOAD[16..]),
        ])
        .respond_with(status_code(429).body("try-again")),
    );
    // 2. Report 16 bytes persisted, then return the finalized object.
    server.expect(
        Expectation::matching(all_of![
            request::method_path("PUT", path),
            request::headers(contains(("content-range", "bytes */*"))),
            request::headers(contains(("content-length", "0"))),
        ])
        .times(2)
        .respond_with(cycle![
            status_code(308).append_header("range", "bytes=0-15"),
            status_code(200)
                .append_header("content-type", "application/json")
                .body(final_body),
        ]),
    );

    let client = test_builder()
        .with_endpoint(format!("http://{}", server.addr()))
        .with_resumable_upload_threshold(0_usize)
        .build()
        .await?;

    // Act
    let result = client
        .write_object("projects/_/buckets/test-bucket", "test-object", PAYLOAD)
        .with_checksum_precomputation(false)
        .compute_md5()
        .send_unbuffered()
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
async fn resumable_start_credentials_error(retryable: bool, expected_attempts: usize) -> Result {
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
        .send_unbuffered()
        .await
        .expect_err("credentials error should fail upload");

    // Assert
    assert!(err.is_authentication(), "{err:?}");
    Ok(())
}

#[test_case(false, 1)]
#[test_case(true, 3)]
#[tokio::test]
async fn resumable_query_credentials_error(
    retryable: bool,
    expected_query_attempts: usize,
) -> Result {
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
        .send_unbuffered()
        .await
        .expect_err("credentials error on status query should fail upload");

    // Assert
    assert!(err.is_authentication(), "{err:?}");
    Ok(())
}

#[tokio::test]
async fn resumable_invalid_location_header_is_rejected_before_upload() -> Result {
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
        .send_unbuffered()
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
