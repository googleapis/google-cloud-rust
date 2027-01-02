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

use super::tracing::{TracingObjectDescriptor, TracingResponse};
use crate::Result;
use crate::model::{Object, ReadObjectRequest};
use crate::model_ext::WriteObjectRequest;
use crate::read_object::ReadObjectResponse;
use crate::storage::client::StorageInner;
use crate::storage::info::INSTRUMENTATION;
use crate::storage::perform_upload::PerformUpload;
use crate::storage::read_object::Reader;
use crate::storage::request_options::RequestOptions;
use crate::storage::streaming_source::{Seek, StreamingSource};
#[cfg(google_cloud_unstable_storage_bidi)]
use crate::{
    appendable_object_writer::AppendableObjectWriter,
    model_ext::{OpenAppendableObjectRequest, ReopenAppendableObjectRequest},
    storage::bidi_write::{
        connector::Connector as BidiWriteConnector, transport::AppendableObjectWriterTransport,
    },
};
#[cfg(google_cloud_unstable_storage_parallel_upload)]
use crate::{
    model_ext::CreateObjectWriteSessionRequest, parallel_upload_session::ParallelUploadSession,
    storage::parallel_upload::transport::ParallelUploadSessionTransport,
};
use crate::{
    model_ext::OpenObjectRequest, object_descriptor::ObjectDescriptor,
    storage::bidi::connector::Connector, storage::bidi::transport::ObjectDescriptorTransport,
};
use gaxi::observability::{ClientRequestAttributes, DurationMetric, RequestRecorder};
use std::sync::Arc;

/// An implementation of [`stub::Storage`][crate::storage::stub::Storage] that
/// interacts with the Cloud Storage service.
///
/// This is the default implementation of a
/// [`client::Storage<T>`][crate::storage::client::Storage].
///
/// ## Example
///
/// ```
/// # async fn sample() -> anyhow::Result<()> {
/// use google_cloud_storage::client::Storage;
/// use google_cloud_storage::stub::DefaultStorage;
/// let client: Storage<DefaultStorage> = Storage::builder().build().await?;
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct Storage {
    inner: Arc<StorageInner>,
    tracing: bool,
    metric: DurationMetric,
}

impl Storage {
    pub(crate) fn new(inner: Arc<StorageInner>, tracing: bool) -> Arc<Self> {
        let metric = DurationMetric::new(&INSTRUMENTATION);
        Arc::new(Self {
            inner,
            tracing,
            metric,
        })
    }

    async fn read_object_plain(
        &self,
        request: ReadObjectRequest,
        options: RequestOptions,
    ) -> Result<ReadObjectResponse> {
        let reader = Reader {
            inner: self.inner.clone(),
            request,
            options,
        };
        reader.response().await
    }

    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "read_object",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG),
        skip(request),
        fields(request = ?crate::model_ext::DebugReadObjectRequest(&request))
    )]
    async fn read_object_tracing(
        &self,
        request: ReadObjectRequest,
        options: RequestOptions,
    ) -> Result<ReadObjectResponse> {
        let resource_name = format!("//storage.googleapis.com/{}", request.bucket);
        let (span, pending) = gaxi::client_request_signals!(
        metric: self.metric.clone(),
        info: *INSTRUMENTATION,
        method: "client::Storage::read_object",
        async {
            if let Some(recorder) = RequestRecorder::current() {
                recorder.on_client_request(
                    ClientRequestAttributes::default()
                        .set_url_template("/storage/v1/b/{bucket}/o/{object}")
                        .set_resource_name(resource_name),
                );
            }
            self.read_object_plain(request, options).await
        });

        let response = pending.await?;
        let inner = TracingResponse::new(response.into_parts(), span);
        Ok(ReadObjectResponse::new(Box::new(inner)))
    }

    async fn write_object_buffered_plain<P>(
        &self,
        payload: P,
        request: WriteObjectRequest,
        options: RequestOptions,
    ) -> Result<Object>
    where
        P: StreamingSource + Send + Sync + 'static,
    {
        PerformUpload::new(
            payload,
            self.inner.clone(),
            request.spec,
            request.params,
            options,
        )
        .send()
        .await
    }

    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "write_object_buffered",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG),
        skip(payload)
    )]
    async fn write_object_buffered_tracing<P>(
        &self,
        payload: P,
        request: WriteObjectRequest,
        options: RequestOptions,
    ) -> Result<Object>
    where
        P: StreamingSource + Send + Sync + 'static,
    {
        let resource_name = format!(
            "//storage.googleapis.com/{}",
            request
                .spec
                .resource
                .as_ref()
                .map(|r| r.bucket.as_str())
                .unwrap_or_default()
        );
        let (_span, pending) = gaxi::client_request_signals!(
            metric: self.metric.clone(),
            info: *INSTRUMENTATION,
            method: "client::Storage::write_object",
            async {
                if let Some(recorder) = RequestRecorder::current() {
                    recorder.on_client_request(
                        ClientRequestAttributes::default()
                            .set_url_template("/upload/storage/v1/b/{bucket}/o")
                            .set_resource_name(resource_name),
                    );
                }
                self.write_object_buffered_plain(payload, request, options).await
            }
        );
        pending.await
    }

    async fn write_object_unbuffered_plain<P>(
        &self,
        payload: P,
        request: WriteObjectRequest,
        options: RequestOptions,
    ) -> Result<Object>
    where
        P: StreamingSource + Seek + Send + Sync + 'static,
    {
        PerformUpload::new(
            payload,
            self.inner.clone(),
            request.spec,
            request.params,
            options,
        )
        .send_unbuffered(request.checksum_precomputation)
        .await
    }

    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "write_object_unbuffered",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG),
        skip(payload)
    )]
    async fn write_object_unbuffered_tracing<P>(
        &self,
        payload: P,
        request: WriteObjectRequest,
        options: RequestOptions,
    ) -> Result<Object>
    where
        P: StreamingSource + Seek + Send + Sync + 'static,
    {
        let resource_name = format!(
            "//storage.googleapis.com/{}",
            request
                .spec
                .resource
                .as_ref()
                .map(|r| r.bucket.as_str())
                .unwrap_or_default()
        );
        let (_span, pending) = gaxi::client_request_signals!(
            metric: self.metric.clone(),
            info: *INSTRUMENTATION,
            method: "client::Storage::write_object",
            async {
                if let Some(recorder) = RequestRecorder::current() {
                    recorder.on_client_request(
                        ClientRequestAttributes::default()
                            .set_url_template("/upload/storage/v1/b/{bucket}/o")
                            .set_resource_name(resource_name),
                    );
                }
                self.write_object_unbuffered_plain(payload, request, options).await
            }
        );
        pending.await
    }

    async fn open_object_plain(
        &self,
        request: OpenObjectRequest,
        options: RequestOptions,
    ) -> Result<(ObjectDescriptor, Vec<ReadObjectResponse>)> {
        let (spec, ranges) = request.into_parts();
        let connector = Connector::new(spec, options, self.inner.grpc.clone());
        let (transport, readers) = ObjectDescriptorTransport::new(connector, ranges).await?;
        Ok((ObjectDescriptor::new(transport), readers))
    }

    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "open_object",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG)
    )]
    async fn open_object_tracing(
        &self,
        request: OpenObjectRequest,
        options: RequestOptions,
    ) -> Result<(ObjectDescriptor, Vec<ReadObjectResponse>)> {
        let resource_name = format!("//storage.googleapis.com/{}", request.bucket);
        let (span, pending) = gaxi::client_request_signals!(
            metric: self.metric.clone(),
            info: *INSTRUMENTATION,
            method: "client::Storage::open_object",
            async {
                if let Some(recorder) = RequestRecorder::current() {
                    recorder.on_client_request(
                        ClientRequestAttributes::default()
                            .set_rpc_method("google.storage.v2.Storage/BidiStreamingRead")
                            .set_url_template("/storage/v1/b/{bucket}/o/{object}")
                            .set_resource_name(resource_name),
                    );
                }
                self.open_object_plain(request, options).await
            }
        );
        let (descriptor, readers) = pending.await?;
        let descriptor =
            ObjectDescriptor::new(TracingObjectDescriptor::new(descriptor.into_parts()));
        let readers = readers
            .into_iter()
            .map(|r| {
                let inner = r.into_parts();
                ReadObjectResponse::new(Box::new(TracingResponse::new(inner, span.clone())))
            })
            .collect::<Vec<_>>();
        Ok((descriptor, readers))
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn open_appendable_object_plain(
        &self,
        request: OpenAppendableObjectRequest,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        let connector = BidiWriteConnector::new(options, self.inner.grpc.clone());
        let transport = AppendableObjectWriterTransport::new_open(connector, request).await?;
        Ok(AppendableObjectWriter::new(transport))
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "open_appendable_object",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG)
    )]
    async fn open_appendable_object_tracing(
        &self,
        request: OpenAppendableObjectRequest,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        let resource_name = format!(
            "//storage.googleapis.com/{}",
            request
                .spec
                .resource
                .as_ref()
                .map(|r| r.bucket.as_str())
                .unwrap_or_default()
        );
        let (_span, pending) = gaxi::client_request_signals!(
            metric: self.metric.clone(),
            info: *INSTRUMENTATION,
            method: "client::Storage::open_appendable_object",
            async {
                if let Some(recorder) = RequestRecorder::current() {
                    recorder.on_client_request(
                        ClientRequestAttributes::default()
                            .set_rpc_method("google.storage.v2.Storage/BidiWriteObject")
                            .set_url_template("/upload/storage/v1/b/{bucket}/o")
                            .set_resource_name(resource_name),
                    );
                }
                self.open_appendable_object_plain(request, options).await
            }
        );
        let writer = pending.await?;
        Ok(AppendableObjectWriter::new(
            super::tracing::TracingAppendableObjectWriter::new(writer.into_parts()),
        ))
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn reopen_appendable_object_plain(
        &self,
        request: ReopenAppendableObjectRequest,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        let connector = BidiWriteConnector::new(options, self.inner.grpc.clone());
        let transport = AppendableObjectWriterTransport::new_reopen(connector, request).await?;
        Ok(AppendableObjectWriter::new(transport))
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "reopen_appendable_object",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG)
    )]
    async fn reopen_appendable_object_tracing(
        &self,
        request: ReopenAppendableObjectRequest,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        let resource_name = format!("//storage.googleapis.com/{}", request.bucket);
        let (_span, pending) = gaxi::client_request_signals!(
            metric: self.metric.clone(),
            info: *INSTRUMENTATION,
            method: "client::Storage::reopen_appendable_object",
            async {
                if let Some(recorder) = RequestRecorder::current() {
                    recorder.on_client_request(
                        ClientRequestAttributes::default()
                            .set_rpc_method("google.storage.v2.Storage/BidiWriteObject")
                            .set_url_template("/upload/storage/v1/b/{bucket}/o")
                            .set_resource_name(resource_name),
                    );
                }
                self.reopen_appendable_object_plain(request, options).await
            }
        );
        let writer = pending.await?;
        Ok(AppendableObjectWriter::new(
            super::tracing::TracingAppendableObjectWriter::new(writer.into_parts()),
        ))
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn open_appendable_object_and_append_plain(
        &self,
        request: OpenAppendableObjectRequest,
        chunk: bytes::Bytes,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        let connector = BidiWriteConnector::new(options, self.inner.grpc.clone());
        let transport =
            AppendableObjectWriterTransport::new_open_and_append(connector, request, chunk).await?;
        Ok(AppendableObjectWriter::new(transport))
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tracing::instrument(
        target = "google_cloud_storage::tracing",
        name = "open_appendable_object",
        level = tracing::Level::DEBUG,
        ret,
        err(Debug, level = tracing::Level::DEBUG),
        skip(chunk)
    )]
    async fn open_appendable_object_and_append_tracing(
        &self,
        request: OpenAppendableObjectRequest,
        chunk: bytes::Bytes,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        let resource_name = format!(
            "//storage.googleapis.com/{}",
            request
                .spec
                .resource
                .as_ref()
                .map(|r| r.bucket.as_str())
                .unwrap_or_default()
        );
        let (_span, pending) = gaxi::client_request_signals!(
            metric: self.metric.clone(),
            info: *INSTRUMENTATION,
            method: "client::Storage::open_appendable_object",
            async {
                if let Some(recorder) = RequestRecorder::current() {
                    recorder.on_client_request(
                        ClientRequestAttributes::default()
                            .set_rpc_method("google.storage.v2.Storage/BidiWriteObject")
                            .set_url_template("/upload/storage/v1/b/{bucket}/o")
                            .set_resource_name(resource_name),
                    );
                }
                self.open_appendable_object_and_append_plain(request, chunk, options)
                    .await
            }
        );
        let writer = pending.await?;
        Ok(AppendableObjectWriter::new(
            super::tracing::TracingAppendableObjectWriter::new(writer.into_parts()),
        ))
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    async fn create_object_write_session_plain(
        &self,
        request: CreateObjectWriteSessionRequest,
        options: RequestOptions,
    ) -> Result<ParallelUploadSession> {
        let transport =
            ParallelUploadSessionTransport::create(self.inner.grpc.clone(), request, &options)
                .await?;
        Ok(ParallelUploadSession::new(transport))
    }
}

impl super::stub::Storage for Storage {
    /// Implements [crate::client::Storage::read_object].
    async fn read_object(
        &self,
        req: ReadObjectRequest,
        options: RequestOptions,
    ) -> Result<ReadObjectResponse> {
        if self.tracing {
            return self.read_object_tracing(req, options).await;
        }
        self.read_object_plain(req, options).await
    }

    /// Implements [crate::client::Storage::write_object].
    async fn write_object_buffered<P>(
        &self,
        payload: P,
        req: WriteObjectRequest,
        options: RequestOptions,
    ) -> Result<Object>
    where
        P: StreamingSource + Send + Sync + 'static,
    {
        if self.tracing {
            return self
                .write_object_buffered_tracing(payload, req, options)
                .await;
        }
        self.write_object_buffered_plain(payload, req, options)
            .await
    }

    /// Implements [crate::client::Storage::write_object].
    async fn write_object_unbuffered<P>(
        &self,
        payload: P,
        req: WriteObjectRequest,
        options: RequestOptions,
    ) -> Result<Object>
    where
        P: StreamingSource + Seek + Send + Sync + 'static,
    {
        if self.tracing {
            return self
                .write_object_unbuffered_tracing(payload, req, options)
                .await;
        }
        self.write_object_unbuffered_plain(payload, req, options)
            .await
    }

    async fn open_object(
        &self,
        request: OpenObjectRequest,
        options: RequestOptions,
    ) -> Result<(ObjectDescriptor, Vec<ReadObjectResponse>)> {
        if self.tracing {
            return self.open_object_tracing(request, options).await;
        }
        self.open_object_plain(request, options).await
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn open_appendable_object(
        &self,
        request: OpenAppendableObjectRequest,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        if self.tracing {
            return self.open_appendable_object_tracing(request, options).await;
        }
        self.open_appendable_object_plain(request, options).await
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn open_appendable_object_and_append(
        &self,
        request: OpenAppendableObjectRequest,
        chunk: bytes::Bytes,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        if self.tracing {
            return self
                .open_appendable_object_and_append_tracing(request, chunk, options)
                .await;
        }
        self.open_appendable_object_and_append_plain(request, chunk, options)
            .await
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn reopen_appendable_object(
        &self,
        request: ReopenAppendableObjectRequest,
        options: RequestOptions,
    ) -> Result<AppendableObjectWriter> {
        if self.tracing {
            return self
                .reopen_appendable_object_tracing(request, options)
                .await;
        }
        self.reopen_appendable_object_plain(request, options).await
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    async fn create_object_write_session(
        &self,
        request: CreateObjectWriteSessionRequest,
        options: RequestOptions,
    ) -> Result<ParallelUploadSession> {
        // TODO: implement tracing for parallel uploads.
        self.create_object_write_session_plain(request, options)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{Storage, StorageInner};
    use crate::csek_test_helpers::{
        TEST_CSEK_KEY, assert_debug_omits_key, assert_span_request_omits_key,
        assert_telemetry_omits_key,
    };
    use crate::model_ext::KeyAes256;
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_test_utils::test_layer::AttributeValue;
    use google_cloud_test_utils::test_layer::{CapturedEvent, CapturedSpan, TestLayer};
    use httptest::{Expectation, Server, matchers::*, responders::status_code};
    use pretty_assertions::assert_eq;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    impl Storage {
        pub(crate) fn new_test(inner: Arc<StorageInner>) -> Arc<Self> {
            Self::new(inner, false)
        }
    }

    #[tokio::test]
    async fn read_object() -> anyhow::Result<()> {
        let guard = TestLayer::initialize();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/storage/v1/b/test-bucket/o/test-object"),
                request::query(url_decoded(contains(("alt", "media")))),
            ])
            .respond_with(status_code(404)),
        );

        let client = crate::client::Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_tracing()
            .build_without_env()
            .await?;
        let response = client
            .read_object("projects/_/buckets/test-bucket", "test-object")
            .send()
            .await;
        assert!(
            matches!(response, Err(ref e) if e.is_transport()),
            "{response:?}"
        );

        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "read_object");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "read_object", "404", "http");

        Ok(())
    }

    #[tokio::test]
    async fn read_object_success() -> anyhow::Result<()> {
        let guard = TestLayer::initialize();

        let body = (0..100_000)
            .map(|i| format!("{i:08} {:1000}", ""))
            .collect::<Vec<_>>()
            .join("\n");
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/storage/v1/b/test-bucket/o/test-object"),
                request::query(url_decoded(contains(("alt", "media")))),
            ])
            .respond_with(
                status_code(200)
                    .body(body.clone())
                    .append_header("x-goog-generation", 123456),
            ),
        );

        let client = crate::client::Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_tracing()
            .build_without_env()
            .await?;
        let mut got = Vec::new();
        let mut response = client
            .read_object("projects/_/buckets/test-bucket", "test-object")
            .send()
            .await?;
        let object = response.object();
        assert_eq!(object.generation, 123456, "{object:?}");
        while let Some(b) = response.next().await.transpose()? {
            got.push(b);
        }

        let captured = TestLayer::capture(&guard);
        let span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));
        // The span counts one more event: the EOF
        assert_eq!(span.events, got.len() + 1, "{span:?}");

        Ok(())
    }

    #[tokio::test]
    async fn read_object_tracing_formats_csek() -> anyhow::Result<()> {
        // Arrange
        let guard = TestLayer::initialize();
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/storage/v1/b/test-bucket/o/test-object"),
                request::query(url_decoded(contains(("alt", "media")))),
                request::headers(contains(("x-goog-encryption-algorithm", "AES256"))),
            ])
            .respond_with(
                status_code(200)
                    .body("hello world")
                    .append_header("x-goog-generation", 123456),
            ),
        );

        let client = crate::client::Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_tracing()
            .build_without_env()
            .await?;

        // Act
        let response = client
            .read_object("projects/_/buckets/test-bucket", "test-object")
            .set_key(KeyAes256::new(&TEST_CSEK_KEY)?)
            .send()
            .await?;

        // Assert
        let captured = TestLayer::capture(&guard);
        let events = TestLayer::capture_events(&guard);
        check_debug_log(&captured, "read_object");
        check_debug_event(&events, "return");
        let span = captured
            .iter()
            .find(|s| s.name == "read_object")
            .unwrap_or_else(|| panic!("missing `read_object` span in capture: {captured:#?}"));
        assert_span_request_omits_key(span);
        assert_telemetry_omits_key(&captured, &events);

        assert_debug_omits_key(&response);
        Ok(())
    }

    #[tokio::test]
    async fn write_object_buffered() -> anyhow::Result<()> {
        let guard = TestLayer::initialize();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
                request::query(url_decoded(contains(("uploadType", "multipart")))),
            ])
            .respond_with(status_code(404)),
        );

        let client = crate::client::Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_tracing()
            .build_without_env()
            .await?;
        let response = client
            .write_object("projects/_/buckets/test-bucket", "test-object", "payload")
            .send_buffered()
            .await;
        assert!(
            matches!(response, Err(ref e) if e.is_transport()),
            "{response:?}"
        );

        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "write_object_buffered");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "write_object", "404", "http");

        Ok(())
    }

    #[tokio::test]
    async fn write_object_unbuffered() -> anyhow::Result<()> {
        let guard = TestLayer::initialize();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
                request::query(url_decoded(contains(("uploadType", "multipart")))),
            ])
            .respond_with(status_code(404)),
        );

        let client = crate::client::Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_tracing()
            .build_without_env()
            .await?;
        let response = client
            .write_object("projects/_/buckets/test-bucket", "test-object", "payload")
            .send_unbuffered()
            .await;
        assert!(
            matches!(response, Err(ref e) if e.is_transport()),
            "{response:?}"
        );

        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "write_object_unbuffered");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "write_object", "404", "http");

        Ok(())
    }

    #[tokio::test]
    async fn write_object_success() -> anyhow::Result<()> {
        // Arrange
        let body = serde_json::json!({
            "name": "test-object",
            "bucket": "test-bucket",
            "generation": "123456",
        });
        let want = crate::model::Object::from(
            serde_json::from_value::<crate::storage::v1::Object>(body.clone())?,
        );
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/upload/storage/v1/b/test-bucket/o"),
                request::query(url_decoded(contains(("uploadType", "multipart")))),
            ])
            .times(2)
            .respond_with(
                httptest::responders::json_encoded(body)
                    .append_header("content-type", "application/json"),
            ),
        );

        let client = crate::client::Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_tracing()
            .build()
            .await?;
        let guard = TestLayer::initialize();

        // Act & Assert
        let got = client
            .write_object("projects/_/buckets/test-bucket", "test-object", "payload")
            .send_buffered()
            .await?;
        assert_eq!(got, want);
        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "write_object_buffered");
        check_debug_event(&TestLayer::capture_events(&guard), "return");

        let got = client
            .write_object("projects/_/buckets/test-bucket", "test-object", "payload")
            .send_unbuffered()
            .await?;
        assert_eq!(got, want);
        let captured = TestLayer::capture(&guard);
        assert!(
            !captured.iter().any(|s| s.name == "write_object_buffered"),
            "previous call span should have been drained: {captured:#?}"
        );
        check_debug_log(&captured, "write_object_unbuffered");
        check_debug_event(&TestLayer::capture_events(&guard), "return");

        Ok(())
    }

    #[tokio::test]
    async fn open_object() -> anyhow::Result<()> {
        use gaxi::grpc::tonic::Status as TonicStatus;
        use google_cloud_gax::error::rpc::Code;
        use storage_grpc_mock::{MockStorage, start};

        let guard = TestLayer::initialize();

        let mut mock = MockStorage::new();
        mock.expect_bidi_read_object()
            .return_once(|_| Err(TonicStatus::not_found("not here")));
        let (endpoint, _server) = start("0.0.0.0:0", mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;
        let response = client
            .open_object("projects/_/buckets/test-bucket", "test-object")
            .send()
            .await;
        assert!(
            matches!(response, Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)),
            "{response:?}"
        );

        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "open_object");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "open_object", "NOT_FOUND", "grpc");
        Ok(())
    }

    #[tokio::test]
    async fn open_object_success() -> anyhow::Result<()> {
        // TODO(#4772) - Move these `use` declarations and constants once the tracing APIs are stable.
        use crate::model_ext::ReadRange;
        use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult};
        use storage_grpc_mock::google::storage::v2::{
            BidiReadObjectResponse, ChecksummedData, Object as ProtoObject, ObjectRangeData,
            ReadRange as ProtoRange,
        };
        use storage_grpc_mock::{MockStorage, start};
        const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
        const OBJECT_NAME: &str = "test-object";
        const BIND_ADDRESS: &str = "0.0.0.0:0";
        const PAYLOAD: &str = "the quick brown fox jumps over the lazy dog";

        let guard = TestLayer::initialize();

        let (tx, rx) = tokio::sync::mpsc::channel::<TonicResult<BidiReadObjectResponse>>(10);
        let response = BidiReadObjectResponse {
            metadata: Some(ProtoObject {
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                generation: 123456,
                ..ProtoObject::default()
            }),
            object_data_ranges: vec![ObjectRangeData {
                read_range: Some(ProtoRange {
                    read_id: 0_i64,
                    ..ProtoRange::default()
                }),
                range_end: true,
                checksummed_data: Some(ChecksummedData {
                    content: PAYLOAD.as_bytes().to_vec(),
                    crc32c: None,
                }),
            }],
            ..BidiReadObjectResponse::default()
        };
        // This is the initial response.
        tx.send(Ok(response.clone())).await?;
        // These simulate the calls to ObjectDescriptor::read_range(). The data is wrong, but this
        // test is about the spans.
        tx.send(Ok(response.clone())).await?;
        tx.send(Ok(response.clone())).await?;

        let mut mock = MockStorage::new();
        mock.expect_bidi_read_object()
            .return_once(|_| Ok(TonicResponse::from(rx)));
        let (endpoint, _server) = start(BIND_ADDRESS, mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;
        let (descriptor, _reader0) = client
            .open_object(BUCKET_NAME, OBJECT_NAME)
            .send_and_read(ReadRange::all())
            .await?;
        let _reader1 = descriptor.read_range(ReadRange::offset(5)).await;
        let _reader2 = descriptor.read_range(ReadRange::segment(10, 10)).await;
        let _reader3 = descriptor.read_range(ReadRange::tail(15)).await;

        let captured = TestLayer::capture(&guard);
        let _span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));

        let range_spans = captured
            .iter()
            .filter(|s| s.name == "read_range")
            .collect::<Vec<_>>();

        let _span_reader1 = range_spans
            .clone()
            .into_iter()
            .find(|s| {
                s.attributes
                    .get("read_range.start")
                    .and_then(|v| v.as_i64())
                    == Some(5)
            })
            .unwrap_or_else(|| {
                panic!("missing `read_range` span for ReadRange::offset(5): {range_spans:#?}")
            });

        let _span_reader2 = range_spans
            .clone()
            .into_iter()
            .find(|s| {
                s.attributes
                    .get("read_range.start")
                    .and_then(|v| v.as_i64())
                    == Some(10)
                    && s.attributes
                        .get("read_range.limit")
                        .and_then(|v| v.as_i64())
                        == Some(10)
            })
            .unwrap_or_else(|| {
                panic!("missing `read_range` span for ReadRange::segment(10, 10): {range_spans:#?}")
            });

        let _span_reader3 = range_spans
            .clone()
            .into_iter()
            .find(|s| {
                s.attributes
                    .get("read_range.start")
                    .and_then(|v| v.as_i64())
                    == Some(-15)
            })
            .unwrap_or_else(|| {
                panic!("missing `read_range` span for ReadRange::tail(15): {range_spans:#?}")
            });
        Ok(())
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn open_appendable_object_not_found() -> anyhow::Result<()> {
        use gaxi::grpc::tonic::Status as TonicStatus;
        use google_cloud_gax::error::rpc::Code;
        use storage_grpc_mock::{MockStorage, start};

        let guard = TestLayer::initialize();
        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object()
            .return_once(|_| Err(TonicStatus::not_found("not here")));
        let (endpoint, _server) = start("0.0.0.0:0", mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;
        let response = client
            .open_appendable_object("projects/_/buckets/test-bucket", "test-object")
            .send()
            .await;
        assert!(
            matches!(response, Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)),
            "{response:?}"
        );
        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "open_appendable_object");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "open_appendable_object", "NOT_FOUND", "grpc");

        Ok(())
    }

    /// Models a complete lifecycle ending in close: `open` -> `append` -> `flush` -> `close`.
    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn open_appendable_object_success() -> anyhow::Result<()> {
        use bytes::Bytes;
        use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult};
        use storage_grpc_mock::google::storage::v2::{
            BidiWriteObjectResponse, Object, bidi_write_object_response::WriteStatus,
        };
        use storage_grpc_mock::{MockStorage, start};
        const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
        const OBJECT_NAME: &str = "test-object";
        const BIND_ADDRESS: &str = "0.0.0.0:0";

        let guard = TestLayer::initialize();

        let (tx, rx) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(10);

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                generation: 98765,
                ..Default::default()
            })),
            ..BidiWriteObjectResponse::default()
        };

        let flush_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(5)),
            ..BidiWriteObjectResponse::default()
        };

        // The first response is the initial handshake/metadata response expected by
        // `connector.rs` immediately upon opening the stream, before any data is sent.
        tx.send(Ok(initial_response)).await?;

        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object().return_once(move |req| {
            let mut stream = req.into_inner();
            tokio::spawn(async move {
                while let Some(Ok(msg)) = stream.recv().await {
                    if msg.flush {
                        // The second response is sent ONLY when the client explicitly requests a flush.
                        // `writer.append()` does not wait for a response, but `writer.flush()` does.
                        let _ = tx.send(Ok(flush_response.clone())).await;
                    }
                }
            });
            Ok(TonicResponse::new(rx))
        });
        let (endpoint, _server) = start(BIND_ADDRESS, mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;
        let mut writer = client
            .open_appendable_object(BUCKET_NAME, OBJECT_NAME)
            .send()
            .await?;

        writer.append(Bytes::from_static(b"hello")).await?;
        writer.flush().await?;
        writer.close().await?;

        let captured = TestLayer::capture(&guard);
        let _span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));

        check_bidi_write_span_attributes(&captured, "append", 98765, Some(5));
        check_bidi_write_span_attributes(&captured, "flush", 98765, Some(5));
        check_bidi_write_span_attributes(&captured, "close", 98765, Some(5));

        Ok(())
    }

    /// Models a complete lifecycle ending in finalize: `open` -> `append` -> `flush` -> `finalize`.
    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn open_appendable_object_finalize_success() -> anyhow::Result<()> {
        use bytes::Bytes;
        use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult};
        use storage_grpc_mock::google::storage::v2::{
            BidiWriteObjectResponse, Object, bidi_write_object_response::WriteStatus,
        };
        use storage_grpc_mock::{MockStorage, start};
        const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
        const OBJECT_NAME: &str = "test-object";
        const BIND_ADDRESS: &str = "0.0.0.0:0";

        let guard = TestLayer::initialize();

        let (tx, rx) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(10);

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                generation: 98765,
                ..Default::default()
            })),
            ..BidiWriteObjectResponse::default()
        };

        let flush_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(5)),
            ..BidiWriteObjectResponse::default()
        };

        let finalize_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                finalize_time: Some(prost_types::Timestamp::default()),
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                generation: 98765,
                size: 5,
                ..Default::default()
            })),
            ..BidiWriteObjectResponse::default()
        };

        tx.send(Ok(initial_response)).await?;

        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object().return_once(move |req| {
            let mut stream = req.into_inner();
            tokio::spawn(async move {
                while let Some(Ok(msg)) = stream.recv().await {
                    if msg.finish_write {
                        let _ = tx.send(Ok(finalize_response.clone())).await;
                    } else if msg.flush {
                        let _ = tx.send(Ok(flush_response.clone())).await;
                    }
                }
            });
            Ok(TonicResponse::new(rx))
        });
        let (endpoint, _server) = start(BIND_ADDRESS, mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;
        let mut writer = client
            .open_appendable_object(BUCKET_NAME, OBJECT_NAME)
            .send()
            .await?;

        writer.append(Bytes::from_static(b"hello")).await?;
        writer.flush().await?;
        let obj = writer.finalize().await?;
        assert_eq!(obj.size, 5);

        let captured = TestLayer::capture(&guard);
        let _span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));

        check_bidi_write_span_attributes(&captured, "append", 98765, Some(5));
        check_bidi_write_span_attributes(&captured, "flush", 98765, Some(5));
        check_bidi_write_span_attributes(&captured, "finalize", 98765, Some(5));

        Ok(())
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn open_appendable_object_and_append_bucket_not_found() -> anyhow::Result<()> {
        use gaxi::grpc::tonic::Status as TonicStatus;
        use google_cloud_gax::error::rpc::Code;
        use storage_grpc_mock::{MockStorage, start};

        // Arrange.
        let guard = TestLayer::initialize();
        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object()
            .return_once(|_| Err(TonicStatus::not_found("not here")));
        let (endpoint, _server) = start("0.0.0.0:0", mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;

        // Act.
        let response = client
            .open_appendable_object("projects/_/buckets/test-bucket", "test-object")
            .send_and_append(bytes::Bytes::from("hello"))
            .await;

        // Assert.
        assert!(
            matches!(response, Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)),
            "{response:?}"
        );
        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "open_appendable_object");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "open_appendable_object", "NOT_FOUND", "grpc");

        Ok(())
    }

    /// Models an opening stream with initial payload: `send_and_append` -> `finalize`.
    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn open_appendable_object_and_append_success() -> anyhow::Result<()> {
        use bytes::Bytes;
        use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult};
        use storage_grpc_mock::google::storage::v2::{
            BidiWriteObjectResponse, Object, bidi_write_object_response::WriteStatus,
        };
        use storage_grpc_mock::{MockStorage, start};
        const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
        const OBJECT_NAME: &str = "test-object";
        const BIND_ADDRESS: &str = "0.0.0.0:0";

        // Arrange.
        let guard = TestLayer::initialize();

        let (tx, rx) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(10);

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                generation: 98765,
                ..Default::default()
            })),
            ..BidiWriteObjectResponse::default()
        };

        let finalize_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                finalize_time: Some(prost_types::Timestamp::default()),
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                generation: 98765,
                size: 5,
                ..Default::default()
            })),
            ..BidiWriteObjectResponse::default()
        };

        // Initial handshake response sent immediately upon stream opening.
        tx.send(Ok(initial_response)).await?;

        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object().return_once(move |req| {
            let mut stream = req.into_inner();
            tokio::spawn(async move {
                while let Some(Ok(msg)) = stream.recv().await {
                    if msg.finish_write {
                        let _ = tx.send(Ok(finalize_response.clone())).await;
                    }
                }
            });
            Ok(TonicResponse::new(rx))
        });
        let (endpoint, _server) = start(BIND_ADDRESS, mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;

        // Act.
        let writer = client
            .open_appendable_object(BUCKET_NAME, OBJECT_NAME)
            .send_and_append(Bytes::from_static(b"hello"))
            .await?;

        let obj = writer.finalize().await?;

        // Assert.
        assert_eq!(obj.size, 5);

        let captured = TestLayer::capture(&guard);
        let _span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));

        check_bidi_write_span_attributes(&captured, "finalize", 98765, Some(5));

        Ok(())
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn reopen_appendable_object_not_found() -> anyhow::Result<()> {
        use gaxi::grpc::tonic::Status as TonicStatus;
        use google_cloud_gax::error::rpc::Code;
        use storage_grpc_mock::{MockStorage, start};

        let guard = TestLayer::initialize();
        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object()
            .return_once(|_| Err(TonicStatus::not_found("not here")));
        let (endpoint, _server) = start("0.0.0.0:0", mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;
        let response = client
            .reopen_appendable_object("projects/_/buckets/test-bucket", "test-object", 12345)
            .send()
            .await;
        assert!(
            matches!(response, Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)),
            "{response:?}"
        );
        let captured = TestLayer::capture(&guard);
        check_debug_log(&captured, "reopen_appendable_object");
        check_debug_event(&TestLayer::capture_events(&guard), "error");

        client_request_span(&captured, "reopen_appendable_object", "NOT_FOUND", "grpc");

        Ok(())
    }

    /// Models a complete lifecycle: `reopen` -> `append` -> `flush` -> `finalize`.
    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn reopen_appendable_object_success() -> anyhow::Result<()> {
        use bytes::Bytes;
        use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult};
        use storage_grpc_mock::google::storage::v2::{
            BidiWriteObjectResponse, bidi_write_object_response::WriteStatus,
        };
        use storage_grpc_mock::{MockStorage, start};
        const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
        const OBJECT_NAME: &str = "test-object";
        const BIND_ADDRESS: &str = "0.0.0.0:0";

        // Arrange.
        let guard = TestLayer::initialize();

        let (tx, rx) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(10);

        // The first response is the initial handshake/metadata response expected by `connector.rs`
        // immediately upon opening the stream, before any data is sent.
        let response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(100)),
            ..BidiWriteObjectResponse::default()
        };
        tx.send(Ok(response.clone())).await?;

        // The flush response must confirm persistence at or past the flush request's target offset
        // (100 initial + 5 appended = 105) for the worker to satisfy the pending flush.
        let flush_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(105)),
            ..BidiWriteObjectResponse::default()
        };

        let finalize_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(
                storage_grpc_mock::google::storage::v2::Object {
                    finalize_time: Some(prost_types::Timestamp::default()),
                    size: 105,
                    ..Default::default()
                },
            )),
            ..BidiWriteObjectResponse::default()
        };

        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object().return_once(move |req| {
            let mut stream = req.into_inner();
            tokio::spawn(async move {
                while let Some(Ok(msg)) = stream.recv().await {
                    // The second response is sent ONLY when the client explicitly requests a flush
                    // or finalize. `writer.append()` does not wait for a response.
                    if msg.finish_write {
                        let _ = tx.send(Ok(finalize_response.clone())).await;
                    } else if msg.flush {
                        let _ = tx.send(Ok(flush_response.clone())).await;
                    }
                }
            });
            Ok(TonicResponse::from(rx))
        });
        let (endpoint, _server) = start(BIND_ADDRESS, mock).await?;

        let client = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint.clone())
            .with_tracing()
            .build_without_env()
            .await?;

        // Act.
        let mut writer = client
            .reopen_appendable_object(BUCKET_NAME, OBJECT_NAME, 12345)
            .send()
            .await?;

        writer.append(Bytes::from_static(b"hello")).await?;
        writer.flush().await?;
        let obj = writer.finalize().await?;

        // Assert.
        assert_eq!(obj.size, 105);

        let captured = TestLayer::capture(&guard);
        let _span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));

        check_bidi_write_span_attributes(&captured, "append", 12345, Some(5));
        check_bidi_write_span_attributes(&captured, "flush", 12345, Some(105));
        check_bidi_write_span_attributes(&captured, "finalize", 12345, Some(105));

        Ok(())
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[tokio::test]
    async fn appendable_object_tracing_formats_csek() -> anyhow::Result<()> {
        use crate::csek_test_helpers::{assert_error_omits_key, default_debug_targets};
        use crate::model::{CommonObjectRequestParams, Object, WriteObjectSpec};
        use crate::model_ext::{OpenAppendableObjectRequest, ReopenAppendableObjectRequest};
        use crate::storage::bidi_write::MAX_WRITE_CHUNK_SIZE;
        use crate::storage::stub::Storage as _;
        use bytes::Bytes;
        use gaxi::grpc::tonic::{
            Response as TonicResponse, Result as TonicResult, Status as TonicStatus,
        };
        use google_cloud_gax::retry_policy::NeverRetry;
        use google_cloud_test_utils::test_layer::TestLayerGuard;
        use storage_grpc_mock::google::storage::v2::{
            BidiWriteObjectResponse, Object as ProtoObject, bidi_write_object_response::WriteStatus,
        };
        use storage_grpc_mock::{MockStorage, start};

        const PAYLOAD_SENTINEL: &str = "appendable-object-payload-sentinel";

        #[track_caller]
        fn assert_telemetry_omits_payload(
            spans: &[CapturedSpan],
            events: &[CapturedEvent],
            payload: &str,
        ) {
            for span in spans {
                for (field, val) in &span.recorded_attributes {
                    if let Some(rendered) = val.as_str() {
                        assert!(
                            !rendered.contains(payload),
                            "unexpected payload bytes in span `{}` field `{field}`:\n{rendered}",
                            span.name
                        );
                    }
                }
            }
            for event in events {
                for (field, val) in &event.recorded_attributes {
                    if let Some(rendered) = val.as_str() {
                        assert!(
                            !rendered.contains(payload),
                            "unexpected payload bytes in event `{}` field `{field}`:\n{rendered}",
                            event.target
                        );
                    }
                }
            }
        }

        #[track_caller]
        fn check_call_telemetry(
            guard: &TestLayerGuard,
            span_name: &'static str,
            event_field: &'static str,
        ) -> CapturedEvent {
            let spans = TestLayer::capture(guard);
            let events = TestLayer::capture_events(guard);
            check_debug_log(&spans, span_name);
            check_debug_event(&events, event_field);

            let matching_spans: Vec<_> = spans.iter().filter(|s| s.name == span_name).collect();
            assert_eq!(
                matching_spans.len(),
                1,
                "expected one `{span_name}` span: {spans:#?}"
            );
            assert_span_request_omits_key(matching_spans[0]);

            assert_telemetry_omits_key(&spans, &events);
            assert_telemetry_omits_payload(&spans, &events, PAYLOAD_SENTINEL);

            events
                .into_iter()
                .find(|e| e.target == "google_cloud_storage::tracing")
                .expect("checked by check_debug_event")
        }

        // Arrange
        let guard = TestLayer::initialize_with_filter(default_debug_targets());
        let params = CommonObjectRequestParams::from(KeyAes256::new(&TEST_CSEK_KEY)?);

        // Each entry point fails once, then succeeds once.
        let mut seq = mockall::Sequence::new();
        let mut mock = MockStorage::new();
        mock.expect_bidi_write_object()
            .times(3)
            .in_sequence(&mut seq)
            .returning(|_| Err(TonicStatus::not_found("not here")));
        mock.expect_bidi_write_object()
            .times(3)
            .in_sequence(&mut seq)
            .returning(|req| {
                let (tx, rx) =
                    tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(4);
                let mut stream = req.into_inner();
                tokio::spawn(async move {
                    let _ = tx
                        .send(Ok(BidiWriteObjectResponse {
                            write_status: Some(WriteStatus::Resource(ProtoObject {
                                bucket: "projects/_/buckets/test-bucket".into(),
                                name: "test-object".into(),
                                generation: 42,
                                ..ProtoObject::default()
                            })),
                            ..BidiWriteObjectResponse::default()
                        }))
                        .await;
                    // Keep the stream open so the worker does not reconnect and
                    // consume another mocked response.
                    while let Some(Ok(_)) = stream.recv().await {}
                });
                Ok(TonicResponse::new(rx))
            });
        let (endpoint, _server) = start("127.0.0.1:0", mock).await?;

        // Public appendable builders set `params: None`, so call the transport
        // directly with hand-built requests.
        let builder = crate::client::Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint(endpoint)
            .with_retry_policy(NeverRetry)
            .with_tracing();
        let inner = crate::storage::client::tests::test_inner_client(builder).await;
        let options = inner.options.clone();
        let transport = Storage::new(inner, true);

        let open_req = OpenAppendableObjectRequest {
            spec: WriteObjectSpec::new().set_appendable(true).set_resource(
                Object::new()
                    .set_bucket("projects/_/buckets/test-bucket")
                    .set_name("test-object"),
            ),
            params: Some(params.clone()),
        };
        let reopen_req = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 42,
            params: Some(params),
            ..ReopenAppendableObjectRequest::default()
        };

        // Act & Assert
        // Exercise the error paths and check that returned errors omit the key.
        let err = transport
            .open_appendable_object(open_req.clone(), options.clone())
            .await
            .unwrap_err();
        assert_error_omits_key(&err);
        check_call_telemetry(&guard, "open_appendable_object", "error");

        let err = transport
            .open_appendable_object_and_append(
                open_req.clone(),
                Bytes::from_static(PAYLOAD_SENTINEL.as_bytes()),
                options.clone(),
            )
            .await
            .unwrap_err();
        assert_error_omits_key(&err);
        // `open_appendable_object_and_append` shares the
        // `open_appendable_object` span name.
        check_call_telemetry(&guard, "open_appendable_object", "error");

        let err = transport
            .reopen_appendable_object(reopen_req.clone(), options.clone())
            .await
            .unwrap_err();
        assert_error_omits_key(&err);
        check_call_telemetry(&guard, "reopen_appendable_object", "error");

        // Exercise the success paths across open, open-and-append, append, and
        // reopen.
        let _open_writer = transport
            .open_appendable_object(open_req.clone(), options.clone())
            .await?;
        check_call_telemetry(&guard, "open_appendable_object", "return");

        // Put the sentinel in both the opening chunk and past
        // `MAX_WRITE_CHUNK_SIZE`. The trailing bytes stay buffered in
        // `CoalescingBuffer` when `ret` runs.
        let mut large_payload = vec![b'x'; MAX_WRITE_CHUNK_SIZE];
        large_payload[..PAYLOAD_SENTINEL.len()].copy_from_slice(PAYLOAD_SENTINEL.as_bytes());
        large_payload.extend_from_slice(PAYLOAD_SENTINEL.as_bytes());
        let mut append_writer = transport
            .open_appendable_object_and_append(
                open_req,
                Bytes::from(large_payload),
                options.clone(),
            )
            .await?;
        let return_event = check_call_telemetry(&guard, "open_appendable_object", "return");
        // Matching the buffered length proves the trailing sentinel was still
        // buffered when `ret` ran.
        let expected_buffer = format!("CoalescingBuffer {{ len: {},", PAYLOAD_SENTINEL.len());
        let rendered = return_event
            .attributes
            .get("return")
            .and_then(AttributeValue::as_str)
            .unwrap_or_else(|| {
                panic!("expected string `return` field on event: {return_event:#?}")
            });
        assert!(
            rendered.contains(&expected_buffer),
            "expected coalescing buffer summary `{expected_buffer}` in `ret` event: {rendered}"
        );

        append_writer
            .append(Bytes::from_static(PAYLOAD_SENTINEL.as_bytes()))
            .await?;
        let spans = TestLayer::capture(&guard);
        let events = TestLayer::capture_events(&guard);
        check_bidi_write_span_attributes(&spans, "append", 42, Some(PAYLOAD_SENTINEL.len() as i64));
        assert_telemetry_omits_key(&spans, &events);
        assert_telemetry_omits_payload(&spans, &events, PAYLOAD_SENTINEL);

        let _reopen_writer = transport
            .reopen_appendable_object(reopen_req, options)
            .await?;
        check_call_telemetry(&guard, "reopen_appendable_object", "return");

        Ok(())
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    mod parallel_upload {
        use super::*;
        use crate::google::storage::v2::{
            AbortObjectWriteSessionRequest, BidiWriteSegmentRequest, BidiWriteSegmentResponse,
            ChecksummedData, CreateObjectWriteSessionRequest, FinalizeObjectWriteSessionRequest,
            Object, ObjectChecksums, ObjectWriteSession, ObjectWriteSessionSpec, Segment,
        };
        use crate::model_ext::AbortSessionResponse;
        use crate::parallel_upload_session::ParallelUploadSession;
        use google_cloud_gax::error::rpc::Code;
        use google_cloud_gax::retry_policy::NeverRetry;
        use httptest::responders::Responder;
        use pretty_assertions::assert_eq;

        const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
        const OBJECT_NAME: &str = "test-object";
        const CREATE_BUCKET_PARAM: &str = "bucket=projects%2F_%2Fbuckets%2Ftest-bucket";
        const SESSION_NAME: &str =
            "projects/123/buckets/test-bucket/objectWriteSessions/test-session";
        const SESSION_BUCKET_PARAM: &str = "bucket=projects%2F123%2Fbuckets%2Ftest-bucket";

        #[tokio::test]
        async fn create_object_write_session_not_found() -> anyhow::Result<()> {
            let server = Server::run();
            server.expect(
                Expectation::matching(all_of![
                    request::method_path(
                        "POST",
                        "/google.storage.v2.Storage/CreateObjectWriteSession"
                    ),
                    request::headers(contains(("x-goog-request-params", CREATE_BUCKET_PARAM))),
                ])
                .times(1)
                .respond_with(grpc_error(Code::NotFound, "not here")),
            );

            let client = test_client(&server).await?;
            let response = client
                .parallel_upload(BUCKET_NAME, OBJECT_NAME)
                .create_session()
                .await;
            assert!(
                matches!(response, Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)),
                "{response:?}"
            );

            Ok(())
        }

        #[tokio::test]
        async fn create_object_write_session_and_abort() -> anyhow::Result<()> {
            let server = Server::run();
            expect_create_object_write_session(&server);
            server.expect(
                Expectation::matching(all_of![
                    request::method_path(
                        "POST",
                        "/google.storage.v2.Storage/AbortObjectWriteSession"
                    ),
                    request::headers(contains(("x-goog-request-params", SESSION_BUCKET_PARAM))),
                    request::body(grpc_frame(&AbortObjectWriteSessionRequest {
                        name: SESSION_NAME.to_string(),
                    })),
                ])
                .times(1)
                .respond_with(grpc_ok(&())),
            );

            let session = create_test_session(&server).await?;
            assert_eq!(session.name(), SESSION_NAME);
            assert_eq!(session.segment_size_bytes(), 1024);

            let abort = session.abort().send().await?;
            assert_eq!(abort, AbortSessionResponse::new());

            Ok(())
        }

        #[tokio::test]
        async fn write_segment_not_found() -> anyhow::Result<()> {
            let server = Server::run();
            expect_create_object_write_session(&server);
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("POST", "/google.storage.v2.Storage/BidiWriteSegment"),
                    request::headers(contains(("x-goog-request-params", SESSION_BUCKET_PARAM))),
                ])
                .times(1)
                .respond_with(grpc_error(Code::NotFound, "not here")),
            );

            let session = create_test_session(&server).await?;
            let response = session.write_segment(1, "hello").send().await;
            assert!(
                matches!(response, Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)),
                "{response:?}"
            );

            Ok(())
        }

        #[tokio::test]
        async fn create_write_segment_and_finalize() -> anyhow::Result<()> {
            let crc = crc32c::crc32c(b"hello");
            let mut want_write_body = grpc_frame(&BidiWriteSegmentRequest {
                name: format!("{SESSION_NAME}/segments/1"),
                write_offset: 0,
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from_static(b"hello"),
                    crc32c: Some(crc),
                }),
                finish_write: false,
                common_object_request_params: None,
            });
            want_write_body.extend_from_slice(&grpc_frame(&BidiWriteSegmentRequest {
                name: String::new(),
                write_offset: 5,
                checksummed_data: None,
                finish_write: true,
                common_object_request_params: None,
            }));
            let write_response = BidiWriteSegmentResponse {
                segment: Some(Segment {
                    name: format!("{SESSION_NAME}/segments/1"),
                    size_bytes: 5,
                    segment_crc32c: crc,
                }),
            };
            let want_finalize = FinalizeObjectWriteSessionRequest {
                name: SESSION_NAME.to_string(),
                final_object_checksums: Some(ObjectChecksums {
                    crc32c: Some(crc),
                    ..ObjectChecksums::default()
                }),
                total_segment_count: 1,
                ..FinalizeObjectWriteSessionRequest::default()
            };
            let finalized_object = Object {
                bucket: BUCKET_NAME.to_string(),
                name: OBJECT_NAME.to_string(),
                size: 5,
                checksums: Some(ObjectChecksums {
                    crc32c: Some(crc),
                    ..ObjectChecksums::default()
                }),
                ..Object::default()
            };

            let server = Server::run();
            expect_create_object_write_session(&server);
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("POST", "/google.storage.v2.Storage/BidiWriteSegment"),
                    request::headers(contains(("x-goog-request-params", SESSION_BUCKET_PARAM))),
                    request::body(want_write_body),
                ])
                .times(1)
                .respond_with(grpc_ok(&write_response)),
            );
            server.expect(
                Expectation::matching(all_of![
                    request::method_path(
                        "POST",
                        "/google.storage.v2.Storage/FinalizeObjectWriteSession"
                    ),
                    request::headers(contains(("x-goog-request-params", SESSION_BUCKET_PARAM))),
                    request::body(grpc_frame(&want_finalize)),
                ])
                .times(1)
                .respond_with(grpc_ok(&finalized_object)),
            );

            let session = create_test_session(&server).await?;
            let segment = session.write_segment(1, "hello").send().await?;
            assert_eq!(segment.name, format!("{SESSION_NAME}/segments/1"));
            assert_eq!(segment.size_bytes, 5);
            assert_eq!(segment.segment_crc32c, crc);

            let object = session.finalize().send().await?;
            assert_eq!(object.bucket, BUCKET_NAME);
            assert_eq!(object.name, OBJECT_NAME);
            assert_eq!(object.size, 5);
            assert_eq!(object.checksums.as_ref().and_then(|c| c.crc32c), Some(crc));

            Ok(())
        }

        async fn test_client(server: &Server) -> anyhow::Result<crate::client::Storage> {
            Ok(crate::client::Storage::builder()
                .with_endpoint(format!("http://{}", server.addr()))
                .with_credentials(Anonymous::new().build())
                .with_retry_policy(NeverRetry)
                .build()
                .await?)
        }

        async fn create_test_session(server: &Server) -> anyhow::Result<ParallelUploadSession> {
            let client = test_client(server).await?;
            Ok(client
                .parallel_upload(BUCKET_NAME, OBJECT_NAME)
                .create_session()
                .await?)
        }

        fn expect_create_object_write_session(server: &Server) {
            let want_create = CreateObjectWriteSessionRequest {
                object_write_session_spec: Some(ObjectWriteSessionSpec {
                    resource: Some(Object {
                        bucket: BUCKET_NAME.to_string(),
                        name: OBJECT_NAME.to_string(),
                        ..Object::default()
                    }),
                    ..ObjectWriteSessionSpec::default()
                }),
                ..CreateObjectWriteSessionRequest::default()
            };
            let session_proto = ObjectWriteSession {
                name: SESSION_NAME.to_string(),
                segment_size_bytes: 1024,
                ..ObjectWriteSession::default()
            };
            server.expect(
                Expectation::matching(all_of![
                    request::method_path(
                        "POST",
                        "/google.storage.v2.Storage/CreateObjectWriteSession"
                    ),
                    request::headers(contains(("x-goog-request-params", CREATE_BUCKET_PARAM))),
                    request::body(grpc_frame(&want_create)),
                ])
                .times(1)
                .respond_with(grpc_ok(&session_proto)),
            );
        }

        fn grpc_ok<M: prost::Message>(message: &M) -> impl Responder + use<M> {
            status_code(200)
                .append_header("content-type", "application/grpc")
                .append_header("grpc-status", Code::Ok as i32)
                .body(grpc_frame(message))
        }

        fn grpc_error(code: Code, message: &str) -> impl Responder + use<> {
            status_code(200)
                .append_header("content-type", "application/grpc")
                .append_header("grpc-status", code as i32)
                .append_header("grpc-message", message)
        }

        fn grpc_frame(message: &impl prost::Message) -> Vec<u8> {
            let payload = message.encode_to_vec();
            let mut body = Vec::with_capacity(5 + payload.len());
            body.push(0);
            body.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            body.extend_from_slice(&payload);
            body
        }
    }

    #[track_caller]
    fn check_debug_log(captured: &Vec<CapturedSpan>, method: &'static str) {
        let span = captured
            .iter()
            .find(|s| s.name == method)
            .unwrap_or_else(|| panic!("missing `{method}` span in capture: {captured:#?}"));
        assert_eq!(span.target, "google_cloud_storage::tracing", "{span:#?}");
        assert_eq!(span.level, tracing::Level::DEBUG, "{span:#?}");

        let got = BTreeMap::from_iter(span.attributes.clone());
        let want = ["self", "options", "request"];
        let missing = want
            .iter()
            .filter(|k| !got.contains_key(**k))
            .collect::<Vec<_>>();
        assert!(
            missing.is_empty(),
            "missing = {missing:?}\ngot  = {:?}\nwant = {want:?}\nfull = {got:#?}",
            got.keys().collect::<Vec<_>>(),
        );
    }

    #[track_caller]
    fn check_debug_event(events: &[CapturedEvent], field: &'static str) {
        assert!(
            events.iter().all(|e| e.level != tracing::Level::ERROR),
            "unexpected ERROR event: {events:#?}"
        );
        let matched = events
            .iter()
            .filter(|e| e.target == "google_cloud_storage::tracing")
            .collect::<Vec<_>>();
        assert_eq!(matched.len(), 1, "{events:#?}");
        let event = matched[0];
        assert_eq!(event.level, tracing::Level::DEBUG, "{event:#?}");
        assert!(event.attributes.contains_key(field), "{event:#?}");
    }

    #[track_caller]
    fn client_request_span(
        captured: &Vec<CapturedSpan>,
        method: &'static str,
        error_type: &'static str,
        rpc_system: &'static str,
    ) {
        let expected_attributes: [(&str, &str); 6] = [
            ("otel.kind", "Internal"),
            ("rpc.system.name", rpc_system),
            ("otel.status_code", "ERROR"),
            ("gcp.client.service", "storage"),
            ("gcp.client.repo", "googleapis/google-cloud-rust"),
            ("gcp.client.artifact", "google-cloud-storage"),
        ];
        let span = captured
            .iter()
            .find(|s| s.name == "client_request")
            .unwrap_or_else(|| panic!("missing `client_request` span in capture: {captured:#?}"));
        let got = BTreeMap::from_iter(span.attributes.clone());
        // This is a subset of the fields, but good enough to catch most
        // mistakes. Recall that we use a macro, which is already tested.
        let want = BTreeMap::<String, AttributeValue>::from_iter(
            expected_attributes
                .iter()
                .map(|(k, v)| (k.to_string(), AttributeValue::from(*v)))
                .chain(
                    [
                        (
                            "otel.name",
                            format!("google_cloud_storage::client::Storage::{method}").into(),
                        ),
                        ("error.type", error_type.into()),
                    ]
                    .map(|(k, v)| (k.to_string(), v)),
                ),
        );
        let mismatch = want
            .iter()
            .filter(|(k, v)| !got.get(k.as_str()).is_some_and(|g| g == *v))
            .collect::<Vec<_>>();
        assert!(
            mismatch.is_empty(),
            "mismatch = {mismatch:?}\ngot      = {got:?}\nwant     = {want:?}"
        );
    }

    #[allow(dead_code)]
    #[track_caller]
    fn check_bidi_write_span_attributes(
        captured: &[CapturedSpan],
        method: &str,
        expected_generation: i64,
        expected_size: Option<i64>,
    ) {
        let span = captured
            .iter()
            .find(|s| {
                s.name == method && s.attributes.contains_key(&format!("{method}.generation"))
            })
            .unwrap_or_else(|| panic!("missing `{method}` span in capture: {captured:#?}"));

        let expected_strs = [
            ("otel.kind", "Internal"),
            ("rpc.system.name", "grpc"),
            ("gcp.client.service", "storage"),
            ("gcp.client.version", env!("CARGO_PKG_VERSION")),
            ("gcp.client.repo", "googleapis/google-cloud-rust"),
            ("gcp.client.artifact", "google-cloud-storage"),
            ("gcp.schema.url", "https://opentelemetry.io/schemas/1.39.0"),
        ];

        for (k, v) in expected_strs {
            assert_eq!(
                span.attributes.get(k),
                Some(&AttributeValue::String(v.to_string().into())),
                "mismatched attribute `{k}` in `{method}` span"
            );
        }

        let gen_k = format!("{method}.generation");
        assert_eq!(
            span.attributes.get(gen_k.as_str()),
            Some(&AttributeValue::Int64(expected_generation)),
            "mismatched `{gen_k}`"
        );

        if let Some(s) = expected_size {
            if method == "append" {
                assert_eq!(
                    span.attributes.get("append.chunk_size"),
                    Some(&AttributeValue::UInt64(s as u64)),
                    "mismatched `append.chunk_size`"
                );
            } else {
                let size_k = format!("{method}.persisted_size");
                assert_eq!(
                    span.attributes.get(size_k.as_str()),
                    Some(&AttributeValue::Int64(s)),
                    "mismatched `{size_k}`"
                );
            }
        }
    }
}
