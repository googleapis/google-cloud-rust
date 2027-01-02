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

#[cfg(test)]
mod tests {
    use gcs::Result;
    use gcs::model::{Object, ReadObjectRequest};
    use gcs::model_ext::{ObjectHighlights, WriteObjectRequest};
    use gcs::read_object::ReadObjectResponse;
    use gcs::request_options::RequestOptions;
    use gcs::streaming_source::{BytesSource, Payload, Seek, StreamingSource};
    use gcs::{
        http::HeaderMap,
        model_ext::{OpenObjectRequest, ReadRange},
        object_descriptor::ObjectDescriptor,
    };
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    use google_cloud_storage as gcs;
    use pastey::paste;

    #[cfg(google_cloud_unstable_storage_bidi)]
    use gcs::appendable_object_writer::AppendableObjectWriter;
    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    use gcs::{
        builder::storage::{AbortSession, FinalizeSession, WriteSegment},
        model_ext::{
            AbortSessionRequest, AbortSessionResponse, CreateObjectWriteSessionRequest,
            FinalizeSessionRequest, Segment, WriteSegmentRequest,
        },
        parallel_upload_session::{ParallelUploadSession, SegmentPayload},
    };

    mockall::mock! {
        #[derive(Debug)]
        Storage {}
        impl gcs::stub::Storage for Storage {
            async fn read_object(&self, _req: ReadObjectRequest, _options: RequestOptions) -> Result<ReadObjectResponse>;
            async fn write_object_buffered<P: StreamingSource + Send + Sync + 'static>(
                &self,
                _payload: P,
                _req: WriteObjectRequest,
                _options: RequestOptions,
            ) -> Result<Object>;
            async fn write_object_unbuffered<P: StreamingSource + Seek + Send + Sync + 'static>(
                &self,
                _payload: P,
                _req: WriteObjectRequest,
                _options: RequestOptions,
            ) -> Result<Object>;
            async fn open_object(
                &self,
                _request: OpenObjectRequest,
                _options: RequestOptions,
            ) -> Result<(ObjectDescriptor, Vec<ReadObjectResponse>)>;
            #[cfg(google_cloud_unstable_storage_bidi)]
            async fn open_appendable_object(
                &self,
                _request: gcs::model_ext::OpenAppendableObjectRequest,
                _options: RequestOptions,
            ) -> Result<gcs::appendable_object_writer::AppendableObjectWriter>;
            #[cfg(google_cloud_unstable_storage_bidi)]
            async fn open_appendable_object_and_append(
                &self,
                _request: gcs::model_ext::OpenAppendableObjectRequest,
                _chunk: bytes::Bytes,
                _options: RequestOptions,
            ) -> Result<gcs::appendable_object_writer::AppendableObjectWriter>;
            #[cfg(google_cloud_unstable_storage_bidi)]
            async fn reopen_appendable_object(
                &self,
                _request: gcs::model_ext::ReopenAppendableObjectRequest,
                _options: RequestOptions,
            ) -> Result<gcs::appendable_object_writer::AppendableObjectWriter>;
            #[cfg(google_cloud_unstable_storage_parallel_upload)]
            async fn create_object_write_session(
                &self,
                _request: CreateObjectWriteSessionRequest,
                _options: RequestOptions,
            ) -> Result<ParallelUploadSession>;
        }
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    mockall::mock! {
        #[derive(Debug)]
        ParallelUploadSession {}
        impl gcs::stub::ParallelUploadSession for ParallelUploadSession {
            fn name(&self) -> &str;
            fn segment_size_bytes(&self) -> u64;
            async fn write_segment(
                &self,
                payload: SegmentPayload,
                req: WriteSegmentRequest,
                options: RequestOptions,
            ) -> Result<Segment>;
            async fn finalize(
                &self,
                req: FinalizeSessionRequest,
                options: RequestOptions,
            ) -> Result<Object>;
            async fn abort(
                &self,
                req: AbortSessionRequest,
                options: RequestOptions,
            ) -> Result<AbortSessionResponse>;
        }
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    mockall::mock! {
        #[derive(Debug)]
        Writer {}
        impl gcs::stub::AppendableObjectWriter for Writer {
            async fn append(&mut self, chunk: bytes::Bytes) -> Result<()>;
            async fn flush(&mut self) -> Result<i64>;
            async fn finalize(self) -> Result<Object>;
            async fn close(self) -> Result<i64>;
            fn generation(&self) -> i64;
            fn persisted_size(&self) -> i64;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        Descriptor {}
        impl gcs::stub::ObjectDescriptor for Descriptor {
            fn object(&self) -> Object;
            async fn read_range(&self, range: ReadRange) -> ReadObjectResponse;
            fn headers(&self) -> HeaderMap;
        }
    }

    #[tokio::test]
    async fn mock_read_object_fail() {
        let mut mock = MockStorage::new();
        mock.expect_read_object()
            .return_once(|_, _| Err(Error::service(Status::default().set_code(Code::Aborted))));
        let client = gcs::client::Storage::from_stub(mock);
        let _ = client
            .read_object("projects/_/buckets/my-bucket", "my-object")
            .send()
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn mock_read_object_success() -> anyhow::Result<()> {
        const LAZY: &str = "the quick brown fox jumps over the lazy dog";
        let object = {
            let mut o = ObjectHighlights::default();
            o.etag = "custom-etag".to_string();
            o
        };

        let mut mock = MockStorage::new();
        mock.expect_read_object().return_once({
            let o = object.clone();
            move |_, _| Ok(ReadObjectResponse::from_source(o, LAZY))
        });

        let client = gcs::client::Storage::from_stub(mock);
        let mut reader = client
            .read_object("projects/_/buckets/my-bucket", "my-object")
            .send()
            .await?;
        assert_eq!(&object, &reader.object());

        let mut contents = Vec::new();
        while let Some(chunk) = reader.next().await.transpose()? {
            contents.extend_from_slice(&chunk);
        }
        let contents = bytes::Bytes::from_owner(contents);
        assert_eq!(contents, LAZY);
        Ok(())
    }

    #[tokio::test]
    async fn mock_read_object_success_with_arc() -> anyhow::Result<()> {
        const LAZY: &str = "the quick brown fox jumps over the lazy dog";
        let object = {
            let mut o = ObjectHighlights::default();
            o.etag = "custom-etag".to_string();
            o
        };

        let mut mock = MockStorage::new();
        mock.expect_read_object().return_once({
            let o = object.clone();
            move |_, _| Ok(ReadObjectResponse::from_source(o, LAZY))
        });

        let mock_arc = std::sync::Arc::new(mock);
        let client = gcs::client::Storage::<MockStorage>::from_stub(mock_arc);
        let mut reader = client
            .read_object("projects/_/buckets/my-bucket", "my-object")
            .send()
            .await?;
        assert_eq!(&object, &reader.object());

        let mut contents = Vec::new();
        while let Some(chunk) = reader.next().await.transpose()? {
            contents.extend_from_slice(&chunk);
        }
        let contents = bytes::Bytes::from_owner(contents);
        assert_eq!(contents, LAZY);
        Ok(())
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn mock_open_appendable_object_fail() {
        // Arrange.
        let status = Status::default().set_code(Code::Aborted);
        let want = status.clone();
        let mut mock = MockStorage::new();
        mock.expect_open_appendable_object()
            .once()
            .return_once(move |_, _| Err(Error::service(status)));
        let client = gcs::client::Storage::from_stub(mock);

        // Act.
        let err = client
            .open_appendable_object("projects/_/buckets/my-bucket", "my-object")
            .send()
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(err.status(), Some(&want), "{err:?}");
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn mock_open_appendable_object_and_append_fail() {
        // Arrange.
        let status = Status::default().set_code(Code::Aborted);
        let want = status.clone();
        let mut mock = MockStorage::new();
        mock.expect_open_appendable_object_and_append()
            .once()
            .return_once(move |_, _, _| Err(Error::service(status)));
        let client = gcs::client::Storage::from_stub(mock);

        // Act.
        let err = client
            .open_appendable_object("projects/_/buckets/my-bucket", "my-object")
            .send_and_append("hello")
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(err.status(), Some(&want), "{err:?}");
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn mock_reopen_appendable_object_fail() {
        // Arrange.
        let status = Status::default().set_code(Code::Aborted);
        let want = status.clone();
        let mut mock = MockStorage::new();
        mock.expect_reopen_appendable_object()
            .once()
            .return_once(move |_, _| Err(Error::service(status)));
        let client = gcs::client::Storage::from_stub(mock);

        // Act.
        let err = client
            .reopen_appendable_object("projects/_/buckets/my-bucket", "my-object", 1234)
            .send()
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(err.status(), Some(&want), "{err:?}");
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn mock_open_appendable_object_success() -> anyhow::Result<()> {
        // Arrange.
        const BUCKET: &str = "projects/_/buckets/my-bucket";
        const OBJECT: &str = "my-object";

        let (req_tx, req_rx) = std::sync::mpsc::channel();
        let mut mock_writer = MockWriter::new();
        mock_writer.expect_generation().once().return_const(42);
        mock_writer
            .expect_append()
            .once()
            .with(mockall::predicate::eq(bytes::Bytes::from_static(b"hello")))
            .return_once(|_| Ok(()));
        mock_writer.expect_flush().once().return_once(|| Ok(5));
        mock_writer.expect_persisted_size().once().return_const(5);
        mock_writer.expect_finalize().once().return_once(|| {
            Ok(Object::new()
                .set_bucket(BUCKET)
                .set_name(OBJECT)
                .set_generation(42)
                .set_size(5))
        });

        let mut mock = MockStorage::new();
        mock.expect_open_appendable_object()
            .once()
            .return_once(move |req, _| {
                req_tx.send(req).expect("receiver alive");
                Ok(AppendableObjectWriter::new(mock_writer))
            });
        let client = gcs::client::Storage::from_stub(mock);

        // Act.
        let mut writer = client
            .open_appendable_object(BUCKET, OBJECT)
            .set_if_generation_match(0)
            .send()
            .await?;
        let generation = writer.generation();
        writer.append("hello").await?;
        let flushed = writer.flush().await?;
        let persisted = writer.persisted_size();
        let object = writer.finalize().await?;

        // Assert.
        assert_eq!(generation, 42);
        assert_eq!(flushed, 5);
        assert_eq!(persisted, 5);
        assert_eq!(object.bucket, BUCKET);
        assert_eq!(object.name, OBJECT);
        assert_eq!(object.generation, 42);
        assert_eq!(object.size, 5);

        let req = req_rx.try_recv()?;
        assert_eq!(req.spec.appendable, Some(true));
        assert_eq!(req.spec.if_generation_match, Some(0));
        let resource = req.spec.resource.expect("resource set");
        assert_eq!(resource.bucket, BUCKET);
        assert_eq!(resource.name, OBJECT);
        Ok(())
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn mock_open_appendable_object_and_append_success() -> anyhow::Result<()> {
        // Arrange.
        const BUCKET: &str = "projects/_/buckets/my-bucket";
        const OBJECT: &str = "my-object";

        let (call_tx, call_rx) = std::sync::mpsc::channel();
        let mut mock_writer = MockWriter::new();
        mock_writer.expect_generation().once().return_const(99);
        mock_writer
            .expect_append()
            .once()
            .with(mockall::predicate::eq(bytes::Bytes::from_static(b"world")))
            .return_once(|_| Ok(()));
        mock_writer.expect_finalize().once().return_once(|| {
            Ok(Object::new()
                .set_bucket(BUCKET)
                .set_name(OBJECT)
                .set_generation(99)
                .set_size(11))
        });

        let mut mock = MockStorage::new();
        mock.expect_open_appendable_object_and_append()
            .once()
            .return_once(move |req, chunk, _| {
                call_tx.send((req, chunk)).expect("receiver alive");
                Ok(AppendableObjectWriter::new(mock_writer))
            });
        let client = gcs::client::Storage::from_stub(mock);

        // Act.
        let mut writer = client
            .open_appendable_object(BUCKET, OBJECT)
            .set_if_generation_match(0)
            .send_and_append("hello ")
            .await?;
        let generation = writer.generation();
        writer.append("world").await?;
        let object = writer.finalize().await?;

        // Assert.
        assert_eq!(generation, 99);
        assert_eq!(object.bucket, BUCKET);
        assert_eq!(object.name, OBJECT);
        assert_eq!(object.generation, 99);
        assert_eq!(object.size, 11);

        let (req, chunk) = call_rx.try_recv()?;
        assert_eq!(chunk, bytes::Bytes::from_static(b"hello "));
        assert_eq!(req.spec.appendable, Some(true));
        assert_eq!(req.spec.if_generation_match, Some(0));
        let resource = req.spec.resource.expect("resource set");
        assert_eq!(resource.bucket, BUCKET);
        assert_eq!(resource.name, OBJECT);
        Ok(())
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_bidi)]
    async fn mock_reopen_appendable_object_success() -> anyhow::Result<()> {
        // Arrange.
        const BUCKET: &str = "projects/_/buckets/my-bucket";
        const OBJECT: &str = "my-object";

        let (req_tx, req_rx) = std::sync::mpsc::channel();
        let mut mock_writer = MockWriter::new();
        mock_writer.expect_generation().once().return_const(1234);
        mock_writer.expect_persisted_size().once().return_const(6);
        mock_writer
            .expect_append()
            .once()
            .with(mockall::predicate::eq(bytes::Bytes::from_static(b"world")))
            .return_once(|_| Ok(()));
        mock_writer.expect_close().once().return_once(|| Ok(11));

        let mut mock = MockStorage::new();
        mock.expect_reopen_appendable_object()
            .once()
            .return_once(move |req, _| {
                req_tx.send(req).expect("receiver alive");
                Ok(AppendableObjectWriter::new(mock_writer))
            });
        let client = gcs::client::Storage::from_stub(mock);

        // Act.
        let mut writer = client
            .reopen_appendable_object(BUCKET, OBJECT, 1234)
            .set_if_metageneration_match(7)
            .send()
            .await?;
        let generation = writer.generation();
        let initial_persisted = writer.persisted_size();
        writer.append("world").await?;
        let closed_persisted = writer.close().await?;

        // Assert.
        assert_eq!(generation, 1234);
        assert_eq!(initial_persisted, 6);
        assert_eq!(closed_persisted, 11);

        let req = req_rx.try_recv()?;
        assert_eq!(req.bucket, BUCKET);
        assert_eq!(req.object, OBJECT);
        assert_eq!(req.generation, 1234);
        assert_eq!(req.if_metageneration_match, Some(7));
        assert_eq!(req.if_metageneration_not_match, None);
        Ok(())
    }

    #[tokio::test]
    async fn mock_write_object_buffered() {
        let mut mock = MockStorage::new();
        mock.expect_write_object_buffered()
            .return_once(|_payload: Payload<BytesSource>, _, _| {
                Err(Error::service(Status::default().set_code(Code::Aborted)))
            });
        let client = gcs::client::Storage::from_stub(mock);
        let _ = client
            .write_object("projects/_/buckets/my-bucket", "my-object", "hello")
            .send_buffered()
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn mock_write_object_unbuffered() {
        let mut mock = MockStorage::new();
        mock.expect_write_object_unbuffered().return_once(
            |_payload: Payload<BytesSource>, _, _| {
                Err(Error::service(Status::default().set_code(Code::Aborted)))
            },
        );
        let client = gcs::client::Storage::from_stub(mock);
        let _ = client
            .write_object("projects/_/buckets/my-bucket", "my-object", "hello")
            .send_unbuffered()
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn mock_open_object_fail() {
        let status = Status::default().set_code(Code::Aborted);
        let want = status.clone();
        let mut mock = MockStorage::new();
        mock.expect_open_object()
            .return_once(move |_, _| Err(Error::service(status)));
        let client = gcs::client::Storage::from_stub(mock);
        let err = client
            .open_object("projects/_/buckets/my-bucket", "my-object")
            .send()
            .await
            .unwrap_err();
        assert_eq!(err.status(), Some(&want), "{err:?}");
    }

    #[tokio::test]
    async fn mock_open_object_success() -> anyhow::Result<()> {
        const LAZY: &str = "the quick brown fox jumps over the lazy dog";
        let object = Object::new().set_etag("custom-etag");
        let highlights = {
            let mut h = ObjectHighlights::default();
            h.etag = object.etag.clone();
            h
        };

        let mut mock_descriptor = MockDescriptor::new();
        mock_descriptor
            .expect_object()
            .times(1)
            .return_const(object.clone());
        mock_descriptor.expect_read_range().times(1).return_once({
            let h = highlights.clone();
            move |_| ReadObjectResponse::from_source(h, LAZY)
        });

        let mut mock = MockStorage::new();
        mock.expect_open_object()
            .return_once(move |_, _| Ok((ObjectDescriptor::new(mock_descriptor), Vec::new())));

        let client = gcs::client::Storage::from_stub(mock);
        let descriptor = client
            .open_object("projects/_/buckets/my-bucket", "my-object")
            .send()
            .await?;
        assert_eq!(object, descriptor.object());

        let mut reader = descriptor.read_range(ReadRange::offset(123)).await;
        assert_eq!(&highlights, &reader.object());

        let mut contents = Vec::new();
        while let Some(chunk) = reader.next().await.transpose()? {
            contents.extend_from_slice(&chunk);
        }
        let contents = bytes::Bytes::from_owner(contents);
        assert_eq!(contents, LAZY);
        Ok(())
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    async fn mock_parallel_upload_create_session_fail() {
        let status = Status::default().set_code(Code::Aborted);
        let want = status.clone();
        let mut mock = MockStorage::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(move |_, _| Err(Error::service(status)));
        let client = gcs::client::Storage::from_stub(mock);
        let err = client
            .parallel_upload("projects/_/buckets/my-bucket", "my-object")
            .create_session()
            .await
            .unwrap_err();
        assert_eq!(err.status(), Some(&want), "{err:?}");
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    async fn mock_parallel_upload_session_success() -> anyhow::Result<()> {
        use std::sync::{Arc, Mutex};

        const BUCKET: &str = "projects/_/buckets/my-bucket";
        const OBJECT: &str = "my-object";
        const SESSION_NAME: &str = "projects/_/buckets/my-bucket/objectWriteSessions/s-123";

        let captured_payloads = Arc::new(Mutex::new(Vec::new()));
        let captured = captured_payloads.clone();

        let mut mock_session = MockParallelUploadSession::new();
        mock_session
            .expect_name()
            .times(1)
            .return_const(SESSION_NAME.to_string());
        mock_session
            .expect_segment_size_bytes()
            .times(1)
            .return_const(32 * 1024 * 1024_u64);
        mock_session
            .expect_write_segment()
            .times(2)
            .returning(move |payload, req, _| {
                let num = req.segment_number;
                captured
                    .lock()
                    .expect("never poisoned")
                    .push((num, payload));
                Ok(Segment::new()
                    .set_name(format!("{SESSION_NAME}/segments/{num}"))
                    .set_size_bytes(5)
                    .set_segment_crc32c(num * 10))
            });
        mock_session
            .expect_finalize()
            .times(1)
            .withf(|req, _| req == &FinalizeSessionRequest::new())
            .return_once(|_, _| {
                Ok(Object::new()
                    .set_bucket(BUCKET)
                    .set_name(OBJECT)
                    .set_size(10))
            });

        let want_request = CreateObjectWriteSessionRequest::new()
            .set_resource(Object::new().set_bucket(BUCKET).set_name(OBJECT));

        let mut mock_storage = MockStorage::new();
        mock_storage
            .expect_create_object_write_session()
            .times(1)
            .withf(move |req, _| req == &want_request)
            .return_once(move |_, _| Ok(ParallelUploadSession::new(mock_session)));

        let client = gcs::client::Storage::from_stub(mock_storage);
        let session = client
            .parallel_upload(BUCKET, OBJECT)
            .create_session()
            .await?;
        assert_eq!(session.name(), SESSION_NAME);
        assert_eq!(session.segment_size_bytes(), 32 * 1024 * 1024);

        let w1: WriteSegment = session.write_segment(1, "hello");
        let w2: WriteSegment = session.write_segment(2, "world");
        let t1 = tokio::spawn(w1.send());
        let t2 = tokio::spawn(w2.send());

        let seg1 = t1.await??;
        let seg2 = t2.await??;
        assert_eq!(seg1.name, format!("{SESSION_NAME}/segments/1"));
        assert_eq!(seg2.name, format!("{SESSION_NAME}/segments/2"));

        let finalize: FinalizeSession = session.finalize();
        let finalized = finalize.send().await?;
        assert_eq!(finalized.size, 10);

        let mut captured = std::mem::take(&mut *captured_payloads.lock().expect("never poisoned"));
        captured.sort_by_key(|(num, _)| *num);
        assert_eq!(captured.len(), 2);

        let (_, mut p1) = captured.remove(0);
        assert_eq!(
            p1.next().await.transpose()?,
            Some(bytes::Bytes::from_static(b"hello"))
        );
        p1.seek(0).await?;
        assert_eq!(
            p1.next().await.transpose()?,
            Some(bytes::Bytes::from_static(b"hello"))
        );

        let (_, mut p2) = captured.remove(0);
        assert_eq!(
            p2.next().await.transpose()?,
            Some(bytes::Bytes::from_static(b"world"))
        );

        Ok(())
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    async fn mock_parallel_upload_session_abort() -> anyhow::Result<()> {
        let mut mock_session = MockParallelUploadSession::new();
        mock_session
            .expect_abort()
            .times(1)
            .withf(|req, _| req == &AbortSessionRequest::new())
            .return_once(|_, _| Ok(AbortSessionResponse::new()));

        let mut mock_storage = MockStorage::new();
        mock_storage
            .expect_create_object_write_session()
            .times(1)
            .return_once(move |_, _| Ok(ParallelUploadSession::new(mock_session)));

        let client = gcs::client::Storage::from_stub(mock_storage);
        let session = client
            .parallel_upload("projects/_/buckets/my-bucket", "my-object")
            .create_session()
            .await?;
        let abort: AbortSession = session.abort();
        assert_eq!(abort.send().await?, AbortSessionResponse::new());

        Ok(())
    }

    #[tokio::test]
    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    async fn mock_parallel_upload_session_errors() {
        let status = Status::default().set_code(Code::Aborted);
        let want = status.clone();

        let mut mock_session = MockParallelUploadSession::new();
        mock_session.expect_write_segment().times(1).return_once({
            let status = status.clone();
            move |_, _, _| Err(Error::service(status))
        });
        mock_session.expect_finalize().times(1).return_once({
            let status = status.clone();
            move |_, _| Err(Error::service(status))
        });
        mock_session
            .expect_abort()
            .times(1)
            .return_once(move |_, _| Err(Error::service(status)));

        let session = ParallelUploadSession::new(mock_session);

        let err = session.write_segment(1, "hello").send().await.unwrap_err();
        assert_eq!(err.status(), Some(&want), "{err:?}");

        let err = session.finalize().send().await.unwrap_err();
        assert_eq!(err.status(), Some(&want), "{err:?}");

        let err = session.abort().send().await.unwrap_err();
        assert_eq!(err.status(), Some(&want), "{err:?}");
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    mod default_parallel_upload_stubs {
        use super::*;

        #[derive(Debug)]
        struct EmptyStorage;
        impl gcs::stub::Storage for EmptyStorage {}

        #[derive(Debug)]
        struct EmptySession;
        impl gcs::stub::ParallelUploadSession for EmptySession {}

        #[tokio::test]
        #[should_panic]
        async fn default_create_session_panics() {
            let client = gcs::client::Storage::from_stub(EmptyStorage);
            let _ = client
                .parallel_upload("projects/_/buckets/b", "o")
                .create_session()
                .await;
        }

        #[test]
        #[should_panic]
        fn default_session_name_panics() {
            let session = ParallelUploadSession::new(EmptySession);
            let _ = session.name();
        }

        #[test]
        #[should_panic]
        fn default_session_segment_size_panics() {
            let session = ParallelUploadSession::new(EmptySession);
            let _ = session.segment_size_bytes();
        }

        #[tokio::test]
        #[should_panic]
        async fn default_session_write_segment_panics() {
            let session = ParallelUploadSession::new(EmptySession);
            let _ = session.write_segment(1, "hello").send().await;
        }

        #[tokio::test]
        #[should_panic]
        async fn default_session_finalize_panics() {
            let session = ParallelUploadSession::new(EmptySession);
            let _ = session.finalize().send().await;
        }

        #[tokio::test]
        #[should_panic]
        async fn default_session_abort_panics() {
            let session = ParallelUploadSession::new(EmptySession);
            let _ = session.abort().send().await;
        }
    }

    #[derive(Debug)]
    struct DefaultStorageControl;
    impl gcs::stub::StorageControl for DefaultStorageControl {}

    mockall::mock! {
        #[derive(Debug)]
        StorageControl {}
        impl gcs::stub::StorageControl for StorageControl {
        async fn delete_bucket( &self, _req: gcs::model::DeleteBucketRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<()>>;
        async fn get_bucket( &self, _req: gcs::model::GetBucketRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Bucket>>;
        async fn create_bucket( &self, _req: gcs::model::CreateBucketRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Bucket>>;
        async fn list_buckets( &self, _req: gcs::model::ListBucketsRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ListBucketsResponse>>;
        async fn lock_bucket_retention_policy( &self, _req: gcs::model::LockBucketRetentionPolicyRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Bucket>>;
        async fn get_iam_policy( &self, _req: google_cloud_iam_v1::model::GetIamPolicyRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_iam_v1::model::Policy>>;
        async fn set_iam_policy( &self, _req: google_cloud_iam_v1::model::SetIamPolicyRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_iam_v1::model::Policy>>;
        async fn test_iam_permissions( &self, _req: google_cloud_iam_v1::model::TestIamPermissionsRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_iam_v1::model::TestIamPermissionsResponse>>;
        async fn update_bucket( &self, _req: gcs::model::UpdateBucketRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Bucket>>;
        async fn compose_object( &self, _req: gcs::model::ComposeObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Object>>;
        async fn delete_object( &self, _req: gcs::model::DeleteObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<()>>;
        async fn restore_object( &self, _req: gcs::model::RestoreObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Object>>;
        async fn get_object( &self, _req: gcs::model::GetObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Object>>;
        async fn update_object( &self, _req: gcs::model::UpdateObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Object>>;
        async fn list_objects( &self, _req: gcs::model::ListObjectsRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ListObjectsResponse>>;
        async fn rewrite_object( &self, _req: gcs::model::RewriteObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::RewriteResponse>>;
        async fn move_object( &self, _req: gcs::model::MoveObjectRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Object>>;

        async fn create_folder( &self, _req: gcs::model::CreateFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Folder>>;
        async fn delete_folder( &self, _req: gcs::model::DeleteFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<()>>;
        async fn get_folder( &self, _req: gcs::model::GetFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::Folder>>;
        async fn list_folders( &self, _req: gcs::model::ListFoldersRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ListFoldersResponse>>;
        async fn rename_folder( &self, _req: gcs::model::RenameFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_longrunning::model::Operation>>;
        async fn get_storage_layout( &self, _req: gcs::model::GetStorageLayoutRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::StorageLayout>>;
        async fn create_managed_folder( &self, _req: gcs::model::CreateManagedFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ManagedFolder>>;
        async fn delete_managed_folder( &self, _req: gcs::model::DeleteManagedFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<()>>;
        async fn get_managed_folder( &self, _req: gcs::model::GetManagedFolderRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ManagedFolder>>;
        async fn list_managed_folders( &self, _req: gcs::model::ListManagedFoldersRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ListManagedFoldersResponse>>;
        async fn create_anywhere_cache( &self, _req: gcs::model::CreateAnywhereCacheRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_longrunning::model::Operation>>;
        async fn update_anywhere_cache( &self, _req: gcs::model::UpdateAnywhereCacheRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_longrunning::model::Operation>>;
        async fn disable_anywhere_cache( &self, _req: gcs::model::DisableAnywhereCacheRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::AnywhereCache>>;
        async fn pause_anywhere_cache( &self, _req: gcs::model::PauseAnywhereCacheRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::AnywhereCache>>;
        async fn resume_anywhere_cache( &self, _req: gcs::model::ResumeAnywhereCacheRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::AnywhereCache>>;
        async fn get_anywhere_cache( &self, _req: gcs::model::GetAnywhereCacheRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::AnywhereCache>>;
        async fn list_anywhere_caches( &self, _req: gcs::model::ListAnywhereCachesRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::ListAnywhereCachesResponse>>;
        async fn get_folder_intelligence_config( &self, _req: gcs::model::GetFolderIntelligenceConfigRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::IntelligenceConfig>>;
        async fn update_folder_intelligence_config( &self, _req: gcs::model::UpdateFolderIntelligenceConfigRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::IntelligenceConfig>>;
        async fn get_project_intelligence_config( &self, _req: gcs::model::GetProjectIntelligenceConfigRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::IntelligenceConfig>>;
        async fn update_project_intelligence_config( &self, _req: gcs::model::UpdateProjectIntelligenceConfigRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::IntelligenceConfig>>;
        async fn get_organization_intelligence_config( &self, _req: gcs::model::GetOrganizationIntelligenceConfigRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::IntelligenceConfig>>;
        async fn update_organization_intelligence_config( &self, _req: gcs::model::UpdateOrganizationIntelligenceConfigRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<gcs::model::IntelligenceConfig>>;
        async fn get_operation( &self, _req: google_cloud_longrunning::model::GetOperationRequest, _options: google_cloud_gax::options::RequestOptions) -> google_cloud_gax::Result<google_cloud_gax::response::Response<google_cloud_longrunning::model::Operation>>;
        }
    }

    macro_rules! stub_tests {
        ($($method:ident),*) => {
            $( paste! {
                #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
                async fn [<mock_stub_$method>]() {
                    let mut mock = MockStorageControl::new();
                    mock.[<expect_$method>]()
                        .times(1)
                        .returning(|_, _| Err(Error::service(Status::default().set_code(Code::Aborted))));
                    let client = gcs::client::StorageControl::from_stub(mock);
                    let _ = client.$method().send().await.unwrap_err();
                }

                #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
                #[should_panic]
                async fn [<default_stub_$method>]() {
                    let client = gcs::client::StorageControl::from_stub(DefaultStorageControl);
                    let _ = client.$method().send().await;
                }
            })*
        };
    }

    stub_tests!(
        delete_bucket,
        get_bucket,
        create_bucket,
        list_buckets,
        lock_bucket_retention_policy,
        get_iam_policy,
        set_iam_policy,
        test_iam_permissions,
        update_bucket,
        compose_object,
        delete_object,
        restore_object,
        get_object,
        update_object,
        list_objects,
        rewrite_object,
        move_object,
        create_folder,
        delete_folder,
        get_folder,
        list_folders,
        rename_folder,
        get_storage_layout,
        create_managed_folder,
        delete_managed_folder,
        get_managed_folder,
        list_managed_folders,
        create_anywhere_cache,
        update_anywhere_cache,
        disable_anywhere_cache,
        pause_anywhere_cache,
        resume_anywhere_cache,
        get_anywhere_cache,
        list_anywhere_caches,
        get_folder_intelligence_config,
        update_folder_intelligence_config,
        get_project_intelligence_config,
        update_project_intelligence_config,
        get_organization_intelligence_config,
        update_organization_intelligence_config,
        get_operation
    );
}
