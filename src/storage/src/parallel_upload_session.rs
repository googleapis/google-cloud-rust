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

//! Defines the session handle and segment payload for [Storage::parallel_upload][crate::client::Storage::parallel_upload].

use crate::builder::storage::{AbortSession, FinalizeSession, WriteSegment};
use crate::request_options::RequestOptions;
use crate::storage::parallel_upload::stub::dynamic::ParallelUploadSession as ParallelUploadSessionStub;
use crate::streaming_source::{Payload, Seek, StreamingSource};
use std::sync::Arc;

pub use crate::storage::parallel_upload::segment_payload::SegmentPayload;

/// An active parallel upload session ready to write segments concurrently.
///
/// Dropping a `ParallelUploadSession` does not abort the session. Call
/// [`abort`](Self::abort) and [`AbortSession::send`] to discard uncommitted
/// data if you abandon the upload before [`finalize`](Self::finalize).
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
#[derive(Clone, Debug)]
pub struct ParallelUploadSession {
    inner: Arc<dyn ParallelUploadSessionStub>,
    expected_crc32c: Option<u32>,
    options: RequestOptions,
}

impl ParallelUploadSession {
    /// Returns the resource name of the session.
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Returns the server-determined segment size in bytes.
    pub fn segment_size_bytes(&self) -> u64 {
        self.inner.segment_size_bytes()
    }

    /// Starts a request to upload a single 1-based segment (`segment_number >= 1`)
    /// to the session.
    ///
    /// Call [`WriteSegment::send`] to execute the upload.
    pub fn write_segment<T, P>(&self, segment_number: u32, segment_payload: T) -> WriteSegment
    where
        T: Into<Payload<P>>,
        P: StreamingSource + Seek + Clone + Send + Sync + 'static,
    {
        let payload = SegmentPayload::new(segment_payload.into());
        WriteSegment::new(
            self.inner.clone(),
            segment_number,
            payload,
            self.options.clone(),
        )
    }

    /// Starts a request to finalize the parallel upload session and return the
    /// created object metadata.
    ///
    /// Call [`FinalizeSession::send`] to execute the finalize RPC.
    pub fn finalize(&self) -> FinalizeSession {
        FinalizeSession::new(
            self.inner.clone(),
            self.expected_crc32c,
            self.options.clone(),
        )
    }

    /// Starts a request to abort the parallel upload session and discard any
    /// uncommitted segment data.
    ///
    /// Call [`AbortSession::send`] to execute the abort RPC.
    pub fn abort(&self) -> AbortSession {
        AbortSession::new(self.inner.clone(), self.options.clone())
    }

    /// Creates a new instance from a stub implementation.
    ///
    /// Application developers should only need to create a `ParallelUploadSession`
    /// in unit tests.
    pub fn new<T>(inner: T) -> Self
    where
        T: crate::stub::ParallelUploadSession + 'static,
    {
        Self {
            inner: Arc::new(inner),
            expected_crc32c: None,
            options: RequestOptions::new(),
        }
    }

    pub(crate) fn with_expected_crc32c(mut self, expected_crc32c: Option<u32>) -> Self {
        self.expected_crc32c = expected_crc32c;
        self
    }

    pub(crate) fn with_options(mut self, options: RequestOptions) -> Self {
        self.options = options;
        self
    }

    #[allow(dead_code)]
    pub(crate) fn into_parts(self) -> Arc<dyn ParallelUploadSessionStub> {
        self.inner
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Object;
    use crate::model_ext::{
        AbortSessionRequest, AbortSessionResponse, FinalizeSessionRequest, Segment,
        WriteSegmentRequest,
    };
    use crate::storage::parallel_upload::mocks::MockSession;
    use bytes::Bytes;
    use static_assertions::assert_impl_all;
    use std::time::Duration;

    fn assert_default_options(options: &RequestOptions) {
        assert_eq!(options.idempotency, None);
        assert_eq!(options.user_agent, None);
        assert_eq!(options.quota_project, None);
    }

    #[test]
    fn impls() {
        assert_impl_all!(ParallelUploadSession: Clone, std::fmt::Debug, Send, Sync);
        assert_impl_all!(WriteSegment: Clone, std::fmt::Debug, Send, Sync);
        assert_impl_all!(FinalizeSession: Clone, std::fmt::Debug, Send, Sync);
        assert_impl_all!(AbortSession: Clone, std::fmt::Debug, Send, Sync);

        let session = ParallelUploadSession::new(MockSession::new());
        let write_builder = session.write_segment(1, "hello");
        assert!(format!("{write_builder:?}").contains("WriteSegment"));
        let finalize_builder = session.finalize();
        assert!(format!("{finalize_builder:?}").contains("FinalizeSession"));
        let abort_builder = session.abort();
        assert!(format!("{abort_builder:?}").contains("AbortSession"));
    }

    #[tokio::test]
    async fn futures_are_send_and_static() -> anyhow::Result<()> {
        fn assert_send<T: Send>(_: &T) {}
        fn assert_static<T: 'static>(_: &T) {}

        let mut mock = MockSession::new();
        mock.expect_write_segment().returning(|_, req, _| {
            Ok(Segment::new()
                .set_name(format!("seg-{}", req.segment_number))
                .set_size_bytes(5)
                .set_segment_crc32c(123))
        });
        mock.expect_finalize()
            .returning(|_, _| Ok(Object::new().set_name("obj")));
        mock.expect_abort()
            .returning(|_, _| Ok(AbortSessionResponse::new()));
        let session = ParallelUploadSession::new(mock);
        assert_static(&session);

        let write_fut = session.write_segment(1, "hello").send();
        assert_send(&write_fut);
        assert_static(&write_fut);

        let finalize_fut = session.finalize().send();
        assert_send(&finalize_fut);
        assert_static(&finalize_fut);

        let finalize_crc_fut = session.finalize().set_expected_crc32c(123).send();
        assert_send(&finalize_crc_fut);
        assert_static(&finalize_crc_fut);

        let abort_fut = session.abort().send();
        assert_send(&abort_fut);
        assert_static(&abort_fut);
        drop((write_fut, finalize_fut, finalize_crc_fut, abort_fut));

        // Builders own an `Arc` handle, so `.send()` futures can be spawned
        // directly without cloning `session` into an `async move` block.
        let t1 = tokio::spawn(
            session
                .write_segment(1, Bytes::from_static(b"hello"))
                .send(),
        );
        let seg = t1.await??;
        assert_eq!(seg.name, "seg-1");

        let obj = tokio::spawn(session.finalize().send()).await??;
        assert_eq!(obj.name, "obj");

        let abort_resp = tokio::spawn(session.abort().send()).await??;
        assert_eq!(abort_resp, AbortSessionResponse::new());
        Ok(())
    }

    #[tokio::test]
    async fn session_delegates() -> anyhow::Result<()> {
        let mut mock = MockSession::new();
        mock.expect_name()
            .return_const("projects/_/buckets/b/objectWriteSessions/s1".to_string());
        mock.expect_segment_size_bytes()
            .return_const(32 * 1024 * 1024_u64);
        let captured_payload = Arc::new(std::sync::Mutex::new(None));
        let captured = captured_payload.clone();
        mock.expect_write_segment()
            .withf(|_, req, _| req == &WriteSegmentRequest::new().set_segment_number(1))
            .returning(move |payload, _, options| {
                assert_default_options(&options);
                *captured.lock().expect("never poisoned") = Some(payload);
                Ok(Segment::new()
                    .set_name("projects/_/buckets/b/objectWriteSessions/s1/segments/1")
                    .set_size_bytes(11)
                    .set_segment_crc32c(99))
            });
        mock.expect_finalize()
            .withf(|req, _| req == &FinalizeSessionRequest::new())
            .returning(|_, options| {
                assert_default_options(&options);
                Ok(Object::new().set_name("obj").set_size(11))
            });
        mock.expect_abort()
            .withf(|req, _| req == &AbortSessionRequest::new())
            .returning(|_, options| {
                assert_default_options(&options);
                Ok(AbortSessionResponse::new())
            });

        let session = ParallelUploadSession::new(mock);
        assert_eq!(
            session.name(),
            "projects/_/buckets/b/objectWriteSessions/s1"
        );
        assert_eq!(session.segment_size_bytes(), 32 * 1024 * 1024);

        let seg = session.write_segment(1, "hello world").send().await?;
        assert_eq!(seg.size_bytes, 11);
        assert_eq!(seg.segment_crc32c, 99);

        let mut received = captured_payload
            .lock()
            .expect("never poisoned")
            .take()
            .expect("payload captured");
        assert_eq!(
            received.next().await.transpose()?,
            Some(Bytes::from_static(b"hello world"))
        );
        assert_eq!(received.next().await.transpose()?, None);

        let obj = session.finalize().send().await?;
        assert_eq!(obj.name, "obj");
        assert_eq!(obj.size, 11);

        let abort_resp = session.abort().send().await?;
        assert_eq!(abort_resp, AbortSessionResponse::new());
        let _ = session.into_parts();
        Ok(())
    }

    #[tokio::test]
    async fn session_forwards_seeded_options() -> anyhow::Result<()> {
        let mut seeded = RequestOptions::new();
        seeded.with_user_agent("session-agent");
        seeded.set_quota_project("session-project");
        seeded.set_bidi_attempt_timeout(Duration::from_secs(15));

        let mut mock = MockSession::new();
        mock.expect_write_segment()
            .times(1)
            .returning(|_, _, options| {
                assert_eq!(options.user_agent.as_deref(), Some("session-agent"));
                assert_eq!(options.quota_project.as_deref(), Some("session-project"));
                assert_eq!(options.bidi_attempt_timeout, Duration::from_secs(15));
                Ok(Segment::new())
            });
        mock.expect_finalize().times(1).returning(|_, options| {
            assert_eq!(options.user_agent.as_deref(), Some("session-agent"));
            assert_eq!(options.quota_project.as_deref(), Some("session-project"));
            assert_eq!(options.bidi_attempt_timeout, Duration::from_secs(15));
            Ok(Object::new())
        });
        mock.expect_abort().times(1).returning(|_, options| {
            assert_eq!(options.user_agent.as_deref(), Some("session-agent"));
            assert_eq!(options.quota_project.as_deref(), Some("session-project"));
            assert_eq!(options.bidi_attempt_timeout, Duration::from_secs(15));
            Ok(AbortSessionResponse::new())
        });

        let session = ParallelUploadSession::new(mock).with_options(seeded);
        let _ = session.write_segment(1, "hello").send().await?;
        let _ = session.finalize().send().await?;
        let _ = session.abort().send().await?;
        Ok(())
    }

    #[tokio::test]
    async fn session_finalize_expected_crc32c() -> anyhow::Result<()> {
        let mut mock = MockSession::new();
        mock.expect_finalize()
            .times(1)
            .withf(|req, _| req == &FinalizeSessionRequest::new().set_expected_crc32c(0x1234_5678))
            .returning(|_, _| Ok(Object::new()));
        mock.expect_finalize()
            .times(1)
            .withf(|req, _| req == &FinalizeSessionRequest::new().set_expected_crc32c(0))
            .returning(|_, _| Ok(Object::new()));

        let session = ParallelUploadSession::new(mock);
        let _ = session
            .finalize()
            .set_expected_crc32c(0x1234_5678)
            .send()
            .await?;
        let _ = session.finalize().set_expected_crc32c(0).send().await?;

        let mut seeded_mock = MockSession::new();
        seeded_mock
            .expect_finalize()
            .times(1)
            .withf(|req, _| req == &FinalizeSessionRequest::new().set_expected_crc32c(0x1111_2222))
            .returning(|_, _| Ok(Object::new()));
        seeded_mock
            .expect_finalize()
            .times(1)
            .withf(|req, _| req == &FinalizeSessionRequest::new().set_expected_crc32c(0x3333_4444))
            .returning(|_, _| Ok(Object::new()));
        seeded_mock
            .expect_finalize()
            .times(1)
            .withf(|req, _| req == &FinalizeSessionRequest::new().set_expected_crc32c(0))
            .returning(|_, _| Ok(Object::new()));

        let seeded =
            ParallelUploadSession::new(seeded_mock).with_expected_crc32c(Some(0x1111_2222));
        let _ = seeded.finalize().send().await?;
        let _ = seeded
            .finalize()
            .set_expected_crc32c(0x3333_4444)
            .send()
            .await?;
        let _ = seeded.finalize().set_expected_crc32c(0).send().await?;
        Ok(())
    }
}
