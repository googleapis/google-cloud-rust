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

use super::builder::ParallelUpload;
use super::source::{ParallelUploadSource, Payload, ResolvedSource};
use crate::model::Object;
use crate::model_ext::Segment;
use crate::parallel_upload_session::ParallelUploadSession;
use crate::{Error, Result};
use google_cloud_gax::retry_policy::{NeverRetry, RetryPolicyExt};
use std::future::Future;
use std::time::Duration;
use tokio::task::{JoinError, JoinSet};
use tracing::Instrument as _;

// Base and cap for default segment upload concurrency (`min(4 + cpus / 2, 16)`).
//
// Balances multi-core throughput against per-stream memory bounds when the
// caller does not set `ParallelUpload::with_max_concurrency`.
const DEFAULT_CONCURRENCY_BASE: usize = 4;
const DEFAULT_CONCURRENCY_MAX: usize = 16;

// Bound best-effort session aborts so an unresponsive network or server cannot
// stall surfacing the original upload error. Uncommitted sessions also expire
// server-side if the abort does not complete in time.
const ABORT_TIMEOUT: Duration = Duration::from_secs(10);

fn default_concurrency() -> usize {
    let cpus = std::thread::available_parallelism()
        .ok()
        .map(|n| n.get())
        .unwrap_or(1);
    (DEFAULT_CONCURRENCY_BASE + cpus / 2).min(DEFAULT_CONCURRENCY_MAX)
}

fn unpack_worker_result(res: std::result::Result<Result<Segment>, JoinError>) -> Result<()> {
    match res {
        Ok(Ok(_segment)) => Ok(()),
        Ok(Err(err)) => Err(err),
        Err(join_err) => Err(Error::io(join_err)),
    }
}

async fn upload_segments<Src>(
    session: &ParallelUploadSession,
    source: Src,
    seg_size: u64,
    concurrency: usize,
    join_set: &mut JoinSet<Result<Segment>>,
) -> Result<()>
where
    Src: ParallelUploadSource,
{
    let total_size = source.total_size();
    let total_segments_u64 = if total_size == 0 {
        1
    } else {
        total_size.div_ceil(seg_size)
    };
    let total_segments = i32::try_from(total_segments_u64).map_err(|err| {
        Error::binding(format!(
            "payload requires {total_segments_u64} segments, exceeding {}: {err}",
            i32::MAX
        ))
    })? as u32;

    for seg_num in 1..=total_segments {
        while join_set.len() >= concurrency {
            if let Some(res) = join_set.join_next().await {
                unpack_worker_result(res)?;
            }
        }
        while let Some(res) = join_set.try_join_next() {
            unpack_worker_result(res)?;
        }

        // Invariant: `total_segments = ceil(total_size / seg_size)`, so
        // `(seg_num - 1) * seg_size <= total_size` holds without overflow.
        let offset = u64::from(seg_num - 1) * seg_size;
        let len = seg_size.min(total_size - offset);
        let segment = source.slice(offset, len).map_err(Error::ser)?;
        // TODO: propagate `gaxi::observability::RequestRecorder` task-locals
        // when parallel upload tracing lands in `storage/transport.rs`.
        join_set.spawn(
            session
                .write_segment(seg_num, segment)
                .send()
                .in_current_span(),
        );
    }

    drop(source);

    while let Some(res) = join_set.join_next().await {
        unpack_worker_result(res)?;
    }
    Ok(())
}

impl<S> ParallelUpload<S>
where
    S: crate::storage::stub::Storage + 'static,
{
    /// Uploads `payload` using a managed parallel upload session and returns
    /// the finalized object metadata.
    ///
    /// Splits `payload` into server-sized segments, uploads them concurrently
    /// up to [`with_max_concurrency`][Self::with_max_concurrency], and
    /// finalizes the session once all segments complete. If segment count
    /// validation, slicing, or uploading a segment fails, in-flight segment
    /// tasks are cancelled and a bounded, best-effort abort is issued without
    /// retries before returning the original error. Failures during finalization or a
    /// zero segment size do not abort the session: finalization may have
    /// already committed the object on the server, and a zero segment size
    /// indicates a malformed session response. Dropping the returned future
    /// cancels in-flight segment tasks without aborting the session.
    ///
    /// # Errors
    ///
    /// Returns an error if `payload` cannot be opened or read, if session
    /// creation fails, if the service returns a zero segment size, if the
    /// payload requires more than `i32::MAX` segments, or if any segment
    /// upload or finalization RPC fails.
    pub fn send<P>(self, payload: P) -> impl Future<Output = Result<Object>> + Send + 'static
    where
        P: Into<Payload>,
    {
        let payload = payload.into();
        async move {
            let resolved = payload.resolve().await.map_err(Error::ser)?;
            match resolved {
                ResolvedSource::Bytes(source) => self.send_source(source).await,
                #[cfg(any(unix, windows))]
                ResolvedSource::File(source) => self.send_source(source).await,
            }
        }
    }

    pub(crate) async fn send_source<Src>(self, source: Src) -> Result<Object>
    where
        Src: ParallelUploadSource,
    {
        let concurrency = self
            .max_concurrency
            .map(|c| c.max(1))
            .unwrap_or_else(default_concurrency);

        let session = self.create_session().await?;
        let seg_size = session.segment_size_bytes();
        if seg_size == 0 {
            // Skip abort on a malformed session response; the default transport
            // rejects zero segment sizes during session creation.
            return Err(Error::deser("the service returned a zero segment size"));
        }

        let mut join_set = JoinSet::new();
        if let Err(err) =
            upload_segments(&session, source, seg_size, concurrency, &mut join_set).await
        {
            join_set.shutdown().await;
            let abort_policy = NeverRetry.with_time_limit(ABORT_TIMEOUT);
            match tokio::time::timeout(
                ABORT_TIMEOUT,
                session.abort().with_retry_policy(abort_policy).send(),
            )
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(abort_err)) => {
                    tracing::debug!(
                        "best-effort abort of parallel upload session failed: {abort_err:?}"
                    );
                }
                Err(_) => {
                    tracing::debug!("best-effort session abort timed out after {ABORT_TIMEOUT:?}");
                }
            }
            return Err(err);
        }

        // Do not abort on finalize failure: the RPC may have already committed
        // the object on the server.
        session.finalize().send().await
    }
}

#[cfg(test)]
mod tests {
    use super::super::mocks::{MockSession, MockStorageStub};
    use super::super::source::BytesParallelUploadSource;
    use super::super::tests::{permanent_error, transient_error};
    use super::*;
    use crate::client::Storage;
    use crate::model_ext::{
        AbortSessionRequest, AbortSessionResponse, FinalizeSessionRequest, WriteSegmentRequest,
    };
    use crate::parallel_upload_session::SegmentPayload;
    use crate::request_options::RequestOptions;
    use crate::streaming_source::BytesSource;
    use crate::streaming_source::tests::collect_mut;
    use bytes::Bytes;
    use google_cloud_gax::retry_state::RetryState;
    use std::collections::BTreeMap;
    use std::error::Error as _;
    use std::fmt;
    use std::io::{Error as IoError, ErrorKind};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use test_case::test_case;
    use tokio::sync::{Barrier, Notify};

    const BUCKET: &str = "projects/_/buckets/test-bucket";
    const OBJECT: &str = "test-object";

    type WriteFut = Pin<Box<dyn Future<Output = Result<Segment>> + Send>>;
    type WriteHandler =
        dyn Fn(SegmentPayload, WriteSegmentRequest, RequestOptions) -> WriteFut + Send + Sync;

    /// Wraps [`MockSession`] with an async `write_segment` handler so tests can
    /// read `SegmentPayload`, suspend on barriers, or panic inside spawned tasks.
    struct AsyncTestSession {
        mock: MockSession,
        write_handler: Box<WriteHandler>,
    }

    impl AsyncTestSession {
        fn new<F>(mock: MockSession, write_handler: F) -> Self
        where
            F: Fn(SegmentPayload, WriteSegmentRequest, RequestOptions) -> WriteFut
                + Send
                + Sync
                + 'static,
        {
            Self {
                mock,
                write_handler: Box::new(write_handler),
            }
        }
    }

    impl fmt::Debug for AsyncTestSession {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("AsyncTestSession")
                .field("mock", &self.mock)
                .finish_non_exhaustive()
        }
    }

    impl crate::stub::ParallelUploadSession for AsyncTestSession {
        fn segment_size_bytes(&self) -> u64 {
            self.mock.segment_size_bytes()
        }

        fn write_segment(
            &self,
            payload: SegmentPayload,
            req: WriteSegmentRequest,
            options: RequestOptions,
        ) -> impl Future<Output = Result<Segment>> + Send {
            (self.write_handler)(payload, req, options)
        }

        fn finalize(
            &self,
            req: FinalizeSessionRequest,
            options: RequestOptions,
        ) -> impl Future<Output = Result<Object>> + Send {
            self.mock.finalize(req, options)
        }

        fn abort(
            &self,
            req: AbortSessionRequest,
            options: RequestOptions,
        ) -> impl Future<Output = Result<AbortSessionResponse>> + Send {
            self.mock.abort(req, options)
        }
    }

    fn assert_send<T: Send>(_: &T) {}
    fn assert_static<T: 'static>(_: &T) {}

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn storage_returning_session<S>(session: S) -> Storage<MockStorageStub>
    where
        S: crate::stub::ParallelUploadSession + 'static,
    {
        let mut storage = MockStorageStub::new();
        storage
            .expect_create_object_write_session()
            .times(1)
            .return_once(move |_, _| Ok(ParallelUploadSession::new(session)));
        Storage::from_stub(storage)
    }

    #[test]
    fn send_futures_are_send_and_static() -> anyhow::Result<()> {
        // Arrange.
        let client = Storage::from_stub(MockStorageStub::new());

        // Act & Assert: byte inputs produce `Send + 'static` futures.
        let f_bytes = client.parallel_upload(BUCKET, OBJECT).send(Bytes::new());
        let f_vec = client.parallel_upload(BUCKET, OBJECT).send(vec![1_u8, 2]);
        let f_slice = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello".as_slice());
        let f_array = client.parallel_upload(BUCKET, OBJECT).send(b"hello");
        assert_send(&f_bytes);
        assert_static(&f_bytes);
        assert_send(&f_vec);
        assert_static(&f_vec);
        assert_send(&f_slice);
        assert_static(&f_slice);
        assert_send(&f_array);
        assert_static(&f_array);
        drop((f_bytes, f_vec, f_slice, f_array));

        #[cfg(any(unix, windows))]
        {
            use std::io::Write as _;
            let mut tmp = tempfile::NamedTempFile::new()?;
            tmp.write_all(b"hello")?;
            let path_buf = tmp.path().to_path_buf();
            let f_path_buf = client
                .parallel_upload(BUCKET, OBJECT)
                .send(path_buf.clone());
            let f_path_ref = client.parallel_upload(BUCKET, OBJECT).send(tmp.path());
            let f_path_buf_ref = client.parallel_upload(BUCKET, OBJECT).send(&path_buf);
            let f_file = client.parallel_upload(BUCKET, OBJECT).send(tmp.reopen()?);
            let f_arc_file = client
                .parallel_upload(BUCKET, OBJECT)
                .send(Arc::new(tmp.reopen()?));
            assert_send(&f_path_buf);
            assert_static(&f_path_buf);
            assert_send(&f_path_ref);
            assert_static(&f_path_ref);
            assert_send(&f_path_buf_ref);
            assert_static(&f_path_buf_ref);
            assert_send(&f_file);
            assert_static(&f_file);
            assert_send(&f_arc_file);
            assert_static(&f_arc_file);
            drop((f_path_buf, f_path_ref, f_path_buf_ref, f_file, f_arc_file));
        }

        Ok(())
    }

    #[test_case(
        b"hello world",
        4,
        &[(1, b"hell".as_slice()), (2, b"o wo"), (3, b"rld")] ;
        "partial final segment"
    )]
    #[test_case(b"abcdefgh", 4, &[(1, b"abcd".as_slice()), (2, b"efgh")] ; "exact multiple")]
    #[test_case(b"abc", 16, &[(1, b"abc".as_slice())] ; "smaller than segment size")]
    #[test_case(b"", 4, &[(1, b"".as_slice())] ; "empty payload")]
    #[tokio::test]
    async fn send_bytes_segments(
        input: &'static [u8],
        seg_size: u64,
        want: &[(u32, &[u8])],
    ) -> anyhow::Result<()> {
        // Arrange.
        let captured = Arc::new(Mutex::new(BTreeMap::new()));
        let captured_clone = Arc::clone(&captured);
        let captured_finalize = Arc::clone(&captured);
        let want_segments = want.len();

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(seg_size);
        mock.expect_finalize().times(1).returning(move |_, opts| {
            assert_eq!(opts.user_agent.as_deref(), Some("test-agent"));
            let guard = captured_finalize.lock().expect("never poisoned");
            assert_eq!(guard.len(), want_segments);
            let total: usize = guard.values().map(Vec::len).sum();
            Ok(Object::new()
                .set_bucket(BUCKET)
                .set_name(OBJECT)
                .set_size(total as i64))
        });
        mock.expect_abort().times(0);

        let session = AsyncTestSession::new(mock, move |mut payload, req, opts| {
            assert_eq!(opts.user_agent.as_deref(), Some("test-agent"));
            let captured = Arc::clone(&captured_clone);
            let num = req.segment_number;
            Box::pin(async move {
                let bytes = collect_mut(&mut payload).await.expect("collect segment");
                let len = bytes.len() as i64;
                captured.lock().expect("never poisoned").insert(num, bytes);
                Ok(Segment::new()
                    .set_name(format!("seg-{num}"))
                    .set_size_bytes(len))
            })
        });

        let client = storage_returning_session(session);

        // Act.
        let obj = client
            .parallel_upload(BUCKET, OBJECT)
            .with_user_agent("test-agent")
            .with_max_concurrency(2)
            .send(input)
            .await?;

        // Assert.
        assert_eq!(obj.bucket, BUCKET);
        assert_eq!(obj.name, OBJECT);
        assert_eq!(obj.size, input.len() as i64);
        let got = captured.lock().expect("never poisoned");
        let expected: BTreeMap<u32, Vec<u8>> = want.iter().map(|(n, b)| (*n, b.to_vec())).collect();
        assert_eq!(*got, expected);
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn send_file_and_spawned_borrowed_path() -> anyhow::Result<()> {
        use std::io::Write as _;

        // Arrange: upload a 10-byte file across 3 segments via a borrowed `&Path` dropped before
        // `tokio::spawn`.
        let want = b"0123456789";
        let mut tmp = tempfile::NamedTempFile::new()?;
        tmp.write_all(want)?;
        tmp.flush()?;

        let captured = Arc::new(Mutex::new(BTreeMap::new()));
        let captured_clone = Arc::clone(&captured);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(4_u64);
        mock.expect_finalize()
            .times(1)
            .returning(|_, _| Ok(Object::new().set_name(OBJECT).set_size(10)));
        mock.expect_abort().times(0);

        let session = AsyncTestSession::new(mock, move |mut payload, req, _| {
            let captured = Arc::clone(&captured_clone);
            let num = req.segment_number;
            Box::pin(async move {
                let bytes = collect_mut(&mut payload).await.expect("collect segment");
                captured.lock().expect("never poisoned").insert(num, bytes);
                Ok(Segment::new().set_name(format!("seg-{num}")))
            })
        });

        let client = storage_returning_session(session);

        // Act: drop `local_path` before spawning the returned future.
        let fut = {
            let local_path = tmp.path().to_path_buf();
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(2)
                .send(local_path.as_path())
        };
        let obj = tokio::spawn(fut).await??;

        // Assert.
        assert_eq!(obj.name, OBJECT);
        let got = captured.lock().expect("never poisoned");
        assert_eq!(got.len(), 3);
        assert_eq!(got.get(&1).map(Vec::as_slice), Some(b"0123".as_slice()));
        assert_eq!(got.get(&2).map(Vec::as_slice), Some(b"4567".as_slice()));
        assert_eq!(got.get(&3).map(Vec::as_slice), Some(b"89".as_slice()));
        Ok(())
    }

    #[test]
    fn default_concurrency_within_bounds() {
        let got = default_concurrency();
        let cpus = std::thread::available_parallelism()
            .ok()
            .map(|n| n.get())
            .unwrap_or(1);
        let expected = (DEFAULT_CONCURRENCY_BASE + cpus / 2).min(DEFAULT_CONCURRENCY_MAX);
        assert_eq!(got, expected);
        assert!((DEFAULT_CONCURRENCY_BASE..=DEFAULT_CONCURRENCY_MAX).contains(&got));
    }

    #[tokio::test]
    async fn send_max_concurrency_zero_clamps_to_one() -> anyhow::Result<()> {
        // Arrange: 6 segments on a single-threaded runtime; yielding while `active` is held
        // detects any second concurrent task immediately.
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let active_clone = Arc::clone(&active);
        let peak_clone = Arc::clone(&peak);
        let calls_clone = Arc::clone(&calls);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(2_u64);
        mock.expect_finalize()
            .times(1)
            .returning(|_, _| Ok(Object::new().set_name(OBJECT)));
        mock.expect_abort().times(0);

        let session = AsyncTestSession::new(mock, move |mut payload, req, _| {
            let active = Arc::clone(&active_clone);
            let peak = Arc::clone(&peak_clone);
            let calls = Arc::clone(&calls_clone);
            let num = req.segment_number;
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                let _ = collect_mut(&mut payload).await.expect("collect segment");
                tokio::task::yield_now().await;
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(Segment::new().set_name(format!("seg-{num}")))
            })
        });

        let client = storage_returning_session(session);

        // Act.
        let obj = client
            .parallel_upload(BUCKET, OBJECT)
            .with_max_concurrency(0)
            .send(b"0123456789ab")
            .await?;

        // Assert.
        assert_eq!(obj.name, OBJECT);
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[test_case(None, None ; "default concurrency")]
    #[test_case(Some(2), Some(2) ; "explicit bound two")]
    #[test_case(Some(usize::MAX), Some(6) ; "usize max handles all segments")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn send_enforces_max_concurrency(
        configured: Option<usize>,
        expected_cap: Option<usize>,
    ) -> anyhow::Result<()> {
        // Arrange: synchronize segments with a `Barrier` of size `expected_cap`
        // across exact waves to prove concurrent execution without sleeps.
        let expected_cap = expected_cap.unwrap_or_else(default_concurrency);
        let total_segments = if configured == Some(usize::MAX) {
            expected_cap
        } else {
            expected_cap * 2
        };
        let payload = vec![b'x'; total_segments * 2];
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(expected_cap));
        let active_clone = Arc::clone(&active);
        let peak_clone = Arc::clone(&peak);
        let calls_clone = Arc::clone(&calls);
        let barrier_clone = Arc::clone(&barrier);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(2_u64);
        mock.expect_finalize()
            .times(1)
            .returning(|_, _| Ok(Object::new().set_name(OBJECT)));
        mock.expect_abort().times(0);

        let session = AsyncTestSession::new(mock, move |mut payload, req, _| {
            let active = Arc::clone(&active_clone);
            let peak = Arc::clone(&peak_clone);
            let calls = Arc::clone(&calls_clone);
            let barrier = Arc::clone(&barrier_clone);
            let num = req.segment_number;
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                let _ = collect_mut(&mut payload).await.expect("collect segment");
                barrier.wait().await;
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(Segment::new().set_name(format!("seg-{num}")))
            })
        });

        let client = storage_returning_session(session);
        let mut builder = client.parallel_upload(BUCKET, OBJECT);
        if let Some(limit) = configured {
            builder = builder.with_max_concurrency(limit);
        }

        // Act: wrap in a timeout so a concurrency regression fails fast instead of hanging.
        let obj = tokio::time::timeout(Duration::from_secs(5), builder.send(payload)).await??;

        // Assert.
        assert_eq!(obj.name, OBJECT);
        assert_eq!(calls.load(Ordering::SeqCst), total_segments);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), expected_cap);
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn send_invalid_path_fails_before_create_session() -> anyhow::Result<()> {
        // Arrange: `create_object_write_session` must never be invoked.
        let dir = tempfile::tempdir()?;
        let missing = dir.path().join("does-not-exist.bin");
        let mut storage = MockStorageStub::new();
        storage.expect_create_object_write_session().times(0);
        let client = Storage::from_stub(storage);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(missing)
            .await
            .unwrap_err();

        // Assert.
        assert!(err.is_serialization(), "{err:?}");
        assert_eq!(
            err.source()
                .and_then(|e| e.downcast_ref::<IoError>())
                .map(IoError::kind),
            Some(ErrorKind::NotFound)
        );
        Ok(())
    }

    #[tokio::test]
    async fn send_create_session_failure_propagates() {
        // Arrange.
        let mut storage = MockStorageStub::new();
        storage
            .expect_create_object_write_session()
            .times(1)
            .return_once(|_, _| Err(permanent_error()));
        let client = Storage::from_stub(storage);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello")
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(err.status(), permanent_error().status());
    }

    #[tokio::test]
    async fn send_zero_segment_size_returns_deser_without_abort() {
        // Arrange.
        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(0_u64);
        session.expect_write_segment().times(0);
        session.expect_finalize().times(0);
        session.expect_abort().times(0);
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello")
            .await
            .unwrap_err();

        // Assert.
        assert!(err.is_deserialization(), "{err:?}");
    }

    #[tokio::test]
    async fn send_segment_count_overflow_aborts_and_returns_binding() {
        // Arrange: synthetic source requiring `i32::MAX + 1` segments.
        struct HugeSource(u64);
        impl ParallelUploadSource for HugeSource {
            type SegmentSource = BytesSource;
            type Error = IoError;

            fn total_size(&self) -> u64 {
                self.0
            }

            fn slice(&self, _offset: u64, _len: u64) -> std::result::Result<BytesSource, IoError> {
                unreachable!("overflow check runs before slicing")
            }
        }

        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(4_u64);
        session.expect_write_segment().times(0);
        session.expect_finalize().times(0);
        session.expect_abort().times(1).returning(|_, opts| {
            assert_bounded_never_retry(&opts);
            Ok(AbortSessionResponse::new())
        });
        let client = storage_returning_session(session);
        let source = HugeSource((i32::MAX as u64 + 1) * 4);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send_source(source)
            .await
            .unwrap_err();

        // Assert.
        assert!(err.is_binding(), "{err:?}");
    }

    #[tokio::test]
    async fn send_slice_failure_aborts_and_returns_ser() {
        // Arrange: 3 segments with `max_concurrency = 2`. Segment 2 starts and parks while holding
        // a drop flag, segment 1 finishes so the loop advances to segment 3, and slicing segment 3
        // fails. Verify segment 2 is cancelled and the session is aborted.
        struct FailingSliceSource;
        impl ParallelUploadSource for FailingSliceSource {
            type SegmentSource = BytesSource;
            type Error = IoError;

            fn total_size(&self) -> u64 {
                12
            }

            fn slice(&self, offset: u64, len: u64) -> std::result::Result<BytesSource, IoError> {
                if offset < 8 {
                    Ok(BytesSource::new(Bytes::from(vec![0_u8; len as usize])))
                } else {
                    Err(IoError::new(ErrorKind::BrokenPipe, "slice failed"))
                }
            }
        }

        let seg2_started = Arc::new(Notify::new());
        let seg2_dropped = Arc::new(AtomicBool::new(false));
        let write_calls = Arc::new(AtomicUsize::new(0));
        let started_clone = Arc::clone(&seg2_started);
        let dropped_clone = Arc::clone(&seg2_dropped);
        let calls_clone = Arc::clone(&write_calls);

        let dropped_in_abort = Arc::clone(&seg2_dropped);
        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(4_u64);
        mock.expect_finalize().times(0);
        mock.expect_abort().times(1).returning(move |_, _| {
            assert!(
                dropped_in_abort.load(Ordering::SeqCst),
                "in-flight segment task was not cancelled before abort"
            );
            Ok(AbortSessionResponse::new())
        });

        let session = AsyncTestSession::new(mock, move |_, req, _| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            let started = Arc::clone(&started_clone);
            let dropped = Arc::clone(&dropped_clone);
            if req.segment_number == 1 {
                Box::pin(async move {
                    started.notified().await;
                    Ok(Segment::new().set_name("seg-1"))
                })
            } else {
                Box::pin(async move {
                    let _guard = DropFlag(dropped);
                    started.notify_one();
                    std::future::pending::<Result<Segment>>().await
                })
            }
        });
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .with_max_concurrency(2)
            .send_source(FailingSliceSource)
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(write_calls.load(Ordering::SeqCst), 2);
        assert!(
            seg2_dropped.load(Ordering::SeqCst),
            "in-flight segment task was not cancelled on slice failure"
        );
        assert!(err.is_serialization(), "{err:?}");
        assert_eq!(
            err.source()
                .and_then(|e| e.downcast_ref::<IoError>())
                .map(IoError::kind),
            Some(ErrorKind::BrokenPipe)
        );
    }

    #[tokio::test]
    async fn send_write_segment_failure_cancels_and_aborts_preserving_error() {
        // Arrange: segment 1 notifies when in-flight and then blocks forever while segment 2 waits
        // for segment 1 to start and fails. `abort()` also fails to verify the original error is
        // preserved.
        let sibling_started = Arc::new(Notify::new());
        let sibling_dropped = Arc::new(AtomicBool::new(false));
        let write_calls = Arc::new(AtomicUsize::new(0));
        let started_clone = Arc::clone(&sibling_started);
        let dropped_clone = Arc::clone(&sibling_dropped);
        let calls_clone = Arc::clone(&write_calls);

        let dropped_in_abort = Arc::clone(&sibling_dropped);
        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(4_u64);
        mock.expect_finalize().times(0);
        mock.expect_abort().times(1).returning(move |_, opts| {
            assert_bounded_never_retry(&opts);
            assert!(
                dropped_in_abort.load(Ordering::SeqCst),
                "in-flight segment task was not cancelled before abort"
            );
            Err(Error::io("abort rpc failed"))
        });

        let session = AsyncTestSession::new(mock, move |_, req, _| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            let started = Arc::clone(&started_clone);
            let flag = Arc::clone(&dropped_clone);
            if req.segment_number == 1 {
                Box::pin(async move {
                    let _guard = DropFlag(flag);
                    started.notify_one();
                    std::future::pending::<Result<Segment>>().await
                })
            } else {
                Box::pin(async move {
                    started.notified().await;
                    Err(permanent_error())
                })
            }
        });
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .with_max_concurrency(2)
            .send(b"0123456789ab")
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(write_calls.load(Ordering::SeqCst), 2);
        assert_eq!(err.status(), permanent_error().status());
        assert!(
            sibling_dropped.load(Ordering::SeqCst),
            "in-flight segment task was not cancelled during shutdown"
        );
    }

    #[tokio::test]
    async fn send_drains_sibling_failure_before_next_spawn() {
        // Arrange: 4 segments with `max_concurrency = 2`. Pause segments 1 and 2,
        // then complete both while `send_source` is not being polled so both sit
        // ready in `JoinSet`. After `join_next().await` pops segment 1's `Ok`,
        // `try_join_next()` must drain segment 2's error before slicing segment 3.
        struct RecordingSource {
            inner: BytesParallelUploadSource,
            slice_calls: Arc<AtomicUsize>,
        }

        impl ParallelUploadSource for RecordingSource {
            type SegmentSource = BytesSource;
            type Error = IoError;

            fn total_size(&self) -> u64 {
                self.inner.total_size()
            }

            fn slice(&self, offset: u64, len: u64) -> std::result::Result<BytesSource, IoError> {
                self.slice_calls.fetch_add(1, Ordering::SeqCst);
                self.inner.slice(offset, len)
            }
        }

        let slice_calls = Arc::new(AtomicUsize::new(0));
        let write_calls = Arc::new(AtomicUsize::new(0));
        let seg1_started = Arc::new(Notify::new());
        let seg2_started = Arc::new(Notify::new());
        let seg1_release = Arc::new(Notify::new());
        let seg2_release = Arc::new(Notify::new());
        let seg1_done = Arc::new(Notify::new());
        let seg2_done = Arc::new(Notify::new());

        let calls_clone = Arc::clone(&write_calls);
        let s1_start = Arc::clone(&seg1_started);
        let s2_start = Arc::clone(&seg2_started);
        let s1_rel = Arc::clone(&seg1_release);
        let s2_rel = Arc::clone(&seg2_release);
        let s1_done = Arc::clone(&seg1_done);
        let s2_done = Arc::clone(&seg2_done);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(4_u64);
        mock.expect_finalize().times(0);
        mock.expect_abort()
            .times(1)
            .returning(|_, _| Ok(AbortSessionResponse::new()));

        let session = AsyncTestSession::new(mock, move |_, req, _| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            let num = req.segment_number;
            let s1_start = Arc::clone(&s1_start);
            let s2_start = Arc::clone(&s2_start);
            let s1_rel = Arc::clone(&s1_rel);
            let s2_rel = Arc::clone(&s2_rel);
            let s1_done = Arc::clone(&s1_done);
            let s2_done = Arc::clone(&s2_done);
            Box::pin(async move {
                if num == 1 {
                    s1_start.notify_one();
                    s1_rel.notified().await;
                    s1_done.notify_one();
                    Ok(Segment::new().set_name("seg-1"))
                } else {
                    s2_start.notify_one();
                    s2_rel.notified().await;
                    s2_done.notify_one();
                    Err(permanent_error())
                }
            })
        });
        let client = storage_returning_session(session);
        let source = RecordingSource {
            inner: BytesParallelUploadSource::new(Bytes::from_static(b"0123456789abcdef")),
            slice_calls: Arc::clone(&slice_calls),
        };

        // Act: drive `send_source` until segments 1 and 2 are both in flight, then
        // complete segment 1 (`Ok`) and segment 2 (`Err`) before resuming `fut`.
        let mut fut = Box::pin(
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(2)
                .send_source(source),
        );
        tokio::select! {
            _ = &mut fut => panic!("send completed while segments 1 and 2 were parked"),
            _ = async {
                seg1_started.notified().await;
                seg2_started.notified().await;
            } => {}
        }
        seg1_release.notify_one();
        seg1_done.notified().await;
        seg2_release.notify_one();
        seg2_done.notified().await;
        let err = fut.await.unwrap_err();

        // Assert: segment 3 was never sliced or started.
        assert_eq!(slice_calls.load(Ordering::SeqCst), 2);
        assert_eq!(write_calls.load(Ordering::SeqCst), 2);
        assert_eq!(err.status(), permanent_error().status());
    }

    #[tokio::test]
    async fn send_propagates_current_tracing_span_to_segment_writes() -> anyhow::Result<()> {
        // Arrange: install a per-thread tracing subscriber and wrap `send()` in a parent span.
        let _guard = google_cloud_test_utils::test_layer::TestLayer::initialize();
        let parent_span = tracing::info_span!("caller_parallel_upload");
        let want_id = parent_span.id().expect("subscriber active");
        let seen_ids = Arc::new(Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen_ids);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(4_u64);
        mock.expect_finalize()
            .times(1)
            .returning(|_, _| Ok(Object::new().set_name(OBJECT)));
        mock.expect_abort().times(0);

        let session = AsyncTestSession::new(mock, move |_, req, _| {
            let seen = Arc::clone(&seen_clone);
            let num = req.segment_number;
            Box::pin(async move {
                seen.lock()
                    .expect("never poisoned")
                    .push(tracing::Span::current().id());
                Ok(Segment::new().set_name(format!("seg-{num}")))
            })
        });
        let client = storage_returning_session(session);

        // Act.
        let _obj = client
            .parallel_upload(BUCKET, OBJECT)
            .with_max_concurrency(2)
            .send(b"01234567")
            .instrument(parent_span)
            .await?;

        // Assert: every spawned segment task observed the caller's span.
        let ids = seen_ids.lock().expect("never poisoned");
        assert_eq!(*ids, vec![Some(want_id.clone()), Some(want_id)]);
        Ok(())
    }

    #[tokio::test]
    async fn send_finalize_failure_does_not_abort() {
        // Arrange.
        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(16_u64);
        session
            .expect_write_segment()
            .times(1)
            .returning(|_, _, _| Ok(Segment::new().set_name("seg-1")));
        session
            .expect_finalize()
            .times(1)
            .returning(|_, _| Err(permanent_error()));
        session.expect_abort().times(0);
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello")
            .await
            .unwrap_err();

        // Assert.
        assert_eq!(err.status(), permanent_error().status());
    }

    #[tokio::test]
    async fn send_worker_panic_aborts_and_returns_error() {
        // Arrange: panic inside the spawned worker future rather than synchronously during setup.
        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(16_u64);
        mock.expect_finalize().times(0);
        mock.expect_abort()
            .times(1)
            .returning(|_, _| Ok(AbortSessionResponse::new()));
        let session = AsyncTestSession::new(mock, |_, _, _| {
            Box::pin(async { panic!("simulated worker panic") })
        });
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello")
            .await
            .unwrap_err();

        // Assert.
        assert!(err.is_io(), "{err:?}");
    }

    #[tokio::test]
    async fn send_drop_cancels_in_flight_without_abort() -> anyhow::Result<()> {
        // Arrange: park segment 1 inside `write_segment` while holding a oneshot sender whose
        // drop signals task cancellation deterministically.
        let started = Arc::new(Notify::new());
        let (drop_tx, drop_rx) = tokio::sync::oneshot::channel::<()>();
        let drop_tx = Mutex::new(Some(drop_tx));
        let write_calls = Arc::new(AtomicUsize::new(0));
        let started_clone = Arc::clone(&started);
        let calls_clone = Arc::clone(&write_calls);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(4_u64);
        mock.expect_finalize().times(0);
        mock.expect_abort().times(0);

        let session = AsyncTestSession::new(mock, move |_, _, _| {
            calls_clone.fetch_add(1, Ordering::SeqCst);
            let started = Arc::clone(&started_clone);
            let guard = drop_tx.lock().expect("never poisoned").take();
            Box::pin(async move {
                let _guard = guard;
                started.notify_one();
                std::future::pending::<Result<Segment>>().await
            })
        });
        let client = storage_returning_session(session);

        // Act: poll `send` until segment 1 is in flight, then drop the upload future.
        let mut fut = Box::pin(
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(1)
                .send(b"01234567"),
        );
        tokio::select! {
            _ = &mut fut => panic!("send completed while segment 1 was parked"),
            _ = started.notified() => {}
        }
        drop(fut);

        // Assert: dropping `fut` cancels the spawned segment task without calling `abort`.
        assert!(
            tokio::time::timeout(Duration::from_secs(5), drop_rx)
                .await?
                .is_err()
        );
        assert_eq!(write_calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    fn assert_bounded_never_retry(opts: &RequestOptions) {
        let gax = opts.gax();
        let policy = gax.retry_policy().as_ref().expect("abort retry policy set");
        let state = RetryState::new(true).set_start(tokio::time::Instant::now().into_std());
        assert!(policy.on_error(&state, transient_error()).is_exhausted());
        let remaining = policy
            .remaining_time(&state)
            .expect("abort retry policy must set a time limit");
        assert!(
            remaining > Duration::ZERO && remaining <= ABORT_TIMEOUT,
            "{remaining:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn send_abort_timeout_preserves_original_error() {
        // Arrange: segment 1 fails and `abort()` hangs forever; verify the
        // timeout bounds cleanup and returns the original upload error.
        #[derive(Debug)]
        struct HangingAbortSession {
            abort_called: Arc<AtomicBool>,
        }

        impl crate::stub::ParallelUploadSession for HangingAbortSession {
            fn segment_size_bytes(&self) -> u64 {
                16
            }

            async fn write_segment(
                &self,
                _payload: SegmentPayload,
                _req: WriteSegmentRequest,
                _options: RequestOptions,
            ) -> Result<Segment> {
                Err(permanent_error())
            }

            async fn abort(
                &self,
                _req: AbortSessionRequest,
                options: RequestOptions,
            ) -> Result<AbortSessionResponse> {
                assert_bounded_never_retry(&options);
                self.abort_called.store(true, Ordering::SeqCst);
                std::future::pending().await
            }
        }

        let abort_called = Arc::new(AtomicBool::new(false));
        let client = storage_returning_session(HangingAbortSession {
            abort_called: Arc::clone(&abort_called),
        });
        let start = tokio::time::Instant::now();

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello")
            .await
            .unwrap_err();

        // Assert.
        assert!(abort_called.load(Ordering::SeqCst));
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        assert_eq!(err.status(), permanent_error().status());
    }

    #[tokio::test(start_paused = true)]
    async fn send_drops_source_before_finalize_and_abort() -> anyhow::Result<()> {
        // Arrange: track when the `ParallelUploadSource` is dropped and notify
        // in-flight segment tasks so they can observe the drop directly.
        struct DropNotify(Arc<AtomicBool>, Arc<Notify>);
        impl Drop for DropNotify {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
                self.1.notify_one();
            }
        }

        struct DropTrackingSource {
            inner: BytesParallelUploadSource,
            _guard: DropNotify,
        }

        impl ParallelUploadSource for DropTrackingSource {
            type SegmentSource = BytesSource;
            type Error = IoError;

            fn total_size(&self) -> u64 {
                self.inner.total_size()
            }

            fn slice(&self, offset: u64, len: u64) -> std::result::Result<BytesSource, IoError> {
                self.inner.slice(offset, len)
            }
        }

        // Act & Assert (success): source is dropped while `write_segment` is
        // still in flight, and stays dropped before `finalize()` runs.
        let dropped_ok = Arc::new(AtomicBool::new(false));
        let dropped_notify = Arc::new(Notify::new());
        let dropped_in_write = Arc::clone(&dropped_ok);
        let notify_in_write = Arc::clone(&dropped_notify);
        let dropped_in_finalize = Arc::clone(&dropped_ok);
        let mut ok_mock = MockSession::new();
        ok_mock.expect_segment_size_bytes().return_const(16_u64);
        ok_mock.expect_finalize().times(1).returning(move |_, _| {
            assert!(
                dropped_in_finalize.load(Ordering::SeqCst),
                "source must be dropped before finalize()"
            );
            Ok(Object::new().set_name(OBJECT))
        });
        ok_mock.expect_abort().times(0);
        let ok_session = AsyncTestSession::new(ok_mock, move |_, _, _| {
            let dropped = Arc::clone(&dropped_in_write);
            let notify = Arc::clone(&notify_in_write);
            Box::pin(async move {
                if !dropped.load(Ordering::SeqCst) {
                    notify.notified().await;
                }
                assert!(
                    dropped.load(Ordering::SeqCst),
                    "source must be dropped while write_segment is in flight"
                );
                Ok(Segment::new().set_name("seg-1"))
            })
        });
        let ok_client = storage_returning_session(ok_session);
        let ok_source = DropTrackingSource {
            inner: BytesParallelUploadSource::new(Bytes::from_static(b"hello")),
            _guard: DropNotify(dropped_ok, dropped_notify),
        };
        let obj = tokio::time::timeout(
            Duration::from_secs(5),
            ok_client
                .parallel_upload(BUCKET, OBJECT)
                .send_source(ok_source),
        )
        .await??;
        assert_eq!(obj.name, OBJECT);

        // Act & Assert (failure): source is dropped before `abort()` runs.
        let dropped_err = Arc::new(AtomicBool::new(false));
        let dropped_in_abort = Arc::clone(&dropped_err);
        let mut err_session = MockSession::new();
        err_session.expect_segment_size_bytes().return_const(16_u64);
        err_session
            .expect_write_segment()
            .times(1)
            .returning(|_, _, _| Err(permanent_error()));
        err_session.expect_finalize().times(0);
        err_session.expect_abort().times(1).returning(move |_, _| {
            assert!(
                dropped_in_abort.load(Ordering::SeqCst),
                "source must be dropped before abort()"
            );
            Ok(AbortSessionResponse::new())
        });
        let err_client = storage_returning_session(err_session);
        let err_source = DropTrackingSource {
            inner: BytesParallelUploadSource::new(Bytes::from_static(b"hello")),
            _guard: DropNotify(dropped_err, Arc::new(Notify::new())),
        };
        let err = err_client
            .parallel_upload(BUCKET, OBJECT)
            .send_source(err_source)
            .await
            .unwrap_err();
        assert_eq!(err.status(), permanent_error().status());
        Ok(())
    }
}
