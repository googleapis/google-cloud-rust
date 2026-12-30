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
use super::transport::ExpectedChecksumMismatch;
use crate::model::Object;
use crate::model_ext::Segment;
use crate::parallel_upload_session::ParallelUploadSession;
use crate::{Error, Result};
use google_cloud_gax::retry_policy::{NeverRetry, RetryPolicyExt};
use std::error::Error as _;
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

fn default_concurrency_for_cpus(cpus: usize) -> usize {
    (DEFAULT_CONCURRENCY_BASE + cpus / 2).min(DEFAULT_CONCURRENCY_MAX)
}

fn default_concurrency() -> usize {
    let cpus = std::thread::available_parallelism()
        .ok()
        .map(|n| n.get())
        .unwrap_or(1);
    default_concurrency_for_cpus(cpus)
}

fn effective_concurrency(configured: Option<usize>) -> usize {
    configured
        .map(|c| c.max(1))
        .unwrap_or_else(default_concurrency)
}

fn unpack_worker_result(res: std::result::Result<Result<Segment>, JoinError>) -> Result<()> {
    match res {
        Ok(Ok(_segment)) => Ok(()),
        Ok(Err(err)) => Err(err),
        Err(join_err) => Err(Error::io(join_err)),
    }
}

async fn abort_best_effort(session: &ParallelUploadSession) {
    let abort_policy = NeverRetry.with_time_limit(ABORT_TIMEOUT);
    match tokio::time::timeout(
        ABORT_TIMEOUT,
        session.abort().with_retry_policy(abort_policy).send(),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(abort_err)) => {
            tracing::debug!("best-effort abort of parallel upload session failed: {abort_err:?}");
        }
        Err(_) => {
            tracing::debug!("best-effort session abort timed out after {ABORT_TIMEOUT:?}");
        }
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
    /// validation, slicing, uploading a segment, or pre-finalization
    /// expected checksum verification fails, in-flight segment tasks (if any)
    /// are cancelled and a bounded, best-effort abort is issued without
    /// retries before returning the original error. Failures during the
    /// finalize RPC or a zero segment size do not abort the session:
    /// finalization may have already committed the object on the server, and a
    /// zero segment size indicates a malformed session response. Dropping the
    /// returned future cancels in-flight segment tasks without aborting the
    /// session.
    ///
    /// # Errors
    ///
    /// Returns an error if `payload` cannot be opened or read, if session
    /// creation fails, if the service returns a zero segment size, if the
    /// payload requires more than `i32::MAX` segments, if any segment upload
    /// fails, if the uploaded data does not match the checksum set via
    /// [`set_expected_crc32c`][Self::set_expected_crc32c], or if finalization
    /// fails.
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
        let concurrency = effective_concurrency(self.max_concurrency);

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
            abort_best_effort(&session).await;
            return Err(err);
        }

        match session.finalize().send().await {
            Ok(object) => Ok(object),
            Err(err) => {
                // Only abort when verification failed strictly before the
                // finalize RPC was sent; RPC failures may have already
                // committed the object on the server.
                if err
                    .source()
                    .and_then(|e| e.downcast_ref::<ExpectedChecksumMismatch>())
                    .is_some()
                {
                    abort_best_effort(&session).await;
                }
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::GaxRequestOptions;
    use super::super::mocks::{
        MockSession, MockStorageStub, MockStreamSender, MockTestClient, SharedMockClient,
    };
    use super::super::source::BytesParallelUploadSource;
    use super::super::tests::{
        BUCKET, OBJECT, ROUTING, SESSION, permanent_error, proto_session, segment_response,
        transient_error,
    };
    use super::super::transport::ParallelUploadSessionTransport;
    use super::*;
    use crate::client::Storage;
    use crate::google::storage::v2;
    use crate::model_ext::{
        AbortSessionRequest, AbortSessionResponse, CreateObjectWriteSessionRequest,
        FinalizeSessionRequest, WriteSegmentRequest,
    };
    use crate::parallel_upload_session::SegmentPayload;
    use crate::request_options::RequestOptions;
    use crate::streaming_source::BytesSource;
    use crate::streaming_source::tests::collect_mut;
    use bytes::Bytes;
    use gaxi::grpc::tonic::{Response as TonicResponse, Status as TonicStatus};
    use google_cloud_gax::error::rpc::Code;
    use google_cloud_gax::retry_state::RetryState;
    use std::collections::BTreeMap;
    use std::fmt;
    use std::io::{Error as IoError, ErrorKind};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};
    use test_case::test_case;
    use tokio::sync::{Barrier, Notify, mpsc};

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

    type CapturedSegments = Arc<Mutex<BTreeMap<u32, Vec<u8>>>>;

    fn capturing_session(
        seg_size: u64,
        want_segments: usize,
        check_options: fn(&RequestOptions),
    ) -> (AsyncTestSession, CapturedSegments) {
        let captured = Arc::new(Mutex::new(BTreeMap::new()));
        let captured_clone = Arc::clone(&captured);
        let captured_finalize = Arc::clone(&captured);

        let mut mock = MockSession::new();
        mock.expect_segment_size_bytes().return_const(seg_size);
        mock.expect_finalize().times(1).returning(move |_, opts| {
            check_options(&opts);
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
            check_options(&opts);
            let captured = Arc::clone(&captured_clone);
            let num = req.segment_number;
            Box::pin(async move {
                let bytes = collect_mut(&mut payload).await.expect("collect segment");
                let len = bytes.len() as i64;
                let previous = captured.lock().expect("never poisoned").insert(num, bytes);
                assert!(previous.is_none(), "duplicate segment {num}");
                Ok(Segment::new()
                    .set_name(format!("seg-{num}"))
                    .set_size_bytes(len))
            })
        });

        (session, captured)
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
        let (session, captured) = capturing_session(seg_size, want.len(), |opts| {
            assert_eq!(opts.user_agent.as_deref(), Some("test-agent"));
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

        let (session, captured) = capturing_session(4, 3, |_| {});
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

    #[test_case(1, 4 ; "single cpu floor")]
    #[test_case(2, 5 ; "two cpus")]
    #[test_case(8, 8 ; "eight cpus")]
    #[test_case(24, 16 ; "twenty four cpus hits cap")]
    #[test_case(64, 16 ; "high cpu count capped")]
    #[test_case(usize::MAX, 16 ; "usize max capped without overflow")]
    fn default_concurrency_for_cpus_bounds(cpus: usize, want: usize) {
        assert_eq!(default_concurrency_for_cpus(cpus), want);
    }

    #[test]
    fn default_concurrency_within_bounds() {
        let got = default_concurrency();
        let cpus = std::thread::available_parallelism()
            .ok()
            .map(|n| n.get())
            .unwrap_or(1);
        assert_eq!(got, default_concurrency_for_cpus(cpus));
        assert!((DEFAULT_CONCURRENCY_BASE..=DEFAULT_CONCURRENCY_MAX).contains(&got));
    }

    #[test_case(0, 1)]
    #[test_case(1, 1)]
    #[test_case(17, 17)]
    fn explicit_concurrency_limit(configured: usize, want: usize) {
        assert_eq!(effective_concurrency(Some(configured)), want);
    }

    #[test_case(0 ; "zero clamped to one")]
    #[test_case(1 ; "explicit bound one")]
    #[tokio::test]
    async fn send_serial_concurrency_limits(configured: usize) -> anyhow::Result<()> {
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

        // Act: bound the upload with a timeout so any yielding stall fails fast;
        // builder unit tests cover the `0` to `1` clamp directly.
        let obj = tokio::time::timeout(
            Duration::from_secs(5),
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(configured)
                .send(b"0123456789ab"),
        )
        .await??;

        // Assert.
        assert_eq!(obj.name, OBJECT);
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[test_case(None, None ; "default concurrency")]
    #[test_case(Some(2), Some(2) ; "explicit bound two")]
    #[test_case(Some(10), Some(6) ; "bound above total segments")]
    #[test_case(Some(usize::MAX), Some(17) ; "usize max exceeds default cap")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn send_enforces_max_concurrency(
        configured: Option<usize>,
        expected_cap: Option<usize>,
    ) -> anyhow::Result<()> {
        // Arrange: synchronize segments with a `Barrier` of size `expected_cap`
        // across exact waves to prove concurrent execution without sleeps.
        let expected_cap = expected_cap.unwrap_or_else(default_concurrency);
        let total_segments = if configured.is_some_and(|c| c > expected_cap) {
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
    #[test_case("does-not-exist.bin", ErrorKind::NotFound; "missing file")]
    #[test_case("", ErrorKind::InvalidInput; "directory")]
    #[tokio::test]
    async fn send_invalid_path_fails_before_create_session(
        path: &str,
        want: ErrorKind,
    ) -> anyhow::Result<()> {
        // Arrange: `create_object_write_session` must never be invoked.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(path);
        let mut storage = MockStorageStub::new();
        storage.expect_create_object_write_session().times(0);
        let client = Storage::from_stub(storage);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(path)
            .await
            .expect_err("invalid path should fail before session creation");

        // Assert.
        assert!(err.is_serialization(), "{err:?}");
        assert_eq!(
            err.source()
                .and_then(|e| e.downcast_ref::<IoError>())
                .map(IoError::kind),
            Some(want)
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

    #[test_case((i32::MAX as u64 + 1) * 4, 4; "one too many segments")]
    #[test_case(u64::MAX, 1; "maximum payload size")]
    #[tokio::test]
    async fn send_segment_count_overflow_aborts_and_returns_binding(
        total_size: u64,
        seg_size: u64,
    ) {
        // Arrange.
        let slices = Arc::new(Mutex::new(Vec::new()));
        let source = RecordingSizeSource {
            total_size,
            slices: Arc::clone(&slices),
        };
        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(seg_size);
        session.expect_write_segment().times(0);
        session.expect_finalize().times(0);
        session.expect_abort().times(1).returning(|_, opts| {
            assert_bounded_never_retry(&opts.gax());
            Ok(AbortSessionResponse::new())
        });
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send_source(source)
            .await
            .expect_err("segment count should exceed i32::MAX");

        // Assert.
        assert!(err.is_binding(), "{err:?}");
        assert!(slices.lock().expect("never poisoned").is_empty());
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

    #[test_case(b"0123456789ab", Err(Error::io("abort rpc failed")); "during dispatch")]
    #[test_case(b"01234567", Ok(AbortSessionResponse::new()); "during final drain")]
    #[tokio::test]
    async fn send_write_segment_failure_cancels_and_aborts_preserving_error(
        input: &'static [u8],
        abort_result: Result<AbortSessionResponse>,
    ) {
        // Arrange: park segment 1 until cancellation. With two slots, segment 2's error
        // surfaces while dispatching segment 3 or during the final drain for two segments.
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
        mock.expect_abort().times(1).return_once(move |_, opts| {
            assert_bounded_never_retry(&opts.gax());
            assert!(
                dropped_in_abort.load(Ordering::SeqCst),
                "in-flight segment task was not cancelled before abort"
            );
            abort_result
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
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(2)
                .send(input),
        )
        .await
        .expect("upload should fail fast")
        .expect_err("upload should return the segment error");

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

    fn assert_bounded_never_retry(gax: &GaxRequestOptions) {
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
                assert_bounded_never_retry(&options.gax());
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

    fn assert_custom_options(opts: &RequestOptions) {
        assert_eq!(opts.user_agent.as_deref(), Some("custom-agent"));
        assert_eq!(opts.quota_project.as_deref(), Some("quota-proj"));
    }

    #[tokio::test]
    async fn send_propagates_options_and_honors_server_segment_size() -> anyhow::Result<()> {
        // Arrange: request 1024 bytes but have the session assign 4 bytes.
        let (ok_session, captured) = capturing_session(4, 3, assert_custom_options);
        let mut ok_storage = MockStorageStub::new();
        ok_storage
            .expect_create_object_write_session()
            .times(1)
            .return_once(move |req, opts| {
                assert_eq!(req.preferred_segment_size_bytes, 1024);
                assert_custom_options(&opts);
                Ok(ParallelUploadSession::new(ok_session))
            });

        // Act.
        let obj = Storage::from_stub(ok_storage)
            .parallel_upload(BUCKET, OBJECT)
            .set_preferred_segment_size_bytes(1024)
            .with_user_agent("custom-agent")
            .with_quota_project("quota-proj")
            .send(b"0123456789")
            .await?;

        // Assert.
        assert_eq!(obj.name, OBJECT);
        let got = captured.lock().expect("never poisoned");
        assert_eq!(got.len(), 3);
        assert_eq!(got.get(&1).map(Vec::as_slice), Some(b"0123".as_slice()));
        assert_eq!(got.get(&2).map(Vec::as_slice), Some(b"4567".as_slice()));
        assert_eq!(got.get(&3).map(Vec::as_slice), Some(b"89".as_slice()));
        Ok(())
    }

    #[tokio::test]
    async fn send_propagates_options_to_abort() {
        // Arrange.
        let mut err_session = MockSession::new();
        err_session.expect_segment_size_bytes().return_const(16_u64);
        err_session
            .expect_write_segment()
            .times(1)
            .returning(|_, _, _| Err(permanent_error()));
        err_session.expect_finalize().times(0);
        err_session.expect_abort().times(1).returning(|_, opts| {
            assert_custom_options(&opts);
            assert_bounded_never_retry(&opts.gax());
            Ok(AbortSessionResponse::new())
        });
        let err_client = storage_returning_session(err_session);

        // Act.
        let err = err_client
            .parallel_upload(BUCKET, OBJECT)
            .with_user_agent("custom-agent")
            .with_quota_project("quota-proj")
            .send(b"hello")
            .await
            .expect_err("upload should fail on segment write error");

        // Assert.
        assert_eq!(err.status(), permanent_error().status());
    }

    #[tokio::test]
    async fn send_does_not_retry_transient_write_segment_error() {
        // Arrange: the orchestrator must invoke each segment's `write_segment`
        // once without wrapping it in an outer retry loop.
        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(16_u64);
        session
            .expect_write_segment()
            .times(1)
            .returning(|_, _, _| Err(transient_error()));
        session.expect_finalize().times(0);
        session
            .expect_abort()
            .times(1)
            .returning(|_, _| Ok(AbortSessionResponse::new()));
        let client = storage_returning_session(session);

        // Act.
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .send(b"hello")
            .await
            .expect_err("upload should fail without retrying transient error");

        // Assert.
        assert_eq!(err.status(), transient_error().status());
    }

    struct RecordingSizeSource {
        total_size: u64,
        slices: Arc<Mutex<Vec<(u64, u64)>>>,
    }

    impl ParallelUploadSource for RecordingSizeSource {
        type SegmentSource = BytesSource;
        type Error = IoError;

        fn total_size(&self) -> u64 {
            self.total_size
        }

        fn slice(&self, offset: u64, len: u64) -> std::result::Result<BytesSource, IoError> {
            self.slices
                .lock()
                .expect("never poisoned")
                .push((offset, len));
            Ok(BytesSource::new(Bytes::new()))
        }
    }

    #[tokio::test]
    async fn send_synthetic_large_64bit_offsets() -> anyhow::Result<()> {
        // Arrange: synthetic >5 GiB source with 2 GiB segments to exercise
        // 64-bit offset arithmetic without allocating memory or `as usize`.
        const GIB: u64 = 1_u64 << 30;
        const SEG_SIZE: u64 = 2 * GIB;
        const TOTAL_SIZE: u64 = 5 * GIB + 123;

        let slices = Arc::new(Mutex::new(Vec::new()));
        let segments = Arc::new(Mutex::new(Vec::new()));
        let segments_clone = Arc::clone(&segments);

        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(SEG_SIZE);
        session
            .expect_write_segment()
            .times(3)
            .returning(move |_, req, _| {
                segments_clone
                    .lock()
                    .expect("never poisoned")
                    .push(req.segment_number);
                Ok(Segment::new().set_name(format!("seg-{}", req.segment_number)))
            });
        session
            .expect_finalize()
            .times(1)
            .returning(|_, _| Ok(Object::new().set_name(OBJECT)));
        session.expect_abort().times(0);

        let client = storage_returning_session(session);
        let source = RecordingSizeSource {
            total_size: TOTAL_SIZE,
            slices: Arc::clone(&slices),
        };

        // Act.
        let obj = client
            .parallel_upload(BUCKET, OBJECT)
            .with_max_concurrency(2)
            .send_source(source)
            .await?;

        // Assert.
        assert_eq!(obj.name, OBJECT);
        assert_eq!(
            *slices.lock().expect("never poisoned"),
            vec![(0, 2 * GIB), (2 * GIB, 2 * GIB), (4 * GIB, GIB + 123)]
        );
        let mut got_nums = segments.lock().expect("never poisoned").clone();
        got_nums.sort_unstable();
        assert_eq!(got_nums, vec![1, 2, 3]);
        Ok(())
    }

    #[tokio::test]
    async fn send_u64_max_single_segment() -> anyhow::Result<()> {
        // Arrange: a single segment spanning the maximum representable size.
        let slices = Arc::new(Mutex::new(Vec::new()));
        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(u64::MAX);
        session
            .expect_write_segment()
            .times(1)
            .returning(|_, req, _| {
                assert_eq!(req.segment_number, 1);
                Ok(Segment::new().set_name("seg-1"))
            });
        session
            .expect_finalize()
            .times(1)
            .returning(|_, _| Ok(Object::new().set_name(OBJECT)));
        session.expect_abort().times(0);
        let obj = storage_returning_session(session)
            .parallel_upload(BUCKET, OBJECT)
            .send_source(RecordingSizeSource {
                total_size: u64::MAX,
                slices: Arc::clone(&slices),
            })
            .await?;
        assert_eq!(obj.name, OBJECT);
        assert_eq!(*slices.lock().expect("never poisoned"), vec![(0, u64::MAX)]);
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn send_empty_file() -> anyhow::Result<()> {
        // Arrange.
        let tmp = tempfile::NamedTempFile::new()?;
        let (session, captured) = capturing_session(8, 1, |_| {});

        // Act.
        let obj = storage_returning_session(session)
            .parallel_upload(BUCKET, OBJECT)
            .send(tmp.path())
            .await?;

        // Assert.
        assert_eq!(obj.size, 0);
        let got = captured.lock().expect("never poisoned");
        assert_eq!(got.len(), 1);
        assert_eq!(got.get(&1).map(Vec::as_slice), Some(b"".as_slice()));
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn send_multi_chunk_arc_file() -> anyhow::Result<()> {
        use std::io::Write as _;

        // Arrange: the first segment crosses the 2 MiB read boundary.
        const SEG_SIZE: usize = 2 * 1024 * 1024 + 4096;
        const TAIL_SIZE: usize = 4096;
        let data: Vec<u8> = (0..(SEG_SIZE + TAIL_SIZE))
            .map(|i| (i % 251) as u8)
            .collect();
        let mut large_tmp = tempfile::NamedTempFile::new()?;
        large_tmp.write_all(&data)?;
        large_tmp.flush()?;
        let arc_file = Arc::new(large_tmp.reopen()?);

        let (session, captured) = capturing_session(SEG_SIZE as u64, 2, |_| {});

        // Act.
        let obj = storage_returning_session(session)
            .parallel_upload(BUCKET, OBJECT)
            .with_max_concurrency(2)
            .send(arc_file)
            .await?;

        // Assert.
        assert_eq!(obj.size, (SEG_SIZE + TAIL_SIZE) as i64);
        let got = captured.lock().expect("never poisoned");
        assert_eq!(got.len(), 2);
        assert!(
            got.get(&1).map(Vec::as_slice) == Some(&data[..SEG_SIZE]),
            "first segment differs"
        );
        assert!(
            got.get(&2).map(Vec::as_slice) == Some(&data[SEG_SIZE..]),
            "tail segment differs"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct TransportStorageStub {
        client: SharedMockClient,
    }

    impl crate::stub::Storage for TransportStorageStub {
        async fn create_object_write_session(
            &self,
            request: CreateObjectWriteSessionRequest,
            options: RequestOptions,
        ) -> Result<ParallelUploadSession> {
            let transport =
                ParallelUploadSessionTransport::create(self.client.clone(), request, &options)
                    .await?;
            Ok(ParallelUploadSession::new(transport))
        }
    }

    fn storage_over_transport(mock: MockTestClient) -> Storage<TransportStorageStub> {
        Storage::from_stub(TransportStorageStub {
            client: SharedMockClient::new(mock),
        })
    }

    async fn read_wire_segment(
        rx: &mut mpsc::Receiver<v2::BidiWriteSegmentRequest>,
    ) -> Option<(u32, Vec<u8>)> {
        let mut seg_num = None;
        let mut buf = Vec::new();
        let mut finished = false;
        let prefix = format!("{SESSION}/segments/");
        while let Some(req) = rx.recv().await {
            if !req.name.is_empty() {
                let suffix = req
                    .name
                    .strip_prefix(&prefix)
                    .expect("valid segment resource name");
                seg_num = Some(suffix.parse::<u32>().expect("numeric segment number"));
            }
            if let Some(data) = req.checksummed_data {
                buf.extend_from_slice(&data.content);
            }
            if req.finish_write {
                finished = true;
                break;
            }
        }
        finished.then(|| (seg_num.expect("first message sets segment name"), buf))
    }

    #[tokio::test]
    async fn send_wire_lifecycle_out_of_order_completion() -> anyhow::Result<()> {
        // Arrange: drive `ParallelUpload::send` through `ParallelUploadSessionTransport`
        // over `SharedMockClient`. With `max_concurrency = 2`, hold segment 1 until
        // segment 3 reaches the mock so only segment 2 completing out of order can
        // free a slot for segment 3.
        let captured = Arc::new(Mutex::new(BTreeMap::new()));
        let captured_clone = Arc::clone(&captured);
        let seg3_seen = Arc::new(Notify::new());
        let seg3_clone = Arc::clone(&seg3_seen);

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(|_, _, req, _, _, routing| {
                assert_eq!(routing, ROUTING);
                let resource = req
                    .object_write_session_spec
                    .expect("spec set")
                    .resource
                    .expect("resource set");
                assert_eq!(resource.bucket, BUCKET);
                assert_eq!(resource.name, OBJECT);
                Ok(TonicResponse::new(proto_session(4)))
            });
        mock.expect_bidi_write_segment()
            .times(3)
            .returning(move |_, _, mut rx, _, _, routing| {
                assert_eq!(routing, ROUTING);
                let captured = Arc::clone(&captured_clone);
                let seg3_seen = Arc::clone(&seg3_clone);
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    if let Some((num, bytes)) = read_wire_segment(&mut rx).await {
                        let response =
                            segment_response(num, bytes.len() as i64, crc32c::crc32c(&bytes));
                        captured.lock().expect("never poisoned").insert(num, bytes);
                        if num == 3 {
                            seg3_seen.notify_one();
                        } else if num == 1 {
                            seg3_seen.notified().await;
                        }
                        let _ = resp_tx.send(Ok(response)).await;
                    }
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session()
            .times(1)
            .return_once(|_, _, req, _, _, routing| {
                assert_eq!(routing, ROUTING);
                assert_eq!(req.name, SESSION);
                assert_eq!(req.total_segment_count, 3);
                assert_eq!(
                    req.final_object_checksums.as_ref().and_then(|c| c.crc32c),
                    Some(crc32c::crc32c(b"0123456789"))
                );
                Ok(TonicResponse::new(v2::Object {
                    bucket: BUCKET.to_string(),
                    name: OBJECT.to_string(),
                    size: 10,
                    ..v2::Object::default()
                }))
            });
        mock.expect_abort_object_write_session().times(0);

        let client = storage_over_transport(mock);

        // Act.
        let obj = tokio::time::timeout(
            Duration::from_secs(5),
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(2)
                .send(b"0123456789"),
        )
        .await??;

        // Assert.
        assert_eq!(obj.bucket, BUCKET);
        assert_eq!(obj.name, OBJECT);
        assert_eq!(obj.size, 10);
        let got = captured.lock().expect("never poisoned");
        assert_eq!(got.len(), 3);
        assert_eq!(got.get(&1).map(Vec::as_slice), Some(b"0123".as_slice()));
        assert_eq!(got.get(&2).map(Vec::as_slice), Some(b"4567".as_slice()));
        assert_eq!(got.get(&3).map(Vec::as_slice), Some(b"89".as_slice()));
        Ok(())
    }

    #[tokio::test]
    async fn send_wire_lifecycle_failure_aborts_session() {
        // Arrange: segment 2 fails with `PermissionDenied` on the wire while
        // segment 1 stays open, triggering `AbortObjectWriteSessionRequest`.
        let seg1_received = Arc::new(Notify::new());
        let seg1_clone = Arc::clone(&seg1_received);
        let seg1_sender = Arc::new(OnceLock::<MockStreamSender>::new());
        let sender_in_write = Arc::clone(&seg1_sender);

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(|_, _, _, _, _, routing| {
                assert_eq!(routing, ROUTING);
                Ok(TonicResponse::new(proto_session(4)))
            });
        mock.expect_bidi_write_segment()
            .times(2)
            .returning(move |_, _, mut rx, _, _, routing| {
                assert_eq!(routing, ROUTING);
                let seg1_notify = Arc::clone(&seg1_clone);
                let sender = Arc::clone(&sender_in_write);
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    if let Some((num, _)) = read_wire_segment(&mut rx).await {
                        if num == 1 {
                            // Keep the stream open until the client cancels it.
                            sender.set(resp_tx).expect("one stream for segment 1");
                            seg1_notify.notify_one();
                        } else {
                            seg1_notify.notified().await;
                            let _ = resp_tx
                                .send(Err(TonicStatus::permission_denied("denied")))
                                .await;
                        }
                    }
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session().times(0);
        mock.expect_abort_object_write_session()
            .times(1)
            .return_once(move |_, _, req, options, _, routing| {
                let resp_tx = seg1_sender.get().expect("segment 1 started");
                assert!(resp_tx.is_closed(), "segment 1 still open at abort");
                assert_bounded_never_retry(&options);
                assert_eq!(routing, ROUTING);
                assert_eq!(req.name, SESSION);
                Ok(TonicResponse::new(()))
            });

        let client = storage_over_transport(mock);

        // Act.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(2)
                .send(b"0123456789"),
        )
        .await
        .expect("upload should fail fast")
        .expect_err("upload should return wire permission denied error");

        // Assert.
        assert_eq!(err.status().map(|s| s.code), Some(Code::PermissionDenied));
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn send_write_only_file_aborts_session() -> anyhow::Result<()> {
        use std::io::Write as _;

        // Arrange: metadata succeeds, but reading the first segment fails.
        let mut tmp = tempfile::NamedTempFile::new()?;
        tmp.write_all(b"hello")?;
        tmp.flush()?;
        let write_only = std::fs::OpenOptions::new().write(true).open(tmp.path())?;

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(|_, _, _, _, _, _| Ok(TonicResponse::new(proto_session(8))));
        // The local read failure may complete before `try_join!` polls `recv`,
        // so opening `bidi_write_segment` is optional for this failing segment.
        mock.expect_bidi_write_segment()
            .times(0..=1)
            .returning(|_, _, mut rx, _, _, _| {
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    let _ = read_wire_segment(&mut rx).await;
                    // Keep `resp_tx` open until `try_join!` cancels the receiver
                    // so the local `Error::ser` wins deterministically.
                    resp_tx.closed().await;
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session().times(0);
        mock.expect_abort_object_write_session()
            .times(1)
            .return_once(|_, _, req, _, _, routing| {
                assert_eq!(req.name, SESSION);
                assert_eq!(routing, ROUTING);
                Ok(TonicResponse::new(()))
            });
        let client = storage_over_transport(mock);

        // Act.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            client.parallel_upload(BUCKET, OBJECT).send(write_only),
        )
        .await
        .expect("write-only file upload should fail fast")
        .expect_err("write-only file payload should fail on segment read");

        // Assert.
        assert!(err.is_serialization(), "{err:?}");
        assert!(
            err.source()
                .and_then(|e| e.downcast_ref::<IoError>())
                .is_some(),
            "{err:?}"
        );

        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn send_truncated_file_aborts_session() -> anyhow::Result<()> {
        use std::io::Write as _;

        // Arrange: truncate after resolving the size so segment 2 fails.
        let mut tmp = tempfile::NamedTempFile::new()?;
        tmp.write_all(b"0123456789")?;
        tmp.flush()?;
        let trunc_handle = std::fs::OpenOptions::new().write(true).open(tmp.path())?;
        let trunc_completed = Arc::new(Mutex::new(BTreeMap::new()));
        let trunc_completed_clone = Arc::clone(&trunc_completed);

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(move |_, _, _, _, _, _| {
                // Truncate strictly after `Payload::resolve()` recorded 10 bytes
                // and strictly before segment writes start.
                trunc_handle.set_len(4).expect("truncate file");
                Ok(TonicResponse::new(proto_session(4)))
            });
        // Segment 1 always opens a stream and completes; segment 2's read error
        // may complete before `try_join!` polls `recv`, making its stream optional.
        mock.expect_bidi_write_segment()
            .times(1..=2)
            .returning(move |_, _, mut rx, _, _, _| {
                let completed = Arc::clone(&trunc_completed_clone);
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    if let Some((num, bytes)) = read_wire_segment(&mut rx).await {
                        let response =
                            segment_response(num, bytes.len() as i64, crc32c::crc32c(&bytes));
                        completed.lock().expect("never poisoned").insert(num, bytes);
                        let _ = resp_tx.send(Ok(response)).await;
                    } else {
                        resp_tx.closed().await;
                    }
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session().times(0);
        mock.expect_abort_object_write_session()
            .times(1)
            .return_once(|_, _, req, _, _, routing| {
                assert_eq!(req.name, SESSION);
                assert_eq!(routing, ROUTING);
                Ok(TonicResponse::new(()))
            });
        let client = storage_over_transport(mock);

        // Act.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            client
                .parallel_upload(BUCKET, OBJECT)
                .with_max_concurrency(1)
                .send(tmp.path()),
        )
        .await
        .expect("truncated file upload should fail fast")
        .expect_err("truncated file payload should fail with unexpected EOF");

        // Assert.
        assert!(err.is_serialization(), "{err:?}");
        assert_eq!(
            err.source()
                .and_then(|e| e.downcast_ref::<IoError>())
                .map(IoError::kind),
            Some(ErrorKind::UnexpectedEof)
        );
        let got_trunc = trunc_completed.lock().expect("never poisoned");
        assert_eq!(got_trunc.len(), 1);
        assert_eq!(
            got_trunc.get(&1).map(Vec::as_slice),
            Some(b"0123".as_slice())
        );
        Ok(())
    }

    #[test_case(0x1234_5678; "non-zero checksum")]
    #[test_case(0; "explicit zero checksum")]
    #[tokio::test]
    async fn send_forwards_expected_crc32c(expected_crc: u32) -> anyhow::Result<()> {
        let mut session = MockSession::new();
        session.expect_segment_size_bytes().return_const(16_u64);
        session
            .expect_write_segment()
            .times(1)
            .returning(|_, _, _| Ok(Segment::new().set_name("seg-1")));
        session
            .expect_finalize()
            .times(1)
            .withf(move |req, _| {
                req == &FinalizeSessionRequest::new().set_expected_crc32c(expected_crc)
            })
            .returning(|_, _| Ok(Object::new().set_bucket(BUCKET).set_name(OBJECT)));
        session.expect_abort().times(0);
        let client = storage_returning_session(session);

        let fut = client
            .parallel_upload(BUCKET, OBJECT)
            .set_expected_crc32c(expected_crc)
            .send(b"hello");
        assert_send(&fut);
        assert_static(&fut);

        let object = fut.await?;
        assert_eq!(object.bucket, BUCKET);
        assert_eq!(object.name, OBJECT);
        Ok(())
    }

    #[tokio::test]
    async fn send_wire_expected_crc32c_match() -> anyhow::Result<()> {
        let payload = b"0123456789";
        let full_crc = crc32c::crc32c(payload);

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(|_, _, _, _, _, _| Ok(TonicResponse::new(proto_session(4))));
        mock.expect_bidi_write_segment()
            .times(3)
            .returning(|_, _, mut rx, _, _, _| {
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    if let Some((num, bytes)) = read_wire_segment(&mut rx).await {
                        let response =
                            segment_response(num, bytes.len() as i64, crc32c::crc32c(&bytes));
                        let _ = resp_tx.send(Ok(response)).await;
                    }
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session()
            .times(1)
            .return_once(move |_, _, req, _, _, _| {
                assert_eq!(
                    req.final_object_checksums.as_ref().and_then(|c| c.crc32c),
                    Some(full_crc)
                );
                Ok(TonicResponse::new(v2::Object {
                    bucket: BUCKET.to_string(),
                    name: OBJECT.to_string(),
                    size: payload.len() as i64,
                    checksums: Some(v2::ObjectChecksums {
                        crc32c: Some(full_crc),
                        ..v2::ObjectChecksums::default()
                    }),
                    ..v2::Object::default()
                }))
            });
        mock.expect_abort_object_write_session().times(0);

        let client = storage_over_transport(mock);
        let obj = client
            .parallel_upload(BUCKET, OBJECT)
            .set_expected_crc32c(full_crc)
            .send(payload)
            .await?;
        assert_eq!(obj.size, payload.len() as i64);
        assert_eq!(
            obj.checksums.as_ref().and_then(|c| c.crc32c),
            Some(full_crc)
        );
        Ok(())
    }

    #[test_case(crc32c::crc32c(b"0123456789") ^ 1, true; "mismatch with abort succeeding")]
    #[test_case(0, true; "explicit zero mismatch with abort succeeding")]
    #[test_case(crc32c::crc32c(b"0123456789") ^ 1, false; "mismatch with abort failing")]
    #[tokio::test]
    async fn send_wire_expected_crc32c_mismatch_aborts_session(
        expected_crc: u32,
        abort_succeeds: bool,
    ) {
        let payload = b"0123456789";
        let full_crc = crc32c::crc32c(payload);

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(|_, _, _, _, _, _| Ok(TonicResponse::new(proto_session(4))));
        mock.expect_bidi_write_segment()
            .times(3)
            .returning(|_, _, mut rx, _, _, _| {
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    if let Some((num, bytes)) = read_wire_segment(&mut rx).await {
                        let response =
                            segment_response(num, bytes.len() as i64, crc32c::crc32c(&bytes));
                        let _ = resp_tx.send(Ok(response)).await;
                    }
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session().times(0);
        mock.expect_abort_object_write_session()
            .times(1)
            .return_once(move |_, _, req, options, _, routing| {
                assert_bounded_never_retry(&options);
                assert_eq!(routing, ROUTING);
                assert_eq!(req.name, SESSION);
                if abort_succeeds {
                    Ok(TonicResponse::new(()))
                } else {
                    Err(permanent_error())
                }
            });

        let client = storage_over_transport(mock);
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .set_expected_crc32c(expected_crc)
            .send(payload)
            .await
            .unwrap_err();
        assert!(err.is_serialization(), "{err:?}");
        assert_eq!(
            err.source()
                .and_then(|e| e.downcast_ref::<ExpectedChecksumMismatch>()),
            Some(&ExpectedChecksumMismatch {
                computed: full_crc,
                expected: expected_crc,
            }),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn send_wire_post_finalize_checksum_mismatch_does_not_abort() {
        use crate::error::{ChecksumMismatch, WriteError};

        let payload = b"0123456789";
        let full_crc = crc32c::crc32c(payload);
        let bad_server_crc = full_crc ^ 1;

        let mut mock = MockTestClient::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(|_, _, _, _, _, _| Ok(TonicResponse::new(proto_session(4))));
        mock.expect_bidi_write_segment()
            .times(3)
            .returning(|_, _, mut rx, _, _, _| {
                let (resp_tx, resp_rx) = mpsc::channel(1);
                tokio::spawn(async move {
                    if let Some((num, bytes)) = read_wire_segment(&mut rx).await {
                        let response =
                            segment_response(num, bytes.len() as i64, crc32c::crc32c(&bytes));
                        let _ = resp_tx.send(Ok(response)).await;
                    }
                });
                Ok(Ok(TonicResponse::new(resp_rx)))
            });
        mock.expect_finalize_object_write_session()
            .times(1)
            .return_once(move |_, _, _, _, _, _| {
                Ok(TonicResponse::new(v2::Object {
                    bucket: BUCKET.to_string(),
                    name: OBJECT.to_string(),
                    size: payload.len() as i64,
                    checksums: Some(v2::ObjectChecksums {
                        crc32c: Some(bad_server_crc),
                        ..v2::ObjectChecksums::default()
                    }),
                    ..v2::Object::default()
                }))
            });
        mock.expect_abort_object_write_session().times(0);

        let client = storage_over_transport(mock);
        let err = client
            .parallel_upload(BUCKET, OBJECT)
            .set_expected_crc32c(full_crc)
            .send(payload)
            .await
            .unwrap_err();
        assert!(err.is_serialization(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<WriteError>());
        assert!(
            matches!(
                source,
                Some(WriteError::ChecksumMismatch {
                    mismatch: ChecksumMismatch::Crc32c { got, want },
                    ..
                }) if *got == bad_server_crc && *want == full_crc
            ),
            "{err:?}"
        );
    }
}
