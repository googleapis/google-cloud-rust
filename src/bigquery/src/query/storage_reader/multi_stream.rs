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

use super::session::ReadSessionInfo;
use super::single_stream::SingleStreamReader;
use crate::RequestOptions;
use crate::client::Read as ReadClient;
use crate::error::RowError;
use crate::query::arrow::RecordBatchSource;
use arrow::record_batch::RecordBatch;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Maximum number of Storage Read API streams requested and read concurrently.
pub(super) const MAX_CONCURRENT_STREAMS: usize = 16;

/// Maximum number of decoded Arrow [`RecordBatch`]es buffered in the channel.
const MAX_BUFFERED_BATCHES: usize = 8;

/// Reads Arrow [`RecordBatch`]es concurrently from a [`ReadSessionInfo`]'s streams.
///
/// Worker tasks push decoded batches into a bounded channel for backpressure and
/// are aborted automatically when [`MultiStreamReader`] is dropped or encounters
/// an error.
#[derive(Debug)]
pub(crate) struct MultiStreamReader {
    rx: mpsc::Receiver<Result<RecordBatch, RowError>>,
    tasks: JoinSet<()>,
    completed: bool,
}

impl MultiStreamReader {
    pub(crate) fn open(
        read_client: Arc<ReadClient>,
        session: ReadSessionInfo,
        options: RequestOptions,
    ) -> Self {
        Self::with_concurrency(read_client, session, options, MAX_CONCURRENT_STREAMS)
    }

    fn with_concurrency(
        read_client: Arc<ReadClient>,
        session: ReadSessionInfo,
        options: RequestOptions,
        max_concurrency: usize,
    ) -> Self {
        let worker_count = session.streams.len().min(max_concurrency.max(1));
        if worker_count == 0 {
            let (_tx, rx) = mpsc::channel(1);
            return Self {
                rx,
                tasks: JoinSet::new(),
                completed: true,
            };
        }

        let channel_capacity = worker_count.clamp(1, MAX_BUFFERED_BATCHES);
        let (tx, rx) = mpsc::channel(channel_capacity);
        let queue = Arc::new(Mutex::new(VecDeque::from(session.streams)));
        let session_schema = session.arrow_schema;
        let options = Arc::new(options);

        let mut tasks = JoinSet::new();
        for _ in 0..worker_count {
            let read_client = Arc::clone(&read_client);
            let queue = Arc::clone(&queue);
            let session_schema = session_schema.clone();
            let options = Arc::clone(&options);
            let tx = tx.clone();

            tasks.spawn(async move {
                loop {
                    if tx.is_closed() {
                        break;
                    }
                    let stream_name = {
                        let mut guard = queue.lock().unwrap_or_else(|e| e.into_inner());
                        guard.pop_front()
                    };
                    let Some(stream_name) = stream_name else {
                        break;
                    };

                    if let Err(err) = forward_stream(
                        &read_client,
                        stream_name,
                        session_schema.as_ref(),
                        &options,
                        &tx,
                    )
                    .await
                    {
                        let _ = tx.send(Err(err)).await;
                        break;
                    }
                }
            });
        }

        Self {
            rx,
            tasks,
            completed: false,
        }
    }
}

/// Opens a single `ReadRows` stream and forwards decoded [`RecordBatch`]es into
/// `tx`, stopping early if the receiver is dropped or closed.
async fn forward_stream(
    read_client: &ReadClient,
    stream_name: String,
    session_schema: Option<&bytes::Bytes>,
    options: &RequestOptions,
    tx: &mpsc::Sender<Result<RecordBatch, RowError>>,
) -> Result<(), RowError> {
    let mut reader =
        SingleStreamReader::open(read_client, stream_name, session_schema, options.clone())?;
    while let Some(batch) = reader.next_record_batch().await? {
        if tx.send(Ok(batch)).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

impl RecordBatchSource for MultiStreamReader {
    async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>, RowError> {
        if self.completed {
            return Ok(None);
        }

        match self.rx.recv().await {
            Some(Ok(batch)) => Ok(Some(batch)),
            Some(Err(err)) => {
                self.completed = true;
                self.tasks.abort_all();
                self.rx.close();
                Err(err)
            }
            None => {
                while let Some(res) = self.tasks.join_next().await {
                    if let Err(err) = res
                        && err.is_panic()
                    {
                        self.completed = true;
                        return Err(RowError::InvalidRowFormat(format!(
                            "storage read stream worker panicked: {err}"
                        )));
                    }
                }
                self.completed = true;
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{
        ArrowRecordBatch, ArrowSchema, ReadRowsResponse, read_rows_response::Rows,
        read_rows_response::Schema as ReadRowsResponseSchema,
    };
    use crate::query::storage_reader::tests::{TestResult, encode_int64_schema_and_batch};
    use crate::query::tests::MockRead;
    use arrow::array::Int64Array;
    use google_cloud_gax::error::Error as GaxError;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::streaming::ResponseStream;
    use std::time::Duration;
    use tokio::sync::oneshot;

    #[test]
    fn test_multi_stream_reader_is_send() {
        fn assert_send<T: Send>(_: T) {}

        static_assertions::assert_impl_all!(MultiStreamReader: Send);

        let _check_futures = |multi: &mut MultiStreamReader| {
            assert_send(multi.next_record_batch());
        };
    }

    #[tokio::test]
    async fn test_multi_stream_reader_zero_streams_completes_immediately() -> TestResult {
        let mut mock_read = MockRead::new();
        mock_read.expect_read_rows().never();

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec![],
            arrow_schema: None,
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        assert!(reader.next_record_batch().await?.is_none());
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[test_case::test_case(1, true; "single stream with session schema")]
    #[test_case::test_case(3, true; "multiple streams with session schema")]
    #[test_case::test_case(2, false; "multiple streams with inline stream schema")]
    #[tokio::test]
    async fn test_multi_stream_reader_reads_all_streams(
        stream_count: usize,
        schema_in_session: bool,
    ) -> TestResult {
        let (schema_bytes, _) = encode_int64_schema_and_batch(vec![])?;
        let mut batches_by_stream = std::collections::HashMap::new();
        let mut stream_names = Vec::new();
        let mut expected_values = Vec::new();

        for i in 0..stream_count {
            let name = format!("sessions/s1/streams/{i}");
            let base = (i as i64) * 10;
            let values = vec![base + 1, base + 2];
            expected_values.extend_from_slice(&values);
            let (_, batch_bytes) = encode_int64_schema_and_batch(values)?;
            batches_by_stream.insert(name.clone(), batch_bytes);
            stream_names.push(name);
        }

        let schema_for_mock = schema_bytes.clone();
        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(stream_count)
            .returning(move |req, opts| {
                assert_eq!(req.offset, 0);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                let batch_bytes = batches_by_stream
                    .get(&req.read_stream)
                    .expect("unexpected stream name")
                    .clone();
                let (tx, rx) = mpsc::channel(2);
                if !schema_in_session {
                    tx.try_send(Ok(ReadRowsResponse::default().set_schema(
                        ReadRowsResponseSchema::ArrowSchema(Box::new(
                            ArrowSchema::default().set_serialized_schema(schema_for_mock.clone()),
                        )),
                    )))
                    .expect("channel has capacity");
                }
                tx.try_send(Ok(ReadRowsResponse::default().set_rows(
                    Rows::ArrowRecordBatch(Box::new(
                        ArrowRecordBatch::default().set_serialized_record_batch(batch_bytes),
                    )),
                )))
                .expect("channel has capacity");
                Ok(ResponseStream::from(rx))
            });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: stream_names,
            arrow_schema: schema_in_session.then_some(schema_bytes),
        };
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");

        let mut reader = MultiStreamReader::open(read_client, session, options);
        let mut got_values: Vec<i64> = Vec::new();
        while let Some(batch) = reader.next_record_batch().await? {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column");
            got_values.extend_from_slice(col.values());
        }
        got_values.sort_unstable();
        expected_values.sort_unstable();
        assert_eq!(got_values, expected_values);
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_respects_concurrency_limit() -> TestResult {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (schema_bytes, batch_bytes) = encode_int64_schema_and_batch(vec![42])?;
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let active_for_mock = Arc::clone(&active);
        let peak_for_mock = Arc::clone(&peak);
        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(4)
            .returning(move |_, _| {
                let current = active_for_mock.fetch_add(1, Ordering::SeqCst) + 1;
                peak_for_mock.fetch_max(current, Ordering::SeqCst);

                let (tx, rx) = mpsc::channel(1);
                let batch = batch_bytes.clone();
                let active_done = Arc::clone(&active_for_mock);
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    let _ = tx
                        .send(Ok(ReadRowsResponse::default().set_rows(
                            Rows::ArrowRecordBatch(Box::new(
                                ArrowRecordBatch::default().set_serialized_record_batch(batch),
                            )),
                        )))
                        .await;
                    active_done.fetch_sub(1, Ordering::SeqCst);
                });
                Ok(ResponseStream::from(rx))
            });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: (0..4).map(|i| format!("sessions/s1/streams/{i}")).collect(),
            arrow_schema: Some(schema_bytes),
        };
        let mut reader =
            MultiStreamReader::with_concurrency(read_client, session, RequestOptions::default(), 2);

        let mut total_rows = 0;
        while let Some(batch) = reader.next_record_batch().await? {
            total_rows += batch.num_rows();
        }
        assert_eq!(total_rows, 4);
        assert!(peak.load(Ordering::SeqCst) <= 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_propagates_open_rpc_error() -> TestResult {
        let (schema_bytes, _) = encode_int64_schema_and_batch(vec![])?;

        let mut mock_read = MockRead::new();
        mock_read.expect_read_rows().times(1).returning(|_, _| {
            Err(GaxError::service(
                Status::default()
                    .set_code(Code::PermissionDenied)
                    .set_message("stream failed"),
            ))
        });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec!["sessions/s1/streams/0".to_string()],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let err = reader
            .next_record_batch()
            .await
            .expect_err("should surface open RPC error");
        assert!(matches!(err, RowError::Rpc { .. }), "{err:?}");
        assert!(err.to_string().contains("stream failed"));
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_propagates_stream_rpc_error() -> TestResult {
        let (schema_bytes, _) = encode_int64_schema_and_batch(vec![])?;

        let mut mock_read = MockRead::new();
        mock_read.expect_read_rows().times(1).returning(|_, _| {
            let (tx, rx) = mpsc::channel(1);
            tx.try_send(Err(GaxError::service(
                Status::default()
                    .set_code(Code::PermissionDenied)
                    .set_message("stream failed"),
            )))
            .expect("channel has capacity");
            Ok(ResponseStream::from(rx))
        });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec!["sessions/s1/streams/0".to_string()],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let err = reader
            .next_record_batch()
            .await
            .expect_err("should surface mid-stream RPC error");
        assert!(matches!(err, RowError::Rpc { .. }), "{err:?}");
        assert!(err.to_string().contains("stream failed"));
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_propagates_decode_error() -> TestResult {
        let (schema_bytes, _) = encode_int64_schema_and_batch(vec![])?;

        let mut mock_read = MockRead::new();
        mock_read.expect_read_rows().times(1).returning(|_, _| {
            let (tx, rx) = mpsc::channel(1);
            tx.try_send(Ok(ReadRowsResponse::default().set_rows(
                Rows::ArrowRecordBatch(Box::new(
                    ArrowRecordBatch::default().set_serialized_record_batch(
                        bytes::Bytes::from_static(b"\xff\xff\xff\xff\x08\x00\x00\x00invalid_batch"),
                    ),
                )),
            )))
            .expect("channel has capacity");
            Ok(ResponseStream::from(rx))
        });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec!["sessions/s1/streams/0".to_string()],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let err = reader
            .next_record_batch()
            .await
            .expect_err("should surface decode error");
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_aborts_sibling_streams_on_error() -> TestResult {
        let (schema_bytes, _) = encode_int64_schema_and_batch(vec![])?;
        let (sibling_tx, sibling_rx) = mpsc::channel(1);
        let sibling_rx = Mutex::new(Some(sibling_rx));
        let sibling_opened = Arc::new(tokio::sync::Notify::new());
        let opened_for_mock = Arc::clone(&sibling_opened);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(2)
            .returning(move |req, _| {
                if req.read_stream.ends_with("/0") {
                    let rx = sibling_rx
                        .lock()
                        .unwrap()
                        .take()
                        .expect("sibling stream opened once");
                    opened_for_mock.notify_one();
                    return Ok(ResponseStream::from(rx));
                }

                let (err_tx, err_rx) = mpsc::channel(1);
                let opened = Arc::clone(&opened_for_mock);
                tokio::spawn(async move {
                    opened.notified().await;
                    let _ = err_tx
                        .send(Err(GaxError::service(
                            Status::default()
                                .set_code(Code::PermissionDenied)
                                .set_message("sibling error"),
                        )))
                        .await;
                });
                Ok(ResponseStream::from(err_rx))
            });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec![
                "sessions/s1/streams/0".to_string(),
                "sessions/s1/streams/1".to_string(),
            ],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let err = reader
            .next_record_batch()
            .await
            .expect_err("should surface stream error");
        assert!(matches!(err, RowError::Rpc { .. }), "{err:?}");

        // The sibling stream worker must be aborted and drop its receiver.
        tokio::time::timeout(std::time::Duration::from_secs(2), sibling_tx.closed()).await?;
        assert!(sibling_tx.is_closed());
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_cancels_tasks_on_drop() -> TestResult {
        let (schema_bytes, batch_bytes) = encode_int64_schema_and_batch(vec![1, 2])?;
        let (stream_tx, stream_rx) = mpsc::channel(2);
        stream_tx
            .send(Ok(ReadRowsResponse::default().set_rows(
                Rows::ArrowRecordBatch(Box::new(
                    ArrowRecordBatch::default().set_serialized_record_batch(batch_bytes),
                )),
            )))
            .await?;

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(stream_rx)));

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec!["sessions/s1/streams/0".to_string()],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let first = reader
            .next_record_batch()
            .await?
            .expect("first batch should be yielded");
        assert_eq!(first.num_rows(), 2);

        // Dropping the reader must abort the background worker and drop its stream receiver.
        drop(reader);
        tokio::time::timeout(std::time::Duration::from_secs(2), stream_tx.closed()).await?;
        assert!(stream_tx.is_closed());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_multi_stream_reader_reconnects_stream_on_transient_error() -> TestResult {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (schema_bytes, stream0_batch) = encode_int64_schema_and_batch(vec![1, 2])?;
        let (_, stream1_batch1) = encode_int64_schema_and_batch(vec![11, 12])?;
        let (_, stream1_batch2) = encode_int64_schema_and_batch(vec![13, 14])?;
        let stream1_calls = Arc::new(AtomicUsize::new(0));

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(3)
            .returning(move |req, _| {
                if req.read_stream.ends_with("/0") {
                    assert_eq!(req.offset, 0);
                    let (tx, rx) = mpsc::channel(1);
                    tx.try_send(Ok(ReadRowsResponse::default().set_row_count(2).set_rows(
                        Rows::ArrowRecordBatch(Box::new(
                            ArrowRecordBatch::default()
                                .set_serialized_record_batch(stream0_batch.clone()),
                        )),
                    )))
                    .expect("channel has capacity");
                    return Ok(ResponseStream::from(rx));
                }

                let call = stream1_calls.fetch_add(1, Ordering::SeqCst);
                let (tx, rx) = mpsc::channel(2);
                if call == 0 {
                    assert_eq!(req.offset, 0);
                    tx.try_send(Ok(ReadRowsResponse::default().set_row_count(2).set_rows(
                        Rows::ArrowRecordBatch(Box::new(
                            ArrowRecordBatch::default()
                                .set_serialized_record_batch(stream1_batch1.clone()),
                        )),
                    )))
                    .expect("channel has capacity");
                    tx.try_send(Err(GaxError::service(
                        Status::default()
                            .set_code(Code::Unavailable)
                            .set_message("transient stream 1 error"),
                    )))
                    .expect("channel has capacity");
                } else {
                    assert_eq!(req.offset, 2);
                    tx.try_send(Ok(ReadRowsResponse::default().set_row_count(2).set_rows(
                        Rows::ArrowRecordBatch(Box::new(
                            ArrowRecordBatch::default()
                                .set_serialized_record_batch(stream1_batch2.clone()),
                        )),
                    )))
                    .expect("channel has capacity");
                }
                Ok(ResponseStream::from(rx))
            });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec![
                "sessions/s1/streams/0".to_string(),
                "sessions/s1/streams/1".to_string(),
            ],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let mut got_values = Vec::new();
        while let Some(batch) = reader.next_record_batch().await? {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column");
            got_values.extend_from_slice(col.values());
        }
        got_values.sort_unstable();
        assert_eq!(got_values, vec![1, 2, 11, 12, 13, 14]);
        Ok(())
    }

    #[tokio::test]
    async fn test_multi_stream_reader_surfaces_worker_panic() -> TestResult {
        let (schema_bytes, stream0_batch) = encode_int64_schema_and_batch(vec![1, 2])?;

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(2)
            .returning(move |req, _| {
                if req.read_stream.ends_with("/1") {
                    panic!("simulated worker panic");
                }
                let (tx, rx) = mpsc::channel(1);
                tx.try_send(Ok(ReadRowsResponse::default().set_rows(
                    Rows::ArrowRecordBatch(Box::new(
                        ArrowRecordBatch::default()
                            .set_serialized_record_batch(stream0_batch.clone()),
                    )),
                )))
                .expect("channel has capacity");
                Ok(ResponseStream::from(rx))
            });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec![
                "sessions/s1/streams/0".to_string(),
                "sessions/s1/streams/1".to_string(),
            ],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        let mut saw_error = false;
        while let Some(res) = reader.next_record_batch().await.transpose() {
            if let Err(err) = res {
                assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
                saw_error = true;
                break;
            }
        }
        assert!(saw_error, "worker panic must surface as an error");
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_multi_stream_reader_surfaces_worker_panic_after_cancel_during_join() -> TestResult
    {
        struct BlockingDrop {
            started: Mutex<Option<oneshot::Sender<()>>>,
            release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        }

        impl Drop for BlockingDrop {
            fn drop(&mut self) {
                if let Some(started) = self
                    .started
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                {
                    let _ = started.send(());
                }
                if let Some(release) = self
                    .release
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                {
                    let _ = release.recv_timeout(Duration::from_secs(5));
                }
            }
        }

        let (schema_bytes, _) = encode_int64_schema_and_batch(vec![])?;
        let (drop_started_tx, drop_started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let guard = BlockingDrop {
            started: Mutex::new(Some(drop_started_tx)),
            release: Mutex::new(Some(release_rx)),
        };

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .returning(move |_, _| {
                let _keep_guard = &guard;
                panic!("simulated worker panic");
            });

        let read_client = Arc::new(crate::client::Read::from_stub(mock_read));
        let session = ReadSessionInfo {
            streams: vec!["sessions/s1/streams/0".to_string()],
            arrow_schema: Some(schema_bytes),
        };
        let mut reader = MultiStreamReader::open(read_client, session, RequestOptions::default());

        // Wait until the panicking worker has dropped its channel sender and is
        // blocked inside `Drop`, keeping the join pending.
        tokio::time::timeout(Duration::from_secs(5), drop_started_rx).await??;

        // Cancel `next_record_batch()` while it is suspended in `tasks.join_next()`.
        {
            let mut next_fut = std::pin::pin!(reader.next_record_batch());
            let polled = tokio::select! {
                biased;
                res = &mut next_fut => Some(res),
                _ = tokio::task::yield_now() => None,
            };
            assert!(
                polled.is_none(),
                "expected next_record_batch to suspend while joining worker"
            );
        }

        // Let the panicking worker finish unwinding.
        let _ = release_tx.send(());

        // Resuming must still report the worker panic instead of returning EOF.
        let err = reader
            .next_record_batch()
            .await
            .expect_err("worker panic must still surface after cancellation");
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }
}
