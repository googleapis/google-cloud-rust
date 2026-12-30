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

mod multi_stream;
mod session;
mod single_stream;

use crate::RequestOptions;
use crate::client::Read as ReadClient;
use crate::error::RowError;
use crate::query::arrow::RecordBatchSource;
use arrow::record_batch::RecordBatch;
use google_cloud_bigquery_v2::client::JobService;
use google_cloud_bigquery_v2::model::JobReference;
use multi_stream::MultiStreamReader;
use session::{ReadSessionInfo, try_create_read_session};
use single_stream::SingleStreamReader;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Default estimated result-set size (in bytes) below which queries stick to
/// REST pagination.
pub(crate) const DEFAULT_REST_BYTES_THRESHOLD: u64 = 1024 * 1024;

/// Default estimated result-set size (in bytes) above which queries upgrade
/// from the single `_default` job stream to a multi-stream `ReadSession`.
pub(crate) const DEFAULT_MULTI_STREAM_BYTES_THRESHOLD: u64 = 64 * 1024 * 1024;

// TODO(#7038): remove environment variable override once benchmarks establish the optimal threshold.
pub(crate) fn rest_bytes_threshold() -> u64 {
    std::env::var("GOOGLE_CLOUD_RUST_BIGQUERY_REST_BYTES_THRESHOLD")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_REST_BYTES_THRESHOLD)
}

// TODO(#7041): remove environment variable override once benchmarks establish the optimal threshold.
pub(crate) fn multi_stream_bytes_threshold() -> u64 {
    std::env::var("GOOGLE_CLOUD_RUST_BIGQUERY_MULTI_STREAM_BYTES_THRESHOLD")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_MULTI_STREAM_BYTES_THRESHOLD)
}

#[derive(Debug)]
struct Unopened {
    read_client: Arc<ReadClient>,
    job_service: Arc<JobService>,
    job_ref: JobReference,
    options: RequestOptions,
    estimated_bytes: Option<u64>,
    multi_stream_bytes_threshold: u64,
}

impl Unopened {
    async fn open(self) -> Result<ReaderState, RowError> {
        let should_upgrade = self
            .estimated_bytes
            .is_some_and(|bytes| bytes > self.multi_stream_bytes_threshold);
        tracing::debug!(
            estimated_bytes = self.estimated_bytes,
            threshold_bytes = self.multi_stream_bytes_threshold,
            should_upgrade,
            "selecting BigQuery Storage Read stream mode"
        );
        if should_upgrade
            && let Some(session) = try_create_read_session(
                &self.read_client,
                &self.job_service,
                &self.job_ref,
                &self.options,
            )
            .await?
        {
            return Self::open_session(self.read_client, session, self.options);
        }

        Self::open_default_stream(&self.read_client, &self.job_ref, self.options)
    }

    fn open_session(
        read_client: Arc<ReadClient>,
        mut session: ReadSessionInfo,
        options: RequestOptions,
    ) -> Result<ReaderState, RowError> {
        if session.streams.is_empty() {
            return Ok(ReaderState::Completed);
        }

        if session.streams.len() == 1
            && let Some(stream_name) = session.streams.pop()
        {
            let reader = SingleStreamReader::open(
                &read_client,
                stream_name,
                session.arrow_schema.as_ref(),
                options,
            )?;
            return Ok(ReaderState::SingleStream(Box::new(reader)));
        }

        Ok(ReaderState::MultiStream(MultiStreamReader::open(
            read_client,
            session,
            options,
        )))
    }

    fn open_default_stream(
        read_client: &ReadClient,
        job_ref: &JobReference,
        options: RequestOptions,
    ) -> Result<ReaderState, RowError> {
        let project = &job_ref.project_id;
        let location = job_ref
            .location
            .as_deref()
            .filter(|l| !l.is_empty())
            .unwrap_or("US");
        let job_id = &job_ref.job_id;
        let stream_name =
            format!("projects/{project}/locations/{location}/jobs/{job_id}/streams/_default");
        let reader = SingleStreamReader::open(read_client, stream_name, None, options)?;
        Ok(ReaderState::SingleStream(Box::new(reader)))
    }
}

type OpenFuture = Pin<Box<dyn Future<Output = Result<ReaderState, RowError>> + Send>>;

enum ReaderState {
    Unopened(Box<Unopened>),
    Opening(OpenFuture),
    SingleStream(Box<SingleStreamReader>),
    MultiStream(MultiStreamReader),
    Completed,
}

impl fmt::Debug for ReaderState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unopened(u) => f.debug_tuple("Unopened").field(u).finish(),
            Self::Opening(_) => f.write_str("Opening(..)"),
            Self::SingleStream(r) => f.debug_tuple("SingleStream").field(r).finish(),
            Self::MultiStream(r) => f.debug_tuple("MultiStream").field(r).finish(),
            Self::Completed => f.write_str("Completed"),
        }
    }
}

/// Reads query results via the BigQuery Storage Read API.
///
/// Uses the query job's `_default` stream by default and upgrades to a
/// `ReadSession` against the job's destination table when estimated result
/// size exceeds `multi_stream_bytes_threshold`.
#[derive(Debug)]
pub(crate) struct StorageReader {
    state: ReaderState,
}

impl StorageReader {
    pub(crate) fn new(
        read_client: Arc<ReadClient>,
        job_service: Arc<JobService>,
        job_ref: JobReference,
        options: RequestOptions,
        estimated_bytes: Option<u64>,
    ) -> Self {
        Self {
            state: ReaderState::Unopened(Box::new(Unopened {
                read_client,
                job_service,
                job_ref,
                options,
                estimated_bytes,
                multi_stream_bytes_threshold: multi_stream_bytes_threshold(),
            })),
        }
    }
}

impl RecordBatchSource for StorageReader {
    async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>, RowError> {
        loop {
            let next = match &mut self.state {
                ReaderState::Completed => return Ok(None),
                ReaderState::Unopened(_) => {
                    if let ReaderState::Unopened(unopened) =
                        std::mem::replace(&mut self.state, ReaderState::Completed)
                    {
                        self.state = ReaderState::Opening(Box::pin(unopened.open()));
                    }
                    continue;
                }
                ReaderState::Opening(fut) => match fut.as_mut().await {
                    Ok(next_state) => {
                        self.state = next_state;
                        continue;
                    }
                    Err(err) => {
                        self.state = ReaderState::Completed;
                        return Err(err);
                    }
                },
                ReaderState::SingleStream(reader) => reader.next_record_batch().await,
                ReaderState::MultiStream(reader) => reader.next_record_batch().await,
            };

            match next {
                Ok(Some(batch)) => return Ok(Some(batch)),
                Ok(None) => {
                    self.state = ReaderState::Completed;
                    return Ok(None);
                }
                Err(err) => {
                    self.state = ReaderState::Completed;
                    return Err(err);
                }
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::model::{
        ArrowRecordBatch, ArrowSchema, ReadRowsResponse, ReadSession, ReadStream,
        read_rows_response::Rows, read_rows_response::Schema as ReadRowsResponseSchema,
    };
    use crate::query::tests::{MockJobService, MockRead, create_job_service};
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchemaDef};
    use arrow::ipc::writer::StreamWriter;
    use google_cloud_bigquery_v2::model::{
        Job, JobConfiguration, JobConfigurationQuery, TableReference,
    };
    use google_cloud_gax::error::Error as GaxError;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::response::Response;
    use google_cloud_gax::streaming::ResponseStream;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    pub(super) type TestResult = Result<(), Box<dyn std::error::Error>>;

    impl StorageReader {
        fn with_multi_stream_bytes_threshold(mut self, threshold: u64) -> Self {
            if let ReaderState::Unopened(unopened) = &mut self.state {
                unopened.multi_stream_bytes_threshold = threshold;
            }
            self
        }
    }

    pub(in crate::query) fn job_with_dest_table(
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
    ) -> Job {
        Job::new().set_configuration(
            JobConfiguration::new().set_query(
                JobConfigurationQuery::new()
                    .set_query("SELECT * FROM t")
                    .set_destination_table(
                        TableReference::new()
                            .set_project_id(project_id)
                            .set_dataset_id(dataset_id)
                            .set_table_id(table_id),
                    ),
            ),
        )
    }

    pub(in crate::query) fn encode_int64_schema_and_batch(
        values: Vec<i64>,
    ) -> Result<(bytes::Bytes, bytes::Bytes), Box<dyn std::error::Error>> {
        let arrow_schema = Arc::new(ArrowSchemaDef::new(vec![Field::new(
            "number",
            DataType::Int64,
            false,
        )]));

        let mut schema_buf = Vec::new();
        let _ = StreamWriter::try_new(&mut schema_buf, &arrow_schema)?;

        let col = Int64Array::from(values);
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(col)])?;

        let mut batch_buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut batch_buf, &arrow_schema)?;
        writer.write(&batch)?;
        let batch_bytes = batch_buf[schema_buf.len()..].to_vec();

        Ok((
            bytes::Bytes::from(schema_buf),
            bytes::Bytes::from(batch_bytes),
        ))
    }

    pub(in crate::query) fn arrow_schema_response(bytes: bytes::Bytes) -> ReadRowsResponse {
        ReadRowsResponse::default().set_schema(ReadRowsResponseSchema::ArrowSchema(Box::new(
            ArrowSchema::default().set_serialized_schema(bytes),
        )))
    }

    pub(in crate::query) fn arrow_batch_response(bytes: bytes::Bytes) -> ReadRowsResponse {
        ReadRowsResponse::default().set_rows(Rows::ArrowRecordBatch(Box::new(
            ArrowRecordBatch::default().set_serialized_record_batch(bytes),
        )))
    }

    fn default_reader(mock_read: MockRead, job_ref: JobReference) -> StorageReader {
        let mut mock_job = MockJobService::new();
        mock_job.expect_get_job().never();
        StorageReader::new(
            Arc::new(crate::client::Read::from_stub(mock_read)),
            create_job_service(mock_job),
            job_ref,
            RequestOptions::default(),
            None,
        )
    }

    #[test]
    fn test_storage_reader_is_send() {
        fn assert_send<T: Send>(_: T) {}
        static_assertions::assert_impl_all!(StorageReader: Send);
        let _check_futures = |reader: &mut StorageReader| assert_send(reader.next_record_batch());
    }

    #[tokio::test]
    async fn test_storage_reader_reads_batches_successfully() -> TestResult {
        let (schema_buf, batch_buf) = encode_int64_schema_and_batch(vec![1, 2, 3])?;

        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(arrow_schema_response(schema_buf))).await?;
        tx.send(Ok(arrow_batch_response(batch_buf))).await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |req, opts| {
                assert_eq!(
                    req.read_stream,
                    "projects/p1/locations/loc1/jobs/j1/streams/_default"
                );
                assert_eq!(req.offset, 0);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                Ok(ResponseStream::from(rx))
            });

        let mut mock_job = MockJobService::new();
        mock_job.expect_get_job().never();
        let job_ref = JobReference::default()
            .set_project_id("p1")
            .set_location("loc1")
            .set_job_id("j1");
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");

        let mut reader = StorageReader::new(
            Arc::new(crate::client::Read::from_stub(mock_read)),
            create_job_service(mock_job),
            job_ref,
            options,
            Some(20_000),
        );

        let batch1 = reader
            .next_record_batch()
            .await?
            .expect("should yield batch");
        assert_eq!(batch1.num_rows(), 3);
        assert_eq!(
            batch1
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[1, 2, 3]
        );
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_handles_rpc_error() -> TestResult {
        let mut mock_read = MockRead::new();
        mock_read.expect_read_rows().times(1).returning(|_, _| {
            let status = Status::default()
                .set_code(Code::PermissionDenied)
                .set_message("permission denied on stream");
            Err(GaxError::service(status))
        });

        let job_ref = JobReference::default()
            .set_project_id("p1")
            .set_job_id("j1");

        let mut reader = default_reader(mock_read, job_ref);
        let err = reader.next_record_batch().await.unwrap_err();
        assert!(matches!(err, RowError::Rpc { .. }), "{err:?}");
        assert!(err.to_string().contains("permission denied on stream"));
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_empty_stream() -> TestResult {
        let (tx, rx) = mpsc::channel(1);
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let job_ref = JobReference::default()
            .set_project_id("p1")
            .set_job_id("j1");

        let mut reader = default_reader(mock_read, job_ref);
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_handles_decoding_error_and_transitions_to_completed() -> TestResult
    {
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(arrow_schema_response(bytes::Bytes::from_static(
            b"\xff\xff\xff\xff\x08\x00\x00\x00invalid_schema",
        ))))
        .await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let job_ref = JobReference::default()
            .set_project_id("p1")
            .set_job_id("j1");

        let mut reader = default_reader(mock_read, job_ref);
        let err = reader.next_record_batch().await.unwrap_err();
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_handles_batch_decoding_error_and_transitions_to_completed()
    -> TestResult {
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(arrow_batch_response(bytes::Bytes::from_static(
            b"\xff\xff\xff\xff\x08\x00\x00\x00invalid_batch",
        ))))
        .await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let job_ref = JobReference::default()
            .set_project_id("p1")
            .set_job_id("j1");

        let mut reader = default_reader(mock_read, job_ref);
        let err = reader.next_record_batch().await.unwrap_err();
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[test_case::test_case(0; "zero streams")]
    #[test_case::test_case(1; "single stream")]
    #[test_case::test_case(2; "multiple streams")]
    #[tokio::test]
    async fn test_storage_reader_upgrades_to_read_session(stream_count: usize) -> TestResult {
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

        let mut mock_job = MockJobService::new();
        mock_job.expect_get_job().times(1).returning(|_, _| {
            Ok(Response::from(job_with_dest_table(
                "dest-proj",
                "_anon_ds",
                "anon_tbl",
            )))
        });

        let mut mock_read = MockRead::new();
        mock_read
            .expect_create_read_session()
            .times(1)
            .return_once(move |_, opts| {
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                let streams = stream_names
                    .into_iter()
                    .map(|name| ReadStream::new().set_name(name));
                Ok(Response::from(
                    ReadSession::new()
                        .set_arrow_schema(ArrowSchema::new().set_serialized_schema(schema_bytes))
                        .set_streams(streams),
                ))
            });
        mock_read
            .expect_read_rows()
            .times(stream_count)
            .returning(move |req, opts| {
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                let batch_bytes = batches_by_stream[&req.read_stream].clone();
                let (tx, rx) = mpsc::channel(1);
                tx.try_send(Ok(arrow_batch_response(batch_bytes)))
                    .expect("channel has capacity");
                Ok(ResponseStream::from(rx))
            });

        let job_ref = JobReference::new()
            .set_project_id("p1")
            .set_location("US")
            .set_job_id("j1");
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");

        let mut reader = StorageReader::new(
            Arc::new(crate::client::Read::from_stub(mock_read)),
            create_job_service(mock_job),
            job_ref,
            options,
            Some(100),
        )
        .with_multi_stream_bytes_threshold(50);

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
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_falls_back_to_default_without_destination_table() -> TestResult {
        let (schema_buf, batch_buf) = encode_int64_schema_and_batch(vec![7, 8])?;

        let mut mock_job = MockJobService::new();
        mock_job
            .expect_get_job()
            .times(1)
            .returning(|_, _| Ok(Response::from(Job::new())));

        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(arrow_schema_response(schema_buf))).await?;
        tx.send(Ok(arrow_batch_response(batch_buf))).await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read.expect_create_read_session().never();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |req, _| {
                assert_eq!(
                    req.read_stream,
                    "projects/p1/locations/US/jobs/j1/streams/_default"
                );
                Ok(ResponseStream::from(rx))
            });

        let mut reader = StorageReader::new(
            Arc::new(crate::client::Read::from_stub(mock_read)),
            create_job_service(mock_job),
            JobReference::new().set_project_id("p1").set_job_id("j1"),
            RequestOptions::default(),
            Some(100),
        )
        .with_multi_stream_bytes_threshold(50);

        let batch = reader
            .next_record_batch()
            .await?
            .expect("should yield batch from _default stream");
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column")
                .values(),
            &[7, 8]
        );
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_empty_location_defaults_to_us() -> TestResult {
        let (tx, rx) = mpsc::channel(1);
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |req, _| {
                assert_eq!(
                    req.read_stream,
                    "projects/p1/locations/US/jobs/j1/streams/_default"
                );
                Ok(ResponseStream::from(rx))
            });

        let job_ref = JobReference::default()
            .set_project_id("p1")
            .set_location("")
            .set_job_id("j1");

        let mut reader = default_reader(mock_read, job_ref);
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_storage_reader_propagates_session_creation_error() -> TestResult {
        let mut mock_job = MockJobService::new();
        mock_job.expect_get_job().times(1).returning(|_, _| {
            Ok(Response::from(job_with_dest_table(
                "dest-proj",
                "_anon_ds",
                "anon_tbl",
            )))
        });

        let mut mock_read = MockRead::new();
        mock_read
            .expect_create_read_session()
            .times(1)
            .returning(|_, _| {
                Err(GaxError::service(
                    Status::default()
                        .set_code(Code::PermissionDenied)
                        .set_message("session denied"),
                ))
            });
        mock_read.expect_read_rows().never();

        let mut reader = StorageReader::new(
            Arc::new(crate::client::Read::from_stub(mock_read)),
            create_job_service(mock_job),
            JobReference::new().set_project_id("p1").set_job_id("j1"),
            RequestOptions::default(),
            Some(100),
        )
        .with_multi_stream_bytes_threshold(50);

        let err = reader
            .next_record_batch()
            .await
            .expect_err("should propagate session error");
        assert!(matches!(err, RowError::Rpc { .. }), "{err:?}");
        assert!(err.to_string().contains("session denied"));
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_storage_reader_cancel_safe_during_open() -> TestResult {
        #[derive(Debug)]
        struct SlowJobService {
            calls: Arc<AtomicUsize>,
        }

        impl google_cloud_bigquery_v2::stub::JobService for SlowJobService {
            async fn get_job(
                &self,
                _req: google_cloud_bigquery_v2::model::GetJobRequest,
                _options: RequestOptions,
            ) -> google_cloud_bigquery_v2::Result<Response<Job>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(Response::from(job_with_dest_table(
                    "dest-proj",
                    "_anon_ds",
                    "anon_tbl",
                )))
            }
        }

        let (schema_bytes, batch_bytes) = encode_int64_schema_and_batch(vec![10, 20])?;
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(arrow_batch_response(batch_bytes))).await?;
        drop(tx);

        let calls = Arc::new(AtomicUsize::new(0));
        let job_service = Arc::new(JobService::from_stub::<SlowJobService>(Arc::new(
            SlowJobService {
                calls: Arc::clone(&calls),
            },
        )));

        let mut mock_read = MockRead::new();
        mock_read
            .expect_create_read_session()
            .times(1)
            .return_once(move |_, _| {
                Ok(Response::from(
                    ReadSession::new()
                        .set_arrow_schema(ArrowSchema::new().set_serialized_schema(schema_bytes))
                        .set_streams([ReadStream::new().set_name("s1")]),
                ))
            });
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let mut reader = StorageReader::new(
            Arc::new(crate::client::Read::from_stub(mock_read)),
            job_service,
            JobReference::new().set_project_id("p1").set_job_id("j1"),
            RequestOptions::default(),
            Some(100),
        )
        .with_multi_stream_bytes_threshold(50);

        // Cancel `next_record_batch()` while `open()` is suspended inside `get_job`.
        let timed_out =
            tokio::time::timeout(Duration::from_secs(1), reader.next_record_batch()).await;
        assert!(timed_out.is_err(), "expected timeout during open");
        assert!(
            matches!(reader.state, ReaderState::Opening(_)),
            "expected Opening state after cancellation, got: {:?}",
            reader.state
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Resuming finishes the same in-flight open future and yields all rows.
        let batch = reader
            .next_record_batch()
            .await?
            .expect("should yield batch after resuming");
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column")
                .values(),
            &[10, 20]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }
}
