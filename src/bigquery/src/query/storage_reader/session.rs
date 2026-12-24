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

use super::multi_stream::MAX_CONCURRENT_STREAMS;
use crate::RequestOptions;
use crate::client::Read as ReadClient;
use crate::error::RowError;
use crate::model::{
    ArrowSerializationOptions, DataFormat, ReadSession,
    arrow_serialization_options::CompressionCodec, read_session::Schema as ReadSessionSchema,
    read_session::TableReadOptions,
};
use crate::query::query_handle::build_get_job;
use google_cloud_bigquery_v2::client::JobService;
use google_cloud_bigquery_v2::model::JobReference;
use google_cloud_gax::options::RequestOptionsBuilder;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReadSessionInfo {
    pub(crate) streams: Vec<String>,
    pub(crate) arrow_schema: Option<bytes::Bytes>,
}

/// Returns `true` if `sql` contains an `ORDER BY` clause.
fn contains_order_by(sql: &str) -> bool {
    static ORDER_BY_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)\border\s+by\b").expect("static regex is valid")
    });
    ORDER_BY_RE.is_match(sql)
}

pub(crate) async fn try_create_read_session(
    read_client: &ReadClient,
    job_service: &JobService,
    job_ref: &JobReference,
    options: &RequestOptions,
) -> Result<Option<ReadSessionInfo>, RowError> {
    let Some(get_job) = build_get_job(job_service, job_ref, options) else {
        return Ok(None);
    };

    let job = get_job.send().await?;

    let Some(query_config) = job.configuration.and_then(|c| c.query) else {
        return Ok(None);
    };

    // Multi-stream `ReadSession` reads do not preserve row ordering across
    // streams, so keep ordered queries (or jobs without SQL text) on the
    // single `_default` job stream.
    if query_config.query.trim().is_empty() || contains_order_by(&query_config.query) {
        return Ok(None);
    }

    let Some(dest_table) = query_config.destination_table else {
        return Ok(None);
    };

    // Storage Read `CreateReadSession` does not support partition (`$`) or
    // snapshot (`@`) table decorators; keep those jobs on the `_default` stream.
    if dest_table.project_id.is_empty()
        || dest_table.dataset_id.is_empty()
        || dest_table.table_id.is_empty()
        || dest_table.table_id.contains(['$', '@'])
    {
        return Ok(None);
    }

    let table_path = format!(
        "projects/{}/datasets/{}/tables/{}",
        dest_table.project_id, dest_table.dataset_id, dest_table.table_id
    );

    let session = read_client
        .create_read_session()
        .with_options(options.clone())
        .with_idempotency(true)
        .set_parent(format!("projects/{}", job_ref.project_id))
        .set_max_stream_count(MAX_CONCURRENT_STREAMS as i32)
        .set_read_session(
            ReadSession::new()
                .set_table(table_path)
                .set_data_format(DataFormat::Arrow)
                .set_read_options(
                    TableReadOptions::new().set_arrow_serialization_options(
                        ArrowSerializationOptions::new()
                            .set_buffer_compression(CompressionCodec::Lz4Frame),
                    ),
                ),
        )
        .send()
        .await?;

    let arrow_schema = match session.schema {
        Some(ReadSessionSchema::ArrowSchema(schema)) if !schema.serialized_schema.is_empty() => {
            Some(schema.serialized_schema)
        }
        _ => None,
    };
    let streams = session.streams.into_iter().map(|s| s.name).collect();
    Ok(Some(ReadSessionInfo {
        streams,
        arrow_schema,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ArrowSchema, ReadStream};
    use crate::query::storage_reader::tests::{TestResult, job_with_dest_table};
    use crate::query::tests::{MockJobService, MockRead, create_job_service};
    use google_cloud_bigquery_v2::model::Job;
    use google_cloud_gax::error::Error as GaxError;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::response::Response;

    #[test_case::test_case(0; "zero streams")]
    #[test_case::test_case(1; "single stream")]
    #[test_case::test_case(2; "multiple streams")]
    #[tokio::test]
    async fn test_try_create_read_session_creates_arrow_lz4_session(
        stream_count: usize,
    ) -> TestResult {
        let mut mock_job = MockJobService::new();
        mock_job.expect_get_job().times(1).returning(|req, opts| {
            assert_eq!(req.project_id, "billing-proj");
            assert_eq!(req.job_id, "job-123");
            assert_eq!(req.location, "us-central1");
            assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
            Ok(Response::from(job_with_dest_table(
                "dest-proj",
                "_anon_ds",
                "anon_tbl",
            )))
        });

        let expected_streams: Vec<String> = (0..stream_count)
            .map(|i| format!("sessions/s1/streams/{i}"))
            .collect();
        let streams_for_mock = expected_streams.clone();
        let schema_bytes = bytes::Bytes::from_static(b"arrow-schema-bytes");
        let expected_schema = schema_bytes.clone();
        let mut mock_read = MockRead::new();
        mock_read
            .expect_create_read_session()
            .times(1)
            .return_once(move |req, opts| {
                assert_eq!(req.parent, "projects/billing-proj");
                assert_eq!(req.max_stream_count, MAX_CONCURRENT_STREAMS as i32);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                assert_eq!(opts.idempotent(), Some(true));
                let session_req = req.read_session.expect("read_session must be set");
                assert_eq!(
                    session_req.table,
                    "projects/dest-proj/datasets/_anon_ds/tables/anon_tbl"
                );
                assert_eq!(session_req.data_format, DataFormat::Arrow);
                let arrow_opts = session_req
                    .read_options
                    .and_then(|o| o.arrow_serialization_options().cloned())
                    .expect("arrow_serialization_options must be set");
                assert_eq!(arrow_opts.buffer_compression, CompressionCodec::Lz4Frame);

                let streams = streams_for_mock
                    .into_iter()
                    .map(|name| ReadStream::new().set_name(name));
                let session = ReadSession::new()
                    .set_arrow_schema(ArrowSchema::new().set_serialized_schema(schema_bytes))
                    .set_streams(streams);
                Ok(Response::from(session))
            });

        let job_service = create_job_service(mock_job);
        let read_client = crate::client::Read::from_stub(mock_read);
        let job_ref = JobReference::new()
            .set_project_id("billing-proj")
            .set_location("us-central1")
            .set_job_id("job-123");
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");

        let result =
            try_create_read_session(&read_client, &job_service, &job_ref, &options).await?;

        assert_eq!(
            result,
            Some(ReadSessionInfo {
                streams: expected_streams,
                arrow_schema: Some(expected_schema),
            })
        );
        Ok(())
    }

    #[test_case::test_case("SELECT id FROM t ORDER BY id" => true; "simple order by")]
    #[test_case::test_case("SELECT id FROM t order\n\tby id DESC" => true; "multiline order by")]
    #[test_case::test_case("SELECT ROW_NUMBER() OVER (ORDER BY(x)) FROM t" => true; "parenthesized order by")]
    #[test_case::test_case("SELECT id FROM t" => false; "no order by")]
    #[test_case::test_case("SELECT order_by FROM t" => false; "identifier containing order_by")]
    #[test_case::test_case("SELECT my_order by_id FROM t" => false; "partial word match")]
    #[test_case::test_case("SELECT order, by FROM t" => false; "comma separated")]
    fn test_contains_order_by(sql: &str) -> bool {
        contains_order_by(sql)
    }

    fn job_with_query(sql: &str) -> Job {
        use google_cloud_bigquery_v2::model::{
            JobConfiguration, JobConfigurationQuery, TableReference,
        };
        Job::new().set_configuration(
            JobConfiguration::new().set_query(
                JobConfigurationQuery::new()
                    .set_query(sql)
                    .set_destination_table(
                        TableReference::new()
                            .set_project_id("p1")
                            .set_dataset_id("ds1")
                            .set_table_id("t1"),
                    ),
            ),
        )
    }

    #[test_case::test_case(JobReference::new(), None; "empty job reference")]
    #[test_case::test_case(JobReference::new().set_project_id("p1").set_job_id("j1"), Some(Job::new()); "no destination table")]
    #[test_case::test_case(JobReference::new().set_project_id("p1").set_job_id("j1"), Some(job_with_dest_table("p1", "ds1", "")); "empty destination table id")]
    #[test_case::test_case(JobReference::new().set_project_id("p1").set_job_id("j1"), Some(job_with_dest_table("p1", "ds1", "t1$20261221")); "partition decorator table id")]
    #[test_case::test_case(JobReference::new().set_project_id("p1").set_job_id("j1"), Some(job_with_dest_table("p1", "ds1", "t1@1700000000000")); "snapshot decorator table id")]
    #[test_case::test_case(JobReference::new().set_project_id("p1").set_job_id("j1"), Some(job_with_query("SELECT id FROM t ORDER BY id")); "order by query")]
    #[test_case::test_case(JobReference::new().set_project_id("p1").set_job_id("j1"), Some(job_with_query("")); "empty query sql")]
    #[tokio::test]
    async fn test_try_create_read_session_returns_none_when_ineligible(
        job_ref: JobReference,
        job_response: Option<Job>,
    ) -> TestResult {
        let mut mock_job = MockJobService::new();
        match job_response {
            Some(job) => {
                mock_job
                    .expect_get_job()
                    .times(1)
                    .return_once(move |_, _| Ok(Response::from(job)));
            }
            None => {
                mock_job.expect_get_job().never();
            }
        }

        let mut mock_read = MockRead::new();
        mock_read.expect_create_read_session().never();

        let job_service = create_job_service(mock_job);
        let read_client = crate::client::Read::from_stub(mock_read);
        let result = try_create_read_session(
            &read_client,
            &job_service,
            &job_ref,
            &RequestOptions::default(),
        )
        .await?;

        assert_eq!(result, None);
        Ok(())
    }

    #[test_case::test_case(true; "get_job rpc error")]
    #[test_case::test_case(false; "create_read_session rpc error")]
    #[tokio::test]
    async fn test_try_create_read_session_propagates_rpc_errors(fail_get_job: bool) -> TestResult {
        let mut mock_job = MockJobService::new();
        let mut mock_read = MockRead::new();
        let denied = |msg: &str| {
            GaxError::service(
                Status::default()
                    .set_code(Code::PermissionDenied)
                    .set_message(msg),
            )
        };

        if fail_get_job {
            mock_job
                .expect_get_job()
                .times(1)
                .returning(move |_, _| Err(denied("get_job denied")));
            mock_read.expect_create_read_session().never();
        } else {
            mock_job
                .expect_get_job()
                .times(1)
                .returning(|_, _| Ok(Response::from(job_with_dest_table("p1", "ds1", "t1"))));
            mock_read
                .expect_create_read_session()
                .times(1)
                .returning(move |_, _| Err(denied("create_read_session denied")));
        }

        let job_service = create_job_service(mock_job);
        let read_client = crate::client::Read::from_stub(mock_read);
        let job_ref = JobReference::new().set_project_id("p1").set_job_id("j1");
        let err = try_create_read_session(
            &read_client,
            &job_service,
            &job_ref,
            &RequestOptions::default(),
        )
        .await
        .expect_err("should propagate RPC error");

        assert!(matches!(err, RowError::Rpc { .. }), "{err:?}");
        Ok(())
    }
}
