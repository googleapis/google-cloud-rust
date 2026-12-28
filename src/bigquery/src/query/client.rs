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

use crate::RequestOptions;
use crate::builder::bigquery::Query;
use crate::client::Read;
use crate::error::QueryError;
use crate::query::client_builder::ClientBuilder;
use crate::query::execution::check_job_status;
use crate::query::{Query as QueryHandle, Result as QueryResult};
use google_cloud_bigquery_v2::client::JobService;
use google_cloud_bigquery_v2::model::JobReference;
use google_cloud_gax::client_builder::Result as BuilderResult;
use std::sync::Arc;

/// A high-level BigQuery client for executing queries and managing jobs.
///
/// # Configuration
///
/// To configure a `BigQuery` client, use the `with_*` methods on the [`ClientBuilder`] returned
/// by [`BigQuery::builder()`]. The default configuration uses Application Default Credentials (ADC)
/// and connects to the global default endpoint, which works for most applications.
///
/// Common configuration customizations include:
///
/// - [`with_project_id()`][ClientBuilder::with_project_id]: Sets the default Google Cloud project ID for the client.
/// - [`with_endpoint()`][ClientBuilder::with_endpoint]: Overrides the default API endpoint (`https://bigquery.googleapis.com`). Useful when testing against mock servers or running in restricted network environments (for example, with VPC Service Controls).
/// - [`with_credentials()`][ClientBuilder::with_credentials]: Overrides the default Application Default Credentials with explicit or custom authentication credentials.
///
/// # Pooling and Cloning
///
/// `BigQuery` holds an internal gRPC/HTTP client and connection pool wrapped in an [`Arc`].
/// You should create a single `BigQuery` client instance upon application initialization and reuse it across multiple tasks or requests.
/// Cloning a `BigQuery` instance is cheap and does not duplicate underlying connections or thread pools, so you do not need to wrap `BigQuery` in an additional `Arc`.
///
/// # Example: Basic Setup and Query Execution
///
/// ```
/// # use google_cloud_bigquery::client::BigQuery;
/// # async fn sample() -> anyhow::Result<()> {
/// let client = BigQuery::builder().build().await?;
/// let mut rows = client
///     .query("SELECT name, number FROM `bigquery-public-data.usa_names.usa_1910_2013` WHERE state = 'WA' ORDER BY number DESC LIMIT 5")
///     .with_project_id("my-project-id")
///     .until_done()
///     .await?
///     .read();
///
/// while let Some(row) = rows.next().await.transpose()? {
///     let name: String = row.get("name")?;
///     let number: i64 = row.get("number")?;
///     println!("{name}: {number}");
/// }
/// # Ok(()) }
/// ```
#[derive(Clone, Debug)]
pub struct BigQuery {
    job_service: Arc<JobService>,
    read_client: Option<Arc<Read>>,
    project_id: Option<String>,
}

pub(super) mod info {
    pub(crate) const NAME: &str = env!("CARGO_PKG_NAME");
    pub(crate) const VERSION: &str = env!("CARGO_PKG_VERSION");
}

impl BigQuery {
    /// Returns a new [`ClientBuilder`] for configuring and instantiating a [`BigQuery`] client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_bigquery::client::BigQuery;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = BigQuery::builder()
    ///     .with_endpoint("https://bigquery.googleapis.com")
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    pub(crate) async fn new(builder: ClientBuilder) -> BuilderResult<Self> {
        let mut job_service_builder = JobService::builder();
        if let Some(creds) = builder.config.cred.clone() {
            job_service_builder = job_service_builder.with_credentials(creds);
        }
        if let Some(endpoint) = builder.config.endpoint {
            job_service_builder = job_service_builder.with_endpoint(endpoint);
        }
        if let Some(universe_domain) = builder.config.universe_domain.clone() {
            job_service_builder = job_service_builder.with_universe_domain(universe_domain);
        }
        if builder.config.tracing {
            job_service_builder = job_service_builder.with_tracing();
        }
        let retry_policy = builder
            .config
            .retry_policy
            .clone()
            .unwrap_or_else(crate::query::retry_policy::default_retry_policy);
        job_service_builder = job_service_builder.with_retry_policy(retry_policy);

        let backoff_policy = builder
            .config
            .backoff_policy
            .clone()
            .unwrap_or_else(crate::query::retry_policy::default_backoff_policy);
        job_service_builder = job_service_builder.with_backoff_policy(backoff_policy);
        job_service_builder =
            job_service_builder.with_retry_throttler(builder.config.retry_throttler.clone());

        job_service_builder =
            job_service_builder.with_extension(gaxi::api_header::XGoogApiClient {
                name: info::NAME,
                version: info::VERSION,
                library_type: gaxi::api_header::GCCL,
            });

        let job_service = Arc::new(job_service_builder.build().await?);

        let read_client = if builder.storage_read_enabled {
            let mut read_builder = Read::builder();
            if let Some(creds) = builder.config.cred {
                read_builder = read_builder.with_credentials(creds);
            }
            if let Some(endpoint) = builder.storage_read_endpoint {
                read_builder = read_builder.with_endpoint(endpoint);
            }
            if let Some(universe_domain) = builder.config.universe_domain {
                read_builder = read_builder.with_universe_domain(universe_domain);
            }
            if builder.config.tracing {
                read_builder = read_builder.with_tracing();
            }
            if let Some(retry_policy) = builder.config.retry_policy {
                read_builder = read_builder.with_retry_policy(retry_policy);
            }
            if let Some(backoff_policy) = builder.config.backoff_policy {
                read_builder = read_builder.with_backoff_policy(backoff_policy);
            }
            read_builder = read_builder
                .with_retry_throttler(builder.config.retry_throttler)
                .with_extension(gaxi::api_header::XGoogApiClient {
                    name: info::NAME,
                    version: info::VERSION,
                    library_type: gaxi::api_header::GCCL,
                });
            Some(Arc::new(read_builder.build().await?))
        } else {
            None
        };

        Ok(BigQuery {
            job_service,
            read_client,
            project_id: builder.project_id,
        })
    }

    /// Returns `true` if BigQuery Storage Read API acceleration is enabled on this client.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn is_storage_read_enabled(&self) -> bool {
        self.read_client.is_some()
    }

    /// Creates a request builder to configure and execute a SQL query.
    ///
    /// This method returns a [`Query`] builder used to set parameters, specify options,
    /// and execute the query.
    ///
    /// If you configured a default project ID on the client via
    /// [`ClientBuilder::with_project_id`],
    /// the returned query builder inherits it automatically.
    ///
    /// Call [`Query::send()`] to start query execution, or [`Query::until_done()`]
    /// to start execution and wait for results.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_bigquery::client::BigQuery;
    ///
    /// let client = BigQuery::builder().build().await?;
    ///
    /// // Execute a query and read the resulting rows.
    /// let mut rows = client
    ///     .query("SELECT name, count FROM `my-project.my_dataset.stats` LIMIT 50")
    ///     .with_project_id("my-project-id")
    ///     .set_location("US")
    ///     .until_done()
    ///     .await?
    ///     .read();
    ///
    /// while let Some(row) = rows.next().await.transpose()? {
    ///     let name: String = row.get("name")?;
    ///     let count: i64 = row.get("count")?;
    ///     println!("{name}: {count}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn query<S: Into<String>>(&self, sql: S) -> Query {
        let builder = Query::new(
            self.job_service.clone(),
            self.read_client.clone(),
            sql.into(),
        );
        self.project_id
            .as_deref()
            .into_iter()
            .fold(builder, |builder, project_id| {
                builder.with_project_id(project_id)
            })
    }

    /// Binds an existing out-of-process query job reference to a high-level [`Query`](QueryHandle) handle.
    ///
    /// Fetches the job metadata via [`JobService::get_job`] and initializes a
    /// [`Query`](QueryHandle) handle.
    /// If `job_ref.project_id` is empty, it defaults to the client's billing project ID.
    ///
    /// # Arguments
    /// * `job_ref` - A [`JobReference`] identifying the job to attach to.
    ///
    /// # Example
    /// ```no_run
    /// # use google_cloud_bigquery::client::BigQuery;
    /// # use google_cloud_bigquery_v2::model::JobReference;
    /// # async fn sample(client: &BigQuery) -> anyhow::Result<()> {
    /// let job_ref = JobReference::new()
    ///     .set_project_id("my-project")
    ///     .set_job_id("my_job_id")
    ///     .set_location("us-central1");
    /// let query = client.attach_job(job_ref).await?;
    /// let mut results = query.until_done().await?.read();
    /// while let Some(row) = results.next().await {
    ///     let row = row?;
    ///     // process row
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn attach_job(&self, mut job_ref: JobReference) -> QueryResult<QueryHandle> {
        if job_ref.project_id.is_empty()
            && let Some(proj) = &self.project_id
        {
            job_ref.project_id = proj.clone();
        }

        let req = self
            .job_service
            .get_job()
            .set_job_id(job_ref.job_id.clone())
            .set_project_id(job_ref.project_id.clone());

        let req = job_ref
            .location
            .clone()
            .into_iter()
            .fold(req, |req, location| req.set_location(location));

        let job = req.send().await?;

        let is_query = job
            .configuration
            .as_ref()
            .and_then(|c| c.query.as_ref())
            .is_some();
        if !is_query {
            return Err(QueryError::UnsupportedJobType);
        }

        Ok(QueryHandle::from_job(
            self.job_service.clone(),
            check_job_status(job)?,
            None,
            None,
            self.read_client.clone(),
            RequestOptions::default(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::BigQuery;
    use crate::error::QueryError;
    use crate::query::tests::{MockJobService, create_job_service, create_read_client};
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_bigquery_v2::client::JobService;
    use google_cloud_bigquery_v2::model::{
        Job, JobConfiguration, JobConfigurationQuery, JobReference,
    };
    use google_cloud_gax::response::Response;
    use std::sync::Arc;

    impl BigQuery {
        fn from_job_service(job_service: Arc<JobService>, project_id: Option<String>) -> Self {
            Self {
                job_service,
                read_client: None,
                project_id,
            }
        }
    }

    #[tokio::test]
    async fn test_bigquery_builder() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        assert!(client.project_id.is_none());
        assert!(!client.is_storage_read_enabled());
        Ok(())
    }

    #[cfg(google_cloud_unstable_bigquery_storage_read)]
    #[tokio::test]
    async fn test_bigquery_storage_read_forwards_config() -> anyhow::Result<()> {
        use google_cloud_auth::credentials::mds;
        use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
        use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt};
        use std::time::Duration;

        let creds = mds::Builder::default()
            .with_universe_domain("my-universe.com")
            .build()?;
        let backoff = ExponentialBackoffBuilder::new()
            .with_initial_delay(Duration::from_millis(250))
            .build()?;
        let client = BigQuery::builder()
            .with_storage_read(true)
            .with_storage_read_endpoint("https://custom.storage.endpoint:1234")
            .with_credentials(creds)
            .with_universe_domain("my-universe.com")
            .with_tracing()
            .with_retry_policy(Aip194Strict.with_attempt_limit(4))
            .with_backoff_policy(backoff)
            .build()
            .await?;
        assert!(client.is_storage_read_enabled());
        let debug_str = format!("{:?}", client.read_client);
        assert!(
            debug_str.contains("custom.storage.endpoint"),
            "expected custom storage endpoint in read_client debug output, got: {debug_str}"
        );
        assert!(
            debug_str.contains("my-universe.com"),
            "expected universe domain in read_client debug output, got: {debug_str}"
        );
        assert!(
            debug_str.contains("tracing_attributes: Some"),
            "expected tracing attributes in read_client debug output, got: {debug_str}"
        );
        assert!(
            debug_str.contains("maximum_attempts: 4"),
            "expected custom retry policy in read_client debug output, got: {debug_str}"
        );
        assert!(
            debug_str.contains("250ms"),
            "expected custom backoff policy in read_client debug output, got: {debug_str}"
        );
        assert!(
            debug_str.contains("len: 1"),
            "expected XGoogApiClient extension in read_client debug output, got: {debug_str}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_builder_with_project_id() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_project_id("test-proj")
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        assert_eq!(client.project_id.as_deref(), Some("test-proj"));
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_query_inherits_project_id() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_project_id("test-proj")
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let query_builder = client.query("SELECT 1");
        assert_eq!(query_builder.project_id.as_deref(), Some("test-proj"));
        assert_eq!(
            query_builder.options.quota_project().as_deref(),
            Some("test-proj")
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_query_overrides_project_id() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_project_id("test-proj")
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let query_builder = client.query("SELECT 1").with_project_id("override-proj");
        assert_eq!(query_builder.project_id.as_deref(), Some("override-proj"));
        assert_eq!(
            query_builder.options.quota_project().as_deref(),
            Some("override-proj")
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_query_without_project_id() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let query_builder = client.query("SELECT 1");
        assert!(query_builder.project_id.is_none());
        assert!(query_builder.options.quota_project().is_none());
        assert!(query_builder.read_client.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_query_forwards_read_client() -> anyhow::Result<()> {
        let mut client =
            BigQuery::from_job_service(create_job_service(MockJobService::new()), None);
        client.read_client = Some(create_read_client());
        let query_builder = client.query("SELECT 1");
        assert!(query_builder.read_client.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_attach_job() -> anyhow::Result<()> {
        let mut mock = MockJobService::new();
        mock.expect_get_job().returning(|req, _| {
            assert_eq!(req.project_id, "test-proj");
            assert_eq!(req.job_id, "job_123");
            let job = Job::new()
                .set_job_reference(
                    JobReference::new()
                        .set_project_id("test-proj")
                        .set_job_id("job_123"),
                )
                .set_configuration(
                    JobConfiguration::new()
                        .set_query(JobConfigurationQuery::new().set_query("SELECT 1")),
                );
            Ok(Response::from(job))
        });
        let mut client = BigQuery::from_job_service(create_job_service(mock), None);
        client.read_client = Some(create_read_client());
        let job_ref = JobReference::new()
            .set_project_id("test-proj")
            .set_job_id("job_123");
        let query = client.attach_job(job_ref).await?;
        assert!(query.read_client.is_some());
        let job_ref = query
            .metadata()
            .job_reference
            .as_ref()
            .expect("job_reference should be set");
        assert_eq!(job_ref.project_id, "test-proj");
        assert_eq!(job_ref.job_id, "job_123");
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_attach_job_inherits_project_id() -> anyhow::Result<()> {
        let mut mock = MockJobService::new();
        mock.expect_get_job().returning(|req, _| {
            assert_eq!(req.project_id, "client-proj");
            assert_eq!(req.job_id, "job_456");
            let job = Job::new()
                .set_job_reference(
                    JobReference::new()
                        .set_project_id("client-proj")
                        .set_job_id("job_456"),
                )
                .set_configuration(
                    JobConfiguration::new()
                        .set_query(JobConfigurationQuery::new().set_query("SELECT 1")),
                );
            Ok(Response::from(job))
        });
        let client =
            BigQuery::from_job_service(create_job_service(mock), Some("client-proj".to_string()));
        let job_ref = JobReference::new().set_job_id("job_456");
        let query = client.attach_job(job_ref).await?;
        let job_ref = query
            .metadata()
            .job_reference
            .as_ref()
            .expect("job_reference should be set");
        assert_eq!(job_ref.project_id, "client-proj");
        assert_eq!(job_ref.job_id, "job_456");
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_attach_job_missing_project_id() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let job_ref = JobReference::new().set_job_id("job_789");
        let err = client
            .attach_job(job_ref)
            .await
            .expect_err("should return an error when project_id is missing");
        assert!(
            matches!(&err, QueryError::Rpc { source } if source.is_binding()),
            "expected Binding error for missing project ID, got {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_attach_job_empty_job_id() -> anyhow::Result<()> {
        let client = BigQuery::builder()
            .with_project_id("client-proj")
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let job_ref = JobReference::new();
        let err = client
            .attach_job(job_ref)
            .await
            .expect_err("should return an error when job_id is empty");
        assert!(
            matches!(&err, QueryError::Rpc { source } if source.is_binding()),
            "expected Binding error for empty job ID, got {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_attach_job_unsupported_job_type() -> anyhow::Result<()> {
        let mut mock = MockJobService::new();
        mock.expect_get_job().returning(|_, _| {
            let job = Job::new().set_configuration(JobConfiguration::new());
            Ok(Response::from(job))
        });
        let client =
            BigQuery::from_job_service(create_job_service(mock), Some("client-proj".to_string()));
        let job_ref = JobReference::new().set_job_id("job_extract");
        let err = client
            .attach_job(job_ref)
            .await
            .expect_err("should return an error for non-query job");
        assert!(
            matches!(&err, QueryError::UnsupportedJobType),
            "expected UnsupportedJobType, got {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_attach_job_failed_job() -> anyhow::Result<()> {
        use google_cloud_bigquery_v2::model::{ErrorProto, JobConfigurationQuery, JobStatus};

        let mut mock = MockJobService::new();
        mock.expect_get_job().returning(|_, _| {
            let err_proto = ErrorProto::new()
                .set_reason("invalidQuery")
                .set_message("Syntax error");
            let job = Job::new()
                .set_configuration(
                    JobConfiguration::new()
                        .set_query(JobConfigurationQuery::new().set_query("SELECT * FROM")),
                )
                .set_status(
                    JobStatus::new()
                        .set_state("DONE")
                        .set_error_result(err_proto.clone())
                        .set_errors(vec![err_proto]),
                );
            Ok(Response::from(job))
        });
        let client =
            BigQuery::from_job_service(create_job_service(mock), Some("client-proj".to_string()));
        let job_ref = JobReference::new().set_job_id("job_failed");
        let err = client
            .attach_job(job_ref)
            .await
            .expect_err("should return an error for failed query job");
        assert!(
            matches!(&err, QueryError::JobFailed { errors } if errors.len() == 1 && errors[0].reason == "invalidQuery"),
            "expected JobFailed, got {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_bigquery_calls_send_veneer_header_not_gapic() -> anyhow::Result<()> {
        use httptest::{Expectation, Server, all_of, matchers::*, responders::*};
        use serde_json::json;

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/bigquery/v2/projects/test-proj/jobs/job_123"),
                request::headers(contains((
                    "x-goog-api-client",
                    matches(format!("gccl/{}", env!("CARGO_PKG_VERSION"))),
                ))),
                not(request::headers(contains((
                    "x-goog-api-client",
                    matches("gapic/"),
                )))),
            ])
            .respond_with(json_encoded(json!({
                "jobReference": {
                    "projectId": "test-proj",
                    "jobId": "job_123"
                },
                "configuration": {
                    "query": {
                        "query": "SELECT 1"
                    }
                },
                "status": {
                    "state": "DONE"
                }
            }))),
        );

        let client = BigQuery::builder()
            .with_endpoint(server.url_str(""))
            .with_credentials(Anonymous::new().build())
            .with_project_id("test-proj")
            .build()
            .await?;

        let job_ref = JobReference::new().set_job_id("job_123");
        let query = client.attach_job(job_ref).await?;
        let metadata = query.metadata();
        assert_eq!(
            metadata.job_reference.as_ref().map(|j| j.job_id.as_str()),
            Some("job_123")
        );

        Ok(())
    }
}
