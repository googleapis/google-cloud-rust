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

#[cfg(all(test, feature = "run-integration-tests"))]
mod bigquery {
    use google_cloud_test_utils::errors::anydump;
    use google_cloud_test_utils::tracing::enable_tracing;

    #[tokio::test]
    async fn run_dataset_service() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::dataset_admin()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_job_service() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::job_service()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_query_client() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_query_client_datatypes() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client_datatypes(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_query_client_numeric_limits() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client_numeric_limits(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_query_client_multi_page() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client_multi_page(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_query_client_job() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::query_client_job()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_query_client_nested_types() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client_nested_types(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_query_client_collation() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client_collation(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_query_client_metadata() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::query_client_metadata()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_query_client_polled_large_result() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::query_client_polled_large_result()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_query_client_spilled_result() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        for format in integration_tests_bigquery::QUERY_FORMATS {
            integration_tests_bigquery::query_client_spilled_result(format)
                .await
                .inspect_err(anydump)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn run_reads() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::run_reads()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_writes() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::run_writes()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_job_service_poller_heavy() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::job_service_poller_heavy()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_job_service_poller() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::job_service_poller()
            .await
            .inspect_err(anydump)
    }

    #[tokio::test]
    async fn run_job_service_poller_error() -> anyhow::Result<()> {
        let _guard = enable_tracing();
        integration_tests_bigquery::job_service_poller_error()
            .await
            .inspect_err(anydump)
    }
}
