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

//! Integration tests that spin up a local pass-through proxy and temporarily
//! clear `SPANNER_EMULATOR_HOST` while constructing the proxy-targeted client.
//!
//! Kept in a separate test binary and serialized via `serial_test` so env var
//! isolation does not race with parallel test suites in `driver.rs`.

#[cfg(all(test, feature = "run-integration-tests"))]
mod spanner_proxy {
    use integration_tests_spanner::client;
    use serial_test::serial;

    const TOTAL_TEST_SUITES: usize = 2;

    #[tokio::test]
    #[serial]
    async fn run_inline_begin_fallback_proxy_test() -> anyhow::Result<()> {
        let db_client_val = match client::create_database_client().await {
            Some(c) => c,
            None => {
                client::finish_test(TOTAL_TEST_SUITES).await;
                return Ok(());
            }
        };

        let res = integration_tests_spanner::query::inline_begin_fallback(&db_client_val).await;
        client::finish_test(TOTAL_TEST_SUITES).await;
        res
    }

    #[tokio::test]
    #[serial]
    async fn run_concurrent_explicit_begin_proxy_test() -> anyhow::Result<()> {
        if client::create_database_client().await.is_none() {
            client::finish_test(TOTAL_TEST_SUITES).await;
            return Ok(());
        }

        let res =
            integration_tests_spanner::read_only_transaction_concurrent_queries::test_concurrent_explicit_begin_with_snapshot_consistency()
                .await;
        client::finish_test(TOTAL_TEST_SUITES).await;
        res
    }
}
