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

//! Verifies that `Storage::builder().build()` reads the tracing environment
//! variables from the process environment.
//!
//! These tests change the process environment, so they live in their own test
//! binary and run serially.

#[cfg(test)]
mod tests {
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_gax::retry_policy::NeverRetry;
    use google_cloud_storage::builder::storage::ClientBuilder;
    use google_cloud_storage::client::Storage;
    use google_cloud_test_utils::test_layer::TestLayer;
    use httptest::{Expectation, Server, matchers::request, responders::status_code};
    use scoped_env::ScopedEnv;
    use serial_test::serial;

    const TRACES_VAR: &str = "GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES";
    const LOGGING_VAR: &str = "GOOGLE_CLOUD_RUST_LOGGING";

    /// Sets (or removes, if `None`) both tracing environment variables.
    fn set_env(
        traces: Option<&'static str>,
        logging: Option<&'static str>,
    ) -> [ScopedEnv<&'static str>; 2] {
        let traces = match traces {
            Some(v) => ScopedEnv::set(TRACES_VAR, v),
            None => ScopedEnv::remove(TRACES_VAR),
        };
        let logging = match logging {
            Some(v) => ScopedEnv::set(LOGGING_VAR, v),
            None => ScopedEnv::remove(LOGGING_VAR),
        };
        [traces, logging]
    }

    /// Builds a client with `configure`, makes one request, and returns
    /// whether the `Storage` stub and the HTTP transport emitted spans.
    async fn traced(
        configure: impl FnOnce(ClientBuilder) -> ClientBuilder,
    ) -> anyhow::Result<(bool, bool)> {
        let guard = TestLayer::initialize();
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/storage/v1/b/test-bucket/o/test-object",
            ))
            .times(1)
            .respond_with(status_code(404)),
        );
        let builder = Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .with_grpc_subchannel_count(1)
            .with_retry_policy(NeverRetry);
        let client = configure(builder).build().await?;
        let response = client
            .read_object("projects/_/buckets/test-bucket", "test-object")
            .send()
            .await;
        assert!(response.is_err(), "{response:?}");

        let captured = TestLayer::capture(&guard);
        let stub = captured.iter().any(|s| s.name == "client_request");
        let transport = captured.iter().any(|s| s.name == "http_request");
        Ok((stub, transport))
    }

    #[tokio::test]
    #[serial]
    async fn default_is_disabled() -> anyhow::Result<()> {
        let _env = set_env(None, None);
        assert_eq!(traced(|b| b).await?, (false, false));
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn builder_enables_without_env() -> anyhow::Result<()> {
        let _env = set_env(None, None);
        assert_eq!(traced(|b| b.with_tracing()).await?, (true, true));
        assert_eq!(
            traced(|b| b.with_tracing_enabled(true)).await?,
            (true, true)
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn logging_true_enables_stub_and_transport() -> anyhow::Result<()> {
        let _env = set_env(None, Some("true"));
        assert_eq!(traced(|b| b).await?, (true, true));
        assert_eq!(
            traced(|b| b.with_tracing_enabled(false)).await?,
            (true, true)
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn logging_false_disables_builder_choice() -> anyhow::Result<()> {
        let _env = set_env(None, Some("false"));
        assert_eq!(traced(|b| b.with_tracing()).await?, (false, false));
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn traces_false_overrides_logging_and_builder() -> anyhow::Result<()> {
        let _env = set_env(Some("false"), Some("true"));
        assert_eq!(traced(|b| b.with_tracing()).await?, (false, false));
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn traces_true_overrides_logging_and_builder() -> anyhow::Result<()> {
        let _env = set_env(Some(" TRUE "), Some("false"));
        assert_eq!(
            traced(|b| b.with_tracing_enabled(false)).await?,
            (true, true)
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn traces_invalid_falls_through() -> anyhow::Result<()> {
        let _env = set_env(Some("not-a-bool"), None);
        assert_eq!(traced(|b| b.with_tracing()).await?, (true, true));
        assert_eq!(traced(|b| b).await?, (false, false));
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn last_call_wins_without_env() -> anyhow::Result<()> {
        let _env = set_env(None, None);
        assert_eq!(
            traced(|b| b.with_tracing().with_tracing_enabled(false)).await?,
            (false, false)
        );
        assert_eq!(
            traced(|b| b.with_tracing_enabled(false).with_tracing()).await?,
            (true, true)
        );
        Ok(())
    }
}
