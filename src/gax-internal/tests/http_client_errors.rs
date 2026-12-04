// Copyright 2024 Google LLC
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

#[cfg(all(test, feature = "_internal-http-client"))]
mod tests {
    use google_cloud_auth::credentials::{Credentials, anonymous::Builder as Anonymous};
    use google_cloud_gax::options::*;
    use google_cloud_gax::retry_policy::NeverRetry;
    use google_cloud_gax_internal::http::ReqwestClient;
    use google_cloud_gax_internal::options::ClientConfig;
    use serde_json::{Value, json};

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn test_credentials() -> Credentials {
        Anonymous::new().build()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_error_with_status() -> Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let client = echo_server::builder(endpoint)
            .with_credentials(test_credentials())
            .build()
            .await?;

        let builder = client.builder(reqwest::Method::GET, "/error".into());
        let body = json!({});
        let response = client
            .execute::<Value, Value>(builder, Some(body), RequestOptions::default())
            .await;

        match response {
            Ok(v) => panic!("expected an error got={v:?}"),
            Err(e) => {
                assert!(e.http_headers().is_some(), "missing headers in {e:?}");
                let headers = e.http_headers().unwrap();
                assert!(!headers.is_empty(), "empty headers in {e:?}");
                let got = e.status();
                let want = echo_server::make_status()?;
                assert_eq!(got, Some(&want));
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn connection_error() -> Result<()> {
        let mut config = ClientConfig::default();
        config.cred = Anonymous::new().build().into();
        let mut options = RequestOptions::default();
        options.set_retry_policy(NeverRetry);
        let client = ReqwestClient::new(config, "http://localhost:1").await?;

        let builder = client.builder(reqwest::Method::GET, "/".into());
        let response = client
            .execute::<Value, Value>(builder, Some(json!({})), options)
            .await;

        assert!(
            matches!(response, Err(ref e) if e.is_connect()),
            "{response:?}"
        );

        Ok(())
    }
    #[cfg(all(test, feature = "_internal-http-client"))]
    mod tracing_tests {
        use super::*;
        use google_cloud_test_utils::test_layer::TestLayer;
        use opentelemetry_semantic_conventions::trace as semconv;

        #[tokio::test]
        async fn test_connection_error_with_tracing_on() -> Result<()> {
            use serde_json::Value;
            let endpoint = "http://localhost:1"; // Non-existent port
            let mut config = ClientConfig::default();
            config.tracing = true;
            config.cred = Some(test_credentials());
            let mut options = RequestOptions::default();
            options.set_retry_policy(NeverRetry);
            let client = ReqwestClient::new(config, endpoint).await?;

            let guard = TestLayer::initialize();

            let builder = client.builder(reqwest::Method::GET, "/".into());
            let mut test_info =
                google_cloud_gax_internal::options::InstrumentationClientInfo::default();
            test_info.service_name = "test-service";
            test_info.client_version = "1.2.3";
            test_info.client_artifact = "test-artifact";
            test_info.default_host = "localhost";
            let recorder =
                google_cloud_gax_internal::observability::RequestRecorder::new(test_info);

            let result = recorder
                .scope(async {
                    client
                        .execute::<Value, Value>(builder, Option::<Value>::None, options)
                        .await
                })
                .await;

            assert!(result.is_err(), "Expected connection error");

            let spans = TestLayer::capture(&guard);
            assert_eq!(spans.len(), 1, "Should capture one span: {:?}", spans);

            let span = &spans[0];
            let attributes = &span.attributes;
            assert_eq!(
                span.name, "http_request",
                "Span name mismatch: {:?}, all attributes: {:?}",
                span, attributes
            );

            assert_eq!(
                attributes.get("error.type"),
                Some(&"CLIENT_CONNECTION_ERROR".into()),
                "Span 0: '{}' mismatch, all attributes: {:?}",
                "error.type",
                attributes
            );
            assert!(
                !attributes.contains_key("http.response.status_code"),
                "Span 0: '{}' should not be present on connection error, all attributes: {:?}",
                semconv::HTTP_RESPONSE_STATUS_CODE,
                attributes
            );

            assert_eq!(
                attributes.get("otel.status_code"),
                Some(&"ERROR".into()),
                "Span 0: 'otel.status_code' mismatch, all attributes: {:?}",
                attributes
            );
            let status_description = attributes.get("otel.status_description").unwrap();
            match status_description {
                google_cloud_test_utils::test_layer::AttributeValue::String(s) => {
                    assert!(
                        s.contains("error sending request"),
                        "Span 0: 'otel.status_description' should contain 'error sending request', got: {:?}, all attributes: {:?}",
                        s,
                        attributes
                    );
                }
                _ => panic!("Expected string for otel.status_description"),
            };

            Ok(())
        }

        #[tokio::test]
        async fn test_redirect_error_with_tracing_on() -> Result<()> {
            use httptest::{Expectation, ServerPool, matchers::*, responders::*};
            use serde_json::Value;

            let server_pool = ServerPool::new(1);
            let server = server_pool.get_server();
            let endpoint = server.url("/").to_string(); // Base endpoint
            let redirect_url = server.url("/loop").to_string();

            server.expect(
                Expectation::matching(request::method_path("GET", "/loop"))
                    .times(0..100)
                    .respond_with(
                        status_code(302).insert_header("location", redirect_url.as_str()),
                    ),
            );

            let mut config = ClientConfig::default();
            config.tracing = true;
            config.disable_follow_redirects = false;
            config.cred = Some(test_credentials());
            let client = ReqwestClient::new(config, &endpoint).await?;

            let guard = TestLayer::initialize();

            let builder = client.builder(reqwest::Method::GET, "loop".into());
            let mut test_info =
                google_cloud_gax_internal::options::InstrumentationClientInfo::default();
            test_info.service_name = "test-service";
            test_info.client_version = "1.2.3";
            test_info.client_artifact = "test-artifact";
            test_info.default_host = "localhost";
            let recorder =
                google_cloud_gax_internal::observability::RequestRecorder::new(test_info);

            let result = recorder
                .scope(async {
                    client
                        .execute::<Value, Value>(
                            builder,
                            Option::<Value>::None,
                            RequestOptions::default(),
                        )
                        .await
                })
                .await;

            assert!(result.is_err(), "Expected redirect error");

            let spans = TestLayer::capture(&guard);
            assert_eq!(spans.len(), 1, "Should capture one span: {:?}", spans);

            let span = &spans[0];
            let attributes = &span.attributes;
            assert_eq!(
                span.name, "http_request",
                "Span name mismatch: {:?}, all attributes: {:?}",
                span, attributes
            );

            assert_eq!(
                attributes.get("error.type"),
                Some(&"CLIENT_CONNECTION_ERROR".into()),
                "Span 0: {} mismatch, all attributes: {:?}",
                semconv::ERROR_TYPE,
                attributes
            );
            assert!(
                !attributes.contains_key("http.response.status_code"),
                "Span 0: {} should not be present on redirect error, all attributes: {:?}",
                "http.response.status_code",
                attributes
            );

            assert_eq!(
                attributes.get("otel.status_code"),
                Some(&"ERROR".into()),
                "Span 0: 'otel.status_code' mismatch, all attributes: {:?}",
                attributes
            );
            let status_description = attributes.get("otel.status_description").unwrap();
            match status_description {
                google_cloud_test_utils::test_layer::AttributeValue::String(s) => {
                    assert!(
                        s.contains("error following redirect"),
                        "Span 0: 'otel.status_description' should contain 'error following redirect', got: {:?}, all attributes: {:?}",
                        s,
                        attributes
                    );
                }
                _ => panic!("Expected string for otel.status_description"),
            };

            Ok(())
        }

        #[tokio::test]
        async fn test_redirect_not_followed_by_default_with_tracing_on() -> Result<()> {
            use httptest::{Expectation, Server, matchers::*, responders::*};
            use serde_json::Value;

            let server = Server::run();
            let endpoint = server.url("/").to_string();
            let redirect_url = server.url("/loop").to_string();

            server.expect(
                Expectation::matching(request::method_path("GET", "/loop"))
                    .times(1)
                    .respond_with(
                        status_code(302).insert_header("location", redirect_url.as_str()),
                    ),
            );

            let mut config = ClientConfig::default();
            config.tracing = true;
            config.cred = Some(test_credentials());
            let client = ReqwestClient::new(config, &endpoint).await?;

            let guard = TestLayer::initialize();

            let builder = client.builder(reqwest::Method::GET, "loop".into());
            let mut test_info =
                google_cloud_gax_internal::options::InstrumentationClientInfo::default();
            test_info.service_name = "test-service";
            test_info.client_version = "1.2.3";
            test_info.client_artifact = "test-artifact";
            test_info.default_host = "localhost";
            let recorder =
                google_cloud_gax_internal::observability::RequestRecorder::new(test_info);

            let result = recorder
                .scope(async {
                    client
                        .execute::<Value, Value>(
                            builder,
                            Option::<Value>::None,
                            RequestOptions::default(),
                        )
                        .await
                })
                .await;

            let err = result.expect_err("Expected HTTP 302 error");
            assert_eq!(err.http_status_code(), Some(302), "{err:?}");

            let spans = TestLayer::capture(&guard);
            assert_eq!(spans.len(), 1, "Should capture one span: {:?}", spans);

            let attributes = &spans[0].attributes;
            assert_eq!(
                attributes.get("error.type"),
                Some(&"302".into()),
                "Span 0: {} mismatch, all attributes: {:?}",
                semconv::ERROR_TYPE,
                attributes
            );
            assert_eq!(
                attributes.get("http.response.status_code"),
                Some(&302_i64.into()),
                "Span 0: {} mismatch, all attributes: {:?}",
                semconv::HTTP_RESPONSE_STATUS_CODE,
                attributes
            );
            assert_eq!(
                attributes.get("otel.status_code"),
                Some(&"ERROR".into()),
                "Span 0: 'otel.status_code' mismatch, all attributes: {:?}",
                attributes
            );

            Ok(())
        }
    }
}
