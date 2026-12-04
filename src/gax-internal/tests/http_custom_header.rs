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

mod mock_credentials;

#[cfg(all(test, feature = "_internal-http-client"))]
mod tests {
    use super::mock_credentials::{MockCredentials, mock_credentials};
    use google_cloud_auth::credentials::{CacheableResource, Credentials, EntityTag};
    use google_cloud_gax::options::RequestOptions;
    use google_cloud_gax::options::internal::RequestOptionsExt;
    use http::{HeaderMap, HeaderValue, header::HeaderName};
    use serde_json::json;

    const X_ALLOWED_LOCATIONS: &str = "x-allowed-locations";
    const X_GOOG_USER_PROJECT: &str = "x-goog-user-project";

    fn with_custom_header(
        options: RequestOptions,
        name: &'static str,
        value: &'static str,
    ) -> RequestOptions {
        let mut headers = options
            .get_extension::<HeaderMap>()
            .cloned()
            .unwrap_or_default();
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
        options.insert_extension(headers)
    }

    #[tokio::test]
    async fn custom_headers_emit_on_wire() -> anyhow::Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            HeaderName::from_static("x-global-only"),
            HeaderValue::from_static("global-123"),
        );
        global_headers.insert(
            HeaderName::from_static("x-foo"),
            HeaderValue::from_static("global-foo"),
        );

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock_credentials()))
            .with_extension(global_headers)
            .build()
            .await?;

        let builder = client.builder(reqwest::Method::GET, "/echo".into());
        let mut options = RequestOptions::default();
        options = with_custom_header(options, "x-client-tracking-id", "req-12345");
        options = with_custom_header(options, "x-foo", "bar");

        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options)
            .await?
            .into_body();

        assert_eq!(
            get_header_value(&response, "x-global-only").as_deref(),
            Some("global-123"),
            "{response:?}"
        );
        assert_eq!(
            get_header_value(&response, "x-client-tracking-id").as_deref(),
            Some("req-12345"),
            "{response:?}"
        );
        assert_eq!(
            get_header_value(&response, "x-foo").as_deref(),
            Some("bar"),
            "{response:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn system_headers_overwrite_custom_headers() -> anyhow::Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let mut mock = MockCredentials::new();
        mock.expect_headers().returning(|_exts| {
            let mut map = HeaderMap::new();
            map.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_static("Bearer valid-token"),
            );
            map.insert(
                HeaderName::from_static(X_ALLOWED_LOCATIONS),
                HeaderValue::from_static("0x1234"),
            );
            Ok(CacheableResource::New {
                data: map,
                entity_tag: EntityTag::default(),
            })
        });
        mock.expect_universe_domain().returning(|| None);

        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer global-fake"),
        );
        global_headers.insert(
            HeaderName::from_static(X_ALLOWED_LOCATIONS),
            HeaderValue::from_static("0xglobal"),
        );
        global_headers.insert(
            HeaderName::from_static("x-goog-api-key"),
            HeaderValue::from_static("global-api-key"),
        );
        global_headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("global-agent"),
        );
        global_headers.insert(
            HeaderName::from_static(X_GOOG_USER_PROJECT),
            HeaderValue::from_static("global-project"),
        );

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock))
            .with_extension(global_headers)
            .build()
            .await?;

        let builder = client.builder(reqwest::Method::GET, "/echo".into());
        let mut options = RequestOptions::default();
        options = with_custom_header(options, "authorization", "Bearer fake-token");
        options = with_custom_header(options, X_ALLOWED_LOCATIONS, "");
        options = with_custom_header(options, "x-goog-api-key", "fake-api-key");
        options = with_custom_header(options, "user-agent", "fake-agent");
        options = with_custom_header(options, X_GOOG_USER_PROJECT, "fake-project");

        options.set_user_agent("real-sdk-agent");
        options.set_quota_project("real-project");

        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options)
            .await?
            .into_body();

        assert_eq!(
            get_header_value(&response, "authorization").as_deref(),
            Some("Bearer valid-token"),
            "{response:?}"
        );
        assert_eq!(
            get_header_value(&response, X_ALLOWED_LOCATIONS).as_deref(),
            Some("0x1234"),
            "{response:?}"
        );
        assert!(
            get_header_value(&response, "x-goog-api-key").is_none(),
            "{response:?}"
        );
        assert_eq!(
            get_header_value(&response, "user-agent").as_deref(),
            Some("real-sdk-agent"),
            "{response:?}"
        );
        assert_eq!(
            get_header_value(&response, X_GOOG_USER_PROJECT).as_deref(),
            Some("real-project"),
            "{response:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn system_headers_unset_strip_custom_headers() -> anyhow::Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer global-fake"),
        );
        global_headers.insert(
            HeaderName::from_static(X_ALLOWED_LOCATIONS),
            HeaderValue::from_static("0xglobal"),
        );
        global_headers.insert(
            HeaderName::from_static("x-goog-api-key"),
            HeaderValue::from_static("global-api-key"),
        );
        global_headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("global-agent"),
        );
        global_headers.insert(
            HeaderName::from_static(X_GOOG_USER_PROJECT),
            HeaderValue::from_static("global-project"),
        );

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock_credentials()))
            .with_extension(global_headers)
            .build()
            .await?;

        let builder = client.builder(reqwest::Method::GET, "/echo".into());
        let mut options = RequestOptions::default();
        options = with_custom_header(options, "user-agent", "fake-agent");
        options = with_custom_header(options, X_GOOG_USER_PROJECT, "fake-project");
        options = with_custom_header(options, "authorization", "Bearer fake-token");
        options = with_custom_header(options, X_ALLOWED_LOCATIONS, "");
        options = with_custom_header(options, "x-goog-api-key", "fake-api-key");

        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options)
            .await?
            .into_body();

        assert!(
            get_header_value(&response, "user-agent").is_none(),
            "user-agent should be stripped when unset on options: {response:?}"
        );
        assert!(
            get_header_value(&response, X_GOOG_USER_PROJECT).is_none(),
            "x-goog-user-project should be stripped when unset on options: {response:?}"
        );
        assert!(
            get_header_value(&response, "authorization").is_none(),
            "authorization should be stripped when unset on options: {response:?}"
        );
        assert!(
            get_header_value(&response, X_ALLOWED_LOCATIONS).is_none(),
            "x-allowed-locations should be stripped when unset on credentials: {response:?}"
        );
        assert!(
            get_header_value(&response, "x-goog-api-key").is_none(),
            "x-goog-api-key should be stripped when unset on options: {response:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn global_x_allowed_locations_stripped_without_per_request_headers() -> anyhow::Result<()>
    {
        let (endpoint, _server) = echo_server::start().await?;

        // Specifically verify global `with_extension(HeaderMap)` (which populates
        // `reqwest::ClientBuilder::default_headers`) does not leak `x-allowed-locations`
        // when credentials omit it and no per-request custom headers are set.
        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            HeaderName::from_static(X_ALLOWED_LOCATIONS),
            HeaderValue::from_static("0xglobal"),
        );

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock_credentials()))
            .with_extension(global_headers)
            .build()
            .await?;

        let builder = client.builder(reqwest::Method::GET, "/echo".into());
        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), RequestOptions::default())
            .await?
            .into_body();

        assert!(
            get_header_value(&response, X_ALLOWED_LOCATIONS).is_none(),
            "global x-allowed-locations must not leak via reqwest default_headers: {response:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn api_client_header_default_builder_header_preserved() -> anyhow::Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock_credentials()))
            .build()
            .await?;

        let builder = client
            .builder(reqwest::Method::GET, "/echo".into())
            .header("x-goog-api-client", "gapic/1.2.3");
        let options = RequestOptions::default();

        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options)
            .await?
            .into_body();

        let val = get_header_value(&response, "x-goog-api-client").expect("header present");
        assert_eq!(val, "gapic/1.2.3");

        Ok(())
    }

    #[tokio::test]
    async fn api_client_header_client_extension() -> anyhow::Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock_credentials()))
            .with_extension(google_cloud_gax_internal::api_header::XGoogApiClient {
                name: "storage",
                library_type: google_cloud_gax_internal::api_header::GCCL,
                version: "1.0.0",
            })
            .build()
            .await?;

        let builder = client
            .builder(reqwest::Method::GET, "/echo".into())
            .header("x-goog-api-client", "gapic/0.0.0 rest/1.2.3");
        let options = RequestOptions::default();

        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options)
            .await?
            .into_body();

        let val = get_header_value(&response, "x-goog-api-client").expect("header present");
        assert!(val.contains("gccl/1.0.0"), "{val}");
        assert!(val.contains("rest/"), "{val}");
        assert!(!val.contains("gapic/"), "{val}");

        Ok(())
    }

    #[tokio::test]
    async fn custom_header_does_not_override_api_client() -> anyhow::Result<()> {
        let (endpoint, _server) = echo_server::start().await?;

        let client = echo_server::builder(endpoint)
            .with_credentials(Credentials::from(mock_credentials()))
            .with_extension(google_cloud_gax_internal::api_header::XGoogApiClient {
                name: "trusted-veneer",
                library_type: google_cloud_gax_internal::api_header::GCCL,
                version: "1.0.0",
            })
            .build()
            .await?;

        let builder = client
            .builder(reqwest::Method::GET, "/echo".into())
            .header("x-goog-api-client", "gapic/0.0.0 rest/1.2.3");
        let mut options = RequestOptions::default();
        options = with_custom_header(options, "x-goog-api-client", "malicious-header");

        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options)
            .await?
            .into_body();

        let val = get_header_value(&response, "x-goog-api-client").expect("header present");
        assert!(val.contains("gccl/1.0.0"), "{val}");
        assert!(!val.contains("malicious-header"), "{val}");

        Ok(())
    }

    #[tokio::test]
    async fn custom_host_header_is_stripped() -> anyhow::Result<()> {
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax_internal::attempt_info::AttemptInfo;

        let (endpoint, _server) = echo_server::start().await?;
        let expected_host = http::Uri::try_from(endpoint.as_str())?
            .host()
            .expect("endpoint has host")
            .to_string();

        // 1. Global custom Host header only (with a legitimate custom header).
        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            http::header::HOST,
            HeaderValue::from_static("global-spoof.example.com"),
        );
        global_headers.insert(
            HeaderName::from_static("x-global-ok"),
            HeaderValue::from_static("global-ok"),
        );
        let client_with_global = echo_server::builder(endpoint.clone())
            .with_credentials(Anonymous::new().build())
            .with_extension(global_headers)
            .build()
            .await?;

        let builder = client_with_global.builder(reqwest::Method::GET, "/echo".into());
        let response: serde_json::Value = client_with_global
            .execute(builder, Some(json!({})), RequestOptions::default())
            .await?
            .into_body();
        assert_eq!(
            get_header_value(&response, "host").as_deref(),
            Some(expected_host.as_str()),
            "global custom Host must be stripped: {response:?}"
        );
        assert_eq!(
            get_header_value(&response, "x-global-ok").as_deref(),
            Some("global-ok"),
            "{response:?}"
        );

        // 2. Per-request custom Host header only (with a legitimate custom header).
        let client = echo_server::builder(endpoint.clone())
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let mut options = RequestOptions::default();
        options = with_custom_header(options, "host", "request-spoof.example.com");
        options = with_custom_header(options, "x-request-ok", "request-ok");

        let builder = client.builder(reqwest::Method::GET, "/echo".into());
        let response: serde_json::Value = client
            .execute(builder, Some(json!({})), options.clone())
            .await?
            .into_body();
        assert_eq!(
            get_header_value(&response, "host").as_deref(),
            Some(expected_host.as_str()),
            "per-request custom Host must be stripped on execute(): {response:?}"
        );
        assert_eq!(
            get_header_value(&response, "x-request-ok").as_deref(),
            Some("request-ok"),
            "{response:?}"
        );

        // 3. Both global and per-request custom Host headers on http_builder() and http_builder_with_url().
        let response = client_with_global
            .http_builder(reqwest::Method::GET, "/echo")
            .send(options.clone(), AttemptInfo::new(0))
            .await?
            .json::<serde_json::Value>()
            .await?;
        assert_eq!(
            get_header_value(&response, "host").as_deref(),
            Some(expected_host.as_str()),
            "custom Host must be stripped on http_builder(): {response:?}"
        );

        let response = client_with_global
            .http_builder_with_url(
                reqwest::Method::GET,
                &format!("{endpoint}/echo"),
                "https://test.googleapis.com",
            )?
            .send(options, AttemptInfo::new(0))
            .await?
            .json::<serde_json::Value>()
            .await?;
        assert_eq!(
            get_header_value(&response, "host").as_deref(),
            Some(expected_host.as_str()),
            "custom Host must be stripped on http_builder_with_url(): {response:?}"
        );

        Ok(())
    }

    fn get_header_value(response: &serde_json::Value, name: &str) -> Option<String> {
        response
            .as_object()
            .and_then(|o| o.get("headers"))
            .and_then(|h| h.get(name))
            .and_then(|v| v.as_str())
            .map(str::to_string)
    }
}
