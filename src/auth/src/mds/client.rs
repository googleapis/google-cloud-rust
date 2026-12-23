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

use crate::errors::{CredentialsError, from_gax_error, non_retryable};
use crate::http_client::mds_client;
use crate::token::Token;
use bytes::Bytes;
use google_cloud_gax::backoff_policy::BackoffPolicyArg;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{NeverRetry, RetryPolicyArg};
use google_cloud_gax::retry_throttler::{
    AdaptiveThrottler, RetryThrottlerArg, SharedRetryThrottler,
};
use reqwest::{Client as ReqwestClient, RequestBuilder};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// A client for GCP Compute Engine Metadata Service (MDS).
#[derive(Clone, Debug)]
pub(crate) struct Client {
    endpoint: String,
    /// True if the endpoint was NOT overridden by env var or constructor arg.
    pub(crate) is_default_endpoint: bool,
    retry_config: RetryConfig,
    http_client: ReqwestClient,
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub(crate) struct MDSTokenResponse {
    pub(crate) access_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) expires_in: Option<u64>,
    pub(crate) token_type: String,
}

const INVALID_METADATA_FLAVOR_MSG: &str =
    "response missing or invalid Metadata-Flavor: Google header";

impl Client {
    /// Creates a new client for the Metadata Service.
    pub(crate) fn new(endpoint_override: Option<String>) -> Self {
        let (endpoint, is_default_endpoint) = Self::resolve_endpoint(endpoint_override);
        let endpoint = endpoint.trim_end_matches('/').to_string();
        // Reuse a single hardened HTTP client across MDS requests.
        let http_client =
            mds_client().expect("statically configured MDS HTTP client builder should not fail");

        Self {
            endpoint,
            is_default_endpoint,
            retry_config: Default::default(),
            http_client,
        }
    }

    /// Determine the endpoint and whether it was overridden
    fn resolve_endpoint(endpoint_override: Option<String>) -> (String, bool) {
        if let Ok(host) = std::env::var(super::GCE_METADATA_HOST_ENV_VAR) {
            // Check GCE_METADATA_HOST environment variable first
            (format!("http://{host}"), false)
        } else if let Some(e) = endpoint_override {
            // Else, check if an endpoint was provided to the mds::Builder
            (e, false)
        } else {
            // Else, use the default metadata root
            (super::METADATA_ROOT.to_string(), true)
        }
    }

    /// Creates a GET request to the MDS service with the correct headers.
    fn get(&self, path: &str) -> RequestBuilder {
        let url = format!("{}{}", self.endpoint, path);
        self.http_client
            .get(url)
            .header(super::METADATA_FLAVOR, super::METADATA_FLAVOR_VALUE)
    }

    /// Fetches an access token for the default service account.
    pub(crate) fn access_token(&self, scopes: Option<Vec<String>>) -> AccessTokenRequest {
        AccessTokenRequest {
            client: self.clone(),
            scopes,
        }
    }

    /// Fetches an ID token for the default service account.
    /// Used by idtoken feature.
    #[cfg(feature = "idtoken")]
    pub(crate) fn id_token(
        &self,
        target_audience: &str,
        format: Option<String>,
        licenses: Option<String>,
    ) -> IdTokenRequest {
        IdTokenRequest {
            client: self.clone(),
            target_audience: target_audience.to_string(),
            format,
            licenses,
        }
    }

    /// Fetches the email address of the service account from the Metadata Service.
    pub(crate) fn email(&self) -> EmailRequest {
        EmailRequest {
            client: self.clone(),
        }
    }

    /// Fetches the universe domain from the Metadata Service.
    pub(crate) fn universe_domain(&self) -> UniverseDomainRequest {
        UniverseDomainRequest {
            client: self.clone(),
        }
    }

    async fn send(
        self,
        request: reqwest::RequestBuilder,
        error_message: &'static str,
    ) -> crate::Result<Bytes> {
        let sleep = async |d| tokio::time::sleep(d).await;

        let error_message_str = error_message.to_string();
        let body = retry_loop(
            async move |_| {
                let req = request
                    .try_clone()
                    .expect("client libraries only create builders where `try_clone()` succeeds");
                let response = req.send().await.map_err(Self::map_send_error)?;

                let response =
                    Self::check_response_status(response, error_message_str.clone()).await?;

                // Verify the header on 2xx responses only; GKE and Serverless metadata
                // servers do not include `Metadata-Flavor: Google` on 4xx/5xx responses.
                if !has_google_metadata_flavor(response.headers()) {
                    return Ok(None);
                }

                response
                    .bytes()
                    .await
                    .map(Some)
                    .map_err(Self::map_send_error)
            },
            sleep,
            true, // GET requests are idempotent
            self.retry_config.retry_throttler,
            self.retry_config.retry_policy.into(),
            self.retry_config.backoff_policy.into(),
        )
        .await
        .map_err(|e| from_gax_error(e, error_message))?;

        body.ok_or_else(|| {
            CredentialsError::from_msg(
                false,
                format!("{error_message}: {INVALID_METADATA_FLAVOR_MSG}"),
            )
        })
    }

    fn map_send_error(err: reqwest::Error) -> GaxError {
        if err.is_connect() {
            GaxError::connect(err)
        } else if err.is_timeout() {
            GaxError::timeout(err)
        } else {
            GaxError::io(err)
        }
    }

    async fn check_response_status(
        response: reqwest::Response,
        error_message: String,
    ) -> Result<reqwest::Response, GaxError> {
        let status = response.status();
        if !status.is_success() {
            let err_headers = response.headers().clone();
            let err_payload = response.bytes().await.map_err(Self::map_send_error)?;
            return Err(GaxError::http(
                status.as_u16(),
                err_headers,
                format!("{error_message} :{err_payload:?}").into(),
            ));
        }
        Ok(response)
    }
}

#[derive(Clone, Debug)]
struct RetryConfig {
    retry_policy: RetryPolicyArg,
    backoff_policy: BackoffPolicyArg,
    retry_throttler: SharedRetryThrottler,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            retry_policy: NeverRetry.into(),
            backoff_policy: ExponentialBackoff::default().into(),
            retry_throttler: Arc::new(Mutex::new(AdaptiveThrottler::default())),
        }
    }
}

impl RetryConfig {
    fn with_retry_policy(mut self, retry_policy: RetryPolicyArg) -> Self {
        self.retry_policy = retry_policy;
        self
    }

    fn with_backoff_policy(mut self, backoff_policy: BackoffPolicyArg) -> Self {
        self.backoff_policy = backoff_policy;
        self
    }

    fn with_retry_throttler(mut self, retry_throttler: RetryThrottlerArg) -> Self {
        self.retry_throttler = retry_throttler.into();
        self
    }
}

#[derive(Clone)]
pub(crate) struct AccessTokenRequest {
    client: Client,
    scopes: Option<Vec<String>>,
}

impl AccessTokenRequest {
    pub(crate) async fn send(self) -> crate::Result<Token> {
        let path = format!("{}/token", super::MDS_DEFAULT_URI);
        let request = self.client.get(&path);

        // Use the `scopes` option if set, otherwise let the MDS use the default
        // scopes.
        let scopes = self.scopes.as_ref().map(|v| v.join(","));
        let request = scopes
            .into_iter()
            .fold(request, |r, s| r.query(&[("scopes", s)]));

        let error_message = "failed to fetch access token";

        // If the connection to MDS was not successful, it is useful to retry when really
        // running on MDS environments and not useful if there is no MDS. We will mark the error
        // as retryable and let the retry policy determine whether to retry or not. Whenever we
        // define a default retry policy, we can skip retrying this case.
        let body = self.client.send(request, error_message).await?;

        // Decoding errors are not transient; they typically indicate a
        // misconfigured MDS endpoint or an unexpected response payload.
        let response = serde_json::from_slice::<MDSTokenResponse>(&body).map_err(non_retryable)?;

        Ok(Token {
            token: response.access_token,
            token_type: response.token_type,
            // An `expires_in` too large to represent means the token does not
            // expire.
            expires_at: response
                .expires_in
                .and_then(|d| Instant::now().checked_add(Duration::from_secs(d))),
            metadata: None,
        })
    }
}

#[cfg(feature = "idtoken")]
#[derive(Clone)]
pub(crate) struct IdTokenRequest {
    client: Client,
    target_audience: String,
    format: Option<String>,
    licenses: Option<String>,
}

#[cfg(feature = "idtoken")]
impl IdTokenRequest {
    pub(crate) async fn send(self) -> crate::Result<String> {
        let path = format!("{}/identity", super::MDS_DEFAULT_URI);
        let request = self
            .client
            .get(&path)
            .query(&[("audience", &self.target_audience)]);
        let request = self.format.iter().fold(request, |builder, format| {
            builder.query(&[("format", format)])
        });
        let request = self.licenses.iter().fold(request, |builder, licenses| {
            builder.query(&[("licenses", licenses)])
        });

        let error_message = "failed to fetch id token";
        let body = self.client.send(request, error_message).await?;
        String::from_utf8(body.into()).map_err(non_retryable)
    }
}

#[derive(Clone)]
pub(crate) struct EmailRequest {
    client: Client,
}

impl EmailRequest {
    pub(crate) async fn send(self) -> crate::Result<String> {
        let path = format!("{}/email", super::MDS_DEFAULT_URI);
        let request = self.client.get(&path);
        let error_message = "failed to fetch email";

        let body = self.client.send(request, error_message).await?;
        let email = std::str::from_utf8(&body).map_err(non_retryable)?;

        Ok(email.trim().to_string())
    }
}

#[derive(Clone)]
pub(crate) struct UniverseDomainRequest {
    client: Client,
}

impl UniverseDomainRequest {
    pub(crate) fn with_retry_policy(mut self, retry_policy: RetryPolicyArg) -> Self {
        self.client.retry_config = self.client.retry_config.with_retry_policy(retry_policy);
        self
    }

    pub(crate) fn with_backoff_policy(mut self, backoff_policy: BackoffPolicyArg) -> Self {
        self.client.retry_config = self.client.retry_config.with_backoff_policy(backoff_policy);
        self
    }

    pub(crate) fn with_retry_throttler(mut self, retry_throttler: RetryThrottlerArg) -> Self {
        self.client.retry_config = self
            .client
            .retry_config
            .with_retry_throttler(retry_throttler);
        self
    }

    pub(crate) async fn send(self) -> crate::Result<String> {
        let path = super::MDS_UNIVERSE_DOMAIN_URI;
        let request = self.client.get(path);
        let error_message = "failed to fetch universe domain";

        let body = match self.client.send(request, error_message).await {
            Ok(body) => body,
            Err(e) if is_not_found(&e) => {
                return Ok(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string());
            }
            Err(e) => return Err(e),
        };

        let universe_domain = std::str::from_utf8(&body).map_err(non_retryable)?;

        let universe_domain = universe_domain.trim();
        if universe_domain.is_empty() {
            return Err(CredentialsError::from_msg(
                false,
                "failed to fetch universe domain: metadata server returned empty response",
            ));
        }

        Ok(universe_domain.to_string())
    }
}

fn has_google_metadata_flavor(headers: &http::HeaderMap) -> bool {
    headers
        .get_all(super::METADATA_FLAVOR)
        .iter()
        .eq([super::METADATA_FLAVOR_VALUE])
}

fn is_not_found(err: &CredentialsError) -> bool {
    use std::error::Error as _;
    err.source()
        .and_then(|s| s.downcast_ref::<GaxError>())
        .and_then(|e| e.http_status_code())
        == Some(reqwest::StatusCode::NOT_FOUND.as_u16())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::tests::{
        find_source_error, get_mock_auth_retry_policy, get_mock_backoff_policy,
        get_mock_retry_throttler,
    };
    use crate::mds::test_helpers::{mds_json, mds_ok};
    use crate::mds::{MDS_DEFAULT_URI, MDS_UNIVERSE_DOMAIN_URI};
    use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt};
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use scoped_env::ScopedEnv;
    use serial_test::{parallel, serial};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    type TestResult = anyhow::Result<()>;

    #[tokio::test]
    #[parallel]
    async fn test_access_token_success() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));
        let response = MDSTokenResponse {
            access_token: "test-token".to_string(),
            expires_in: Some(3600),
            token_type: "Bearer".to_string(),
        };

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/token", MDS_DEFAULT_URI)),
                request::headers(contains(("metadata-flavor", "Google"))),
                request::query(url_decoded(contains((
                    "scopes",
                    "scope1,scope2".to_string()
                )))),
            ])
            .respond_with(mds_json(&response)),
        );

        let token = client
            .access_token(Some(vec!["scope1".to_string(), "scope2".to_string()]))
            .send()
            .await?;
        assert_eq!(token.token, "test-token");
        assert_eq!(token.token_type, "Bearer");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_access_token_expires_in_overflow() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));
        let response = MDSTokenResponse {
            access_token: "test-token".to_string(),
            expires_in: Some(u64::MAX),
            token_type: "Bearer".to_string(),
        };
        server.expect(
            Expectation::matching(request::path(format!("{}/token", MDS_DEFAULT_URI)))
                .respond_with(mds_json(&response)),
        );

        let token = client.access_token(None).send().await?;
        assert_eq!(token.token, "test-token");
        assert_eq!(token.expires_at, None);

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_access_token_failure() {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/token", MDS_DEFAULT_URI)),
                request::headers(contains(("metadata-flavor", "Google"))),
            ])
            .respond_with(status_code(404).body("Not Found")),
        );

        let err = client.access_token(None).send().await.unwrap_err();
        assert!(err.to_string().contains("failed to fetch access token"));
    }

    #[tokio::test]
    #[parallel]
    #[cfg(feature = "idtoken")]
    async fn test_id_token_success() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/identity", MDS_DEFAULT_URI)),
                request::query(url_decoded(contains(("audience", "test-aud".to_string())))),
                request::query(url_decoded(contains(("format", "full".to_string())))),
                request::query(url_decoded(contains(("licenses", "TRUE".to_string())))),
            ])
            .respond_with(mds_ok().body("test-id-token")),
        );

        let token = client
            .id_token(
                "test-aud",
                Some("full".to_string()),
                Some("TRUE".to_string()),
            )
            .send()
            .await?;
        assert_eq!(token, "test-id-token");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(feature = "idtoken")]
    async fn test_id_token_failure() {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/identity", MDS_DEFAULT_URI)),
            ])
            .respond_with(status_code(404).body("Not Found")),
        );

        let err = client
            .id_token("test-aud", None, None)
            .send()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("failed to fetch id token"));
    }

    #[tokio::test]
    #[parallel]
    async fn test_email_success() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/email", MDS_DEFAULT_URI)),
            ])
            .respond_with(mds_ok().body("  test@example.com\n")),
        );

        let email = client.email().send().await?;
        assert_eq!(email, "test@example.com");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_email_failure() {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/email", MDS_DEFAULT_URI)),
            ])
            .respond_with(status_code(404).body("Not Found")),
        );

        let err = client.email().send().await.unwrap_err();
        assert!(err.to_string().contains("failed to fetch email"));
    }

    #[tokio::test]
    #[parallel]
    async fn test_universe_domain_success() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(MDS_UNIVERSE_DOMAIN_URI),
            ])
            .respond_with(mds_ok().body("my-universe-domain.com")),
        );

        let domain = client.universe_domain().send().await?;
        assert_eq!(domain, "my-universe-domain.com");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_universe_domain_not_found() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(MDS_UNIVERSE_DOMAIN_URI),
            ])
            .respond_with(status_code(404).body("Not Found")),
        );

        let domain = client.universe_domain().send().await?;
        assert_eq!(domain, crate::constants::DEFAULT_UNIVERSE_DOMAIN);

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_universe_domain_failure() {
        for (status, body, expected_transient) in [
            (500, "Internal Server Error", true),
            (403, "Forbidden", false),
            (200, "", false),
            (200, "   \n\t  ", false),
        ] {
            let server = Server::run();
            let client = Client::new(Some(format!("http://{}", server.addr())));

            server.expect(
                Expectation::matching(all_of![
                    request::method("GET"),
                    request::path(MDS_UNIVERSE_DOMAIN_URI),
                ])
                .respond_with(
                    if status == 200 {
                        mds_ok()
                    } else {
                        status_code(status)
                    }
                    .body(body),
                ),
            );

            let err = client.universe_domain().send().await.unwrap_err();
            assert!(
                err.to_string().contains("failed to fetch universe domain"),
                "status={status}, body={body:?}: {err:?}"
            );
            if status == 200 {
                assert!(
                    err.to_string().contains("empty response"),
                    "status={status}, body={body:?}: {err:?}"
                );
            }
            assert_eq!(
                err.is_transient(),
                expected_transient,
                "status={status}, body={body:?}: {err:?}"
            );
        }
    }

    #[test]
    #[parallel]
    fn test_resolve_endpoint_default() {
        let client = Client::new(None);
        assert_eq!(client.endpoint, "http://metadata.google.internal");
    }

    #[test]
    #[parallel]
    fn test_resolve_endpoint_override() {
        let client = Client::new(Some("http://custom.endpoint".to_string()));
        assert_eq!(client.endpoint, "http://custom.endpoint");
    }

    #[test]
    #[serial]
    fn test_resolve_endpoint_env_var() {
        let _s = ScopedEnv::set(super::super::GCE_METADATA_HOST_ENV_VAR, "env.var.host");
        let client = Client::new(None);
        assert_eq!(client.endpoint, "http://env.var.host");
    }

    #[test]
    #[serial]
    fn test_resolve_endpoint_priority() {
        let _s = ScopedEnv::set(super::super::GCE_METADATA_HOST_ENV_VAR, "env.priority.host");
        // Env var should take precedence over constructor argument
        let client = Client::new(Some("http://custom.endpoint".to_string()));
        assert_eq!(client.endpoint, "http://env.priority.host");
    }

    #[tokio::test]
    #[parallel]
    async fn test_universe_domain_retry_success() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        // First request fails, second succeeds
        let responses: Vec<Box<dyn Responder>> = vec![
            Box::new(status_code(500)),
            Box::new(mds_ok().body("my-universe-domain.com")),
        ];
        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(MDS_UNIVERSE_DOMAIN_URI),
            ])
            .times(2)
            .respond_with(cycle(responses)),
        );

        let domain = client
            .universe_domain()
            .with_retry_policy(get_mock_auth_retry_policy(2).into())
            .with_backoff_policy(get_mock_backoff_policy().into())
            .with_retry_throttler(get_mock_retry_throttler().into())
            .send()
            .await?;

        assert_eq!(domain, "my-universe-domain.com");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_universe_domain_retry_failure() -> TestResult {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        // All requests fail
        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(MDS_UNIVERSE_DOMAIN_URI),
            ])
            .times(2)
            .respond_with(status_code(500)),
        );

        let err = client
            .universe_domain()
            .with_retry_policy(get_mock_auth_retry_policy(2).into())
            .with_backoff_policy(get_mock_backoff_policy().into())
            .with_retry_throttler(get_mock_retry_throttler().into())
            .send()
            .await
            .unwrap_err();

        assert!(err.to_string().contains("failed to fetch universe domain"));

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_does_not_follow_redirects() {
        let server = Server::run();
        let client = Client::new(Some(format!("http://{}", server.addr())));

        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(format!("{}/token", MDS_DEFAULT_URI)),
            ])
            .respond_with(
                status_code(302).insert_header("Location", server.url("/redirected").to_string()),
            ),
        );

        let err = client.access_token(None).send().await.unwrap_err();
        assert!(err.to_string().contains("failed to fetch access token"));
    }

    #[tokio::test]
    #[parallel]
    async fn invalid_metadata_flavor_rejected() {
        let cases: &[&[(&str, &str)]] = &[
            &[],
            &[("Metadata-Flavor", "NotGoogle")],
            &[("Metadata-Flavor", "google")],
            &[
                ("Metadata-Flavor", "Google"),
                ("Metadata-Flavor", "NotGoogle"),
            ],
        ];
        for headers in cases {
            let server = Server::run();
            let client = Client::new(Some(format!("http://{}", server.addr())));
            let mut responder = status_code(200).body("test@example.com");
            for &(k, v) in *headers {
                responder = responder.append_header(k, v);
            }
            server.expect(
                Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                    .times(1)
                    .respond_with(responder),
            );

            let err = client.email().send().await.unwrap_err();
            assert!(!err.is_transient(), "headers={headers:?}: {err:?}");
            assert!(
                err.to_string().contains("Metadata-Flavor: Google"),
                "headers={headers:?}: {err}"
            );
        }
    }

    #[tokio::test]
    #[parallel]
    async fn request_timeout_returns_transient_timeout_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                .times(1)
                .respond_with(delay_and_then(
                    Duration::from_millis(200),
                    mds_ok().body("test@example.com"),
                )),
        );

        let mut client = Client::new(Some(format!("http://{}", server.addr())));
        client.http_client = ReqwestClient::builder()
            .timeout(Duration::from_millis(50))
            .build()?;

        let err = client.email().send().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");
        assert!(
            find_source_error::<GaxError>(&err).is_some_and(|e| e.is_timeout()),
            "{err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn body_read_timeout_returns_transient_timeout_error() -> TestResult {
        // `httptest` buffers full responses, so use a raw socket to stall mid-body.
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let _server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept succeeds");
            let mut req = [0_u8; 1024];
            let _ = socket.read(&mut req).await;
            let _ = socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: 100\r\n\r\n",
                )
                .await;
            std::future::pending::<()>().await;
        });

        let mut client = Client::new(Some(format!("http://{addr}")));
        client.http_client = ReqwestClient::builder()
            .timeout(Duration::from_millis(50))
            .build()?;

        let err = client.email().send().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");
        assert!(
            find_source_error::<GaxError>(&err).is_some_and(|e| e.is_timeout()),
            "{err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn universe_domain_timeout_retries_and_succeeds() -> TestResult {
        let server = Server::run();
        let responses: Vec<Box<dyn Responder>> = vec![
            Box::new(delay_and_then(
                Duration::from_millis(200),
                mds_ok().body("late"),
            )),
            Box::new(mds_ok().body("my-universe-domain.com")),
        ];
        server.expect(
            Expectation::matching(request::path(MDS_UNIVERSE_DOMAIN_URI))
                .times(2)
                .respond_with(cycle(responses)),
        );

        let mut client = Client::new(Some(format!("http://{}", server.addr())));
        client.http_client = ReqwestClient::builder()
            .timeout(Duration::from_millis(50))
            .build()?;

        let domain = client
            .universe_domain()
            .with_retry_policy(
                Aip194Strict
                    .continue_on_client_timeout()
                    .with_attempt_limit(2)
                    .into(),
            )
            .with_backoff_policy(get_mock_backoff_policy().into())
            .with_retry_throttler(get_mock_retry_throttler().into())
            .send()
            .await?;

        assert_eq!(domain, "my-universe-domain.com");
        Ok(())
    }
}
