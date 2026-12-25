// Copyright 2025 Google LLC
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

use crate::{
    constants::{ACCESS_TOKEN_TYPE, TOKEN_EXCHANGE_GRANT_TYPE},
    credentials::errors::{self, CredentialsError},
    http_client::client_builder,
};
use base64::Engine;
use serde::Deserialize;
use std::collections::HashMap;

type Result<T> = std::result::Result<T, CredentialsError>;

/// Handles OAuth2 Secure Token Service (STS) exchange.
/// Reference: https://datatracker.ietf.org/doc/html/rfc8693
#[derive(Debug, Default)]
pub struct STSHandler {
    body_encoding: BodyEncoding,
    ca_cert_path: Option<String>,
}

/// Defines the type of body serialization to use for requests to the STS endpoint.
#[derive(Debug, Default)]
pub(crate) enum BodyEncoding {
    /// Default: Form URL encoding (application/x-www-form-urlencoded).
    #[default]
    UrlEncoded,
    /// JSON encoding (application/json).
    #[cfg_attr(all(not(feature = "gdch"), not(test)), expect(unused))]
    Json,
}

impl STSHandler {
    /// Configures the handler to use the specified request type for token exchange.
    #[cfg_attr(all(not(feature = "gdch"), not(test)), expect(unused))]
    pub(crate) fn with_body_encoding(mut self, body_encoding: BodyEncoding) -> Self {
        self.body_encoding = body_encoding;
        self
    }

    /// Configures a custom CA certificate path for the handler.
    #[cfg_attr(all(not(feature = "gdch"), not(test)), expect(unused))]
    pub(crate) fn with_ca_cert_path(mut self, ca_cert_path: Option<String>) -> Self {
        self.ca_cert_path = ca_cert_path;
        self
    }

    /// Performs an oauth2 token exchange with the provided [ExchangeTokenRequest] information.
    pub(crate) async fn exchange_token(self, req: ExchangeTokenRequest) -> Result<TokenResponse> {
        let mut params = HashMap::new();

        let grant_type = req
            .grant_type
            .unwrap_or(TOKEN_EXCHANGE_GRANT_TYPE.to_string());
        params.insert("grant_type", grant_type);
        params.insert("requested_token_type", ACCESS_TOKEN_TYPE.to_string());

        params.insert("subject_token", req.subject_token);
        params.insert("subject_token_type", req.subject_token_type);

        if !req.scope.is_empty() {
            params.insert("scope", req.scope.join(" "));
        }

        if let Some(audience) = req.audience {
            params.insert("audience", audience);
        }
        if let Some(resource) = req.resource {
            params.insert("resource", resource);
        }
        if let Some(actor_token) = req.actor_token {
            params.insert("actor_token", actor_token);
        }
        if let Some(actor_token_type) = req.actor_token_type {
            params.insert("actor_token_type", actor_token_type);
        }

        if let Some(options) = req.extra_options
            && let Ok(value) = serde_json::to_value(options)
        {
            params.insert("options", value.to_string());
        }

        self.execute(req.url, req.authentication, req.headers, params)
            .await
    }

    /// Execute http request and token exchange
    async fn execute(
        self,
        url: String,
        client_auth: ClientAuthentication,
        headers: http::HeaderMap,
        params: HashMap<&str, String>,
    ) -> Result<TokenResponse> {
        let mut client_builder = client_builder();

        if let Some(path) = self.ca_cert_path {
            client_builder = set_root_certs(client_builder, path).await?;
        }

        let client = client_builder
            .build()
            .map_err(|e| errors::from_http_error(e, MSG))?;

        let mut headers = headers.clone();
        client_auth.inject_auth(&mut headers)?;

        let builder = client.post(url).headers(headers);
        let builder = match self.body_encoding {
            BodyEncoding::Json => builder.json(&params),
            BodyEncoding::UrlEncoded => builder.form(&params),
        };
        let res = builder
            .send()
            .await
            .map_err(|e| errors::from_http_error(e, MSG))?;

        let status = res.status();
        if !status.is_success() {
            let err = errors::from_http_response(res, MSG).await;
            return Err(err);
        }
        errors::json_from_response::<TokenResponse>(res, MSG).await
    }
}

async fn set_root_certs(
    builder: reqwest::ClientBuilder,
    path: String,
) -> Result<reqwest::ClientBuilder> {
    let cert_bytes = tokio::fs::read(&path).await.map_err(|e| {
        CredentialsError::new(
            false,
            format!("failed to read custom CA certificate from {path}"),
            e,
        )
    })?;
    let certs = reqwest::Certificate::from_pem_bundle(&cert_bytes)
        .map_err(|e| CredentialsError::new(false, "failed to parse custom CA certificate", e))?;
    if certs.is_empty() {
        return Err(CredentialsError::from_msg(
            false,
            format!("no PEM certificates found in custom CA certificate file {path}"),
        ));
    }
    Ok(builder.tls_certs_only(certs))
}

const MSG: &str = "failed to exchange token";

/// TokenResponse is used to decode the remote server response during
/// an oauth2 token exchange.
#[derive(Deserialize, Default, PartialEq, Debug)]
pub struct TokenResponse {
    pub access_token: String,
    pub issued_token_type: String,
    pub token_type: String,
    pub expires_in: u64,
    pub scope: Option<String>,
    pub refresh_token: Option<String>,
}

/// ClientAuthentication represents an OAuth client ID and secret and the
/// mechanism for passing these credentials as stated
/// in https://datatracker.ietf.org/doc/html/rfc6749#section-2.3.1.
/// Only authentication via headers is currently supported.
#[derive(Clone, Debug, Default)]
pub struct ClientAuthentication {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
}

impl ClientAuthentication {
    /// Add authentication to a Secure Token Service exchange request.
    fn inject_auth(&self, headers: &mut http::HeaderMap) -> Result<()> {
        if let Some(client_id) = &self.client_id
            && let Some(client_secret) = &self.client_secret
        {
            let plain_header = format!("{client_id}:{client_secret}");
            let encoded = base64::engine::general_purpose::STANDARD.encode(plain_header);
            let header = http::HeaderValue::from_str(format!("Basic {encoded}").as_str());
            if let Ok(value) = header {
                headers.insert("Authorization", value);
            }
        }
        Ok(())
    }
}

/// Information required to perform an oauth2 token exchange with the provided endpoint.
#[derive(Default)]
pub struct ExchangeTokenRequest {
    pub url: String,
    pub authentication: ClientAuthentication,
    pub headers: http::HeaderMap,
    pub resource: Option<String>,
    pub subject_token: String,
    pub subject_token_type: String,
    pub audience: Option<String>,
    pub scope: Vec<String>,
    pub actor_token: Option<String>,
    pub actor_token_type: Option<String>,
    pub extra_options: Option<HashMap<String, String>>,
    pub grant_type: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::{DEFAULT_SCOPE, JWT_TOKEN_TYPE};
    use http::StatusCode;
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use serde_json::json;
    use std::error::Error as _;
    use test_case::test_case;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test_case(Some("user"), Some("pass"), Some("Basic dXNlcjpwYXNz"); "no padding")]
    #[test_case(Some("user"), Some("pass12"), Some("Basic dXNlcjpwYXNzMTI="); "single padding")]
    #[test_case(Some("id>"), Some("s?1"), Some("Basic aWQ+OnM/MQ=="); "double padding and standard alphabet")]
    #[test_case(Some("user"), None, None; "missing client_secret")]
    #[test_case(None, Some("pass"), None; "missing client_id")]
    #[test_case(None, None, None; "no client auth")]
    fn inject_auth_header(
        client_id: Option<&str>,
        client_secret: Option<&str>,
        expected: Option<&str>,
    ) -> TestResult {
        let auth = ClientAuthentication {
            client_id: client_id.map(str::to_string),
            client_secret: client_secret.map(str::to_string),
        };
        let mut headers = http::HeaderMap::new();
        auth.inject_auth(&mut headers)?;
        assert_eq!(
            headers
                .get(http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            expected
        );
        Ok(())
    }

    #[tokio::test]
    async fn exchange_token() -> TestResult {
        let authentication = ClientAuthentication {
            client_id: Some("id>".to_string()),
            client_secret: Some("s?1".to_string()),
        };
        let response_body = json!({
            "access_token":"an_example_token",
            "issued_token_type":"urn:ietf:params:oauth:token-type:access_token",
            "token_type":"Bearer",
            "expires_in":3600,
            "scope":DEFAULT_SCOPE
        })
        .to_string();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/sts"),
                request::body(url_decoded(contains((
                    "grant_type",
                    TOKEN_EXCHANGE_GRANT_TYPE
                )))),
                request::body(url_decoded(contains(("subject_token", "an_example_token")))),
                request::body(url_decoded(contains((
                    "requested_token_type",
                    ACCESS_TOKEN_TYPE
                )))),
                request::body(url_decoded(contains((
                    "subject_token_type",
                    JWT_TOKEN_TYPE
                )))),
                request::body(url_decoded(contains((
                    "audience",
                    "32555940559.apps.googleusercontent.com"
                )))),
                request::body(url_decoded(contains(("scope", DEFAULT_SCOPE)))),
                request::headers(contains(("authorization", "Basic aWQ+OnM/MQ=="))),
                request::headers(contains((
                    "content-type",
                    "application/x-www-form-urlencoded"
                ))),
            ])
            .respond_with(status_code(200).body(response_body)),
        );

        let url = server.url("/sts").to_string();
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let token_req = ExchangeTokenRequest {
            url,
            headers,
            authentication,
            audience: Some("32555940559.apps.googleusercontent.com".to_string()),
            scope: [DEFAULT_SCOPE.to_string()].to_vec(),
            subject_token: "an_example_token".to_string(),
            subject_token_type: JWT_TOKEN_TYPE.to_string(),
            ..ExchangeTokenRequest::default()
        };
        let resp = STSHandler::default().exchange_token(token_req).await?;

        assert_eq!(
            resp,
            TokenResponse {
                access_token: "an_example_token".to_string(),
                refresh_token: None,
                issued_token_type: ACCESS_TOKEN_TYPE.to_string(),
                token_type: "Bearer".to_string(),
                expires_in: 3600,
                scope: Some(DEFAULT_SCOPE.to_string()),
            }
        );

        Ok(())
    }

    #[tokio::test]
    async fn exchange_token_err() -> TestResult {
        let authentication = ClientAuthentication {
            client_id: Some("id>".to_string()),
            client_secret: Some("s?1".to_string()),
        };
        let response_body = json!({
            "error":"bad request",
        })
        .to_string();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/fail"),
                request::body(url_decoded(contains((
                    "grant_type",
                    TOKEN_EXCHANGE_GRANT_TYPE
                )))),
                request::body(url_decoded(contains(("subject_token", "an_example_token")))),
                request::body(url_decoded(contains((
                    "requested_token_type",
                    ACCESS_TOKEN_TYPE
                )))),
                request::body(url_decoded(contains((
                    "subject_token_type",
                    JWT_TOKEN_TYPE
                )))),
                request::headers(contains(("authorization", "Basic aWQ+OnM/MQ=="))),
                request::headers(contains((
                    "content-type",
                    "application/x-www-form-urlencoded"
                ))),
            ])
            .respond_with(status_code(400).body(response_body)),
        );

        let url = server.url("/fail").to_string();
        let headers = http::HeaderMap::new();
        let token_req = ExchangeTokenRequest {
            url,
            headers,
            authentication,
            subject_token: "an_example_token".to_string(),
            subject_token_type: JWT_TOKEN_TYPE.to_string(),
            ..ExchangeTokenRequest::default()
        };
        let err = STSHandler::default()
            .exchange_token(token_req)
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(err.to_string().contains(MSG), "{err}, debug={err:?}");
        assert!(
            err.to_string().contains("bad request"),
            "{err}, debug={err:?}"
        );
        let source = err
            .source()
            .and_then(|e| e.downcast_ref::<reqwest::Error>());
        assert!(
            matches!(source, Some(e) if e.status() == Some(StatusCode::BAD_REQUEST)),
            "{err:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn exchange_token_truncated_response_is_retryable() -> TestResult {
        use crate::credentials::tests::{is_body_read_error, truncated_body_server};

        let base_url = truncated_body_server().await;
        let token_req = ExchangeTokenRequest {
            url: format!("{base_url}/token"),
            subject_token: "an_example_token".to_string(),
            subject_token_type: JWT_TOKEN_TYPE.to_string(),
            ..ExchangeTokenRequest::default()
        };
        let err = STSHandler::default()
            .exchange_token(token_req)
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");
        assert!(is_body_read_error(&err), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn exchange_token_json_and_custom_grant() -> TestResult {
        let authentication = ClientAuthentication::default();
        let response_body = json!({
            "access_token":"json_example_token",
            "issued_token_type":"urn:ietf:params:oauth:token-type:access_token",
            "token_type":"Bearer",
            "expires_in":3600,
        })
        .to_string();

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/sts-json"),
                request::body(json_decoded(eq(json!({
                    "grant_type": "urn:ietf:params:oauth:grant-type:custom",
                    "subject_token": "an_example_token",
                    "requested_token_type": ACCESS_TOKEN_TYPE,
                    "subject_token_type": JWT_TOKEN_TYPE,
                })))),
                request::headers(contains(("content-type", "application/json"))),
            ])
            .respond_with(status_code(200).body(response_body)),
        );

        let url = server.url("/sts-json").to_string();
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        let token_req = ExchangeTokenRequest {
            url,
            headers,
            authentication,
            subject_token: "an_example_token".to_string(),
            subject_token_type: JWT_TOKEN_TYPE.to_string(),
            grant_type: Some("urn:ietf:params:oauth:grant-type:custom".to_string()),
            ..ExchangeTokenRequest::default()
        };
        let resp = STSHandler::default()
            .with_body_encoding(BodyEncoding::Json)
            .exchange_token(token_req)
            .await?;

        assert_eq!(resp.access_token, "json_example_token");

        Ok(())
    }

    #[tokio::test]
    async fn exchange_token_custom_ca_invalid_file() -> TestResult {
        let token_req = ExchangeTokenRequest {
            url: "http://localhost/sts".to_string(),
            subject_token: "token".to_string(),
            subject_token_type: JWT_TOKEN_TYPE.to_string(),
            ..ExchangeTokenRequest::default()
        };
        let err = STSHandler::default()
            .with_ca_cert_path(Some("non_existent_file.crt".to_string()))
            .exchange_token(token_req)
            .await
            .unwrap_err();

        assert!(!err.is_transient(), "{err:?}");
        Ok(())
    }

    #[test_case("", "no PEM certificates found"; "empty file")]
    #[test_case("not a valid PEM certificate", "no PEM certificates found"; "non-PEM content")]
    #[test_case(
        "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        "no PEM certificates found";
        "non-certificate PEM block"
    )]
    #[test_case(
        "-----BEGIN CERTIFICATE-----\n!!!invalid base64!!!\n-----END CERTIFICATE-----\n",
        "failed to parse custom CA certificate";
        "malformed base64 in certificate block"
    )]
    #[tokio::test]
    async fn exchange_token_custom_ca_invalid_content(
        contents: &str,
        expected_msg: &str,
    ) -> TestResult {
        let file = tempfile::NamedTempFile::new()?;
        std::fs::write(file.path(), contents)?;
        let path = file.path().to_string_lossy().into_owned();

        let token_req = ExchangeTokenRequest {
            url: "https://localhost/sts".to_string(),
            subject_token: "token".to_string(),
            subject_token_type: JWT_TOKEN_TYPE.to_string(),
            ..ExchangeTokenRequest::default()
        };
        let err = STSHandler::default()
            .with_ca_cert_path(Some(path))
            .exchange_token(token_req)
            .await
            .unwrap_err();

        assert!(!err.is_transient(), "{err:?}");
        assert!(
            err.to_string().contains(expected_msg),
            "expected {expected_msg:?} in error message: {err}, debug={err:?}"
        );
        Ok(())
    }
}
