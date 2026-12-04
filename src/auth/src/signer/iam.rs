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

use crate::credentials::{CacheableResource, Credentials};
use crate::http_client::LazyClient;
use crate::signer::{Result, SigningError, dynamic::SigningProvider};
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_throttler::{
    AdaptiveThrottler, RetryThrottlerArg, SharedRetryThrottler,
};
use http::HeaderMap;
use reqwest::Client;
use std::sync::Arc;
use std::time::Duration;

// Implements Signer using [IAM signBlob API] and reusing using existing [Credentials] to
// authenticate to it.
//
// [IAM signBlob API]: https://cloud.google.com/iam/docs/reference/credentials/rest/v1/projects.serviceAccounts/signBlob
#[derive(Debug)]
pub(crate) struct IamSigner {
    client_email: String,
    inner: Credentials,
    iam_endpoint_override: Option<String>,
    http_client: LazyClient,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
}

#[derive(Debug, Clone, serde::Serialize)]
struct SignBlobRequest {
    payload: String,
}

#[derive(Debug, serde::Deserialize)]
struct SignBlobResponse {
    #[serde(rename = "signedBlob")]
    signed_blob: String,
}

impl IamSigner {
    pub(crate) fn new(
        client_email: String,
        inner: Credentials,
        iam_endpoint_override: Option<String>,
    ) -> Self {
        let retry_policy = Aip194Strict.with_time_limit(Duration::from_secs(60));
        let backoff_policy = ExponentialBackoff::default();
        Self {
            client_email,
            inner,
            iam_endpoint_override,
            http_client: LazyClient::new(),
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(backoff_policy),
        }
    }
}

async fn sign_blob_url(
    credentials: &Credentials,
    client_email: &str,
    iam_endpoint_override: Option<&str>,
) -> google_cloud_gax::Result<String> {
    let url = match iam_endpoint_override {
        Some(endpoint) => {
            format!("{endpoint}/v1/projects/-/serviceAccounts/{client_email}:signBlob")
        }
        None => {
            let universe_domain = crate::universe_domain::resolve(credentials)
                .await
                .map_err(google_cloud_gax::error::Error::authentication)?;
            format!(
                "https://iamcredentials.{universe_domain}/v1/projects/-/serviceAccounts/{client_email}:signBlob"
            )
        }
    };
    Ok(url)
}

#[async_trait::async_trait]
impl SigningProvider for IamSigner {
    async fn client_email(&self) -> Result<String> {
        Ok(self.client_email.clone())
    }

    async fn sign(&self, content: &[u8]) -> Result<bytes::Bytes> {
        use base64::{Engine, prelude::BASE64_STANDARD};

        let payload = BASE64_STANDARD.encode(content);
        let body = SignBlobRequest { payload };

        let client = self
            .http_client
            .get()
            .await
            .map_err(SigningError::transport)?
            .clone();
        let response = sign_blob_call_with_retry(
            self.inner.clone(),
            client,
            self.client_email.clone(),
            self.iam_endpoint_override.clone(),
            body,
            self.retry_policy.clone(),
            self.backoff_policy.clone(),
        )
        .await?;

        let res = response
            .json::<SignBlobResponse>()
            .await
            .map_err(SigningError::transport)?;

        let signature = BASE64_STANDARD
            .decode(res.signed_blob)
            .map_err(SigningError::transport)?;

        Ok(bytes::Bytes::from(signature))
    }
}

async fn sign_blob_call_with_retry(
    credentials: Credentials,
    client: Client,
    client_email: String,
    iam_endpoint_override: Option<String>,
    body: SignBlobRequest,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
) -> Result<reqwest::Response> {
    let sleep = async |d| tokio::time::sleep(d).await;

    let retry_throttler: RetryThrottlerArg = AdaptiveThrottler::default().into();
    let retry_throttler: SharedRetryThrottler = retry_throttler.into();

    retry_loop(
        async move |_| {
            let url = sign_blob_url(
                &credentials,
                &client_email,
                iam_endpoint_override.as_deref(),
            )
            .await?;
            let source_headers = credentials
                .headers(crate::internal::extensions_for_target(&url))
                .await
                .map_err(google_cloud_gax::error::Error::authentication)?;

            sign_blob_call(&client, &url, source_headers, body.clone()).await
        },
        sleep,
        true, // signBlob is idempotent
        retry_throttler,
        retry_policy,
        backoff_policy,
    )
    .await
    .map_err(SigningError::transport)
}

async fn sign_blob_call(
    client: &Client,
    url: &str,
    source_headers: CacheableResource<HeaderMap>,
    body: SignBlobRequest,
) -> google_cloud_gax::Result<reqwest::Response> {
    let source_headers = match source_headers {
        CacheableResource::New { data, .. } => data,
        CacheableResource::NotModified => {
            unreachable!("requested source credentials without a caching etag")
        }
    };

    let response = client
        .post(url)
        .header("Content-Type", "application/json")
        .headers(source_headers.clone())
        .json(&body)
        .send()
        .await
        .map_err(google_cloud_gax::error::Error::io)?;

    if !response.status().is_success() {
        return Err(crate::errors::gax_error_from_http_response(response).await);
    }

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::tests::MockCredentials;
    use crate::credentials::{Credentials, EntityTag};
    use base64::{Engine, prelude::BASE64_STANDARD};
    use http::HeaderMap;
    use http::header::{HeaderName, HeaderValue};
    use httptest::cycle;
    use httptest::matchers::{all_of, contains, eq, json_decoded, request};
    use httptest::responders::{json_encoded, status_code};
    use httptest::{Expectation, Server};
    use serde_json::json;
    use test_case::test_case;
    use tokio::time::Duration;

    type TestResult = anyhow::Result<()>;

    #[tokio::test]
    async fn test_iam_sign() -> TestResult {
        let server = Server::run();
        let payload = BASE64_STANDARD.encode("test");
        let signed_blob = BASE64_STANDARD.encode("signed_blob");
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test@example.com:signBlob"
                ),
                request::headers(contains(("authorization", "Bearer test-value"))),
                request::body(json_decoded(eq(json!({
                    "payload": payload,
                }))))
            ])
            .respond_with(json_encoded(json!({
                "signedBlob": signed_blob,
            }))),
        );
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let mut mock = MockCredentials::new();
        mock.expect_headers().return_once(|_extensions| {
            let headers = HeaderMap::from_iter([(
                HeaderName::from_static("authorization"),
                HeaderValue::from_static("Bearer test-value"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        let creds = Credentials::from(mock);

        let signer = IamSigner::new("test@example.com".to_string(), creds, Some(endpoint));
        let signature = signer.sign(b"test").await.unwrap();

        assert_eq!(signature.as_ref(), b"signed_blob");

        Ok(())
    }

    #[tokio::test]
    async fn test_iam_client_email() -> TestResult {
        let mock = MockCredentials::new();
        let creds = Credentials::from(mock);

        let signer = IamSigner::new("test@example.com".to_string(), creds, None);
        let client_email = signer.client_email().await.unwrap();
        assert_eq!(client_email, "test@example.com");

        Ok(())
    }

    #[tokio::test]
    async fn test_iam_sign_api_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test@example.com:signBlob"
            ),])
            .respond_with(status_code(500)),
        );
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let mut mock = MockCredentials::new();
        mock.expect_headers().return_once(|_extensions| {
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: HeaderMap::new(),
            })
        });
        let creds = Credentials::from(mock);

        let signer = IamSigner::new("test@example.com".to_string(), creds, Some(endpoint));
        let err = signer.sign(b"test").await.unwrap_err();

        assert!(err.is_transport());

        Ok(())
    }

    #[tokio::test]
    async fn test_iam_sign_retry() -> TestResult {
        let server = Server::run();
        let signed_blob = BASE64_STANDARD.encode("signed_blob");
        let invalid_res = http::Response::builder()
            .version(http::Version::HTTP_3) // unsupported version
            .status(204)
            .body(Vec::new())
            .unwrap();
        server.expect(
            Expectation::matching(all_of![request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test@example.com:signBlob"
            ),])
            .times(3)
            .respond_with(cycle![
                invalid_res, // forces i/o error
                status_code(503).body("try-again"),
                json_encoded(json!({
                    "signedBlob": signed_blob,
                }))
            ]),
        );
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let mut mock = MockCredentials::new();
        mock.expect_headers().returning(|_extensions| {
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: HeaderMap::new(),
            })
        });
        let creds = Credentials::from(mock);

        let mut signer = IamSigner::new("test@example.com".to_string(), creds, Some(endpoint));
        signer.backoff_policy = Arc::new(test_backoff_policy());
        let signature = signer.sign(b"test").await.unwrap();

        assert_eq!(signature.as_ref(), b"signed_blob");

        Ok(())
    }

    #[test_case(None ; "no custom universe domain")]
    #[test_case(Some("my-custom-universe.com".to_string()) ; "with custom universe domain")]
    #[tokio::test]
    async fn test_sign_blob_url_with_override(universe_domain: Option<String>) -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(move || universe_domain.clone());
        let creds = Credentials::from(mock);
        let url = sign_blob_url(&creds, "test@example.com", Some("http://example.com")).await?;
        assert_eq!(
            url,
            "http://example.com/v1/projects/-/serviceAccounts/test@example.com:signBlob"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_sign_blob_url_default_universe() -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain().returning(|| None);
        let creds = Credentials::from(mock);
        let url = sign_blob_url(&creds, "test@example.com", None).await?;
        assert_eq!(
            url,
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test@example.com:signBlob"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_sign_blob_url_custom_universe() -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(|| Some("  MY-CUSTOM-UNIVERSE.COM. ".to_string()));
        let creds = Credentials::from(mock);
        let url = sign_blob_url(&creds, "test@example.com", None).await?;
        assert_eq!(
            url,
            "https://iamcredentials.my-custom-universe.com/v1/projects/-/serviceAccounts/test@example.com:signBlob"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_sign_blob_url_invalid_universe_fails_closed() {
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(|| Some("tpc.example/path".to_string()));
        let creds = Credentials::from(mock);
        let err = sign_blob_url(&creds, "test@example.com", None)
            .await
            .unwrap_err();
        assert!(err.is_authentication(), "{err:?}");
    }

    #[tokio::test]
    async fn test_sign_blob_url_impersonated_outer_json_universe() -> TestResult {
        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "http://127.0.0.1:1/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "universe_domain": "outer-universe.com",
            "source_credentials": {
                "type": "external_account",
                "audience": "audience",
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": "http://127.0.0.1:1/token",
                "credential_source": {
                    "file": "/nonexistent-test-token-file"
                }
            }
        });
        let creds =
            crate::credentials::impersonated::Builder::new(impersonated_credential).build()?;
        let url = sign_blob_url(&creds, "test-principal", None).await?;
        assert_eq!(
            url,
            "https://iamcredentials.outer-universe.com/v1/projects/-/serviceAccounts/test-principal:signBlob"
        );
        Ok(())
    }

    #[tokio::test]
    #[serial_test::parallel]
    async fn test_sign_fails_closed_on_mds_universe_domain_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(format!(
                "{}/token",
                crate::mds::MDS_DEFAULT_URI
            )))
            .times(..)
            .respond_with(crate::mds::test_helpers::mds_json(json!({
                "access_token": "custom-ud-token",
                "expires_in": 3600,
                "token_type": "Bearer",
            }))),
        );
        server.expect(
            Expectation::matching(request::path(crate::mds::MDS_UNIVERSE_DOMAIN_URI))
                .times(3)
                .respond_with(crate::mds::test_helpers::mds_status(503).body("unavailable")),
        );

        let creds = crate::credentials::mds::Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_retry_policy(crate::credentials::tests::get_mock_auth_retry_policy(1))
            .with_backoff_policy(crate::credentials::tests::get_mock_backoff_policy())
            .with_retry_throttler(crate::credentials::tests::get_mock_retry_throttler())
            .without_access_boundary()
            .build()?;

        let mut signer = IamSigner::new("test@example.com".to_string(), creds, None);
        signer.retry_policy = Arc::new(Aip194Strict.with_attempt_limit(3));
        signer.backoff_policy = Arc::new(test_backoff_policy());
        let err = signer.sign(b"test").await.unwrap_err();
        assert!(err.is_transport(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_sign_does_not_follow_redirects() -> TestResult {
        let trap = Server::run();
        trap.expect(
            Expectation::matching(httptest::matchers::any())
                .times(0)
                .respond_with(status_code(200)),
        );

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test@example.com:signBlob",
            ))
            .times(1)
            .respond_with(
                status_code(307).insert_header("Location", trap.url("/steal").to_string()),
            ),
        );

        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let mut mock = MockCredentials::new();
        mock.expect_headers().return_once(|_extensions| {
            let mut headers = HeaderMap::new();
            headers.insert("authorization", "Bearer source-secret".parse().unwrap());
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        let creds = Credentials::from(mock);

        let signer = IamSigner::new("test@example.com".to_string(), creds, Some(endpoint));
        let err = signer.sign(b"test").await.unwrap_err();
        assert!(err.is_transport(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_iam_sign_redacts_error_body() -> TestResult {
        use crate::errors::tests::{CANARY_SECRET, assert_error_chain_redacts};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test@example.com:signBlob",
            ))
            .times(2)
            .respond_with(cycle![
                status_code(500).body(format!("internal trace: {CANARY_SECRET}")),
                status_code(403).body(
                    json!({
                        "error": {
                            "code": 403,
                            "status": "PERMISSION_DENIED",
                            "message": "signBlob denied",
                            "secret": CANARY_SECRET,
                        },
                        "access_token": CANARY_SECRET,
                    })
                    .to_string(),
                ),
            ]),
        );
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let mut mock = MockCredentials::new();
        mock.expect_headers().returning(|_extensions| {
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: HeaderMap::new(),
            })
        });
        let creds = Credentials::from(mock);

        let signer = IamSigner::new("test@example.com".to_string(), creds, Some(endpoint));

        let raw_err = signer.sign(b"test").await.unwrap_err();
        assert!(raw_err.is_transport(), "{raw_err:?}");
        assert_error_chain_redacts(&raw_err, CANARY_SECRET);

        let json_err = signer.sign(b"test").await.unwrap_err();
        assert!(json_err.is_transport(), "{json_err:?}");
        assert!(
            json_err.to_string().contains("PERMISSION_DENIED"),
            "{json_err}"
        );
        assert_error_chain_redacts(&json_err, CANARY_SECRET);

        Ok(())
    }

    fn test_backoff_policy() -> ExponentialBackoff {
        use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
        ExponentialBackoffBuilder::new()
            .with_initial_delay(Duration::from_millis(1))
            .with_maximum_delay(Duration::from_millis(1))
            .build()
            .expect("hard-coded policy succeeds")
    }
}
