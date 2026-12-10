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

use crate::credentials::Credentials;
use crate::mds::client::Client as MDSClient;
use crate::signer::{Result, SigningError, dynamic::SigningProvider};
use std::sync::OnceLock;

// Implements Signer for MDS that extends the existing IamSigner by fetching
// email via MDS email endpoint.
#[derive(Clone, Debug)]
pub(crate) struct MDSSigner {
    client: MDSClient,
    iam_endpoint_override: Option<String>,
    client_email: OnceLock<String>,
    inner: Credentials,
}

impl MDSSigner {
    pub(crate) fn new(client: MDSClient, inner: Credentials) -> Self {
        Self {
            client,
            client_email: OnceLock::new(),
            inner,
            iam_endpoint_override: None,
        }
    }

    // only used for testing
    pub(crate) fn with_iam_endpoint_override(mut self, endpoint: &str) -> Self {
        self.iam_endpoint_override = Some(endpoint.to_string());
        self
    }
}

#[async_trait::async_trait]
impl SigningProvider for MDSSigner {
    async fn client_email(&self) -> Result<String> {
        if self.client_email.get().is_none() {
            let email = self.fetch_client_email().await?;
            // Ignore error if we can't set the client email.
            // Might be due to multiple tasks trying to set value
            let _ = self.client_email.set(email.clone());
            return Ok(email);
        }

        Ok(self.client_email.get().unwrap().to_string())
    }

    async fn sign(&self, content: &[u8]) -> Result<bytes::Bytes> {
        let client_email = self.client_email().await?;

        let signer = crate::signer::iam::IamSigner::new(
            client_email,
            self.inner.clone(),
            self.iam_endpoint_override.clone(),
        );

        signer.sign(content).await
    }

    async fn universe_domain(&self) -> Result<Option<String>> {
        self.inner
            .try_universe_domain()
            .await
            .map_err(SigningError::transport)
    }
}

impl MDSSigner {
    async fn fetch_client_email(&self) -> Result<String> {
        self.client
            .email()
            .send()
            .await
            .map_err(SigningError::transport)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::DEFAULT_UNIVERSE_DOMAIN;
    use crate::credentials::mds::Builder;
    use crate::credentials::tests::MockCredentials;
    use crate::credentials::{CacheableResource, Credentials, EntityTag};
    use crate::errors::CredentialsError;
    use crate::mds::test_helpers::mds_ok;
    use crate::mds::{MDS_DEFAULT_URI, MDS_UNIVERSE_DOMAIN_URI};
    use base64::{Engine, prelude::BASE64_STANDARD};
    use http::HeaderMap;
    use http::header::{HeaderName, HeaderValue};
    use httptest::matchers::{all_of, contains, request};
    use httptest::responders::{json_encoded, status_code};
    use httptest::{Expectation, Server};
    use serde_json::json;
    use serial_test::serial;

    type TestResult = anyhow::Result<()>;

    #[tokio::test]
    #[serial]
    async fn test_fetch_client_email_and_cache() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path(format!("{MDS_DEFAULT_URI}/email")),])
                .times(1)
                .respond_with(mds_ok().body("test-client-email")),
        );
        let mock = MockCredentials::new();
        let creds = Credentials::from(mock);
        let client = MDSClient::new(Some(format!("http://{}", server.addr())));
        let signer = MDSSigner::new(client, creds);

        let client_email = signer.client_email().await?;
        assert_eq!(client_email, "test-client-email");

        let client_email = signer.client_email().await?;
        assert_eq!(client_email, "test-client-email");

        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_sign() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path(format!("{MDS_DEFAULT_URI}/email")),])
                .times(1)
                .respond_with(mds_ok().body("test-client-email")),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-client-email:signBlob"
                ),
                request::headers(contains(("authorization", "Bearer test-value"))),
            ])
            .respond_with(json_encoded(json!({
                "signedBlob": BASE64_STANDARD.encode("signed_blob"),
            }))),
        );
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
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let client = MDSClient::new(Some(endpoint.clone()));
        let mut signer = MDSSigner::new(client, creds);
        signer.iam_endpoint_override = Some(endpoint);

        let client_email = signer.client_email().await?;
        assert_eq!(client_email, "test-client-email");

        let signature = signer.sign(b"test").await?;
        assert_eq!(signature.as_ref(), b"signed_blob");

        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_universe_domain_custom_and_cached() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(MDS_UNIVERSE_DOMAIN_URI))
                .times(1)
                .respond_with(mds_ok().body("my-universe.com")),
        );

        let signer = Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .without_access_boundary()
            .build_signer()?;

        assert_eq!(
            signer.universe_domain().await?.as_deref(),
            Some("my-universe.com")
        );
        assert_eq!(
            signer.universe_domain().await?.as_deref(),
            Some("my-universe.com")
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_universe_domain_404_defaults_and_caches() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(MDS_UNIVERSE_DOMAIN_URI))
                .times(1)
                .respond_with(status_code(404)),
        );

        let signer = Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .without_access_boundary()
            .build_signer()?;

        assert_eq!(
            signer.universe_domain().await?.as_deref(),
            Some(DEFAULT_UNIVERSE_DOMAIN)
        );
        assert_eq!(
            signer.universe_domain().await?.as_deref(),
            Some(DEFAULT_UNIVERSE_DOMAIN)
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_universe_domain_mds_error_fails_closed() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(MDS_UNIVERSE_DOMAIN_URI))
                .times(1)
                .respond_with(status_code(503).body("unavailable")),
        );

        let signer = Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_retry_policy(crate::credentials::tests::get_mock_auth_retry_policy(1))
            .with_backoff_policy(crate::credentials::tests::get_mock_backoff_policy())
            .with_retry_throttler(crate::credentials::tests::get_mock_retry_throttler())
            .without_access_boundary()
            .build_signer()?;

        let err = signer.universe_domain().await.unwrap_err();
        assert!(err.is_transport(), "{err:?}");
        let source =
            std::error::Error::source(&err).and_then(|e| e.downcast_ref::<CredentialsError>());
        assert!(source.is_some(), "{err:?}");
        assert!(err.to_string().contains("transport error"), "{err}");
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_universe_domain_override_skips_mds() -> TestResult {
        let server = Server::run();
        // No MDS expectations: an override must not query MDS.
        let signer = Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_universe_domain("override-universe.com")
            .without_access_boundary()
            .build_signer()?;

        assert_eq!(
            signer.universe_domain().await?.as_deref(),
            Some("override-universe.com")
        );
        Ok(())
    }
}
