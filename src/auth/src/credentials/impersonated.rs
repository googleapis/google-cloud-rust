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

//! [Impersonated service account] credentials.
//!
//! When the principal you are using doesn't have the permissions you need to
//! accomplish your task, or you want to use a service account in a development
//! environment, you can use service account impersonation. The typical principals
//! used to impersonate a service account are [User Account] or another [Service Account].
//!
//! The principal that is trying to impersonate a target service account should have
//! [Service Account Token Creator Role] on the target service account.
//!
//! ## Example: Creating credentials from a JSON object
//!
//! ```
//! # use google_cloud_auth::credentials::impersonated;
//! # use serde_json::json;
//! # use std::time::Duration;
//! # use http::Extensions;
//! #
//! # async fn sample() -> anyhow::Result<()> {
//! let source_credentials = json!({
//!     "type": "authorized_user",
//!     "client_id": "test-client-id",
//!     "client_secret": "test-client-secret",
//!     "refresh_token": "test-refresh-token"
//! });
//!
//! let impersonated_credential = json!({
//!     "type": "impersonated_service_account",
//!     "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
//!     "source_credentials": source_credentials,
//! });
//!
//! let credentials = impersonated::Builder::new(impersonated_credential)
//!     .with_lifetime(Duration::from_secs(500))
//!     .build()?;
//! let headers = credentials.headers(Extensions::new()).await?;
//! println!("Headers: {headers:?}");
//! # Ok(()) }
//! ```
//!
//! ## Example: Creating credentials with custom retry behavior
//!
//! ```
//! # use google_cloud_auth::credentials::impersonated;
//! # use serde_json::json;
//! # use std::time::Duration;
//! # use http::Extensions;
//! # async fn sample() -> anyhow::Result<()> {
//! use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
//! use google_cloud_gax::exponential_backoff::ExponentialBackoff;
//! # let source_credentials = json!({
//! #     "type": "authorized_user",
//! #     "client_id": "test-client-id",
//! #     "client_secret": "test-client-secret",
//! #     "refresh_token": "test-refresh-token"
//! # });
//! #
//! # let impersonated_credential = json!({
//! #     "type": "impersonated_service_account",
//! #     "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
//! #     "source_credentials": source_credentials,
//! # });
//! let backoff = ExponentialBackoff::default();
//! let credentials = impersonated::Builder::new(impersonated_credential)
//!     .with_retry_policy(AlwaysRetry.with_attempt_limit(3))
//!     .with_backoff_policy(backoff)
//!     .build()?;
//! let headers = credentials.headers(Extensions::new()).await?;
//! println!("Headers: {headers:?}");
//! # Ok(()) }
//! ```
//!
//! [Impersonated service account]: https://cloud.google.com/docs/authentication/use-service-account-impersonation
//! [User Account]: https://cloud.google.com/docs/authentication#user-accounts
//! [Service Account]: https://cloud.google.com/iam/docs/service-account-overview
//! [Service Account Token Creator Role]: https://cloud.google.com/docs/authentication/use-service-account-impersonation#required-roles

use crate::access_boundary::CredentialsWithAccessBoundary;
use crate::build_errors::Error as BuilderError;
use crate::constants::DEFAULT_SCOPE;
use crate::credentials::dynamic::{AccessTokenCredentialsProvider, CredentialsProvider};
use crate::credentials::{
    AccessToken, AccessTokenCredentials, CacheableResource, Credentials,
    build_credentials_without_access_boundary, extract_credential_type,
};
use crate::errors::{self, CredentialsError};
use crate::headers_util::{
    self, ACCESS_TOKEN_REQUEST_TYPE, AuthHeadersBuilder, metrics_header_value,
};
use crate::http_client::LazyClient;
use crate::retry::{Builder as RetryTokenProviderBuilder, TokenProviderWithRetry};
use crate::token::{CachedTokenProvider, Token, TokenProvider};
use crate::token_cache::TokenCache;
use crate::universe_domain::is_default_universe_domain;
use crate::{BuildResult, Result};
use async_trait::async_trait;
use google_cloud_gax::Result as GaxResult;
use google_cloud_gax::backoff_policy::{BackoffPolicy, BackoffPolicyArg};
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyArg, RetryPolicyExt};
use google_cloud_gax::retry_throttler::{
    AdaptiveThrottler, RetryThrottlerArg, SharedRetryThrottler,
};
use http::{Extensions, HeaderMap};
use reqwest::Client;
use serde_json::Value;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use tokio::time::Instant;

pub(crate) const IMPERSONATED_CREDENTIAL_TYPE: &str = "imp";
pub(crate) const DEFAULT_LIFETIME: Duration = Duration::from_secs(3600);
pub(crate) const MSG: &str = "failed to fetch token";

#[derive(Debug, Clone)]
pub(crate) enum BuilderSource {
    FromJson(Value),
    FromCredentials(Credentials),
}

/// A builder for constructing Impersonated Service Account [Credentials] instance.
///
/// # Example
/// ```
/// # use google_cloud_auth::credentials::impersonated::Builder;
/// # async fn sample() -> anyhow::Result<()> {
/// let impersonated_credential = serde_json::json!({
///     "type": "impersonated_service_account",
///     "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
///     "source_credentials": {
///         "type": "authorized_user",
///         "client_id": "test-client-id",
///         "client_secret": "test-client-secret",
///         "refresh_token": "test-refresh-token"
///     }
/// });
/// let credentials = Builder::new(impersonated_credential).build();
/// # Ok(()) }
/// ```
pub struct Builder {
    source: BuilderSource,
    service_account_impersonation_url: Option<ImpersonationUrl>,
    delegates: Option<Vec<String>>,
    scopes: Option<Vec<String>>,
    quota_project_id: Option<String>,
    universe_domain: Option<String>,
    lifetime: Option<Duration>,
    retry_builder: RetryTokenProviderBuilder,
    iam_endpoint_override: Option<String>,
    is_access_boundary_enabled: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ImpersonationUrl {
    // optional endpoint override for testing
    pub(crate) endpoint: Option<String>,
    kind: ImpersonationUrlKind,
}

#[derive(Debug, Clone)]
pub(crate) enum ImpersonationUrlKind {
    TargetPrincipal(String),
    Exact(String),
}

impl ImpersonationUrl {
    pub(crate) fn exact(url: String) -> Self {
        Self {
            endpoint: None,
            kind: ImpersonationUrlKind::Exact(url),
        }
    }

    pub(crate) fn target_principal(principal: String) -> Self {
        Self {
            endpoint: None,
            kind: ImpersonationUrlKind::TargetPrincipal(principal),
        }
    }

    pub(crate) async fn access_token_url(
        &self,
        creds: &Credentials,
        universe_domain_override: Option<&str>,
    ) -> Result<String> {
        match &self.kind {
            ImpersonationUrlKind::TargetPrincipal(principal) => {
                self.impersonation_url_for_method(
                    creds,
                    universe_domain_override,
                    principal,
                    "generateAccessToken",
                )
                .await
            }
            ImpersonationUrlKind::Exact(url) => Ok(url.clone()),
        }
    }

    #[cfg(feature = "idtoken")]
    pub(crate) async fn id_token_url(&self, creds: &Credentials) -> Result<String> {
        match &self.kind {
            ImpersonationUrlKind::TargetPrincipal(principal) => {
                self.impersonation_url_for_method(creds, None, principal, "generateIdToken")
                    .await
            }
            ImpersonationUrlKind::Exact(url) => {
                Ok(url.replace("generateAccessToken", "generateIdToken"))
            }
        }
    }

    async fn impersonation_url_for_method(
        &self,
        creds: &Credentials,
        universe_domain_override: Option<&str>,
        principal: &str,
        method: &str,
    ) -> Result<String> {
        let url = match (&self.endpoint, universe_domain_override) {
            (Some(endpoint), _) => {
                format!("{endpoint}/v1/projects/-/serviceAccounts/{principal}:{method}")
            }
            (None, Some(ud)) => {
                let ud =
                    crate::universe_domain::normalize_universe_domain(ud).ok_or_else(|| {
                        CredentialsError::from_msg(
                            false,
                            format!("invalid universe domain: {ud:?}"),
                        )
                    })?;
                format!(
                    "https://iamcredentials.{ud}/v1/projects/-/serviceAccounts/{principal}:{method}"
                )
            }
            (None, None) => {
                let ud = crate::universe_domain::resolve(creds).await?;
                format!(
                    "https://iamcredentials.{ud}/v1/projects/-/serviceAccounts/{principal}:{method}"
                )
            }
        };
        Ok(url)
    }

    pub(crate) fn client_email(self) -> BuildResult<String> {
        match self.kind {
            ImpersonationUrlKind::TargetPrincipal(client_email) => Ok(client_email),
            ImpersonationUrlKind::Exact(url) => extract_client_email(&url),
        }
    }
}

impl Builder {
    /// Creates a new builder using `impersonated_service_account` JSON value.
    ///
    /// The `impersonated_service_account` JSON is typically generated using
    /// a [gcloud command] for [application default login].
    ///
    /// [gcloud command]: https://cloud.google.com/docs/authentication/use-service-account-impersonation#adc
    /// [application default login]: https://cloud.google.com/sdk/gcloud/reference/auth/application-default/login
    pub fn new(impersonated_credential: Value) -> Self {
        Self {
            source: BuilderSource::FromJson(impersonated_credential),
            service_account_impersonation_url: None,
            delegates: None,
            scopes: None,
            quota_project_id: None,
            universe_domain: None,
            lifetime: None,
            retry_builder: RetryTokenProviderBuilder::default(),
            iam_endpoint_override: None,
            is_access_boundary_enabled: true,
        }
    }

    /// Creates a new builder with a source credentials object.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated;
    /// # use google_cloud_auth::credentials::user_account;
    /// # use serde_json::json;
    /// #
    /// # async fn sample() -> anyhow::Result<()> {
    /// let source_credentials = user_account::Builder::new(json!({ /* add details here */ })).build()?;
    ///
    /// let creds = impersonated::Builder::from_source_credentials(source_credentials)
    ///     .with_target_principal("test-principal")
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn from_source_credentials(source_credentials: Credentials) -> Self {
        Self {
            source: BuilderSource::FromCredentials(source_credentials),
            service_account_impersonation_url: None,
            delegates: None,
            scopes: None,
            quota_project_id: None,
            universe_domain: None,
            lifetime: None,
            retry_builder: RetryTokenProviderBuilder::default(),
            iam_endpoint_override: None,
            is_access_boundary_enabled: true,
        }
    }

    /// Sets the target principal. This is required when using `from_source_credentials`.
    /// Target principal is the email of the service account to impersonate.
    ///
    /// Any value set here overrides a `service_account_impersonation_url` value from the
    /// input `impersonated_service_account` JSON.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated;
    /// # use serde_json::json;
    /// #
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({ /* add details here */ });
    ///
    /// let creds = impersonated::Builder::new(impersonated_credential.into())
    ///     .with_target_principal("test-principal")
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn with_target_principal<S: Into<String>>(mut self, target_principal: S) -> Self {
        self.service_account_impersonation_url =
            Some(ImpersonationUrl::target_principal(target_principal.into()));
        self
    }

    /// Sets the chain of delegates.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated;
    /// # use serde_json::json;
    /// #
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({ /* add details here */ });
    ///
    /// let creds = impersonated::Builder::new(impersonated_credential.into())
    ///     .with_delegates(["delegate1", "delegate2"])
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn with_delegates<I, S>(mut self, delegates: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.delegates = Some(delegates.into_iter().map(|s| s.into()).collect());
        self
    }

    /// Sets the [scopes] for these credentials.
    ///
    /// Any value set here overrides a `scopes` value from the
    /// input `impersonated_service_account` JSON.
    ///
    /// By default `https://www.googleapis.com/auth/cloud-platform` scope is used.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated;
    /// # use serde_json::json;
    /// #
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({ /* add details here */ });
    ///
    /// let creds = impersonated::Builder::new(impersonated_credential.into())
    ///     .with_scopes(["https://www.googleapis.com/auth/pubsub"])
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    /// [scopes]: https://developers.google.com/identity/protocols/oauth2/scopes
    pub fn with_scopes<I, S>(mut self, scopes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.scopes = Some(scopes.into_iter().map(|s| s.into()).collect());
        self
    }

    /// Sets the [quota project] for these credentials.
    ///
    /// For some services, you can use an account in
    /// one project for authentication and authorization, and charge
    /// the usage to a different project. This requires that the
    /// target service account has `serviceusage.services.use`
    /// permissions on the quota project.
    ///
    /// Any value set here overrides a `quota_project_id` value from the
    /// input `impersonated_service_account` JSON.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated;
    /// # use serde_json::json;
    /// #
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({ /* add details here */ });
    ///
    /// let creds = impersonated::Builder::new(impersonated_credential.into())
    ///     .with_quota_project_id("my-project")
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    /// [quota project]: https://cloud.google.com/docs/quotas/quota-project
    pub fn with_quota_project_id<S: Into<String>>(mut self, quota_project_id: S) -> Self {
        self.quota_project_id = Some(quota_project_id.into());
        self
    }

    /// Sets the Google Cloud universe domain for these credentials.
    ///
    /// The universe domain is the default service domain for a given Cloud universe.
    /// Any value provided here overrides a `universe_domain` value from the input
    /// JSON or source credentials.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated::Builder;
    /// # use serde_json::json;
    /// # async fn sample() -> anyhow::Result<()> {
    /// # let config = json!({
    /// #     "type": "impersonated_service_account",
    /// #     "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
    /// #     "source_credentials": { "type": "authorized_user", "client_id": "id", "client_secret": "secret", "refresh_token": "token" }
    /// # });
    /// let credentials = Builder::new(config)
    ///     .with_universe_domain("googleapis.com")
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    ///
    /// [universe domain]: https://cloud.google.com/docs/authentication/universe-domain
    pub fn with_universe_domain<S: Into<String>>(mut self, universe_domain: S) -> Self {
        self.universe_domain = Some(universe_domain.into());
        self
    }

    /// Sets the lifetime for the impersonated credentials.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_auth::credentials::impersonated;
    /// # use serde_json::json;
    /// # use std::time::Duration;
    /// #
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({ /* add details here */ });
    ///
    /// let creds = impersonated::Builder::new(impersonated_credential.into())
    ///     .with_lifetime(Duration::from_secs(500))
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn with_lifetime(mut self, lifetime: Duration) -> Self {
        self.lifetime = Some(lifetime);
        self
    }

    /// Configure the retry policy for fetching tokens.
    ///
    /// The retry policy controls how to handle retries, and sets limits on
    /// the number of attempts or the total time spent retrying.
    ///
    /// ```
    /// # use google_cloud_auth::credentials::impersonated::Builder;
    /// # use serde_json::json;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
    /// let impersonated_credential = json!({ /* add details here */ });
    /// let credentials = Builder::new(impersonated_credential.into())
    ///     .with_retry_policy(AlwaysRetry.with_attempt_limit(3))
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn with_retry_policy<V: Into<RetryPolicyArg>>(mut self, v: V) -> Self {
        self.retry_builder = self.retry_builder.with_retry_policy(v.into());
        self
    }

    /// Configure the retry backoff policy.
    ///
    /// The backoff policy controls how long to wait in between retry attempts.
    ///
    /// ```
    /// # use google_cloud_auth::credentials::impersonated::Builder;
    /// # use serde_json::json;
    /// # use std::time::Duration;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_gax::exponential_backoff::ExponentialBackoff;
    /// let policy = ExponentialBackoff::default();
    /// let impersonated_credential = json!({ /* add details here */ });
    /// let credentials = Builder::new(impersonated_credential.into())
    ///     .with_backoff_policy(policy)
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn with_backoff_policy<V: Into<BackoffPolicyArg>>(mut self, v: V) -> Self {
        self.retry_builder = self.retry_builder.with_backoff_policy(v.into());
        self
    }

    /// Configure the retry throttler.
    ///
    /// Advanced applications may want to configure a retry throttler to
    /// [Address Cascading Failures] and when [Handling Overload] conditions.
    /// The authentication library throttles its retry loop, using a policy to
    /// control the throttling algorithm. Use this method to fine tune or
    /// customize the default retry throttler.
    ///
    /// [Handling Overload]: https://sre.google/sre-book/handling-overload/
    /// [Address Cascading Failures]: https://sre.google/sre-book/addressing-cascading-failures/
    ///
    /// ```
    /// # use google_cloud_auth::credentials::impersonated::Builder;
    /// # use serde_json::json;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_gax::retry_throttler::AdaptiveThrottler;
    /// let impersonated_credential = json!({ /* add details here */ });
    /// let credentials = Builder::new(impersonated_credential.into())
    ///     .with_retry_throttler(AdaptiveThrottler::default())
    ///     .build()?;
    /// # Ok(()) }
    /// ```
    pub fn with_retry_throttler<V: Into<RetryThrottlerArg>>(mut self, v: V) -> Self {
        self.retry_builder = self.retry_builder.with_retry_throttler(v.into());
        self
    }

    pub(crate) fn without_access_boundary(mut self) -> Self {
        self.is_access_boundary_enabled = false;
        self
    }

    /// Returns a [Credentials] instance with the configured settings.
    ///
    /// # Errors
    ///
    /// Returns a [BuilderError] for one of the following cases:
    /// - If the `impersonated_service_account` provided to [`Builder::new`] cannot
    ///   be successfully deserialized into the expected format. This typically happens
    ///   if the JSON value is malformed or missing required fields. For more information,
    ///   on how to generate `impersonated_service_account` json, consult the relevant
    ///   section in the [application-default credentials] guide.
    /// - If the `impersonated_service_account` provided to [`Builder::new`] has a
    ///   `source_credentials` of `impersonated_service_account` type.
    /// - If `service_account_impersonation_url` is not provided after initializing
    ///   the builder with [`Builder::from_source_credentials`].
    ///
    /// [application-default credentials]: https://cloud.google.com/docs/authentication/application-default-credentials
    pub fn build(self) -> BuildResult<Credentials> {
        Ok(self.build_credentials()?.into())
    }

    /// Returns an [AccessTokenCredentials] instance with the configured settings.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::impersonated::Builder;
    /// # use google_cloud_auth::credentials::{AccessTokenCredentials, AccessTokenCredentialsProvider};
    /// # use serde_json::json;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({
    ///     "type": "impersonated_service_account",
    ///     "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
    ///     "source_credentials": {
    ///         "type": "authorized_user",
    ///         "client_id": "test-client-id",
    ///         "client_secret": "test-client-secret",
    ///         "refresh_token": "test-refresh-token"
    ///     }
    /// });
    /// let credentials: AccessTokenCredentials = Builder::new(impersonated_credential.into())
    ///     .build_access_token_credentials()?;
    /// let access_token = credentials.access_token().await?;
    /// println!("Token: {}", access_token.token);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns a [BuilderError] for one of the following cases:
    /// - If the `impersonated_service_account` provided to [`Builder::new`] cannot
    ///   be successfully deserialized into the expected format. This typically happens
    ///   if the JSON value is malformed or missing required fields. For more information,
    ///   on how to generate `impersonated_service_account` json, consult the relevant
    ///   section in the [application-default credentials] guide.
    /// - If the `impersonated_service_account` provided to [`Builder::new`] has a
    ///   `source_credentials` of `impersonated_service_account` type.
    /// - If `service_account_impersonation_url` is not provided after initializing
    ///   the builder with [`Builder::from_source_credentials`].
    ///
    /// [application-default credentials]: https://cloud.google.com/docs/authentication/application-default-credentials
    pub fn build_access_token_credentials(self) -> BuildResult<AccessTokenCredentials> {
        Ok(self.build_credentials()?.into())
    }

    fn build_credentials(
        self,
    ) -> BuildResult<CredentialsWithAccessBoundary<ImpersonatedServiceAccount<TokenCache>>> {
        let is_access_boundary_enabled = self.is_access_boundary_enabled;
        let impersonation_url = self.resolve_impersonation_url()?;
        let client_email = impersonation_url.client_email()?;
        let iam_endpoint_override = self.iam_endpoint_override.clone();
        let source_json_universe_domain = match &self.source {
            BuilderSource::FromJson(json) => json
                .get("source_credentials")
                .and_then(|s| s.get("universe_domain"))
                .and_then(Value::as_str)
                .map(str::to_string),
            BuilderSource::FromCredentials(_) => None,
        };
        let (token_provider, quota_project_id, source_credentials) = self.build_components()?;
        let universe_domain_override = token_provider.inner.universe_domain.clone();
        let static_universe_domain = universe_domain_override
            .as_deref()
            .or(source_json_universe_domain.as_deref());
        let is_default_universe = static_universe_domain.is_none_or(is_default_universe_domain);
        let creds = ImpersonatedServiceAccount {
            token_provider: TokenCache::new(token_provider),
            quota_project_id,
            universe_domain_override,
            source_credentials,
        };

        if !is_access_boundary_enabled || !is_default_universe {
            return Ok(CredentialsWithAccessBoundary::new_no_op(creds));
        }

        let access_boundary_url = crate::access_boundary::service_account_lookup_url(
            &client_email,
            iam_endpoint_override.as_deref(),
        );

        Ok(CredentialsWithAccessBoundary::new(
            creds,
            access_boundary_url,
        ))
    }

    /// Returns a [crate::signer::Signer] instance with the configured settings.
    ///
    /// The returned [crate::signer::Signer] uses the [IAM signBlob API] to sign content. This API
    /// requires a network request for each signing operation.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::impersonated::Builder;
    /// # use google_cloud_auth::signer::Signer;
    /// # use serde_json::json;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let impersonated_credential = json!({
    ///     "type": "impersonated_service_account",
    ///     "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
    ///     "source_credentials": {
    ///         "type": "authorized_user",
    ///         "client_id": "test-client-id",
    ///         "client_secret": "test-client-secret",
    ///         "refresh_token": "test-refresh-token"
    ///     }
    /// });
    ///
    /// let signer: Signer = Builder::new(impersonated_credential).build_signer()?;
    /// # Ok(()) }
    /// ```
    ///
    /// [IAM signBlob API]: https://cloud.google.com/iam/docs/reference/credentials/rest/v1/projects.serviceAccounts/signBlob
    pub fn build_signer(self) -> BuildResult<crate::signer::Signer> {
        let _universe_domain = self
            .universe_domain
            .as_deref()
            .map(crate::universe_domain::parse_universe_domain)
            .transpose()?;
        let iam_endpoint = self.iam_endpoint_override.clone();
        let impersonation_url = self.resolve_impersonation_url()?;
        let client_email = impersonation_url.client_email()?;
        let creds = self.build()?;
        let signer = crate::signer::iam::IamSigner::new(client_email, creds, iam_endpoint);
        Ok(crate::signer::Signer {
            inner: Arc::new(signer),
        })
    }

    fn build_components(
        self,
    ) -> BuildResult<(
        TokenProviderWithRetry<ImpersonatedTokenProvider>,
        Option<String>,
        Credentials,
    )> {
        let universe_domain_override = self
            .universe_domain
            .as_deref()
            .map(crate::universe_domain::parse_universe_domain)
            .transpose()?;
        let components = match self.source {
            BuilderSource::FromJson(json) => {
                let mut components =
                    build_components_from_json(json, universe_domain_override.as_deref())?;
                if let Some(url) = self.service_account_impersonation_url {
                    components.service_account_impersonation_url = url;
                }
                components
            }
            BuilderSource::FromCredentials(source_credentials) => {
                build_components_from_credentials(
                    source_credentials,
                    self.service_account_impersonation_url,
                )?
            }
        };

        let scopes = self
            .scopes
            .or(components.scopes)
            .unwrap_or_else(|| vec![DEFAULT_SCOPE.to_string()]);

        let quota_project_id = self.quota_project_id.or(components.quota_project_id);
        let delegates = self.delegates.or(components.delegates);
        let universe_domain = universe_domain_override.or(components.universe_domain);

        let source_credentials = components.source_credentials;
        let token_provider = ImpersonatedTokenProvider {
            source_credentials: source_credentials.clone(),
            service_account_impersonation_url: components.service_account_impersonation_url,
            delegates,
            scopes,
            lifetime: self.lifetime.unwrap_or(DEFAULT_LIFETIME),
            universe_domain,
            http_client: LazyClient::new(),
        };
        let token_provider = self.retry_builder.build(token_provider);
        Ok((token_provider, quota_project_id, source_credentials))
    }

    fn resolve_impersonation_url(&self) -> BuildResult<ImpersonationUrl> {
        match &self.source {
            BuilderSource::FromJson(json) => {
                let config = config_from_json(json.clone())?;
                Ok(self
                    .service_account_impersonation_url
                    .clone()
                    .unwrap_or_else(|| {
                        ImpersonationUrl::exact(config.service_account_impersonation_url)
                    }))
            }
            BuilderSource::FromCredentials(_) => {
                self.service_account_impersonation_url.clone().ok_or_else(|| {
                    BuilderError::parsing(
                        "`service_account_impersonation_url` is required when building from source credentials",
                    )
                })
            }
        }
    }
}

pub(crate) struct ImpersonatedCredentialComponents {
    pub(crate) source_credentials: Credentials,
    pub(crate) service_account_impersonation_url: ImpersonationUrl,
    pub(crate) delegates: Option<Vec<String>>,
    pub(crate) quota_project_id: Option<String>,
    pub(crate) scopes: Option<Vec<String>>,
    pub(crate) universe_domain: Option<String>,
}

fn config_from_json(json: Value) -> BuildResult<ImpersonatedConfig> {
    let mut config =
        serde_json::from_value::<ImpersonatedConfig>(json).map_err(BuilderError::parsing)?;
    config.universe_domain = config
        .universe_domain
        .as_deref()
        .map(crate::universe_domain::parse_universe_domain)
        .transpose()?;
    if let (Some(outer), Some(Value::String(source))) = (
        config.universe_domain.as_deref(),
        config.source_credentials.get("universe_domain"),
    ) {
        let source = crate::universe_domain::parse_universe_domain(source)?;
        if outer != source {
            return Err(BuilderError::parsing(format!(
                "conflicting `universe_domain` values: impersonated config specifies `{outer}`, \
                 but `source_credentials` specifies `{source}`"
            )));
        }
    }
    Ok(config)
}

pub(crate) fn build_components_from_json(
    json: Value,
    universe_domain_override: Option<&str>,
) -> BuildResult<ImpersonatedCredentialComponents> {
    let config = config_from_json(json)?;
    let universe_domain_override = universe_domain_override
        .map(crate::universe_domain::parse_universe_domain)
        .transpose()?;

    let source_credential_type = extract_credential_type(&config.source_credentials)?;
    if source_credential_type == "impersonated_service_account" {
        return Err(BuilderError::parsing(
            "source credential of type `impersonated_service_account` is not supported. \
                        Use the `delegates` field to specify a delegation chain.",
        ));
    }

    // Do not pass along scopes and quota project to the source credentials.
    // It is not necessary that the source and target credentials have same permissions on
    // the quota project and they typically need different scopes.
    // If user does want some specific scopes or quota, they can build using the
    // from_source_credentials method.
    //
    // Propagate the configured `universe_domain` (builder override or outer
    // JSON) to `source_credentials`. Any conflict between the outer and source
    // JSON values was already rejected by `config_from_json`.
    let source_universe_domain = universe_domain_override
        .as_deref()
        .or(config.universe_domain.as_deref())
        .map(str::to_string);
    let source_credentials = build_credentials_without_access_boundary(
        Some(config.source_credentials),
        None,
        None,
        source_universe_domain,
    )?
    .into();

    Ok(ImpersonatedCredentialComponents {
        source_credentials,
        service_account_impersonation_url: ImpersonationUrl::exact(
            config.service_account_impersonation_url,
        ),
        delegates: config.delegates,
        quota_project_id: config.quota_project_id,
        scopes: config.scopes,
        universe_domain: config.universe_domain,
    })
}

pub(crate) fn extract_client_email(service_account_impersonation_url: &str) -> BuildResult<String> {
    let err = || BuilderError::parsing("invalid service account impersonation URL");
    let url_path = service_account_impersonation_url
        .split(['?', '#'])
        .next()
        .unwrap_or("");
    let mut parts = url_path.split("/serviceAccounts/");
    let path_segment = match (parts.nth(1), parts.next()) {
        (Some(segment), None) => segment,
        _ => return Err(err()),
    };
    if path_segment.contains(['/', '\\'])
        || path_segment
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(err());
    }
    let email = if let Some((local, rest)) = path_segment.split_once('@') {
        if local.is_empty() || rest.contains('@') {
            return Err(err());
        }
        let domain = match rest.split_once(':') {
            Some((domain, method))
                if !domain.is_empty() && !method.is_empty() && !method.contains(':') =>
            {
                domain
            }
            Some(_) => return Err(err()),
            None if !rest.is_empty() => rest,
            None => return Err(err()),
        };
        format!("{local}@{domain}")
    } else {
        let principal = match path_segment.split_once(':') {
            Some((principal, method)) if !method.is_empty() && !method.contains(':') => principal,
            Some(_) => return Err(err()),
            None => path_segment,
        };
        principal.to_string()
    };
    if email.is_empty() || email == "." || email == ".." {
        return Err(err());
    }
    Ok(email)
}

pub(crate) fn build_components_from_credentials(
    source_credentials: Credentials,
    impersonation_url: Option<ImpersonationUrl>,
) -> BuildResult<ImpersonatedCredentialComponents> {
    let url = impersonation_url.ok_or_else(|| {
        BuilderError::parsing(
            "`target_principal` is required when building from source credentials",
        )
    })?;
    Ok(ImpersonatedCredentialComponents {
        source_credentials,
        service_account_impersonation_url: url,
        delegates: None,
        quota_project_id: None,
        scopes: None,
        universe_domain: None,
    })
}

#[derive(serde::Deserialize, Debug, PartialEq)]
struct ImpersonatedConfig {
    service_account_impersonation_url: String,
    source_credentials: Value,
    delegates: Option<Vec<String>>,
    quota_project_id: Option<String>,
    scopes: Option<Vec<String>>,
    universe_domain: Option<String>,
}

#[derive(Debug)]
struct ImpersonatedServiceAccount<T>
where
    T: CachedTokenProvider,
{
    token_provider: T,
    quota_project_id: Option<String>,
    universe_domain_override: Option<String>,
    source_credentials: Credentials,
}

#[async_trait::async_trait]
impl<T> CredentialsProvider for ImpersonatedServiceAccount<T>
where
    T: CachedTokenProvider,
{
    async fn headers(&self, extensions: Extensions) -> Result<CacheableResource<HeaderMap>> {
        let token = self.token_provider.token(extensions).await?;

        AuthHeadersBuilder::new(&token)
            .maybe_quota_project_id(self.quota_project_id.as_deref())
            .build()
    }

    async fn try_universe_domain(&self) -> Result<Option<String>> {
        if let Some(universe_domain) = &self.universe_domain_override {
            return Ok(Some(universe_domain.clone()));
        }
        match self.source_credentials.try_universe_domain().await? {
            Some(raw) => crate::universe_domain::normalize_universe_domain(&raw)
                .map(Some)
                .ok_or_else(|| {
                    CredentialsError::from_msg(
                        false,
                        format!("invalid universe domain in credentials: {raw:?}"),
                    )
                }),
            None => Ok(None),
        }
    }
}

#[async_trait::async_trait]
impl<T> AccessTokenCredentialsProvider for ImpersonatedServiceAccount<T>
where
    T: CachedTokenProvider,
{
    async fn access_token(&self) -> Result<AccessToken> {
        let token = self.token_provider.token(Extensions::new()).await?;
        token.into()
    }
}

struct ImpersonatedTokenProvider {
    source_credentials: Credentials,
    service_account_impersonation_url: ImpersonationUrl,
    delegates: Option<Vec<String>>,
    scopes: Vec<String>,
    lifetime: Duration,
    universe_domain: Option<String>,
    http_client: LazyClient,
}

impl ImpersonatedTokenProvider {
    async fn access_token_url(&self) -> Result<String> {
        self.service_account_impersonation_url
            .access_token_url(&self.source_credentials, self.universe_domain.as_deref())
            .await
    }
}

impl Debug for ImpersonatedTokenProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImpersonatedTokenProvider")
            .field("source_credentials", &self.source_credentials)
            .field(
                "service_account_impersonation_url",
                &self.service_account_impersonation_url,
            )
            .field("delegates", &self.delegates)
            .field("scopes", &self.scopes)
            .field("lifetime", &self.lifetime)
            .field("universe_domain", &self.universe_domain)
            .finish()
    }
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
struct GenerateAccessTokenRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    delegates: Option<Vec<String>>,
    scope: Vec<String>,
    lifetime: String,
}

pub(crate) async fn generate_access_token(
    source_headers: HeaderMap,
    delegates: Option<Vec<String>>,
    scopes: Vec<String>,
    lifetime: Duration,
    service_account_impersonation_url: &str,
) -> Result<Token> {
    GenerateAccessTokenClient::new(
        source_headers,
        delegates,
        scopes,
        lifetime,
        service_account_impersonation_url.to_string(),
    )
    .fetch()
    .await
}

async fn generate_access_token_call(
    client: &Client,
    url: &str,
    source_headers: HeaderMap,
    body: &GenerateAccessTokenRequest,
) -> GaxResult<reqwest::Response> {
    let response = client
        .post(url)
        .header("Content-Type", "application/json")
        .header(
            headers_util::X_GOOG_API_CLIENT,
            metrics_header_value(ACCESS_TOKEN_REQUEST_TYPE, IMPERSONATED_CREDENTIAL_TYPE),
        )
        .headers(source_headers)
        .json(body)
        .send()
        .await
        .map_err(GaxError::io)?;

    if !response.status().is_success() {
        return Err(errors::gax_error_from_http_response(response).await);
    }

    Ok(response)
}

#[derive(Debug)]
struct GenerateAccessTokenClient {
    source_headers: HeaderMap,
    delegates: Option<Vec<String>>,
    scopes: Vec<String>,
    lifetime: Duration,
    url: String,
    http_client: LazyClient,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
}

impl GenerateAccessTokenClient {
    fn new(
        source_headers: HeaderMap,
        delegates: Option<Vec<String>>,
        scopes: Vec<String>,
        lifetime: Duration,
        url: String,
    ) -> Self {
        let retry_policy = Aip194Strict
            .continue_on_too_many_requests()
            .continue_on_client_timeout()
            .with_time_limit(Duration::from_secs(60));
        let backoff_policy = ExponentialBackoff::default();

        Self {
            source_headers,
            delegates,
            scopes,
            lifetime,
            url,
            http_client: LazyClient::new(),
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(backoff_policy),
        }
    }

    fn with_http_client(mut self, http_client: LazyClient) -> Self {
        self.http_client = http_client;
        self
    }

    async fn fetch(self) -> Result<Token> {
        let client = self
            .http_client
            .get()
            .await
            .map_err(|e| errors::from_http_error(e, MSG))?
            .clone();
        let body = GenerateAccessTokenRequest {
            delegates: self.delegates,
            scope: self.scopes,
            lifetime: format!("{}s", self.lifetime.as_secs_f64()),
        };

        let sleep = async |d| tokio::time::sleep(d).await;
        let retry_throttler: RetryThrottlerArg = AdaptiveThrottler::default().into();
        let retry_throttler: SharedRetryThrottler = retry_throttler.into();
        let url = self.url;
        let source_headers = self.source_headers;

        let response = retry_loop(
            async move |d| {
                let attempt =
                    generate_access_token_call(&client, &url, source_headers.clone(), &body);
                let max_time_limit = Duration::from_secs(10);
                let time_limit = d.map_or(max_time_limit, |d| d.min(max_time_limit));
                match tokio::time::timeout(time_limit, attempt).await {
                    Ok(r) => r,
                    Err(e) => Err(GaxError::timeout(e)),
                }
            },
            sleep,
            true, // generate_access_token is idempotent
            retry_throttler,
            self.retry_policy.clone(),
            self.backoff_policy.clone(),
        )
        .await
        .map_err(|e| errors::from_gax_error(e, MSG))?;

        let token_response = response
            .json::<GenerateAccessTokenResponse>()
            .await
            .map_err(|e| {
                let retryable = !e.is_decode();
                CredentialsError::from_source(retryable, e)
            })?;

        let parsed_dt = OffsetDateTime::parse(
            &token_response.expire_time,
            &time::format_description::well_known::Rfc3339,
        )
        .map_err(errors::non_retryable)?;

        let remaining_duration = parsed_dt - OffsetDateTime::now_utc();
        let expires_at = Instant::now() + remaining_duration.try_into().unwrap();

        let token = Token {
            token: token_response.access_token,
            token_type: "Bearer".to_string(),
            expires_at: Some(expires_at),
            metadata: None,
        };
        Ok(token)
    }
}

#[async_trait]
impl TokenProvider for ImpersonatedTokenProvider {
    async fn token(&self) -> Result<Token> {
        // We resolve the URL on every token call because fetching the universe domain
        // is async and must be done here rather than in the builder.
        // Since `token()` takes `&self`, we cannot mutate `self` to cache the URL
        // without using a lock for inner mutability, which is worse than just
        // building the URL string for each request.
        let url = self.access_token_url().await?;

        let source_headers = self
            .source_credentials
            .headers(crate::internal::extensions_for_target(&url))
            .await?;
        let source_headers = match source_headers {
            CacheableResource::New { data, .. } => data,
            CacheableResource::NotModified => {
                unreachable!("requested source credentials without a caching etag")
            }
        };

        GenerateAccessTokenClient::new(
            source_headers,
            self.delegates.clone(),
            self.scopes.clone(),
            self.lifetime,
            url,
        )
        .with_http_client(self.http_client.clone())
        .fetch()
        .await
    }
}

#[derive(serde::Deserialize)]
struct GenerateAccessTokenResponse {
    #[serde(rename = "accessToken")]
    access_token: String,
    #[serde(rename = "expireTime")]
    expire_time: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::tests::MockCredentials;
    use crate::credentials::tests::PKCS8_PK;
    use crate::credentials::tests::{
        find_source_error, get_mock_auth_retry_policy, get_mock_backoff_policy,
        get_mock_retry_throttler,
    };
    use crate::errors::CredentialsError;
    use crate::universe_domain::is_default_universe_domain;
    use base64::{Engine, prelude::BASE64_STANDARD};
    use httptest::cycle;
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use serde_json::Value;
    use serde_json::json;
    use serial_test::parallel;
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    impl Builder {
        fn maybe_iam_endpoint_override(mut self, iam_endpoint_override: Option<String>) -> Self {
            self.iam_endpoint_override = iam_endpoint_override;
            self
        }

        fn with_impersonation_endpoint(mut self, endpoint: &str) -> Self {
            self.service_account_impersonation_url = self
                .service_account_impersonation_url
                .map(|u| u.with_endpoint(endpoint));
            self
        }
    }

    impl ImpersonationUrl {
        pub(crate) fn with_endpoint(mut self, endpoint: &str) -> Self {
            self.endpoint = Some(endpoint.to_string());
            self
        }
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_client_retry_success() -> TestResult {
        let server = Server::run();
        let impersonation_path =
            "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken";
        server.expect(
            Expectation::matching(request::method_path("POST", impersonation_path))
                .times(2)
                .respond_with(cycle![
                    status_code(503).body("try-again"),
                    json_encoded(json!({
                        "accessToken": "impersonated-token-success",
                        "expireTime": "2030-01-01T00:00:00Z",
                    })),
                ]),
        );

        let url = server.url(impersonation_path).to_string();
        let mut client = GenerateAccessTokenClient::new(
            HeaderMap::new(),
            None,
            vec!["scope1".to_string()],
            Duration::from_secs(3600),
            url,
        );
        client.retry_policy = Arc::new(get_mock_auth_retry_policy(3));
        client.backoff_policy = Arc::new(get_mock_backoff_policy());

        let token = client.fetch().await?;
        assert_eq!(token.token, "impersonated-token-success");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_client_retry_exhausted() {
        let server = Server::run();
        let impersonation_path =
            "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken";
        server.expect(
            Expectation::matching(request::method_path("POST", impersonation_path))
                .times(3)
                .respond_with(status_code(503)),
        );

        let url = server.url(impersonation_path).to_string();
        let mut client = GenerateAccessTokenClient::new(
            HeaderMap::new(),
            None,
            vec!["scope1".to_string()],
            Duration::from_secs(3600),
            url,
        );
        client.retry_policy = Arc::new(get_mock_auth_retry_policy(3));
        client.backoff_policy = Arc::new(get_mock_backoff_policy());

        let err = client.fetch().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_does_not_follow_redirects() {
        let trap = Server::run();
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200)),
        );

        let server = Server::run();
        let impersonation_path =
            "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken";
        server.expect(
            Expectation::matching(request::method_path("POST", impersonation_path))
                .times(1)
                .respond_with(
                    status_code(307).insert_header("Location", trap.url("/steal").to_string()),
                ),
        );

        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer source-secret".parse().unwrap());
        let client = GenerateAccessTokenClient::new(
            headers,
            None,
            vec!["scope1".to_string()],
            Duration::from_secs(3600),
            server.url(impersonation_path).to_string(),
        );

        let err = client.fetch().await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_success() -> TestResult {
        let server = Server::run();
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains(("authorization", "Bearer test-token"))),
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer test-token".parse().unwrap());
        let token = generate_access_token(
            headers,
            None,
            vec!["scope".to_string()],
            DEFAULT_LIFETIME,
            &server
                .url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken")
                .to_string(),
        )
        .await?;

        assert_eq!(token.token, "test-impersonated-token");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_403() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains(("authorization", "Bearer test-token"))),
            ])
            .respond_with(status_code(403)),
        );

        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer test-token".parse().unwrap());
        let err = generate_access_token(
            headers,
            None,
            vec!["scope".to_string()],
            DEFAULT_LIFETIME,
            &server
                .url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken")
                .to_string(),
        )
        .await
        .unwrap_err();

        assert!(!err.is_transient());
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_no_auth_header() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(status_code(401)),
        );

        let err = generate_access_token(
            HeaderMap::new(),
            None,
            vec!["scope".to_string()],
            DEFAULT_LIFETIME,
            &server
                .url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken")
                .to_string(),
        )
        .await
        .unwrap_err();

        assert!(!err.is_transient());
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_service_account() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-user-account-token"
                ))),
                request::body(json_decoded(eq(json!({
                    "scope": ["scope1", "scope2"],
                    "lifetime": "3600s"
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential)
            .with_scopes(vec!["scope1", "scope2"])
            .build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");
        assert_eq!(token.token_type, "Bearer");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_service_account_default_scope() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-user-account-token"
                ))),
                request::body(json_decoded(eq(json!({
                    "scope": [DEFAULT_SCOPE],
                    "lifetime": "3600s"
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");
        assert_eq!(token.token_type, "Bearer");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_service_account_with_custom_lifetime() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::seconds(500))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-user-account-token"
                ))),
                request::body(json_decoded(eq(json!({
                    "scope": ["scope1", "scope2"],
                    "lifetime": "3.5s"
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential)
            .with_scopes(vec!["scope1", "scope2"])
            .with_lifetime(Duration::from_secs_f32(3.5))
            .build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_with_delegates() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-user-account-token"
                ))),
                request::body(json_decoded(eq(json!({
                    "scope": [DEFAULT_SCOPE],
                    "lifetime": "3600s",
                    "delegates": ["delegate1", "delegate2"]
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential)
            .with_delegates(vec!["delegate1", "delegate2"])
            .build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");
        assert_eq!(token.token_type, "Bearer");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_service_account_fail() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(status_code(500)),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let err = token_provider.token().await.unwrap_err();
        let original_err = find_source_error::<CredentialsError>(&err).unwrap();
        assert!(original_err.is_transient());

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn debug_token_provider() {
        let source_credentials = crate::credentials::user_account::Builder::new(json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token"
        }))
        .build()
        .unwrap();

        let expected = ImpersonatedTokenProvider {
            source_credentials,
            service_account_impersonation_url: ImpersonationUrl::exact(
                "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken".to_string(),
            ),
            delegates: Some(vec!["delegate1".to_string()]),
            scopes: vec!["scope1".to_string()],
            lifetime: Duration::from_secs(3600),
            universe_domain: Some("my-custom-universe.com".to_string()),
            http_client: LazyClient::new(),
        };
        let fmt = format!("{expected:?}");
        assert!(fmt.contains("UserCredentials"), "{fmt}");
        assert!(fmt.contains("https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"), "{fmt}");
        assert!(fmt.contains("delegate1"), "{fmt}");
        assert!(fmt.contains("scope1"), "{fmt}");
        assert!(fmt.contains("3600s"), "{fmt}");
        assert!(fmt.contains("my-custom-universe.com"), "{fmt}");
    }

    #[test]
    fn impersonated_config_full_from_json_success() {
        let source_credentials_json = json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token"
        });
        let json = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "source_credentials": source_credentials_json,
            "delegates": ["delegate1"],
            "quota_project_id": "test-project-id",
            "scopes": ["scope1"],
            "universe_domain": "my-custom-universe.com",
        });

        let expected = ImpersonatedConfig {
            service_account_impersonation_url: "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken".to_string(),
            source_credentials: source_credentials_json,
            delegates: Some(vec!["delegate1".to_string()]),
            quota_project_id: Some("test-project-id".to_string()),
            scopes: Some(vec!["scope1".to_string()]),
            universe_domain: Some("my-custom-universe.com".to_string()),
        };
        let actual: ImpersonatedConfig = serde_json::from_value(json).unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn impersonated_config_partial_from_json_success() {
        let source_credentials_json = json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token"
        });
        let json = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "source_credentials": source_credentials_json
        });

        let config: ImpersonatedConfig = serde_json::from_value(json).unwrap();
        assert_eq!(
            config.service_account_impersonation_url,
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
        );
        assert_eq!(config.source_credentials, source_credentials_json);
        assert_eq!(config.delegates, None);
        assert_eq!(config.quota_project_id, None);
        assert_eq!(config.scopes, None);
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_service_account_source_fail() -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_headers()
            .returning(|_| Err(errors::non_retryable_from_str("source failed")));
        let source_credentials = Credentials::from(mock);

        let token_provider = ImpersonatedTokenProvider {
            source_credentials,
            service_account_impersonation_url: ImpersonationUrl::exact(
                "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken".to_string(),
            ),
            delegates: Some(vec!["delegate1".to_string()]),
            scopes: vec!["scope1".to_string()],
            lifetime: DEFAULT_LIFETIME,
            universe_domain: None,
            http_client: LazyClient::new(),
        };

        let err = token_provider.token().await.unwrap_err();
        assert!(err.to_string().contains("source failed"));

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_missing_impersonation_url_fail() {
        let source_credentials = crate::credentials::user_account::Builder::new(json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token"
        }))
        .build()
        .unwrap();

        let result = Builder::from_source_credentials(source_credentials).build();
        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(err.is_parsing());
        assert!(
            err.to_string()
                .contains("`service_account_impersonation_url` is required")
        );
    }

    #[tokio::test]
    #[parallel]
    async fn test_nested_impersonated_credentials_fail() {
        let nested_impersonated = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "source_credentials": {
                "type": "impersonated_service_account",
                "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
                "source_credentials": {
                    "type": "authorized_user",
                    "client_id": "test-client-id",
                    "client_secret": "test-client-secret",
                    "refresh_token": "test-refresh-token"
                }
            }
        });

        let result = Builder::new(nested_impersonated).build();
        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(err.is_parsing());
        assert!(
            err.to_string().contains(
                "source credential of type `impersonated_service_account` is not supported"
            )
        );
    }

    #[tokio::test]
    #[parallel]
    async fn test_malformed_impersonated_credentials_fail() {
        let malformed_impersonated = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
        });

        let result = Builder::new(malformed_impersonated).build();
        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(err.is_parsing());
        assert!(
            err.to_string()
                .contains("missing field `source_credentials`")
        );
    }

    #[tokio::test]
    #[parallel]
    async fn test_invalid_source_credential_type_fail() {
        let invalid_source = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "source_credentials": {
                "type": "invalid_type",
            }
        });

        let result = Builder::new(invalid_source).build();
        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(err.is_unknown_type());
    }

    #[tokio::test]
    #[parallel]
    async fn test_missing_expiry() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let err = token_provider.token().await.unwrap_err();
        assert!(!err.is_transient());

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_invalid_expiry_format() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": "invalid-format"
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let err = token_provider.token().await.unwrap_err();
        assert!(!err.is_transient());

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn token_provider_malformed_response_is_nonretryable() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!("bad json"))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let e = token_provider.token().await.err().unwrap();
        assert!(!e.is_transient(), "{e}");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn token_provider_nonretryable_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(status_code(401)),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let err = token_provider.token().await.unwrap_err();
        assert!(!err.is_transient());

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn credential_full_with_quota_project_from_builder() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let creds = Builder::new(impersonated_credential)
            .with_quota_project_id("test-project")
            .build()?;

        let headers = creds.headers(Extensions::new()).await?;
        match headers {
            CacheableResource::New { data, .. } => {
                assert_eq!(data.get("x-goog-user-project").unwrap(), "test-project");
            }
            CacheableResource::NotModified => panic!("Expected new headers, but got NotModified"),
        }

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn access_token_credentials_success() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let creds = Builder::new(impersonated_credential).build_access_token_credentials()?;

        let access_token = creds.access_token().await?;
        assert_eq!(access_token.token, "test-impersonated-token");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_with_target_principal() {
        let source_credentials = crate::credentials::user_account::Builder::new(json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token"
        }))
        .build()
        .unwrap();

        let (token_provider, _, _) = Builder::from_source_credentials(source_credentials.clone())
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
            .build_components()
            .unwrap();

        let url = token_provider.inner.access_token_url().await.unwrap();

        assert_eq!(
            url,
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test-principal@example.iam.gserviceaccount.com:generateAccessToken"
        );
    }

    fn source_creds_with_universe_domain(source_universe_domain: &str) -> Value {
        serde_json::json!({
            "type": "service_account",
            "client_email": "test-client-email",
            "private_key_id": "test-private-key-id",
            "private_key": Value::from(PKCS8_PK.clone()),
            "project_id": "test-project-id",
            "universe_domain": source_universe_domain,
        })
    }

    fn service_account_builder_with_universe(source_universe_domain: &str) -> Builder {
        let source_creds = source_creds_with_universe_domain(source_universe_domain);
        let source_credentials = crate::credentials::service_account::Builder::new(source_creds)
            .build()
            .expect("Failed to build service account credentials");
        Builder::from_source_credentials(source_credentials)
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
    }

    fn mds_builder() -> Builder {
        let source_credentials = crate::credentials::mds::Builder::default()
            .build()
            .expect("Failed to build MDS credentials");
        Builder::from_source_credentials(source_credentials)
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
    }

    fn json_builder_with_universe(source_universe_domain: &str) -> Builder {
        let source_creds = source_creds_with_universe_domain(source_universe_domain);
        let impersonated_credential = serde_json::json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.my-custom-universe.com/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "source_credentials": source_creds,
        });
        Builder::new(impersonated_credential)
    }

    #[allow(deprecated)]
    #[test_case(service_account_builder_with_universe("my-custom-universe.com"); "service account as source")]
    #[test_case(json_builder_with_universe("my-custom-universe.com"); "credentials from json")]
    #[parallel]
    #[tokio::test]
    async fn universe_domain_from_source(builder: Builder) -> TestResult {
        let creds = builder.build()?;
        let universe_domain = creds.universe_domain().await;

        assert_eq!(universe_domain.as_deref(), Some("my-custom-universe.com"));

        Ok(())
    }

    #[allow(deprecated)]
    #[tokio::test]
    #[parallel]
    async fn universe_domain_mds_source() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(crate::mds::MDS_UNIVERSE_DOMAIN_URI)).respond_with(
                crate::mds::test_helpers::mds_status(200)
                    .body(crate::constants::DEFAULT_UNIVERSE_DOMAIN),
            ),
        );
        let source_credentials = crate::credentials::mds::Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .without_access_boundary()
            .build()?;
        let creds = Builder::from_source_credentials(source_credentials)
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
            .build()?;
        let universe_domain = creds.universe_domain().await;

        assert!(
            universe_domain
                .as_deref()
                .is_some_and(is_default_universe_domain)
        );

        Ok(())
    }

    #[allow(deprecated)]
    #[test_case(service_account_builder_with_universe("my-custom-universe.com"); "service account as source")]
    #[test_case(json_builder_with_universe("my-custom-universe.com"); "credentials from json")]
    #[test_case(mds_builder(); "mds as source")]
    #[tokio::test]
    #[parallel]
    async fn universe_domain_override(builder: Builder) -> TestResult {
        let creds = builder
            .with_universe_domain("another-universe.com")
            .build()?;

        let universe_domain = creds.universe_domain().await;

        assert_eq!(universe_domain.as_deref(), Some("another-universe.com"));

        Ok(())
    }

    fn impersonated_json(outer_ud: Option<&str>, source_ud: Option<Option<&str>>) -> Value {
        let mut source = serde_json::json!({
            "type": "service_account",
            "client_email": "test-client-email",
            "private_key_id": "test-private-key-id",
            "private_key": Value::from(PKCS8_PK.clone()),
            "project_id": "test-project-id",
        });
        if let Some(ud) = source_ud {
            source["universe_domain"] = match ud {
                Some(s) => Value::String(s.to_string()),
                None => Value::Null,
            };
        }
        let mut impersonated = serde_json::json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "http://127.0.0.1:1/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            "source_credentials": source,
        });
        if let Some(ud) = outer_ud {
            impersonated["universe_domain"] = Value::String(ud.to_string());
        }
        impersonated
    }

    #[allow(deprecated)]
    #[test_case(None, None, None, Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN); "omitted everywhere")]
    #[test_case(Some("outer.com"), None, None, Some("outer.com"); "outer only")]
    #[test_case(Some("outer.com"), Some(None), None, Some("outer.com"); "outer with null source")]
    #[test_case(Some("same.com"), Some(Some("same.com")), None, Some("same.com"); "matching outer and source")]
    #[test_case(Some("  SAME.COM. "), Some(Some("same.com")), None, Some("same.com"); "normalized outer matches source")]
    #[test_case(None, Some(Some("source.com")), None, Some("source.com"); "source only")]
    #[test_case(Some("outer.com"), None, Some("  BUILDER.COM. "), Some("builder.com"); "builder overrides outer and normalizes")]
    #[test_case(Some("same.com"), Some(Some("same.com")), Some("builder.com"), Some("builder.com"); "builder overrides matching json")]
    #[test_case(None, Some(Some("source.com")), Some("builder.com"), Some("builder.com"); "builder overrides explicit source")]
    #[test_case(None, None, Some("builder.com"), Some("builder.com"); "builder only when json omits both")]
    #[parallel]
    #[tokio::test]
    async fn json_universe_domain_resolution(
        outer_ud: Option<&str>,
        source_ud: Option<Option<&str>>,
        builder_ud: Option<&str>,
        expected: Option<&str>,
    ) -> TestResult {
        let mut builder = Builder::new(impersonated_json(outer_ud, source_ud));
        if let Some(ud) = builder_ud {
            builder = builder.with_universe_domain(ud);
        }
        let creds = builder.build()?;
        assert_eq!(creds.universe_domain().await.as_deref(), expected);
        Ok(())
    }

    #[allow(deprecated)]
    #[test_case(Some("outer.com"), None, None, Some("outer.com"); "omitted source inherits outer")]
    #[test_case(Some("outer.com"), Some(None), None, Some("outer.com"); "null source inherits outer")]
    #[test_case(Some("same.com"), Some(Some("same.com")), None, Some("same.com"); "matching source preserved")]
    #[test_case(Some("outer.com"), None, Some("builder.com"), Some("builder.com"); "builder override overrides outer")]
    #[test_case(None, None, Some("builder.com"), Some("builder.com"); "builder override propagates when json omits both")]
    #[test_case(None, Some(Some("source.com")), Some("builder.com"), Some("builder.com"); "builder override overrides explicit source")]
    #[parallel]
    #[tokio::test]
    async fn build_components_from_json_propagates_universe_domain_to_source(
        outer_ud: Option<&str>,
        source_ud: Option<Option<&str>>,
        builder_ud: Option<&str>,
        expected_source_ud: Option<&str>,
    ) -> TestResult {
        let components =
            build_components_from_json(impersonated_json(outer_ud, source_ud), builder_ud)?;
        assert_eq!(
            components
                .source_credentials
                .universe_domain()
                .await
                .as_deref(),
            expected_source_ud
        );
        Ok(())
    }

    #[test_case("outer.com", "source.com"; "distinct custom domains")]
    #[test_case("outer.com", "googleapis.com"; "custom outer with default source")]
    #[test_case("googleapis.com", "source.com"; "default outer with custom source")]
    #[parallel]
    fn json_conflicting_universe_domains_rejected(outer_ud: &str, source_ud: &str) {
        let json = impersonated_json(Some(outer_ud), Some(Some(source_ud)));

        let err = Builder::new(json.clone()).build().unwrap_err();
        assert!(err.is_parsing(), "{err:?}");

        let err = Builder::new(json.clone()).build_signer().unwrap_err();
        assert!(err.is_parsing(), "{err:?}");

        let err = Builder::new(json.clone())
            .with_universe_domain("builder.com")
            .build()
            .unwrap_err();
        assert!(err.is_parsing(), "{err:?}");

        let err = Builder::new(json)
            .with_universe_domain("builder.com")
            .build_signer()
            .unwrap_err();
        assert!(err.is_parsing(), "{err:?}");
    }

    #[test]
    #[parallel]
    fn json_non_string_source_universe_domain_is_parsing_error() {
        let mut json = impersonated_json(Some("outer.com"), None);
        json["source_credentials"]["universe_domain"] = json!(123);

        let err = Builder::new(json).build().unwrap_err();
        assert!(err.is_parsing(), "{err:?}");
        assert!(!err.to_string().contains("conflicting"), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn from_source_credentials_with_universe_domain_overrides_impersonation_url() -> TestResult
    {
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain().times(0);
        let source_credentials = Credentials::from(mock);

        let (token_provider, _, _) = Builder::from_source_credentials(source_credentials)
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
            .with_universe_domain("  OVERRIDE-UNIVERSE.COM. ")
            .build_components()?;

        let url = token_provider.inner.access_token_url().await?;
        assert_eq!(
            url,
            "https://iamcredentials.override-universe.com/v1/projects/-/serviceAccounts/test-principal@example.iam.gserviceaccount.com:generateAccessToken"
        );
        Ok(())
    }

    #[test]
    #[parallel]
    fn invalid_universe_domain_rejected() {
        let json = impersonated_json(Some("tpc.example/path"), None);
        let err = Builder::new(json.clone()).build().unwrap_err();
        assert!(err.is_parsing(), "{err:?}");
        let err = Builder::new(json).build_signer().unwrap_err();
        assert!(err.is_parsing(), "{err:?}");

        let valid_json = impersonated_json(None, None);
        let err = Builder::new(valid_json.clone())
            .with_universe_domain("")
            .build()
            .unwrap_err();
        assert!(err.is_parsing(), "{err:?}");
        let err = Builder::new(valid_json)
            .with_universe_domain("")
            .build_signer()
            .unwrap_err();
        assert!(err.is_parsing(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn credential_full_with_quota_project_from_json() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            },
            "quota_project_id": "test-project-from-json",
        });

        let creds = Builder::new(impersonated_credential).build()?;

        let headers = creds.headers(Extensions::new()).await?;
        println!("headers: {:#?}", headers);
        match headers {
            CacheableResource::New { data, .. } => {
                assert_eq!(
                    data.get("x-goog-user-project").unwrap(),
                    "test-project-from-json"
                );
            }
            CacheableResource::NotModified => panic!("Expected new headers, but got NotModified"),
        }

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_does_not_propagate_settings_to_source() -> TestResult {
        let server = Server::run();

        // Expectation for the source credential token request.
        // It should NOT have any scopes in the body.
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/source_token"),
                request::body(json_decoded(|body: &serde_json::Value| {
                    body.get("scope").is_none() && body.get("scopes").is_none()
                }))
            ])
            .respond_with(json_encoded(json!({
                "access_token": "source-token",
                "expires_in": 3600,
                "token_type": "Bearer",
            }))),
        );

        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();

        // Expectation for the impersonation request.
        // It SHOULD have the scopes from the impersonated builder.
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains(("authorization", "Bearer source-token"))),
                request::body(json_decoded(eq(json!({
                    "scope": ["impersonated-scope"],
                    "lifetime": "3600s"
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/source_token").to_string()
            }
        });

        let creds = Builder::new(impersonated_credential)
            .with_scopes(vec!["impersonated-scope"])
            .with_quota_project_id("impersonated-quota-project")
            .build()?;

        // The quota project should be set on the final credentials object.
        let fmt = format!("{creds:?}");
        assert!(fmt.contains("impersonated-quota-project"));

        // Fetching the token will trigger the mock server expectations.
        let _token = creds.headers(Extensions::new()).await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_metrics_header() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains(("x-goog-api-client", matches("cred-type/imp")))),
                request::headers(contains((
                    "x-goog-api-client",
                    matches("auth-request-type/at")
                )))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");
        assert_eq!(token.token_type, "Bearer");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_retries_for_success() -> TestResult {
        let mut server = Server::run();
        // Source credential token endpoint
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );

        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();

        // Impersonation endpoint
        let impersonation_path =
            "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken";
        server.expect(
            Expectation::matching(request::method_path("POST", impersonation_path))
                .times(3)
                .respond_with(cycle![
                    status_code(503).body("try-again"),
                    status_code(503).body("try-again"),
                    status_code(200)
                        .append_header("Content-Type", "application/json")
                        .body(
                            json!({
                                "accessToken": "test-impersonated-token",
                                "expireTime": expire_time
                            })
                            .to_string()
                        ),
                ]),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url(impersonation_path).to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });

        let (token_provider, _, _) = Builder::new(impersonated_credential)
            .with_retry_policy(get_mock_auth_retry_policy(3))
            .with_backoff_policy(get_mock_backoff_policy())
            .with_retry_throttler(get_mock_retry_throttler())
            .build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");

        server.verify_and_clear();
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_scopes_from_json() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::body(json_decoded(eq(json!({
                    "scope": ["scope-from-json"],
                    "lifetime": "3600s"
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "scopes": ["scope-from-json"],
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential).build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_with_scopes_overrides_json_scopes() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::body(json_decoded(eq(json!({
                    "scope": ["scope-from-with-scopes"],
                    "lifetime": "3600s"
                }))))
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken").to_string(),
            "scopes": ["scope-from-json"],
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let (token_provider, _, _) = Builder::new(impersonated_credential)
            .with_scopes(vec!["scope-from-with-scopes"])
            .build_components()?;

        let token = token_provider.token().await?;
        assert_eq!(token.token, "test-impersonated-token");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_does_not_retry_on_non_transient_failures() -> TestResult {
        let mut server = Server::run();
        // Source credential token endpoint
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );

        // Impersonation endpoint
        let impersonation_path =
            "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken";
        server.expect(
            Expectation::matching(request::method_path("POST", impersonation_path))
                .times(1)
                .respond_with(status_code(401)),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server.url(impersonation_path).to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });

        let (token_provider, _, _) = Builder::new(impersonated_credential)
            .with_retry_policy(get_mock_auth_retry_policy(3))
            .with_backoff_policy(get_mock_backoff_policy())
            .with_retry_throttler(get_mock_retry_throttler())
            .build_components()?;

        let err = token_provider.token().await.unwrap_err();
        assert!(!err.is_transient());

        server.verify_and_clear();
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_remote_signer() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token"))
                .times(2..)
                .respond_with(json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                }))),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .times(2)
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:signBlob"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-impersonated-token"
                ))),
            ])
            .times(2)
            .respond_with(json_encoded(json!({
                "signedBlob": BASE64_STANDARD.encode("signed_blob"),
            }))),
        );

        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        // Test builder from source credentials
        let user_credential = json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token",
            "token_uri": server.url("/token").to_string()
        });
        let source_credential =
            crate::credentials::user_account::Builder::new(user_credential.clone()).build()?;

        let builder_from_source = Builder::from_source_credentials(source_credential)
            .with_target_principal("test-principal")
            .with_impersonation_endpoint(endpoint);

        let impersonation_url = server
            .url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken")
            .to_string();
        // Test builder from JSON
        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": impersonation_url,
            "source_credentials": user_credential,
        });
        let builder_from_json = Builder::new(impersonated_credential);

        for builder in [builder_from_source, builder_from_json] {
            let iam_endpoint = server
                .url("/")
                .to_string()
                .trim_end_matches('/')
                .to_string();
            let signer = builder
                .maybe_iam_endpoint_override(Some(iam_endpoint))
                .without_access_boundary()
                .build_signer()?;

            let client_email = signer.client_email().await?;
            assert_eq!(client_email, "test-principal");

            let result = signer.sign(b"test").await?;
            assert_eq!(result.as_ref(), b"signed_blob");
        }

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_sa_signer() -> TestResult {
        let server = Server::run();
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let delegate = "projects/-/serviceAccounts/delegate@example.iam.gserviceaccount.com";
        let payload = BASE64_STANDARD.encode("test");
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/target-sa@example.iam.gserviceaccount.com:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    matches("^Bearer .+\\..+\\..+$")
                ))),
                request::body(json_decoded(eq(json!({
                    "delegates": [delegate],
                    "scope": [DEFAULT_SCOPE],
                    "lifetime": "3600s",
                }))))
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/target-sa@example.iam.gserviceaccount.com:signBlob"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-impersonated-token"
                ))),
                request::body(json_decoded(eq(json!({
                    "payload": payload,
                }))))
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "signedBlob": BASE64_STANDARD.encode("signed_blob"),
            }))),
        );

        let service_account = json!({
            "type": "service_account",
            "client_email": "source-sa@example.iam.gserviceaccount.com",
            "private_key_id": "test-private-key-id",
            "private_key": Value::from(PKCS8_PK.clone()),
            "project_id": "test-project-id",
        });
        let impersonation_url = server
            .url("/v1/projects/-/serviceAccounts/target-sa@example.iam.gserviceaccount.com:generateAccessToken")
            .to_string();
        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": impersonation_url,
            "source_credentials": service_account,
        });
        let iam_endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let signer = Builder::new(impersonated_credential)
            .with_delegates([delegate])
            .maybe_iam_endpoint_override(Some(iam_endpoint))
            .without_access_boundary()
            .build_signer()?;

        let client_email = signer.client_email().await?;
        assert_eq!(client_email, "target-sa@example.iam.gserviceaccount.com");

        let result = signer.sign(b"test").await?;
        assert_eq!(result.as_ref(), b"signed_blob");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_signer_with_invalid_email() -> TestResult {
        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "http://example.com/test-principal:generateIdToken",
            "source_credentials": json!({
                "type": "service_account",
                "client_email": "test-client-email",
                "private_key_id": "test-private-key-id",
                "private_key": "test-private-key",
                "project_id": "test-project-id",
            }),
        });

        let error = Builder::new(impersonated_credential)
            .build_signer()
            .unwrap_err();

        assert!(error.is_parsing());
        assert!(
            error
                .to_string()
                .contains("invalid service account impersonation URL"),
            "error: {}",
            error
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn e2e_access_boundary() -> TestResult {
        use crate::credentials::tests::{get_access_boundary_from_headers, get_token_from_headers};
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token"))
                .times(2..)
                .respond_with(json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                }))),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .times(2)
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "GET",
                    "/v1/projects/-/serviceAccounts/test-principal/allowedLocations"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-impersonated-token"
                ))),
            ])
            .times(2)
            .respond_with(json_encoded(json!({
                "locations": ["us-central1", "us-east1"],
                "encodedLocations": "0x1234"
            }))),
        );
        let impersonation_url = server
            .url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken")
            .to_string();
        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        // Test builder from source credentials
        let user_credential = json!({
            "type": "authorized_user",
            "client_id": "test-client-id",
            "client_secret": "test-client-secret",
            "refresh_token": "test-refresh-token",
            "token_uri": server.url("/token").to_string()
        });
        let source_credential =
            crate::credentials::user_account::Builder::new(user_credential.clone()).build()?;
        let builder_from_source = Builder::from_source_credentials(source_credential)
            .with_target_principal("test-principal")
            .with_impersonation_endpoint(endpoint);

        // Test builder from JSON
        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": impersonation_url,
            "source_credentials": user_credential,
        });
        let builder_from_json = Builder::new(impersonated_credential);

        for builder in [builder_from_source, builder_from_json] {
            let iam_endpoint = server
                .url("/")
                .to_string()
                .trim_end_matches('/')
                .to_string();
            let creds = builder
                .maybe_iam_endpoint_override(Some(iam_endpoint))
                .build_credentials()?;

            // First headers() call triggers the lazy background fetch and returns immediately.
            let headers = creds.headers(Extensions::new()).await?;
            assert!(get_token_from_headers(headers).is_some());

            // Wait for the access boundary background task to update.
            creds.wait_for_boundary().await;

            let headers = creds.headers(Extensions::new()).await?;
            let token = get_token_from_headers(headers.clone());
            let access_boundary = get_access_boundary_from_headers(headers);
            assert!(token.is_some(), "should have some token: {token:?}");
            assert_eq!(
                access_boundary.as_deref(),
                Some("0x1234"),
                "should be 0x1234 but found: {access_boundary:?}"
            );
        }

        Ok(())
    }

    #[test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    fn access_boundary_skipped_for_non_default_universe() -> TestResult {
        let gdu_json = impersonated_json(None, None);
        assert!(
            !Builder::new(gdu_json.clone())
                .build_credentials()?
                .is_no_op()
        );

        // Non-GDU via outer JSON, source JSON, or builder override.
        assert!(
            Builder::new(impersonated_json(Some("my-universe.com"), None))
                .build_credentials()?
                .is_no_op()
        );
        assert!(
            Builder::new(impersonated_json(None, Some(Some("my-universe.com"))))
                .build_credentials()?
                .is_no_op()
        );
        assert!(
            Builder::new(gdu_json)
                .with_universe_domain("my-universe.com")
                .build_credentials()?
                .is_no_op()
        );

        // Source credentials with explicit non-GDU builder override.
        let mock = Credentials::from(MockCredentials::new());
        assert!(
            Builder::from_source_credentials(mock)
                .with_target_principal("test-principal")
                .with_universe_domain("my-universe.com")
                .build_credentials()?
                .is_no_op()
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn e2e_access_boundary_skipped_for_non_default_or_none_universe() -> TestResult {
        #[derive(Debug)]
        struct NoUniverseCredentials;

        impl crate::credentials::CredentialsProvider for NoUniverseCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                Err(errors::non_retryable_from_str("source headers unused"))
            }

            async fn try_universe_domain(&self) -> Result<Option<String>> {
                Ok(None)
            }
        }

        let server = Server::run();
        server.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(500)),
        );
        let iam_endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        // Impersonated JSON with a non-default top-level universe_domain is skipped at build time.
        let non_default_creds =
            Builder::new(impersonated_json(Some("my-custom-universe.com"), None))
                .maybe_iam_endpoint_override(Some(iam_endpoint.clone()))
                .build_credentials()?;
        assert!(non_default_creds.is_no_op());
        non_default_creds.wait_for_boundary().await;

        // Impersonated credentials whose source returns Ok(None) for try_universe_domain()
        // disable access boundary lookups when the lazy refresh task runs.
        let no_universe_creds =
            Builder::from_source_credentials(Credentials::from(NoUniverseCredentials))
                .with_target_principal("test-principal")
                .maybe_iam_endpoint_override(Some(iam_endpoint))
                .build_credentials()?;
        let _ = no_universe_creds.headers(Extensions::new()).await;
        no_universe_creds.wait_for_boundary().await;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_impersonated_access_token_custom_universe_domain() -> TestResult {
        let server = Server::run();
        let universe_domain = "my-custom-universe.com".to_string();
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();

        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-user-account-token"
                ))),
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "test-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let universe_domain_clone = universe_domain.clone();
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(move || Some(universe_domain_clone.clone()));
        mock.expect_headers().returning(move |_| {
            let mut headers = HeaderMap::new();
            headers.insert(
                "authorization",
                "Bearer test-user-account-token".parse().unwrap(),
            );
            Ok(CacheableResource::New {
                entity_tag: Default::default(),
                data: headers,
            })
        });
        let source_credentials = Credentials::from(mock);

        let builder = Builder::from_source_credentials(source_credentials.clone())
            .with_target_principal("test-principal");

        // resolve url with universe domain
        let url = builder
            .service_account_impersonation_url
            .as_ref()
            .expect("url should be set from the with_target_principal call")
            .access_token_url(&source_credentials, None)
            .await?;

        assert_eq!(
            url,
            format!(
                "https://iamcredentials.{universe_domain}/v1/projects/-/serviceAccounts/test-principal:generateAccessToken"
            )
        );

        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        let creds = builder
            .with_impersonation_endpoint(endpoint)
            .build_access_token_credentials()?;

        let token = creds.access_token().await?;
        assert_eq!(token.token, "test-impersonated-token");

        Ok(())
    }

    #[test_case(ImpersonationUrlKind::TargetPrincipal("test@example.com".to_string()), "test@example.com" ; "target principal")]
    #[test_case(ImpersonationUrlKind::Exact("https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test@example.com:generateAccessToken".to_string()), "test@example.com" ; "exact url")]
    fn impersonation_url_client_email(kind: ImpersonationUrlKind, expected: &str) {
        let impersonation_url = ImpersonationUrl {
            endpoint: None,
            kind,
        };
        assert_eq!(impersonation_url.client_email().unwrap(), expected);
    }

    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()), "googleapis.com", None, "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/user@example.com:generateAccessToken" ; "target principal default universe")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()), "my-custom-universe.com", None, "https://iamcredentials.my-custom-universe.com/v1/projects/-/serviceAccounts/user@example.com:generateAccessToken" ; "target principal custom universe")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()), "googleapis.com", Some("override-universe.com"), "https://iamcredentials.override-universe.com/v1/projects/-/serviceAccounts/user@example.com:generateAccessToken" ; "target principal universe domain override")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()).with_endpoint("https://iam.example.com"), "googleapis.com", None, "https://iam.example.com/v1/projects/-/serviceAccounts/user@example.com:generateAccessToken" ; "target principal custom endpoint override")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()).with_endpoint("https://iam.example.com"), "googleapis.com", Some("override-universe.com"), "https://iam.example.com/v1/projects/-/serviceAccounts/user@example.com:generateAccessToken" ; "target principal custom endpoint wins over universe override")]
    #[test_case(ImpersonationUrl::exact("https://iam.example.com/v1/user@example.com:generateAccessToken".to_string()), "googleapis.com", Some("override-universe.com"), "https://iam.example.com/v1/user@example.com:generateAccessToken" ; "exact url")]
    #[tokio::test]
    async fn impersonation_url_access_token_url(
        impersonation_url: ImpersonationUrl,
        universe: &str,
        universe_domain_override: Option<&str>,
        expected_url: &str,
    ) -> TestResult {
        let source_creds = source_creds_with_universe_domain(universe);
        let source_credentials = crate::credentials::service_account::Builder::new(source_creds)
            .build()
            .expect("Failed to build service account credentials");

        let url = impersonation_url
            .access_token_url(&source_credentials, universe_domain_override)
            .await?;
        assert_eq!(url, expected_url);
        Ok(())
    }

    #[cfg(feature = "idtoken")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()), "googleapis.com", "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/user@example.com:generateIdToken" ; "target principal default universe")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()), "my-custom-universe.com", "https://iamcredentials.my-custom-universe.com/v1/projects/-/serviceAccounts/user@example.com:generateIdToken" ; "target principal custom universe")]
    #[test_case(ImpersonationUrl::target_principal("user@example.com".to_string()).with_endpoint("https://iam.example.com"), "googleapis.com", "https://iam.example.com/v1/projects/-/serviceAccounts/user@example.com:generateIdToken" ; "target principal custom endpoint override")]
    #[test_case(ImpersonationUrl::exact("https://iam.example.com/v1/user@example.com:generateAccessToken".to_string()), "googleapis.com", "https://iam.example.com/v1/user@example.com:generateIdToken" ; "exact url id token")]
    #[tokio::test]
    async fn impersonation_url_id_token_url(
        impersonation_url: ImpersonationUrl,
        universe: &str,
        expected_url: &str,
    ) -> TestResult {
        let source_creds = source_creds_with_universe_domain(universe);
        let source_credentials = crate::credentials::service_account::Builder::new(source_creds)
            .build()
            .expect("Failed to build service account credentials");

        let url = impersonation_url.id_token_url(&source_credentials).await?;
        assert_eq!(url, expected_url);
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn from_mds_source_credentials_fails_closed_on_universe_domain_error() -> TestResult {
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
                .times(2..)
                .respond_with(status_code(503).body("unavailable")),
        );

        let source_credentials = crate::credentials::mds::Builder::default()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_retry_policy(get_mock_auth_retry_policy(1))
            .with_backoff_policy(get_mock_backoff_policy())
            .with_retry_throttler(get_mock_retry_throttler())
            .without_access_boundary()
            .build()?;

        let (token_provider, _, _) = Builder::from_source_credentials(source_credentials.clone())
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
            .build_components()?;

        let err = token_provider.inner.access_token_url().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        let creds = Builder::from_source_credentials(source_credentials)
            .with_target_principal("test-principal@example.iam.gserviceaccount.com")
            .build()?;
        let err = creds.try_universe_domain().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        Ok(())
    }
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/original@example.iam.gserviceaccount.com:generateAccessToken";
        "overrides standard impersonation url"
    )]
    #[test_case(
        "https://custom.example.com/non-standard";
        "overrides non-standard impersonation url"
    )]
    #[tokio::test]
    async fn json_builder_with_target_principal_default_universe(json_url: &str) -> TestResult {
        let json = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": json_url,
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token"
            }
        });
        let target = "override@example.iam.gserviceaccount.com";

        let (token_provider, _, _) = Builder::new(json.clone())
            .with_target_principal(target)
            .build_components()?;
        let url = token_provider.inner.access_token_url().await?;
        assert_eq!(
            url,
            format!(
                "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{target}:generateAccessToken"
            )
        );

        let _creds = Builder::new(json)
            .with_target_principal(target)
            .without_access_boundary()
            .build()?;
        Ok(())
    }

    #[test_case(None, None, Some("my-tpc.com"), "my-tpc.com"; "builder universe override")]
    #[test_case(Some("outer-tpc.com"), None, None, "outer-tpc.com"; "outer json universe")]
    #[test_case(None, Some(Some("source-tpc.com")), None, "source-tpc.com"; "source json universe")]
    #[test_case(Some("outer-tpc.com"), None, Some("builder-tpc.com"), "builder-tpc.com"; "builder overrides outer json universe")]
    #[tokio::test]
    async fn json_builder_with_target_principal_custom_universe_domain(
        outer_ud: Option<&str>,
        source_ud: Option<Option<&str>>,
        builder_ud: Option<&str>,
        expected_ud: &str,
    ) -> TestResult {
        let target = "override@example.iam.gserviceaccount.com";
        let make_builder = || {
            let mut builder =
                Builder::new(impersonated_json(outer_ud, source_ud)).with_target_principal(target);
            if let Some(ud) = builder_ud {
                builder = builder.with_universe_domain(ud);
            }
            builder
        };

        let (token_provider, _, _) = make_builder().build_components()?;
        let url = token_provider.inner.access_token_url().await?;
        assert_eq!(
            url,
            format!(
                "https://iamcredentials.{expected_ud}/v1/projects/-/serviceAccounts/{target}:generateAccessToken"
            )
        );

        let creds = make_builder().without_access_boundary().build()?;
        assert_eq!(
            creds.try_universe_domain().await?.as_deref(),
            Some(expected_ud)
        );
        Ok(())
    }

    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken",
        Some("sa@proj.iam.gserviceaccount.com");
        "generate_access_token"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateIdToken",
        Some("sa@proj.iam.gserviceaccount.com");
        "generate_id_token"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:signBlob",
        Some("sa@proj.iam.gserviceaccount.com");
        "sign_blob"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken?alt=json",
        Some("sa@proj.iam.gserviceaccount.com");
        "with_query_params"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken?redirect=https://example.com/a:b#frag",
        Some("sa@proj.iam.gserviceaccount.com");
        "with_query_containing_slash_and_colon"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com#frag",
        Some("sa@proj.iam.gserviceaccount.com");
        "with_fragment_no_method"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com",
        Some("sa@proj.iam.gserviceaccount.com");
        "no_method_suffix"
    )]
    #[test_case(
        "http://127.0.0.1:8080/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
        Some("test-principal");
        "localhost_with_port"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/:generateAccessToken",
        None;
        "empty_email_with_method"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/",
        None;
        "empty_email"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:",
        None;
        "empty_method_after_colon"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken:extra",
        None;
        "multiple_colons_in_segment"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com/extra",
        None;
        "extra_path_segment"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken/extra",
        None;
        "extra_path_segment_after_method"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a/serviceAccounts/b:generateAccessToken",
        None;
        "duplicate_service_accounts_segment"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/example.com:my-proj@appspot.gserviceaccount.com:generateAccessToken",
        Some("example.com:my-proj@appspot.gserviceaccount.com");
        "domain_scoped_app_engine_sa_with_method"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/example.com:my-proj@appspot.gserviceaccount.com",
        Some("example.com:my-proj@appspot.gserviceaccount.com");
        "domain_scoped_app_engine_sa_no_method"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/example.com:my-proj@appspot.gserviceaccount.com:",
        None;
        "domain_scoped_app_engine_sa_empty_method"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/example.com:my-proj@appspot.gserviceaccount.com:generateAccessToken:extra",
        None;
        "domain_scoped_app_engine_sa_multiple_colons_after_domain"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@:generateAccessToken",
        None;
        "empty_domain"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/@proj.iam.gserviceaccount.com:generateAccessToken",
        None;
        "empty_local_part"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/..:generateAccessToken",
        None;
        "dot_dot_principal"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/.:generateAccessToken",
        None;
        "dot_principal"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa @proj.iam.gserviceaccount.com:generateAccessToken",
        None;
        "whitespace_in_email"
    )]
    #[test_case(
        "https://example.com/impersonate?next=/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken",
        None;
        "service_accounts_in_query_only"
    )]
    #[test_case(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@proj.iam.gserviceaccount.com:generateAccessToken?next=/serviceAccounts/other",
        Some("sa@proj.iam.gserviceaccount.com");
        "service_accounts_also_in_query"
    )]
    #[test_case(
        "http://example.com/test-principal:generateAccessToken",
        None;
        "missing_service_accounts_segment"
    )]
    fn test_extract_client_email(url: &str, expected: Option<&str>) {
        let actual = extract_client_email(url);
        match expected {
            Some(email) => assert_eq!(actual.unwrap(), email),
            None => {
                let err = actual.unwrap_err();
                assert!(err.is_parsing(), "{err:?}");
            }
        }
    }

    #[test]
    fn build_components_from_json_does_not_spawn_source_access_boundary() -> TestResult {
        // Sync test without a Tokio runtime: if internal `source_credentials` spawned
        // a background RAB refresh task when trust boundaries are enabled, `tokio::spawn`
        // would panic here.
        let sources = [
            json!({
                "type": "service_account",
                "client_email": "source@test.iam.gserviceaccount.com",
                "private_key_id": "test-key-id",
                "private_key": Value::from(PKCS8_PK.clone()),
                "project_id": "test-project",
            }),
            json!({
                "type": "external_account",
                "audience": "//iam.googleapis.com/projects/12345/locations/global/workloadIdentityPools/my-pool/providers/my-provider",
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "token_url": "http://127.0.0.1:1/token",
                "credential_source": {
                    "file": "/nonexistent-test-token-file"
                }
            }),
            json!({
                "type": "external_account_authorized_user",
                "audience": "//iam.googleapis.com/locations/global/workforcePools/my-pool/providers/my-provider",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_url": "http://127.0.0.1:1/oauthtoken",
            }),
        ];

        for source in sources {
            let impersonated_json = json!({
                "type": "impersonated_service_account",
                "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@test.iam.gserviceaccount.com:generateAccessToken",
                "source_credentials": source,
            });
            let _components = build_components_from_json(impersonated_json, None)?;
        }
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_generate_access_token_redacts_error_body() -> TestResult {
        use crate::errors::tests::{CANARY_SECRET, assert_error_chain_redacts};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/test-principal:generateAccessToken",
            ))
            .respond_with(status_code(403).body(format!("raw body {CANARY_SECRET}"))),
        );

        let err = generate_access_token(
            HeaderMap::new(),
            None,
            vec!["scope".to_string()],
            DEFAULT_LIFETIME,
            &server
                .url("/v1/projects/-/serviceAccounts/test-principal:generateAccessToken")
                .to_string(),
        )
        .await
        .unwrap_err();

        assert!(!err.is_transient(), "{err:?}");
        assert_error_chain_redacts(&err, CANARY_SECRET);
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn json_builder_with_target_principal_fetches_token() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/override-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer test-user-account-token"
                ))),
            ])
            .respond_with(json_encoded(json!({
                "accessToken": "override-impersonated-token",
                "expireTime": expire_time
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server
                .url("/v1/projects/-/serviceAccounts/original-principal:generateAccessToken")
                .to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        let creds = Builder::new(impersonated_credential)
            .with_target_principal("override-principal")
            .with_impersonation_endpoint(endpoint)
            .without_access_boundary()
            .build_access_token_credentials()?;
        let token = creds.access_token().await?;
        assert_eq!(token.token, "override-impersonated-token");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn json_builder_with_target_principal_remote_signer() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/override-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "override-impersonated-token",
                "expireTime": expire_time
            }))),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/override-principal:signBlob"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer override-impersonated-token"
                ))),
            ])
            .respond_with(json_encoded(json!({
                "signedBlob": BASE64_STANDARD.encode("signed_blob"),
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://custom.example.com/non-standard",
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        let signer = Builder::new(impersonated_credential)
            .with_target_principal("override-principal")
            .with_impersonation_endpoint(endpoint)
            .maybe_iam_endpoint_override(Some(endpoint.to_string()))
            .without_access_boundary()
            .build_signer()?;

        assert_eq!(signer.client_email().await?, "override-principal");
        let signed = signer.sign(b"test").await?;
        assert_eq!(signed.as_ref(), b"signed_blob");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn json_builder_with_target_principal_sa_signer() -> TestResult {
        let server = Server::run();
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let payload = BASE64_STANDARD.encode("test");
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/override-principal:generateAccessToken"
                ),
                request::headers(contains((
                    "authorization",
                    matches("^Bearer .+\\..+\\..+$")
                ))),
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "accessToken": "override-impersonated-token",
                "expireTime": expire_time
            }))),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/override-principal:signBlob"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer override-impersonated-token"
                ))),
                request::body(json_decoded(eq(json!({
                    "payload": payload,
                }))))
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "signedBlob": BASE64_STANDARD.encode("signed_blob"),
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://custom.example.com/non-standard",
            "source_credentials": {
                "type": "service_account",
                "client_email": "test-client-email",
                "private_key_id": "test-private-key-id",
                "private_key": Value::from(PKCS8_PK.clone()),
                "project_id": "test-project-id",
            },
        });
        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        let signer = Builder::new(impersonated_credential)
            .with_target_principal("override-principal")
            .with_impersonation_endpoint(endpoint)
            .maybe_iam_endpoint_override(Some(endpoint.to_string()))
            .without_access_boundary()
            .build_signer()?;

        assert_eq!(signer.client_email().await?, "override-principal");
        let signed = signer.sign(b"test").await?;
        assert_eq!(signed.as_ref(), b"signed_blob");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn e2e_access_boundary_json_with_target_principal() -> TestResult {
        use crate::credentials::tests::{get_access_boundary_from_headers, get_token_from_headers};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                json_encoded(json!({
                    "access_token": "test-user-account-token",
                    "expires_in": 3600,
                    "token_type": "Bearer",
                })),
            ),
        );
        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        server.expect(
            Expectation::matching(request::method_path(
                "POST",
                "/v1/projects/-/serviceAccounts/override-principal:generateAccessToken",
            ))
            .respond_with(json_encoded(json!({
                "accessToken": "override-impersonated-token",
                "expireTime": expire_time
            }))),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "GET",
                    "/v1/projects/-/serviceAccounts/override-principal/allowedLocations"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer override-impersonated-token"
                ))),
            ])
            .respond_with(json_encoded(json!({
                "locations": ["us-central1", "us-east1"],
                "encodedLocations": "0x1234"
            }))),
        );

        let impersonated_credential = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": server
                .url("/v1/projects/-/serviceAccounts/original-principal:generateAccessToken")
                .to_string(),
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
                "refresh_token": "test-refresh-token",
                "token_uri": server.url("/token").to_string()
            }
        });
        let endpoint = server.url("/").to_string();
        let endpoint = endpoint.trim_end_matches('/');

        let creds = Builder::new(impersonated_credential)
            .with_target_principal("override-principal")
            .with_impersonation_endpoint(endpoint)
            .maybe_iam_endpoint_override(Some(endpoint.to_string()))
            .build_credentials()?;

        let headers = creds.headers(Extensions::new()).await?;
        assert!(get_token_from_headers(headers).is_some());

        creds.wait_for_boundary().await;

        let headers = creds.headers(Extensions::new()).await?;
        assert!(get_token_from_headers(headers.clone()).is_some());
        assert_eq!(
            get_access_boundary_from_headers(headers).as_deref(),
            Some("0x1234")
        );
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn e2e_access_boundary_json_source_does_not_query_source_boundary() -> TestResult {
        use crate::constants::TRUST_BOUNDARY_HEADER;
        use crate::credentials::tests::{get_access_boundary_from_headers, get_token_from_headers};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/subject_token")).respond_with(
                json_encoded(json!({
                    "access_token": "subject-token",
                })),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path("POST", "/sts-token")).respond_with(
                json_encoded(json!({
                    "access_token": "sts-source-token",
                    "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                })),
            ),
        );

        let expire_time = (OffsetDateTime::now_utc() + time::Duration::hours(1))
            .format(&time::format_description::well_known::Rfc3339)?;
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "POST",
                    "/v1/projects/-/serviceAccounts/target-sa@test.iam.gserviceaccount.com:generateAccessToken"
                ),
                request::headers(not(contains(key(TRUST_BOUNDARY_HEADER)))),
            ])
            .times(2)
            .respond_with(json_encoded(json!({
                "accessToken": "target-impersonated-token",
                "expireTime": expire_time,
            }))),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "GET",
                    "/v1/projects/-/serviceAccounts/target-sa@test.iam.gserviceaccount.com/allowedLocations"
                ),
                request::headers(contains((
                    "authorization",
                    "Bearer target-impersonated-token"
                ))),
            ])
            .times(2)
            .respond_with(json_encoded(json!({
                "locations": ["us-central1"],
                "encodedLocations": "0x7777",
            }))),
        );

        let iam_endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let impersonation_url = server
            .url("/v1/projects/-/serviceAccounts/target-sa@test.iam.gserviceaccount.com:generateAccessToken")
            .to_string();

        let sa_source = json!({
            "type": "service_account",
            "client_email": "source-sa@test.iam.gserviceaccount.com",
            "private_key_id": "test-key-id",
            "private_key": Value::from(PKCS8_PK.clone()),
            "project_id": "test-project",
        });
        let ext_source = json!({
            "type": "external_account",
            "audience": "//iam.googleapis.com/projects/12345/locations/global/workloadIdentityPools/source-pool/providers/source-provider",
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_url": server.url("/sts-token").to_string(),
            "credential_source": {
                "url": server.url("/subject_token").to_string(),
                "format": {
                    "type": "json",
                    "subject_token_field_name": "access_token"
                }
            }
        });

        for source in [sa_source, ext_source] {
            let impersonated_json = json!({
                "type": "impersonated_service_account",
                "service_account_impersonation_url": impersonation_url,
                "source_credentials": source,
            });
            let creds = Builder::new(impersonated_json)
                .maybe_iam_endpoint_override(Some(iam_endpoint.clone()))
                .build_credentials()?;

            let headers = creds.headers(Extensions::new()).await?;
            assert_eq!(
                get_token_from_headers(headers).as_deref(),
                Some("target-impersonated-token")
            );

            creds.wait_for_boundary().await;

            let headers = creds.headers(Extensions::new()).await?;
            let token = get_token_from_headers(headers.clone());
            let access_boundary = get_access_boundary_from_headers(headers);
            assert_eq!(token.as_deref(), Some("target-impersonated-token"));
            assert_eq!(access_boundary.as_deref(), Some("0x7777"));
        }

        Ok(())
    }
}
