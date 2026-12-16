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

use crate::constants::TRUST_BOUNDARY_HEADER;
use crate::credentials::EntityTag;
use crate::credentials::{
    AccessToken, AccessTokenCredentialsProvider, CacheableResource, CredentialsProvider, dynamic,
};
use crate::http_client::client;
use crate::mds::client::Client as MDSClient;
use crate::universe_domain::is_default_universe_domain;
use crate::{Result, errors};
use google_cloud_gax::Result as GaxResult;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_throttler::{AdaptiveThrottler, RetryThrottlerArg};
use http::header::AUTHORIZATION;
use http::{Extensions, HeaderMap, HeaderValue};
use reqwest::Client;
use std::clone::Clone;
use std::fmt::Debug;
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::{Mutex, watch};
use tokio::time::{Duration, Instant, sleep};

// TTL: 6 hours
const DEFAULT_TTL: Duration = Duration::from_secs(6 * 60 * 60);
// Refresh slack: an hour before the TTL expires
const REFRESH_SLACK: Duration = Duration::from_secs(60 * 60);
// Period to wait after an error: 15 minutes
const COOLDOWN_INTERVAL: Duration = Duration::from_secs(15 * 60);

#[derive(Debug)]
struct AccessBoundary {
    /// A channel to keep track of the boundary state.
    /// - `None`: We haven't fetched anything yet (uninitialized).
    /// - `Some(...)`: We successfully talked to the IAM service or have a customer provided override.
    ///   These values come with a TTL so we know how long to keep them around.
    rx_header: watch::Receiver<Option<BoundaryValue>>,
    /// Stable entity tag representing the absence of an active access boundary
    /// (uninitialized, disabled, or expired).
    no_boundary_tag: EntityTag,
    refresh_task: Option<tokio::task::AbortHandle>,
}

impl Drop for AccessBoundary {
    fn drop(&mut self) {
        if let Some(handle) = &self.refresh_task {
            handle.abort();
        }
    }
}

#[derive(Debug, Clone)]
struct BoundaryValue {
    value: HeaderValue,
    tag: EntityTag,
    expires_at: Instant,
}

impl BoundaryValue {
    fn new(value: HeaderValue, tag: EntityTag) -> Self {
        Self {
            value,
            tag,
            expires_at: Instant::now() + DEFAULT_TTL,
        }
    }
}

impl AccessBoundary {
    fn new<T>(provider: T) -> Self
    where
        T: AccessBoundaryProvider + 'static,
    {
        if !Self::is_enabled() {
            return Self::new_no_op();
        }
        Self::new_enabled(provider)
    }

    fn new_enabled<T>(provider: T) -> Self
    where
        T: AccessBoundaryProvider + 'static,
    {
        let (tx_header, rx_header) = watch::channel(None);
        let handle = tokio::spawn(refresh_task(provider, tx_header)).abort_handle();
        Self {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: Some(handle),
        }
    }

    pub(crate) fn new_no_op() -> Self {
        let (_, rx_header) = watch::channel(None);
        Self {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: None,
        }
    }
    fn is_enabled() -> bool {
        #[cfg(google_cloud_unstable_trust_boundaries)]
        {
            true
        }
        #[cfg(not(google_cloud_unstable_trust_boundaries))]
        {
            false
        }
    }

    fn latest_header_value_and_entity_tag(&self) -> (Option<HeaderValue>, EntityTag) {
        match self
            .rx_header
            .borrow()
            .as_ref()
            .filter(|b| b.expires_at > Instant::now()) // fail open if expired
        {
            Some(boundary) => (Some(boundary.value.clone()), boundary.tag.clone()),
            None => (None, self.no_boundary_tag.clone()),
        }
    }
}

/// A decorator for [crate::credentials::AccessTokenCredentialsProvider] with access boundary information.
#[derive(Clone, Debug)]
pub(crate) struct CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    access_boundary: Arc<AccessBoundary>,
    credentials: Arc<T>,
    cache: Arc<Mutex<EntityTagCache>>,
}

/// A cache designed to track cache validity for composite resources.
/// It maps a dynamically requested "outer" `EntityTag` to the "inner" `EntityTag`
/// provided by the underlying credentials layer, alongside a value that represents
/// the current properties injected by the composite layer. This is not generic
/// and is instead tailored to the access boundary use case, but later can be
/// reused.
#[derive(Debug)]
struct EntityTagCache {
    /// The `EntityTag` exposed to callers of this composite provider.
    tag: Option<EntityTag>,

    /// The `EntityTag` representing the state of the underlying inner credentials provider.
    creds_tag: Option<EntityTag>,
    /// The cached headers from the underlying provider.
    creds_data: Option<HeaderMap>,
    /// The `EntityTag` representing the state of the access boundary provider.
    boundary_tag: Option<EntityTag>,
    /// The injected state (in this case the current access boundary) tied to this cache entry.
    boundary_data: Option<Option<HeaderValue>>,
}

impl EntityTagCache {
    fn new() -> Self {
        Self {
            tag: None,
            creds_data: None,
            creds_tag: None,
            boundary_tag: None,
            boundary_data: None,
        }
    }

    fn update_credentials(
        &mut self,
        tag: EntityTag,
        data: HeaderMap,
    ) -> CacheableResource<HeaderMap> {
        self.creds_tag = Some(tag);
        self.creds_data = Some(data);
        self.update_resource()
    }

    fn update_boundary(
        &mut self,
        tag: EntityTag,
        data: Option<HeaderValue>,
    ) -> CacheableResource<HeaderMap> {
        self.boundary_tag = Some(tag);
        self.boundary_data = Some(data);
        self.update_resource()
    }

    fn update_both(
        &mut self,
        creds_tag: EntityTag,
        creds_data: HeaderMap,
        boundary_tag: EntityTag,
        boundary_data: Option<HeaderValue>,
    ) -> CacheableResource<HeaderMap> {
        self.creds_tag = Some(creds_tag);
        self.creds_data = Some(creds_data);
        self.boundary_tag = Some(boundary_tag);
        self.boundary_data = Some(boundary_data);
        self.update_resource()
    }

    fn update_resource(&mut self) -> CacheableResource<HeaderMap> {
        let new = EntityTag::new();
        self.tag = Some(new.clone());
        CacheableResource::New {
            entity_tag: new,
            data: self.combine(),
        }
    }

    fn combine(&self) -> HeaderMap {
        let mut headers = self
            .creds_data
            .clone()
            .expect("credentials returned NotModified when no data was cached");
        if let Some(Some(value)) = &self.boundary_data {
            headers.insert(TRUST_BOUNDARY_HEADER, value.clone());
        }
        headers
    }
}

impl<T> CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    pub(crate) fn new(credentials: T, access_boundary_url: Option<String>) -> Self {
        let credentials = Arc::new(credentials);

        let provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&credentials),
            url: access_boundary_url,
        };
        let access_boundary = Arc::new(AccessBoundary::new(provider));
        Self {
            credentials,
            access_boundary,
            cache: Arc::new(Mutex::new(EntityTagCache::new())),
        }
    }

    pub(crate) fn new_for_mds(
        credentials: T,
        mds_client: MDSClient,
        iam_endpoint_override: Option<String>,
    ) -> Self {
        let credentials = Arc::new(credentials);
        let provider = MDSAccessBoundaryProvider {
            credentials: Arc::downgrade(&credentials),
            mds_client,
            iam_endpoint_override,
            url: OnceLock::new(),
        };
        let access_boundary = Arc::new(AccessBoundary::new(provider));
        Self {
            credentials,
            access_boundary,
            cache: Arc::new(Mutex::new(EntityTagCache::new())),
        }
    }

    pub(crate) fn new_no_op(credentials: T) -> Self {
        Self {
            credentials: Arc::new(credentials),
            access_boundary: Arc::new(AccessBoundary::new_no_op()),
            cache: Arc::new(Mutex::new(EntityTagCache::new())),
        }
    }

    #[cfg(all(test, google_cloud_unstable_trust_boundaries))]
    pub(crate) async fn wait_for_boundary(&self) {
        let mut rx = self.access_boundary.rx_header.clone();
        if rx.borrow().is_some() {
            return;
        }
        let _ = rx.changed().await;
    }
}

impl<T> CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn query_credentials(
        &self,
        inner_tag: &Option<EntityTag>,
        extensions: Extensions,
    ) -> Result<CacheableResource<HeaderMap>> {
        let mut extensions = extensions;
        if let Some(tag) = inner_tag {
            extensions.insert(tag.clone());
        } else {
            extensions.remove::<EntityTag>();
        }

        self.credentials.headers(extensions).await
    }

    fn query_boundary(
        &self,
        inner_tag: &Option<EntityTag>,
    ) -> CacheableResource<Option<HeaderValue>> {
        let (boundary_value, boundary_tag) =
            self.access_boundary.latest_header_value_and_entity_tag();
        match inner_tag {
            Some(tag) if tag.eq(&boundary_tag) => CacheableResource::NotModified,
            _ => CacheableResource::New {
                entity_tag: boundary_tag,
                data: boundary_value,
            },
        }
    }
}

/// Decorates Credentials and AccessTokenCredentials with access boundary information.
impl<T> CredentialsProvider for CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn headers(&self, extensions: Extensions) -> Result<CacheableResource<HeaderMap>> {
        if !AccessBoundary::is_enabled() {
            return self.credentials.headers(extensions).await;
        }

        let tag = extensions.get::<EntityTag>();
        let mut guard = self.cache.lock().await;

        let creds_resource = self
            .query_credentials(&guard.creds_tag, extensions.clone())
            .await?;
        let boundary_resource = self.query_boundary(&guard.boundary_tag);

        let new = match (tag, creds_resource, boundary_resource) {
            (Some(tag), CacheableResource::NotModified, CacheableResource::NotModified)
                if Some(tag) == guard.tag.as_ref() =>
            {
                return Ok(CacheableResource::NotModified);
            }
            (None | Some(_), CacheableResource::NotModified, CacheableResource::NotModified) => {
                return Ok(CacheableResource::New {
                    entity_tag: guard
                        .tag
                        .clone()
                        .expect("both credentials and access boundary returned NotModified, we should have a entity tag"),
                    data: guard.combine(),
                });
            }
            (_, CacheableResource::New { entity_tag, data }, CacheableResource::NotModified) => {
                guard.update_credentials(entity_tag, data)
            }
            (_, CacheableResource::NotModified, CacheableResource::New { entity_tag, data }) => {
                guard.update_boundary(entity_tag, data)
            }
            (
                _,
                CacheableResource::New {
                    entity_tag: creds_tag,
                    data: creds_data,
                },
                CacheableResource::New {
                    entity_tag: boundary_tag,
                    data: boundary_data,
                },
            ) => guard.update_both(creds_tag, creds_data, boundary_tag, boundary_data),
        };

        Ok(new)
    }

    async fn try_universe_domain(&self) -> Result<Option<String>> {
        self.credentials.try_universe_domain().await
    }

    fn requires_transport_security(&self) -> bool {
        self.credentials.requires_transport_security()
    }
}

impl<T> AccessTokenCredentialsProvider for CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn access_token(&self) -> Result<AccessToken> {
        self.credentials.access_token().await
    }
}

// internal trait for testability and avoid dependency on reqwest
// which causes issues with tokio::time::advance and tokio::task::yield_now
#[async_trait::async_trait]
pub(crate) trait AccessBoundaryProvider: std::fmt::Debug + Send + Sync {
    /// Fetches the current encoded allowed locations for this credential.
    ///
    /// Returns `Ok(None)` when access boundaries are permanently disabled for
    /// this credential (e.g. non-default universe domain, no lookup URL,
    /// non-service-account MDS principal, or dropped credentials).
    async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>>;
}

// default implementation that uses IAM Access Boundaries API
#[derive(Debug)]
struct IAMAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    credentials: Weak<T>,
    url: Option<String>,
}

#[async_trait::async_trait]
impl<T> AccessBoundaryProvider for IAMAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>> {
        let Some(credentials) = self.credentials.upgrade() else {
            return Ok(None);
        };
        let universe_domain = credentials.try_universe_domain().await?;
        if !universe_domain
            .as_deref()
            .is_some_and(is_default_universe_domain)
        {
            return Ok(None);
        }
        let Some(url) = self.url.as_ref() else {
            return Ok(None); // No URL means no access boundary
        };
        let client = AccessBoundaryClient::new(credentials, url.clone());
        client.fetch().await.map(Some)
    }
}

// Extends default IAM implementation to use Metadata Service
#[derive(Debug)]
struct MDSAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    credentials: Weak<T>,
    mds_client: MDSClient,
    iam_endpoint_override: Option<String>,
    url: OnceLock<Option<String>>,
}

#[async_trait::async_trait]
impl<T> AccessBoundaryProvider for MDSAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>> {
        let Some(credentials) = self.credentials.upgrade() else {
            return Ok(None);
        };
        let universe_domain = credentials.try_universe_domain().await?;
        if !universe_domain
            .as_deref()
            .is_some_and(is_default_universe_domain)
        {
            return Ok(None);
        }

        let url = match self.url.get() {
            Some(url) => url.clone(),
            None => {
                let email = self.mds_client.email().send().await?;
                let url = is_service_account_email(&email).then(|| {
                    service_account_lookup_url(&email, self.iam_endpoint_override.as_deref())
                });
                // Ignore error if another task already initialized the lookup URL.
                let _ = self.url.set(url.clone());
                url
            }
        };

        let Some(url) = url else {
            return Ok(None);
        };

        let client = AccessBoundaryClient::new(credentials, url);
        client.fetch().await.map(Some)
    }
}

#[derive(serde::Deserialize)]
struct AllowedLocationsResponse {
    #[serde(default, rename = "encodedLocations")]
    encoded_locations: Option<String>,
}

/// Makes the `fetch()` function easier to test.
///
/// In the tests we need to override the retry policies, that is easier to do if the policies are
/// part of some struct.
#[derive(Debug)]
struct AccessBoundaryClient<T> {
    credentials: Arc<T>,
    url: String,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
}

impl<T> AccessBoundaryClient<T> {
    fn new(credentials: Arc<T>, url: String) -> Self {
        let retry_policy = Aip194Strict.with_time_limit(Duration::from_secs(60));
        let backoff_policy = ExponentialBackoff::default();

        Self {
            credentials,
            url,
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(backoff_policy),
        }
    }
}

impl<T> AccessBoundaryClient<T>
where
    T: dynamic::AccessTokenCredentialsProvider + Send + Sync + 'static,
{
    async fn fetch(self) -> Result<HeaderValue> {
        let resp = self
            .fetch_with_retry()
            .await
            .map_err(|e| errors::from_gax_error(e, "failed to fetch access boundary"))?;

        let Some(encoded_locations) = resp.encoded_locations.filter(|v| !v.is_empty()) else {
            return Err(errors::non_retryable_from_str(
                "failed to fetch access boundary: encodedLocations is empty",
            ));
        };

        HeaderValue::try_from(encoded_locations).map_err(errors::non_retryable)
    }

    async fn fetch_with_retry(self) -> GaxResult<AllowedLocationsResponse> {
        let client = client().map_err(GaxError::io)?;
        let sleep = async |d| tokio::time::sleep(d).await;

        let retry_throttler: RetryThrottlerArg = AdaptiveThrottler::default().into();
        let creds = self.credentials;
        let url = self.url;
        let inner = async move |d| {
            let token = creds
                .access_token()
                .await
                .map_err(GaxError::authentication)?;

            let attempt = self::fetch_access_boundary_call(&client, &url, &token);
            match d {
                Some(timeout) => match tokio::time::timeout(timeout, attempt).await {
                    Ok(r) => r,
                    Err(e) => Err(GaxError::timeout(e)),
                },
                None => attempt.await,
            }
        };

        retry_loop(
            inner,
            sleep,
            true, // fetch access boundary is idempotent
            retry_throttler.into(),
            self.retry_policy.clone(),
            self.backoff_policy.clone(),
        )
        .await
    }
}

async fn fetch_access_boundary_call(
    client: &Client,
    url: &str,
    token: &AccessToken,
) -> GaxResult<AllowedLocationsResponse> {
    let mut auth_header = HeaderValue::from_str(&format!("Bearer {}", token.token))
        .map_err(|e| GaxError::authentication(errors::non_retryable(e)))?;
    auth_header.set_sensitive(true);

    let resp = client
        .get(url)
        .header(AUTHORIZATION, auth_header)
        .send()
        .await
        .map_err(GaxError::io)?;

    let status = resp.status();
    if !status.is_success() {
        let err_headers = resp.headers().clone();
        let err_payload = resp
            .bytes()
            .await
            .map_err(|e| GaxError::transport(err_headers.clone(), e))?;
        return Err(GaxError::http(status.as_u16(), err_headers, err_payload));
    }

    let body = resp.bytes().await.map_err(GaxError::io)?;
    serde_json::from_slice(&body).map_err(GaxError::deser)
}

async fn refresh_task<T>(provider: T, tx_header: watch::Sender<Option<BoundaryValue>>)
where
    T: AccessBoundaryProvider,
{
    loop {
        if tx_header.receiver_count() == 0 {
            return;
        }
        match provider.fetch_access_boundary().await {
            Ok(Some(val)) => {
                let tag = tx_header
                    .borrow()
                    .as_ref()
                    .filter(|prev| prev.value == val)
                    .map_or_else(EntityTag::new, |prev| prev.tag.clone());
                let _ = tx_header.send(Some(BoundaryValue::new(val, tag)));
                sleep(DEFAULT_TTL - REFRESH_SLACK).await
            }
            Ok(None) => {
                return;
            }
            Err(_e) => {
                sleep(COOLDOWN_INTERVAL).await;
            }
        }
    }
}

fn is_service_account_email(email: &str) -> bool {
    const SA_DOMAIN_SUFFIX: &str = ".gserviceaccount.com";
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    if local.is_empty()
        || domain.contains('@')
        || domain.starts_with('.')
        || email
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '/' | '?' | '#'))
    {
        return false;
    }
    domain.len() > SA_DOMAIN_SUFFIX.len()
        && domain
            .get(domain.len() - SA_DOMAIN_SUFFIX.len()..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(SA_DOMAIN_SUFFIX))
}

pub(crate) fn service_account_lookup_url(
    email: &str,
    iam_endpoint_override: Option<&str>,
) -> String {
    let iam_endpoint = iam_endpoint_override.unwrap_or("https://iamcredentials.googleapis.com");
    format!("{iam_endpoint}/v1/projects/-/serviceAccounts/{email}/allowedLocations")
}

pub(crate) fn external_account_lookup_url(
    audience: &str,
    iam_endpoint_override: Option<&str>,
) -> Option<String> {
    let iam_endpoint = iam_endpoint_override.unwrap_or("https://iamcredentials.googleapis.com");

    // Strip common domain and scheme prefixes to normalize the relative path.
    let path = audience
        .strip_prefix("//iam.googleapis.com/")
        .or_else(|| audience.strip_prefix("https://iam.googleapis.com/"))
        .or_else(|| audience.strip_prefix('/'))
        .unwrap_or(audience);

    let parts: Vec<&str> = path.split('/').collect();

    match &parts[..] {
        // Workload Identity Pool
        [
            "projects",
            project,
            "locations",
            "global",
            "workloadIdentityPools",
            pool,
            "providers",
            provider,
        ] if !project.is_empty() && !pool.is_empty() && !provider.is_empty() => Some(format!(
            "{}/v1/projects/{}/locations/global/workloadIdentityPools/{}/allowedLocations",
            iam_endpoint, project, pool
        )),
        // Workforce Pool
        [
            "locations",
            "global",
            "workforcePools",
            pool,
            "providers",
            provider,
        ] if !pool.is_empty() && !provider.is_empty() => Some(format!(
            "{}/v1/locations/global/workforcePools/{}/allowedLocations",
            iam_endpoint, pool
        )),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::credentials::tests::{
        MockCredentials, get_access_boundary_from_headers, get_token_from_headers,
    };
    use crate::credentials::{EntityTag, QUOTA_PROJECT_KEY};
    use crate::errors::CredentialsError;
    use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
    use http::header::HeaderValue;
    use http::{Extensions, HeaderMap};
    use httptest::{Expectation, Server, cycle, matchers::*, responders::*};
    #[cfg(google_cloud_unstable_trust_boundaries)]
    use mockall::Sequence;
    use serde_json::json;
    use serial_test::parallel;
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    // Used by tests in other modules.
    mockall::mock! {
        #[derive(Debug)]
        pub AccessBoundaryProvider { }

        #[async_trait::async_trait]
        impl AccessBoundaryProvider for AccessBoundaryProvider {
            async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>>;
        }
    }

    impl AccessBoundary {
        fn new_with_mock_provider<T>(provider: T) -> Self
        where
            T: AccessBoundaryProvider + 'static,
        {
            Self::new_enabled(provider)
        }

        fn header_value(&self) -> Option<HeaderValue> {
            let (val, _) = self.latest_header_value_and_entity_tag();
            val
        }
    }

    #[test]
    #[parallel]
    fn test_service_account_url() {
        assert_eq!(
            service_account_lookup_url("sa@project.iam.gserviceaccount.com", None),
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@project.iam.gserviceaccount.com/allowedLocations"
        );
    }

    #[test_case("//iam.googleapis.com/projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/projects/p1/locations/global/workloadIdentityPools/pool1/allowedLocations"), None; "workload_full_prefix")]
    #[test_case("https://iam.googleapis.com/projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/projects/p1/locations/global/workloadIdentityPools/pool1/allowedLocations"), None; "workload_https_prefix")]
    #[test_case("/projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/projects/p1/locations/global/workloadIdentityPools/pool1/allowedLocations"), None; "workload_slash_prefix")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/projects/p1/locations/global/workloadIdentityPools/pool1/allowedLocations"), None; "workload_no_prefix")]
    #[test_case("//iam.googleapis.com/locations/global/workforcePools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/locations/global/workforcePools/pool1/allowedLocations"), None; "workforce_full_prefix")]
    #[test_case("https://iam.googleapis.com/locations/global/workforcePools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/locations/global/workforcePools/pool1/allowedLocations"), None; "workforce_https_prefix")]
    #[test_case("/locations/global/workforcePools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/locations/global/workforcePools/pool1/allowedLocations"), None; "workforce_slash_prefix")]
    #[test_case("locations/global/workforcePools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/locations/global/workforcePools/pool1/allowedLocations"), None; "workforce_no_prefix")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1/", None, None; "trailing_slash_fails")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1/extra", None, None; "extra_parts_fails")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/pool1", None, None; "missing_parts_fails")]
    #[test_case("projects/p1/locations/global/workforcePools/pool1/providers/prov1", None, None; "workforce_in_workload_format_fails")]
    #[test_case("locations/global/workloadIdentityPools/pool1/providers/prov1", None, None; "workload_in_workforce_format_fails")]
    #[test_case("invalid", None, None; "invalid_string_fails")]
    #[test_case("//iam.googleapis.com/projects/p1/locations/global/workloadIdentityPools/pool1/providers/prov1", Some("http://localhost:8080/v1/projects/p1/locations/global/workloadIdentityPools/pool1/allowedLocations"), Some("http://localhost:8080"); "with_endpoint_override")]
    #[parallel]
    fn test_external_account_lookup_url(
        audience: &str,
        expected: Option<&str>,
        iam_endpoint_override: Option<&str>,
    ) {
        let actual = external_account_lookup_url(audience, iam_endpoint_override);
        assert_eq!(actual.as_deref(), expected);
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_fetch_access_boundary_success() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/allowedLocations"),
                request::headers(contains(("authorization", "Bearer test-token"))),
                request::headers(not(contains(key(QUOTA_PROJECT_KEY)))),
            ])
            .respond_with(json_encoded(json!(
                {
                    "encodedLocations": "0x123",
                    "locations": ["us-east1"]
                }
            ))),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().returning(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });
        mock.expect_headers().returning(|_extensions| {
            let headers = HeaderMap::from_iter([
                (AUTHORIZATION, HeaderValue::from_static("Bearer test-token")),
                (
                    http::header::HeaderName::from_static(QUOTA_PROJECT_KEY),
                    HeaderValue::from_static("test-quota-project"),
                ),
            ]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        mock.expect_universe_domain()
            .returning(|| Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string()));

        let url = server.url("/allowedLocations").to_string();

        let creds = CredentialsWithAccessBoundary::new(mock, Some(url));

        // wait for the background task to fetch the access boundary.
        creds.wait_for_boundary().await;

        let cached_headers = creds.headers(Extensions::new()).await?;
        let token = get_token_from_headers(cached_headers.clone());
        assert!(token.is_some(), "{token:?}");
        let access_boundary = get_access_boundary_from_headers(cached_headers);
        assert_eq!(
            access_boundary.as_deref(),
            Some("0x123"),
            "{access_boundary:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_fetch_access_boundary_mds_success() -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_ok;

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path(
                    "GET",
                    "/v1/projects/-/serviceAccounts/test-sa@project.iam.gserviceaccount.com/allowedLocations",
                ),
                request::headers(contains(("authorization", "Bearer test-token"))),
                request::headers(not(contains(key(QUOTA_PROJECT_KEY)))),
            ])
            .respond_with(json_encoded(json!(
                {
                    "encodedLocations": "0x123",
                    "locations": ["us-east1"]
                }
            ))),
        );
        server.expect(
            Expectation::matching(all_of![request::path(format!("{MDS_DEFAULT_URI}/email")),])
                .respond_with(mds_ok().body("  test-sa@project.iam.gserviceaccount.com\n")),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().returning(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });
        mock.expect_headers().returning(|_extensions| {
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        mock.expect_universe_domain()
            .returning(|| Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string()));

        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let mds_client = MDSClient::new(Some(endpoint.clone()));

        let creds = CredentialsWithAccessBoundary::new_for_mds(mock, mds_client, Some(endpoint));

        // wait for the background task to fetch the access boundary.
        creds.wait_for_boundary().await;

        let cached_headers = creds.headers(Extensions::new()).await?;
        let token = get_token_from_headers(cached_headers.clone());
        assert!(token.is_some(), "{token:?}");
        let access_boundary = get_access_boundary_from_headers(cached_headers);
        assert_eq!(
            access_boundary.as_deref(),
            Some("0x123"),
            "{access_boundary:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_access_boundary_uses_access_token_only() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/allowedLocations"),
                request::headers(contains(("authorization", "Bearer test-token"))),
                request::headers(not(contains(key(QUOTA_PROJECT_KEY)))),
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "encodedLocations": "0x123",
                "locations": ["us-east1"]
            }))),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().times(1).return_once(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });
        mock.expect_headers().never();

        let url = server.url("/allowedLocations").to_string();
        let client = AccessBoundaryClient::new(Arc::new(mock), url);
        let val = client.fetch().await?;
        assert_eq!(val, "0x123");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_access_boundary_invalid_token_header_is_non_retryable() {
        let mut mock = MockCredentials::new();
        mock.expect_access_token().times(1).return_once(|| {
            Ok(AccessToken {
                token: "invalid\ntoken".to_string(),
            })
        });

        let client = AccessBoundaryClient::new(Arc::new(mock), "http://localhost".to_string());
        let err = client.fetch().await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
    }

    #[test_case(json!({"encodedLocations": "0x123", "locations": ["us-east1"]}), "0x123"; "with_locations")]
    #[test_case(json!({"encodedLocations": "0x123"}), "0x123"; "omitted_locations")]
    #[test_case(json!({"encodedLocations": "0x0"}), "0x0"; "zero_encoded_omitted_locations")]
    #[test_case(json!({"encodedLocations": "0x0", "locations": []}), "0x0"; "zero_encoded_empty_locations")]
    #[tokio::test]
    async fn test_fetch_access_boundary_proto3_json(
        payload: serde_json::Value,
        expected: &str,
    ) -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations"))
                .times(1)
                .respond_with(json_encoded(payload)),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().times(1).return_once(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });
        let url = server.url("/allowedLocations").to_string();
        let client = AccessBoundaryClient::new(Arc::new(mock), url);
        let val = client.fetch().await?;
        assert_eq!(val, expected);
        Ok(())
    }

    #[test_case(r#"{"encodedLocations": "", "locations": []}"#; "empty_encoded_locations")]
    #[test_case(r#"{"encodedLocations": "bad\nvalue", "locations": ["us-east1"]}"#; "control_char_encoded_locations")]
    #[test_case(r#"{}"#; "empty_object")]
    #[test_case(r#"{"locations": ["us-east1"]}"#; "missing_encoded_locations")]
    #[test_case(r#"{"encodedLocations": null}"#; "null_encoded_locations")]
    #[test_case("not valid json"; "malformed_json")]
    #[tokio::test]
    async fn test_fetch_access_boundary_invalid_response_is_non_retryable(body: &str) {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations"))
                .times(1)
                .respond_with(
                    status_code(200)
                        .append_header("content-type", "application/json")
                        .body(body.to_string()),
                ),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().times(1).return_once(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });
        let url = server.url("/allowedLocations").to_string();
        let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
        client.retry_policy = Arc::new(Aip194Strict.with_attempt_limit(3));
        client.backoff_policy = Arc::new(test_backoff_policy());
        let err = client.fetch().await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_access_boundary_error() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations"))
                .times(1..)
                .respond_with(status_code(503)),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().returning(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });

        let url = server.url("/allowedLocations").to_string();
        let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
        client.retry_policy = Arc::new(Aip194Strict.with_attempt_limit(3));
        client.backoff_policy = Arc::new(test_backoff_policy());

        let result = client.fetch().await;
        let err = result.unwrap_err();
        assert!(err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_access_boundary_token_error() {
        let mut mock = MockCredentials::new();
        mock.expect_access_token().returning(|| {
            Err(CredentialsError::from_msg(
                false,
                "invalid creds".to_string(),
            ))
        });

        let client = AccessBoundaryClient::new(Arc::new(mock), "http://localhost".to_string());
        let err = client.fetch().await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn test_access_boundary_new_disabled() -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_headers().return_once(|_extensions| {
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        let creds = CredentialsWithAccessBoundary::new(mock, None);

        let cached_headers = creds.headers(Extensions::new()).await?;
        let token = get_token_from_headers(cached_headers.clone());
        assert!(token.is_some(), "{token:?}");
        let access_boundary = get_access_boundary_from_headers(cached_headers);
        assert!(access_boundary.is_none(), "{access_boundary:?}");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_access_boundary_header_value() {
        let (tx, rx_header) = watch::channel(None);
        let access_boundary = AccessBoundary {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: None,
        };

        let _ = tx.send(Some(BoundaryValue::new(
            HeaderValue::from_static("0x123"),
            EntityTag::new(),
        )));
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x123"))
        );

        let _ = tx.send(Some(BoundaryValue::new(
            HeaderValue::from_static("0x0"),
            EntityTag::new(),
        )));
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x0"))
        );

        let _ = tx.send(None);
        let val = access_boundary.header_value();
        assert!(val.is_none(), "{val:?}");
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn test_refresh_task_backoff() {
        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(2)
            .returning(|| Err(CredentialsError::from_msg(false, "test error")));

        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .return_once(|| Ok(Some(HeaderValue::from_static("0x123"))));

        let (tx, rx) = watch::channel(None);

        tokio::spawn(async move {
            refresh_task(mock_provider, tx).await;
        });

        // allow task to start and fail the first request
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;

        let val = rx.borrow().clone();
        assert!(val.is_none(), "should be None on startup/error: {val:?}");

        // advance 15 minutes, next call fails
        tokio::time::advance(COOLDOWN_INTERVAL).await;
        tokio::task::yield_now().await;

        let val = rx.borrow().clone();
        assert!(
            val.is_none(),
            "should still be None after second error: {val:?}"
        );

        // advance 15 minutes, third call succeeds
        tokio::time::advance(COOLDOWN_INTERVAL).await;
        tokio::task::yield_now().await;

        let val = rx.borrow().clone();
        let val = val.as_ref().map(|v| &v.value);
        assert_eq!(val, Some(&HeaderValue::from_static("0x123")), "{val:?}");
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn expired_access_boundary_returns_none() {
        let (tx, rx_header) = watch::channel(None);
        let access_boundary = AccessBoundary {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: None,
        };

        let ttl = Duration::from_secs(10);
        let expires_at = Instant::now() + ttl;
        let _ = tx.send(Some(BoundaryValue {
            value: HeaderValue::from_static("old-value"),
            tag: EntityTag::new(),
            expires_at,
        }));

        // value is valid
        let val = access_boundary.header_value();
        assert_eq!(val, Some(HeaderValue::from_static("old-value")), "{val:?}");

        // advance to the exact expiry instant (strict expiry: now >= expires_at)
        tokio::time::advance(ttl).await;

        // value should return None if expired (non-blocking)
        let val = access_boundary.header_value();
        assert!(val.is_none(), "{val:?}");

        // update with new value
        let _ = tx.send(Some(BoundaryValue::new(
            HeaderValue::from_static("new-value"),
            EntityTag::new(),
        )));

        let val = access_boundary.header_value();
        assert_eq!(val, Some(HeaderValue::from_static("new-value")), "{val:?}");
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn access_boundary_provider_refreshes() {
        let mut mock_provider = MockAccessBoundaryProvider::new();

        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| Ok(Some(HeaderValue::from_static("old-value"))));

        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| Ok(Some(HeaderValue::from_static("new-value"))));

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        // allow task to start and fail the first request
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;

        // value is valid
        let val = access_boundary.header_value();
        assert_eq!(val, Some(HeaderValue::from_static("old-value")), "{val:?}");

        // advance time beyond the time to refresh
        tokio::time::advance(DEFAULT_TTL).await;
        tokio::task::yield_now().await;

        let val = access_boundary.header_value();
        assert_eq!(val, Some(HeaderValue::from_static("new-value")), "{val:?}");
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_entity_tag_caching_behavior() -> TestResult {
        let mut mock_creds = MockCredentials::new();
        let latest_token_etag = Arc::new(std::sync::RwLock::new(EntityTag::new()));
        let closure_latest_token_etag = latest_token_etag.clone();
        mock_creds.expect_headers().returning(move |extensions| {
            let user_etag = extensions.get::<EntityTag>().cloned();
            let token_etag = closure_latest_token_etag.read().unwrap();
            match user_etag {
                Some(etag) if etag.eq(&*token_etag) => Ok(CacheableResource::NotModified),
                _ => Ok(CacheableResource::New {
                    entity_tag: token_etag.clone(),
                    data: HeaderMap::new(),
                }),
            }
        });

        let mut mock_boundary = MockAccessBoundaryProvider::new();
        mock_boundary
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| Ok(Some(HeaderValue::from_static("0x123"))));
        mock_boundary
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| Ok(Some(HeaderValue::from_static("0x321"))));

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_boundary);
        let creds = CredentialsWithAccessBoundary {
            credentials: Arc::new(mock_creds),
            access_boundary: Arc::new(access_boundary),
            cache: Arc::new(tokio::sync::Mutex::new(EntityTagCache::new())),
        };

        // First call - no tag yet
        let cached_headers = creds.headers(Extensions::new()).await?;
        let tag1 = match cached_headers {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            _ => panic!("expected New"),
        };
        let boundary = get_access_boundary_from_headers(cached_headers);
        assert!(boundary.is_none(), "{boundary:?}");

        // Second call with same tag - should be NotModified
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        let cached_headers = creds.headers(ext).await?;
        assert!(
            matches!(cached_headers, CacheableResource::NotModified),
            "{cached_headers:?}"
        );

        tokio::time::advance(Duration::from_secs(2)).await; // allow boundary to fetch
        tokio::task::yield_now().await;
        creds.wait_for_boundary().await;

        // Using old tag - inner token didn't change but boundary DID.
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        let cached_headers = creds.headers(ext).await?;
        let tag2 = match cached_headers {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            _ => panic!("expected New with updated access boundary"),
        };
        let boundary = get_access_boundary_from_headers(cached_headers);
        assert_eq!(boundary.as_deref(), Some("0x123"), "{boundary:?}");
        assert_ne!(tag1, tag2, "New boundary should result in new ETags");

        // Passing the new tag should return NotModified again
        let mut ext = Extensions::new();
        ext.insert(tag2.clone());
        let cached_headers = creds.headers(ext).await?;
        assert!(
            matches!(cached_headers, CacheableResource::NotModified),
            "{cached_headers:?}"
        );

        // wait for boundary to refresh
        tokio::time::advance(DEFAULT_TTL).await;
        tokio::task::yield_now().await;
        creds.wait_for_boundary().await;

        // Using old tag - inner token didn't change but boundary DID.
        let mut ext = Extensions::new();
        ext.insert(tag2.clone());
        let cached_headers = creds.headers(ext).await?;
        let tag3 = match cached_headers {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            _ => panic!("expected New with updated access boundary"),
        };
        let boundary = get_access_boundary_from_headers(cached_headers);
        assert_eq!(boundary.as_deref(), Some("0x321"), "{boundary:?}");
        assert_ne!(tag2, tag3, "New boundary should result in new ETags");

        // now update the token
        {
            let mut etag = latest_token_etag.write().unwrap();
            *etag = EntityTag::new();
        }

        // Using old tag - boundary didn't change but inner token DID.
        let mut ext = Extensions::new();
        ext.insert(tag3.clone());
        let cached_headers = creds.headers(ext).await?;
        let tag4 = match cached_headers {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            _ => panic!("expected New with updated token"),
        };
        let boundary = get_access_boundary_from_headers(cached_headers);
        assert_eq!(boundary.as_deref(), Some("0x321"), "{boundary:?}");
        assert_ne!(tag3, tag4, "New token should result in new ETags");

        // Using random tag - should return token and boundary just fine.
        let mut ext = Extensions::new();
        ext.insert(EntityTag::new());
        let cached_headers = creds.headers(ext).await?;
        let tag5 = match cached_headers {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            _ => panic!("expected New with updated token"),
        };
        let boundary = get_access_boundary_from_headers(cached_headers);
        assert_eq!(boundary.as_deref(), Some("0x321"), "{boundary:?}");
        assert_eq!(
            tag4, tag5,
            "Same token and boundary should result in same ETags"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_access_boundary_retry() -> TestResult {
        let server = Server::run();

        let invalid_res = http::Response::builder()
            .version(http::Version::HTTP_3) // unsupported version
            .status(204)
            .body(Vec::new())
            .unwrap();

        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations"))
                .times(3)
                .respond_with(cycle![
                    invalid_res, // forces i/o error
                    status_code(503).body("try-again"),
                    json_encoded(json!({
                        "encodedLocations": "0x123",
                        "locations": ["us-east1"]
                    }))
                ]),
        );

        let mut mock = MockCredentials::new();
        mock.expect_access_token().returning(|| {
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });

        let url = server.url("/allowedLocations").to_string();
        let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
        client.backoff_policy = Arc::new(test_backoff_policy());
        let val = client.fetch().await?;
        assert_eq!(val, "0x123");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_credentials_with_access_boundary_non_default_universe() -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_headers().returning(|_extensions| {
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        mock.expect_universe_domain()
            .returning(|| Some("my-universe-domain.com".to_string()));

        let creds = CredentialsWithAccessBoundary::new(mock, Some("http://localhost".to_string()));

        let cached_headers = creds.headers(Extensions::new()).await?;
        let token = get_token_from_headers(cached_headers.clone());
        assert!(token.is_some(), "{token:?}");

        let access_boundary = get_access_boundary_from_headers(cached_headers);
        assert!(
            access_boundary.is_none(),
            "Expected no access boundary header for non-default universe: {access_boundary:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_mds_provider_non_default_universe() -> TestResult {
        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(|| Some("my-universe-domain.com".to_string()));
        let mock = Arc::new(mock);

        let mds_client = MDSClient::new(None);

        let provider = MDSAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            mds_client,
            iam_endpoint_override: None,
            url: OnceLock::new(),
        };

        let val = provider.fetch_access_boundary().await?;
        assert!(
            val.is_none(),
            "Expected None for non-default universe domain: {val:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_access_boundary_providers_fail_closed_on_universe_domain_error() {
        #[derive(Debug)]
        struct ErrorUniverseCredentials;

        impl CredentialsProvider for ErrorUniverseCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                unreachable!()
            }

            async fn universe_domain(&self) -> Option<String> {
                None
            }

            async fn try_universe_domain(&self) -> Result<Option<String>> {
                Err(crate::errors::CredentialsError::from_msg(
                    true,
                    "mds unavailable",
                ))
            }
        }

        impl AccessTokenCredentialsProvider for ErrorUniverseCredentials {
            async fn access_token(&self) -> Result<AccessToken> {
                unreachable!()
            }
        }

        let creds = Arc::new(ErrorUniverseCredentials);

        let iam_provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&creds),
            url: Some("http://127.0.0.1:1/allowedLocations".to_string()),
        };
        let err = iam_provider.fetch_access_boundary().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        let mds_provider = MDSAccessBoundaryProvider {
            credentials: Arc::downgrade(&creds),
            mds_client: MDSClient::new(Some("http://127.0.0.1:1".to_string())),
            iam_endpoint_override: None,
            url: OnceLock::new(),
        };
        let err = mds_provider.fetch_access_boundary().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn dropping_access_boundary_stops_refresh_task() {
        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);

        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .returning(move || {
                let _keep_alive = &sentinel;
                Ok(Some(HeaderValue::from_static("0x123")))
            });

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        tokio::task::yield_now().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x123"))
        );
        assert!(weak_sentinel.upgrade().is_some());

        drop(access_boundary);
        tokio::task::yield_now().await;
        assert!(
            weak_sentinel.upgrade().is_none(),
            "access boundary refresh task should be aborted and drop its provider immediately"
        );

        // Advancing past DEFAULT_TTL must not trigger another fetch (enforced by .times(1)).
        tokio::time::advance(2 * DEFAULT_TTL).await;
        tokio::task::yield_now().await;
    }

    #[test_case(false; "iam")]
    #[test_case(true; "mds")]
    #[tokio::test]
    async fn provider_returns_none_when_credentials_dropped(use_mds: bool) -> TestResult {
        let creds = Arc::new(MockCredentials::new());
        let weak_creds = Arc::downgrade(&creds);
        drop(creds);

        let result = if use_mds {
            let provider = MDSAccessBoundaryProvider {
                credentials: weak_creds,
                mds_client: MDSClient::new(None),
                iam_endpoint_override: None,
                url: OnceLock::new(),
            };
            provider.fetch_access_boundary().await?
        } else {
            let provider = IAMAccessBoundaryProvider {
                credentials: weak_creds,
                url: Some("http://localhost".to_string()),
            };
            provider.fetch_access_boundary().await?
        };

        assert!(
            result.is_none(),
            "expected None when credentials have been dropped: {result:?}"
        );
        Ok(())
    }

    #[test_case(false; "iam")]
    #[test_case(true; "mds")]
    #[tokio::test]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn dropping_credentials_with_access_boundary_releases_inner_credentials(
        use_mds: bool,
    ) -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_ok;

        let server = Server::run();
        let allowed_locations_path = if use_mds {
            server.expect(
                Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                    .times(1)
                    .respond_with(mds_ok().body("test-sa@project.iam.gserviceaccount.com")),
            );
            "/v1/projects/-/serviceAccounts/test-sa@project.iam.gserviceaccount.com/allowedLocations"
        } else {
            "/allowedLocations"
        };
        server.expect(
            Expectation::matching(request::method_path("GET", allowed_locations_path))
                .times(1)
                .respond_with(json_encoded(json!({
                    "encodedLocations": "0x123",
                    "locations": ["us-east1"]
                }))),
        );

        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);

        let mut mock = MockCredentials::new();
        mock.expect_access_token().returning(move || {
            let _keep_alive = &sentinel;
            Ok(AccessToken {
                token: "test-token".to_string(),
            })
        });
        mock.expect_universe_domain()
            .returning(|| Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string()));

        let creds = if use_mds {
            let endpoint = server
                .url("/")
                .to_string()
                .trim_end_matches('/')
                .to_string();
            let mds_client = MDSClient::new(Some(endpoint.clone()));
            CredentialsWithAccessBoundary::new_for_mds(mock, mds_client, Some(endpoint))
        } else {
            let url = server.url(allowed_locations_path).to_string();
            CredentialsWithAccessBoundary::new(mock, Some(url))
        };
        creds.wait_for_boundary().await;
        assert!(weak_sentinel.upgrade().is_some());

        drop(creds);
        tokio::task::yield_now().await;
        assert!(
            weak_sentinel.upgrade().is_none(),
            "dropping CredentialsWithAccessBoundary should immediately release inner credentials"
        );

        Ok(())
    }

    #[test_case("sa@project.iam.gserviceaccount.com", true; "standard_sa")]
    #[test_case("123456-compute@developer.gserviceaccount.com", true; "compute_default_sa")]
    #[test_case("my-app@appspot.gserviceaccount.com", true; "appspot_sa")]
    #[test_case("sa@project.iam.GSERVICEACCOUNT.COM", true; "uppercase_suffix")]
    #[test_case("user@example.com", false; "cloud_shell_user_email")]
    #[test_case("83315f7f9|user@domain.com", false; "cloud_shell_prefixed_user_email")]
    #[test_case("principal://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/subject/sub", false; "gke_wif_principal")]
    #[test_case("default", false; "placeholder")]
    #[test_case("", false; "empty")]
    #[test_case("@project.iam.gserviceaccount.com", false; "missing_local")]
    #[test_case("sa@gserviceaccount.com", false; "missing_subdomain")]
    #[test_case("sa@.gserviceaccount.com", false; "empty_subdomain")]
    #[test_case("sa@.iam.gserviceaccount.com", false; "leading_dot_subdomain")]
    #[test_case("a@b@project.iam.gserviceaccount.com", false; "multiple_at")]
    #[test_case("sa@project.iam.gserviceaccount.com/extra", false; "path_separator")]
    #[test_case("sa@project.iam.gserviceaccount.com?foo=bar", false; "query_separator")]
    #[test_case("sa@project.iam.gserviceaccount.com#frag", false; "fragment_separator")]
    #[test_case("sa@project.iam.gserviceaccount.com\n", false; "trailing_newline")]
    #[parallel]
    fn test_is_service_account_email(email: &str, expected: bool) {
        assert_eq!(is_service_account_email(email), expected, "email={email:?}");
    }

    #[test_case("user@example.com"; "cloud_shell_user")]
    #[test_case("principal://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/subject/sub"; "gke_wif")]
    #[test_case("  \n"; "whitespace_only")]
    #[tokio::test]
    #[parallel]
    async fn test_mds_provider_non_sa_email_disables_permanently(mds_email: &str) -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_ok;

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                .times(1)
                .respond_with(mds_ok().body(mds_email.to_string())),
        );

        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(|| Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string()));
        mock.expect_access_token().never();
        let mock = Arc::new(mock);

        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let provider = MDSAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            mds_client: MDSClient::new(Some(endpoint.clone())),
            iam_endpoint_override: Some(endpoint),
            url: OnceLock::new(),
        };

        assert!(provider.fetch_access_boundary().await?.is_none());
        // Calling a second time must not re-query MDS /email or IAM.
        assert!(provider.fetch_access_boundary().await?.is_none());

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn test_refresh_task_stops_on_permanent_disable() {
        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .return_once(|| Ok(None));

        let (tx, mut rx) = watch::channel(None);

        let handle = tokio::spawn(async move {
            refresh_task(mock_provider, tx).await;
        });

        // Sender closes as soon as refresh_task returns on Ok(None).
        assert!(rx.changed().await.is_err());
        handle.await.unwrap();

        // Advancing time past cooldown and TTL must not trigger any further fetches.
        tokio::time::advance(2 * DEFAULT_TTL).await;
        tokio::task::yield_now().await;
    }

    #[cfg(google_cloud_unstable_trust_boundaries)]
    fn ext_with_etag(tag: &EntityTag) -> Extensions {
        let mut ext = Extensions::new();
        ext.insert(tag.clone());
        ext
    }

    #[cfg(google_cloud_unstable_trust_boundaries)]
    #[track_caller]
    fn expect_new_headers(res: CacheableResource<HeaderMap>) -> (EntityTag, HeaderMap) {
        match res {
            CacheableResource::New { entity_tag, data } => (entity_tag, data),
            other => panic!("expected New: {other:?}"),
        }
    }

    #[cfg(google_cloud_unstable_trust_boundaries)]
    fn test_auth_headers() -> HeaderMap {
        HeaderMap::from_iter([(AUTHORIZATION, HeaderValue::from_static("Bearer test-token"))])
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn unchanged_boundary_refresh_preserves_etag() -> TestResult {
        let token_tag = EntityTag::new();
        let mut seq = Sequence::new();
        let mut mock_creds = MockCredentials::new();
        let initial_tag = token_tag.clone();
        mock_creds
            .expect_headers()
            .times(1)
            .in_sequence(&mut seq)
            .withf(|ext| ext.get::<EntityTag>().is_none())
            .returning(move |_| {
                Ok(CacheableResource::New {
                    entity_tag: initial_tag.clone(),
                    data: test_auth_headers(),
                })
            });
        let cached_tag = token_tag.clone();
        mock_creds
            .expect_headers()
            .times(2)
            .in_sequence(&mut seq)
            .withf(move |ext| ext.get::<EntityTag>() == Some(&cached_tag))
            .returning(|_| Ok(CacheableResource::NotModified));

        let mut mock_boundary = MockAccessBoundaryProvider::new();
        mock_boundary
            .expect_fetch_access_boundary()
            .times(2)
            .returning(|| Ok(Some(HeaderValue::from_static("0x123"))));

        let creds = CredentialsWithAccessBoundary {
            credentials: Arc::new(mock_creds),
            access_boundary: Arc::new(AccessBoundary::new_with_mock_provider(mock_boundary)),
            cache: Arc::new(Mutex::new(EntityTagCache::new())),
        };

        creds.wait_for_boundary().await;
        let (tag1, headers) = expect_new_headers(creds.headers(Extensions::new()).await?);
        assert_eq!(
            headers.get(TRUST_BOUNDARY_HEADER),
            Some(&HeaderValue::from_static("0x123"))
        );

        // Background refresh with unchanged "0x123" extends TTL without rotating ETag.
        tokio::time::advance(DEFAULT_TTL - REFRESH_SLACK).await;
        tokio::task::yield_now().await;
        assert!(matches!(
            creds.headers(ext_with_etag(&tag1)).await?,
            CacheableResource::NotModified
        ));

        // Still valid past the original DEFAULT_TTL.
        tokio::time::advance(REFRESH_SLACK + Duration::from_secs(1)).await;
        assert!(matches!(
            creds.headers(ext_with_etag(&tag1)).await?,
            CacheableResource::NotModified
        ));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn expired_boundary_clears_header_and_recovers() -> TestResult {
        let token_tag = EntityTag::new();
        let mut seq = Sequence::new();
        let mut mock_creds = MockCredentials::new();
        let initial_tag = token_tag.clone();
        mock_creds
            .expect_headers()
            .times(1)
            .in_sequence(&mut seq)
            .withf(|ext| ext.get::<EntityTag>().is_none())
            .returning(move |_| {
                Ok(CacheableResource::New {
                    entity_tag: initial_tag.clone(),
                    data: test_auth_headers(),
                })
            });
        let cached_tag = token_tag.clone();
        mock_creds
            .expect_headers()
            .times(3)
            .in_sequence(&mut seq)
            .withf(move |ext| ext.get::<EntityTag>() == Some(&cached_tag))
            .returning(|_| Ok(CacheableResource::NotModified));

        let ttl = Duration::from_secs(10);
        let boundary_tag = EntityTag::new();
        let (tx, rx_header) = watch::channel(Some(BoundaryValue {
            value: HeaderValue::from_static("0x123"),
            tag: boundary_tag.clone(),
            expires_at: Instant::now() + ttl,
        }));
        let access_boundary = AccessBoundary {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: None,
        };
        let creds = CredentialsWithAccessBoundary {
            credentials: Arc::new(mock_creds),
            access_boundary: Arc::new(access_boundary),
            cache: Arc::new(Mutex::new(EntityTagCache::new())),
        };

        let (tag1, headers) = expect_new_headers(creds.headers(Extensions::new()).await?);
        assert_eq!(
            headers.get(TRUST_BOUNDARY_HEADER),
            Some(&HeaderValue::from_static("0x123"))
        );

        // Expiring the boundary rotates ETag, clears x-allowed-locations, and keeps
        // the expired ETag stable without churn.
        tokio::time::advance(ttl).await;
        let (tag2, headers) = expect_new_headers(creds.headers(ext_with_etag(&tag1)).await?);
        assert_ne!(tag1, tag2);
        assert!(headers.get(AUTHORIZATION).is_some());
        assert!(headers.get(TRUST_BOUNDARY_HEADER).is_none());
        assert!(matches!(
            creds.headers(ext_with_etag(&tag2)).await?,
            CacheableResource::NotModified
        ));

        // Recovering with the same value and tag re-emits the header.
        let _ = tx.send(Some(BoundaryValue::new(
            HeaderValue::from_static("0x123"),
            boundary_tag,
        )));
        let (tag3, headers) = expect_new_headers(creds.headers(ext_with_etag(&tag2)).await?);
        assert_ne!(tag2, tag3);
        assert_eq!(
            headers.get(TRUST_BOUNDARY_HEADER),
            Some(&HeaderValue::from_static("0x123"))
        );
        Ok(())
    }

    #[test]
    #[parallel]
    fn requires_transport_security_delegates_to_inner_credentials() {
        #[derive(Debug)]
        struct ConfigurableCredentials(bool);

        impl CredentialsProvider for ConfigurableCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                unreachable!()
            }

            fn requires_transport_security(&self) -> bool {
                self.0
            }
        }

        impl AccessTokenCredentialsProvider for ConfigurableCredentials {
            async fn access_token(&self) -> Result<AccessToken> {
                unreachable!()
            }
        }

        let secure = CredentialsWithAccessBoundary::new_no_op(ConfigurableCredentials(true));
        assert!(secure.requires_transport_security());

        let insecure = CredentialsWithAccessBoundary::new_no_op(ConfigurableCredentials(false));
        assert!(!insecure.requires_transport_security());
    }

    /// Makes the tests go faster.
    fn test_backoff_policy() -> ExponentialBackoff {
        ExponentialBackoffBuilder::new()
            .with_initial_delay(Duration::from_millis(1))
            .with_maximum_delay(Duration::from_millis(1))
            .build()
            .expect("hard-coded policy succeeds")
    }
}
