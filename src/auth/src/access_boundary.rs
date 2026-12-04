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
use crate::http_client::LazyClient;
use crate::mds::client::Client as MDSClient;
use crate::universe_domain::is_default_universe_domain;
use crate::{Result, errors};
use bytes::Bytes;
use google_cloud_gax::Result as GaxResult;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_throttler::{AdaptiveThrottler, RetryThrottlerArg};
use http::{Extensions, HeaderMap, HeaderValue};
use reqwest::Client;
use std::clone::Clone;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::watch;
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
    /// (uninitialized, explicitly empty/no-op, or expired).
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
    /// This is an `Option` because a credential may have no access boundary
    /// (for example, in a non-default universe domain or when no lookup URL
    /// applies). In that case, we save it as `None` (along with the TTL in
    /// `expires_at`) so we don't repeatedly fetch a non-existent boundary.
    value: Option<(HeaderValue, EntityTag)>,
    expires_at: Instant,
}

impl BoundaryValue {
    fn new(value: Option<(HeaderValue, EntityTag)>) -> Self {
        Self::with_expiry(value, Instant::now() + DEFAULT_TTL)
    }

    fn with_expiry(value: Option<(HeaderValue, EntityTag)>, expires_at: Instant) -> Self {
        Self { value, expires_at }
    }

    fn is_expired_at(&self, now: Instant) -> bool {
        now >= self.expires_at
    }
}

fn is_effective_boundary_value(value: &HeaderValue) -> bool {
    !value.as_bytes().trim_ascii().is_empty()
}

fn normalize_boundary_value(value: Option<HeaderValue>) -> Option<HeaderValue> {
    value.filter(is_effective_boundary_value)
}

fn next_boundary_value(
    previous: Option<&BoundaryValue>,
    fetched: Option<HeaderValue>,
) -> BoundaryValue {
    let value = normalize_boundary_value(fetched).map(|header_val| {
        let tag = match previous.and_then(|b| b.value.as_ref()) {
            Some((prev, tag)) if prev == header_val => tag.clone(),
            _ => EntityTag::new(),
        };
        (header_val, tag)
    });
    BoundaryValue::new(value)
}

impl AccessBoundary {
    fn new<T>(provider: T) -> Option<Self>
    where
        T: AccessBoundaryProvider + 'static,
    {
        if !Self::is_enabled() {
            return None;
        }
        Some(Self::new_enabled(provider))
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
        self.latest_header_value_and_entity_tag_at(Instant::now())
    }

    fn latest_header_value_and_entity_tag_at(
        &self,
        now: Instant,
    ) -> (Option<HeaderValue>, EntityTag) {
        match self
            .rx_header
            .borrow()
            .as_ref()
            .filter(|b| !b.is_expired_at(now))
            .and_then(|b| b.value.as_ref())
            .filter(|(v, _)| is_effective_boundary_value(v))
        {
            Some((val, tag)) => (Some(val.clone()), tag.clone()),
            None => (None, self.no_boundary_tag.clone()),
        }
    }
}

/// Maps the most recently exposed composite `EntityTag` to the inner credential
/// and access boundary `EntityTag`s that produced it. No header payloads are
/// cached here; callers only receive `NotModified` when both tags still match.
#[derive(Debug, Clone)]
struct CachedTags {
    outer: EntityTag,
    creds: EntityTag,
    boundary: EntityTag,
}

#[derive(Debug)]
struct ActiveBoundary {
    access_boundary: AccessBoundary,
    tag_cache: Mutex<Option<CachedTags>>,
}

impl ActiveBoundary {
    fn new(access_boundary: AccessBoundary) -> Arc<Self> {
        Arc::new(Self {
            access_boundary,
            tag_cache: Mutex::new(None),
        })
    }
}

fn combine_headers(mut headers: HeaderMap, boundary: Option<&HeaderValue>) -> HeaderMap {
    if let Some(value) = boundary {
        headers.insert(TRUST_BOUNDARY_HEADER, value.clone());
    }
    headers
}

/// A decorator for [crate::credentials::AccessTokenCredentialsProvider] with access boundary information.
#[derive(Clone, Debug)]
pub(crate) struct CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    credentials: Arc<T>,
    boundary: Option<Arc<ActiveBoundary>>,
}

impl<T> CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    pub(crate) fn new(credentials: T, access_boundary_url: Option<String>) -> Self {
        let Some(url) = access_boundary_url else {
            return Self::new_no_op(credentials);
        };
        let credentials = Arc::new(credentials);

        let provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&credentials),
            url,
            http_client: LazyClient::new(),
        };
        let boundary = AccessBoundary::new(provider).map(ActiveBoundary::new);
        Self {
            credentials,
            boundary,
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
            http_client: LazyClient::new(),
        };
        let boundary = AccessBoundary::new(provider).map(ActiveBoundary::new);
        Self {
            credentials,
            boundary,
        }
    }

    pub(crate) fn new_no_op(credentials: T) -> Self {
        Self {
            credentials: Arc::new(credentials),
            boundary: None,
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_boundary(&self) {
        let Some(active) = &self.boundary else {
            return;
        };
        let mut rx = active.access_boundary.rx_header.clone();
        if rx.borrow().is_some() {
            return;
        }
        let _ = rx.changed().await;
    }
}

/// Decorates Credentials and AccessTokenCredentials with access boundary information.
impl<T> CredentialsProvider for CredentialsWithAccessBoundary<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn headers(&self, mut extensions: Extensions) -> Result<CacheableResource<HeaderMap>> {
        let Some(active) = &self.boundary else {
            return self.credentials.headers(extensions).await;
        };

        let (_, boundary_tag) = active.access_boundary.latest_header_value_and_entity_tag();
        let caller_tag = extensions.get::<EntityTag>().cloned();

        let creds_tag_to_forward = {
            let guard = active.tag_cache.lock().unwrap_or_else(|e| e.into_inner());
            guard.as_ref().and_then(|cached| {
                (caller_tag.as_ref() == Some(&cached.outer) && boundary_tag == cached.boundary)
                    .then(|| cached.creds.clone())
            })
        };

        if let Some(ref creds_tag) = creds_tag_to_forward {
            extensions.insert(creds_tag.clone());
        } else {
            extensions.remove::<EntityTag>();
        }

        match self.credentials.headers(extensions).await? {
            CacheableResource::NotModified => {
                if creds_tag_to_forward.is_some() {
                    Ok(CacheableResource::NotModified)
                } else {
                    Err(errors::non_retryable_from_str(
                        "credentials returned NotModified when no entity tag was sent",
                    ))
                }
            }
            CacheableResource::New {
                entity_tag: new_creds_tag,
                data: new_creds_data,
            } => {
                let (boundary_data, boundary_tag) =
                    active.access_boundary.latest_header_value_and_entity_tag();
                let outer = {
                    let mut guard = active.tag_cache.lock().unwrap_or_else(|e| e.into_inner());
                    match guard.as_ref() {
                        Some(cached)
                            if cached.creds == new_creds_tag && cached.boundary == boundary_tag =>
                        {
                            cached.outer.clone()
                        }
                        _ => {
                            let outer = EntityTag::new();
                            *guard = Some(CachedTags {
                                outer: outer.clone(),
                                creds: new_creds_tag,
                                boundary: boundary_tag,
                            });
                            outer
                        }
                    }
                };
                Ok(CacheableResource::New {
                    entity_tag: outer,
                    data: combine_headers(new_creds_data, boundary_data.as_ref()),
                })
            }
        }
    }

    async fn try_universe_domain(&self) -> Result<Option<String>> {
        self.credentials.try_universe_domain().await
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
    async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>>;
}

// default implementation that uses IAM Access Boundaries API
#[derive(Debug)]
struct IAMAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    credentials: Weak<T>,
    url: String,
    http_client: LazyClient,
}

#[async_trait::async_trait]
impl<T> AccessBoundaryProvider for IAMAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>> {
        let Some(credentials) = self.credentials.upgrade() else {
            return Err(errors::non_retryable_from_str("credentials dropped"));
        };
        let universe_domain = credentials.try_universe_domain().await?;
        if !universe_domain
            .as_deref()
            .is_some_and(is_default_universe_domain)
        {
            return Ok(None);
        }
        let client = AccessBoundaryClient::new(credentials, self.url.clone())
            .with_http_client(self.http_client.clone());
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
    url: OnceLock<String>,
    http_client: LazyClient,
}

#[async_trait::async_trait]
impl<T> AccessBoundaryProvider for MDSAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn fetch_access_boundary(&self) -> Result<Option<HeaderValue>> {
        let Some(credentials) = self.credentials.upgrade() else {
            return Err(errors::non_retryable_from_str("credentials dropped"));
        };
        let universe_domain = credentials.try_universe_domain().await?;
        if !universe_domain
            .as_deref()
            .is_some_and(is_default_universe_domain)
        {
            return Ok(None);
        }

        let url = if let Some(url) = self.url.get() {
            url.clone()
        } else {
            let email = self.mds_client.email().send().await?;
            let url = service_account_lookup_url(&email, self.iam_endpoint_override.as_deref());
            self.url.get_or_init(|| url).clone()
        };

        let client =
            AccessBoundaryClient::new(credentials, url).with_http_client(self.http_client.clone());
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
    http_client: LazyClient,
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
            http_client: LazyClient::new(),
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(backoff_policy),
        }
    }

    fn with_http_client(mut self, http_client: LazyClient) -> Self {
        self.http_client = http_client;
        self
    }
}

impl<T> AccessBoundaryClient<T>
where
    T: dynamic::AccessTokenCredentialsProvider + Send + Sync + 'static,
{
    async fn fetch(self) -> Result<HeaderValue> {
        let body = self
            .fetch_with_retry()
            .await
            .map_err(|e| errors::from_gax_error(e, "failed to fetch access boundary"))?;

        let resp: AllowedLocationsResponse = serde_json::from_slice(&body).map_err(|e| {
            errors::CredentialsError::new(false, "failed to parse access boundary response", e)
        })?;

        let encoded = match resp.encoded_locations {
            Some(encoded) if !encoded.is_empty() => encoded,
            _ => {
                return Err(errors::non_retryable_from_str(
                    "access boundary response is missing non-empty encodedLocations",
                ));
            }
        };

        if encoded.trim().is_empty() {
            return Err(errors::non_retryable_from_str(
                "invalid access boundary: encodedLocations contains only whitespace",
            ));
        }

        HeaderValue::from_str(&encoded).map_err(errors::non_retryable)
    }

    async fn fetch_with_retry(self) -> GaxResult<Bytes> {
        let client = self.http_client.get().await.map_err(GaxError::io)?.clone();
        let sleep = async |d| tokio::time::sleep(d).await;

        let retry_throttler: RetryThrottlerArg = AdaptiveThrottler::default().into();
        let creds = self.credentials;
        let url = self.url;
        let inner = async move |d| {
            let headers = creds
                .headers(Extensions::new())
                .await
                .map_err(GaxError::authentication)?;

            let attempt = self::fetch_access_boundary_call(&client, &url, headers);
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
    headers: CacheableResource<HeaderMap>,
) -> GaxResult<Bytes> {
    let headers = match headers {
        CacheableResource::New { data, .. } => data,
        CacheableResource::NotModified => {
            return Err(GaxError::authentication(errors::non_retryable_from_str(
                "credentials returned NotModified without an entity tag",
            )));
        }
    };

    let resp = client
        .get(url)
        .headers(headers)
        .send()
        .await
        .map_err(GaxError::io)?;

    if !resp.status().is_success() {
        return Err(crate::errors::gax_error_from_http_response(resp).await);
    }

    resp.bytes().await.map_err(GaxError::io)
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
            Ok(val) => {
                let next = {
                    let current = tx_header.borrow();
                    next_boundary_value(current.as_ref(), val)
                };
                let _ = tx_header.send(Some(next));
                sleep(DEFAULT_TTL - REFRESH_SLACK).await;
            }
            Err(_e) => {
                sleep(COOLDOWN_INTERVAL).await;
            }
        }
    }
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
    use crate::credentials::EntityTag;
    use crate::credentials::tests::{
        MockCredentials, get_access_boundary_from_headers, get_token_from_headers,
    };
    use crate::errors::CredentialsError;
    use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
    use http::header::{AUTHORIZATION, HeaderValue};
    use http::{Extensions, HeaderMap};
    use httptest::{Expectation, Server, cycle, matchers::*, responders::*};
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

    impl<T> CredentialsWithAccessBoundary<T>
    where
        T: dynamic::AccessTokenCredentialsProvider + 'static,
    {
        fn new_with_access_boundary(credentials: T, access_boundary: AccessBoundary) -> Self {
            Self {
                credentials: Arc::new(credentials),
                boundary: Some(ActiveBoundary::new(access_boundary)),
            }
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

    #[test_case(r#"{"encodedLocations": "0x123", "locations": ["us-east1"]}"#, "0x123"; "with locations")]
    #[test_case(r#"{"encodedLocations": "0x0"}"#, "0x0"; "0x0 omits locations")]
    #[tokio::test]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_fetch_access_boundary_success(body: &str, expected: &str) -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations")).respond_with(
                status_code(200)
                    .append_header("content-type", "application/json")
                    .body(body.to_string()),
            ),
        );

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
            Some(expected),
            "{access_boundary:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_fetch_access_boundary_mds_success() -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_status;

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v1/projects/-/serviceAccounts/some-client-email/allowedLocations",
            ))
            .respond_with(json_encoded(json!(
                {
                    "encodedLocations": "0x123",
                    "locations": ["us-east1"]
                }
            ))),
        );
        server.expect(
            Expectation::matching(all_of![request::path(format!("{MDS_DEFAULT_URI}/email")),])
                .respond_with(mds_status(200).body("some-client-email")),
        );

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

    #[test_case(r#"{"encodedLocations": "0x0"}"#, "0x0"; "0x0 omits locations")]
    #[test_case(r#"{"locations": ["us-east1"], "encodedLocations": "0x123"}"#, "0x123"; "with locations")]
    #[test_case(r#"{"locations": null, "encodedLocations": "0x0"}"#, "0x0"; "null locations")]
    #[test_case(r#"{"encodedLocations": "0x123", "extraField": {"nested": true}}"#, "0x123"; "unknown proto3 field")]
    #[tokio::test]
    async fn test_fetch_access_boundary_valid_responses(body: &str, expected: &str) -> TestResult {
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
        mock.expect_headers().times(1).returning(|_extensions| {
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        let url = server.url("/allowedLocations").to_string();
        let client = AccessBoundaryClient::new(Arc::new(mock), url);
        let val = client.fetch().await?;
        assert_eq!(val, HeaderValue::from_str(expected)?);

        Ok(())
    }

    #[test_case(r#"{}"#; "empty json object")]
    #[test_case(r#"{"locations": ["us-east1"]}"#; "missing encodedLocations")]
    #[test_case(r#"{"encodedLocations": null}"#; "null encodedLocations")]
    #[test_case(r#"{"encodedLocations": ""}"#; "empty encodedLocations")]
    #[test_case(r#"{"locations": [], "encodedLocations": ""}"#; "empty locations and encodedLocations")]
    #[test_case(r#"{"encodedLocations": "   "}"#; "whitespace only encodedLocations")]
    #[test_case(r#"{not json"#; "malformed json")]
    #[test_case(r#""#; "empty body")]
    #[test_case(r#"{"encodedLocations": 123}"#; "wrong type for encodedLocations")]
    #[tokio::test]
    async fn test_fetch_access_boundary_invalid_responses(body: &str) {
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
        mock.expect_headers().times(1).returning(|_extensions| {
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: headers,
            })
        });
        let url = server.url("/allowedLocations").to_string();
        let client = AccessBoundaryClient::new(Arc::new(mock), url);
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
        mock.expect_headers().returning(|_extensions| {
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
    async fn test_fetch_access_boundary_does_not_follow_redirects() {
        let trap = Server::run();
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200)),
        );

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations"))
                .times(1)
                .respond_with(
                    status_code(302).insert_header("Location", trap.url("/steal").to_string()),
                ),
        );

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

        let url = server.url("/allowedLocations").to_string();
        let client = AccessBoundaryClient::new(Arc::new(mock), url);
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

        let _ = tx.send(Some(BoundaryValue::new(Some((
            HeaderValue::from_static("0x123"),
            EntityTag::new(),
        )))));
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x123"))
        );

        let _ = tx.send(Some(BoundaryValue::new(Some((
            HeaderValue::from_static("0x0"),
            EntityTag::new(),
        )))));
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x0"))
        );

        for empty_or_ws in ["", "   ", "\t"] {
            let _ = tx.send(Some(BoundaryValue::new(Some((
                HeaderValue::from_static(empty_or_ws),
                EntityTag::new(),
            )))));
            let val = access_boundary.header_value();
            assert!(val.is_none(), "{val:?}");
        }

        let _ = tx.send(Some(BoundaryValue::new(None)));
        let val = access_boundary.header_value();
        assert!(val.is_none(), "{val:?}");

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
        let val = val.as_ref().and_then(|v| v.value.as_ref().map(|(h, _)| h));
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
        let _ = tx.send(Some(BoundaryValue::with_expiry(
            Some((HeaderValue::from_static("old-value"), EntityTag::new())),
            expires_at,
        )));

        // value is valid
        let val = access_boundary.header_value();
        assert_eq!(val, Some(HeaderValue::from_static("old-value")), "{val:?}");

        // advance time plus some buffer to expire the value
        tokio::time::advance(ttl + Duration::from_secs(1)).await;

        // value should return None if expired (non-blocking)
        let val = access_boundary.header_value();
        assert!(val.is_none(), "{val:?}");

        // update with new value
        let _ = tx.send(Some(BoundaryValue::new(Some((
            HeaderValue::from_static("new-value"),
            EntityTag::new(),
        )))));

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

        // allow task to start and complete the first request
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
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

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

        let url = server.url("/allowedLocations").to_string();
        let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
        client.backoff_policy = Arc::new(test_backoff_policy());
        let val = client.fetch().await?;
        assert_eq!(val, HeaderValue::from_static("0x123"));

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
            http_client: LazyClient::new(),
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
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_access_boundary_providers_accept_normalized_default_universe() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/allowedLocations"))
                .times(1)
                .respond_with(json_encoded(json!({
                    "locations": ["us-east1"],
                    "encodedLocations": "0x1",
                }))),
        );
        server.expect(
            Expectation::matching(request::path(format!(
                "{}/email",
                crate::mds::MDS_DEFAULT_URI
            )))
            .times(1)
            .respond_with(crate::mds::test_helpers::mds_status(200).body("sa@example.com")),
        );
        server.expect(
            Expectation::matching(request::path(
                "/v1/projects/-/serviceAccounts/sa@example.com/allowedLocations",
            ))
            .times(1)
            .respond_with(json_encoded(json!({
                "locations": ["us-east1"],
                "encodedLocations": "0x2",
            }))),
        );

        let mut mock = MockCredentials::new();
        mock.expect_universe_domain()
            .returning(|| Some("  GOOGLEAPIS.COM. ".to_string()));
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
        let mock = Arc::new(mock);

        let iam_provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            url: server.url_str("/allowedLocations"),
            http_client: LazyClient::new(),
        };
        assert_eq!(
            iam_provider.fetch_access_boundary().await?,
            Some(HeaderValue::from_static("0x1"))
        );

        let base = format!("http://{}", server.addr());
        let mds_provider = MDSAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            mds_client: MDSClient::new(Some(base.clone())),
            iam_endpoint_override: Some(base),
            url: OnceLock::new(),
            http_client: LazyClient::new(),
        };
        assert_eq!(
            mds_provider.fetch_access_boundary().await?,
            Some(HeaderValue::from_static("0x2"))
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
            url: "http://127.0.0.1:1/allowedLocations".to_string(),
            http_client: LazyClient::new(),
        };
        let err = iam_provider.fetch_access_boundary().await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        let mds_provider = MDSAccessBoundaryProvider {
            credentials: Arc::downgrade(&creds),
            mds_client: MDSClient::new(Some("http://127.0.0.1:1".to_string())),
            iam_endpoint_override: None,
            url: OnceLock::new(),
            http_client: LazyClient::new(),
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
    async fn provider_returns_error_when_credentials_dropped(use_mds: bool) {
        let creds = Arc::new(MockCredentials::new());
        let weak_creds = Arc::downgrade(&creds);
        drop(creds);

        let result = if use_mds {
            let provider = MDSAccessBoundaryProvider {
                credentials: weak_creds,
                mds_client: MDSClient::new(None),
                iam_endpoint_override: None,
                url: OnceLock::new(),
                http_client: LazyClient::new(),
            };
            provider.fetch_access_boundary().await
        } else {
            let provider = IAMAccessBoundaryProvider {
                credentials: weak_creds,
                url: "http://localhost".to_string(),
                http_client: LazyClient::new(),
            };
            provider.fetch_access_boundary().await
        };

        let err = result.expect_err("expected error when credentials have been dropped");
        assert!(!err.is_transient(), "{err:?}");
    }

    #[test_case(false; "iam")]
    #[test_case(true; "mds")]
    #[tokio::test]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn dropping_credentials_with_access_boundary_releases_inner_credentials(
        use_mds: bool,
    ) -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_status;

        let server = Server::run();
        let allowed_locations_path = if use_mds {
            server.expect(
                Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                    .times(1)
                    .respond_with(mds_status(200).body("some-client-email")),
            );
            "/v1/projects/-/serviceAccounts/some-client-email/allowedLocations"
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
        mock.expect_headers().returning(move |_extensions| {
            let _keep_alive = &sentinel;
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

    #[tokio::test]
    async fn fetch_access_boundary_redacts_error_body() -> TestResult {
        use crate::errors::tests::{CANARY_SECRET, assert_error_chain_redacts};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v1/projects/-/serviceAccounts/test@example.com/allowedLocations",
            ))
            .respond_with(status_code(403).body(format!("raw body {CANARY_SECRET}"))),
        );

        let client = Client::new();
        let headers = CacheableResource::New {
            entity_tag: EntityTag::default(),
            data: HeaderMap::new(),
        };
        let url = server
            .url("/v1/projects/-/serviceAccounts/test@example.com/allowedLocations")
            .to_string();
        let Err(err) = fetch_access_boundary_call(&client, &url, headers).await else {
            panic!("expected error");
        };

        assert_eq!(err.http_status_code(), Some(403));
        assert_error_chain_redacts(&err, CANARY_SECRET);
        Ok(())
    }

    #[test]
    #[parallel]
    fn test_boundary_expiry_boundary_condition() {
        let (tx, rx_header) = watch::channel(None);
        let no_boundary_tag = EntityTag::new();
        let access_boundary = AccessBoundary {
            rx_header,
            no_boundary_tag: no_boundary_tag.clone(),
            refresh_task: None,
        };

        let boundary_tag = EntityTag::new();
        let expires_at = Instant::now() + Duration::from_secs(60);
        let _ = tx.send(Some(BoundaryValue::with_expiry(
            Some((HeaderValue::from_static("0x123"), boundary_tag.clone())),
            expires_at,
        )));

        // Just before expiry: valid value and its boundary tag.
        let (val, tag) = access_boundary
            .latest_header_value_and_entity_tag_at(expires_at - Duration::from_nanos(1));
        assert_eq!(val, Some(HeaderValue::from_static("0x123")));
        assert_eq!(tag, boundary_tag);

        // At exact expiry boundary: expired, fails open with the stable no-boundary tag.
        let (val, tag) = access_boundary.latest_header_value_and_entity_tag_at(expires_at);
        assert!(val.is_none(), "{val:?}");
        assert_eq!(tag, no_boundary_tag);

        // After expiry: still fails open with the same stable no-boundary tag.
        let (val, tag) = access_boundary
            .latest_header_value_and_entity_tag_at(expires_at + Duration::from_secs(1));
        assert!(val.is_none(), "{val:?}");
        assert_eq!(tag, no_boundary_tag);
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn test_expired_boundary_invalidates_credentials_headers_cache() -> TestResult {
        let token_etag = EntityTag::new();
        let mut mock_creds = MockCredentials::new();
        mock_creds.expect_headers().returning(move |extensions| {
            if extensions.get::<EntityTag>() == Some(&token_etag) {
                return Ok(CacheableResource::NotModified);
            }
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: token_etag.clone(),
                data: headers,
            })
        });

        let fetch_result = Arc::new(std::sync::Mutex::new(Ok(Some(HeaderValue::from_static(
            "0x123",
        )))));
        let fetch_result_for_mock = fetch_result.clone();
        let mut mock_boundary = MockAccessBoundaryProvider::new();
        mock_boundary
            .expect_fetch_access_boundary()
            .returning(move || fetch_result_for_mock.lock().unwrap().clone());

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_boundary);
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

        creds.wait_for_boundary().await;

        let initial = creds.headers(Extensions::new()).await?;
        let tag1 = match initial {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New on initial call"),
        };
        assert_eq!(
            get_access_boundary_from_headers(initial).as_deref(),
            Some("0x123")
        );

        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // Simulate prolonged IAM outage past TTL expiration.
        *fetch_result.lock().unwrap() = Err(CredentialsError::from_msg(true, "iam unavailable"));
        tokio::time::advance(DEFAULT_TTL + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;

        // Caller passing the pre-expiry ETag must receive New without x-allowed-locations.
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        let expired = creds.headers(ext).await?;
        let tag2 = match expired {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => {
                panic!("expired access boundary must not return NotModified")
            }
        };
        assert_ne!(tag1, tag2);
        assert!(get_token_from_headers(expired.clone()).is_some());
        assert!(
            get_access_boundary_from_headers(expired).is_none(),
            "expired boundary must be cleared"
        );

        // Subsequent calls while still expired should cache cleanly without ETag churn.
        let mut ext = Extensions::new();
        ext.insert(tag2.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // Recovery with the same value that expired must re-emit the header.
        *fetch_result.lock().unwrap() = Ok(Some(HeaderValue::from_static("0x123")));
        tokio::time::advance(COOLDOWN_INTERVAL).await;
        tokio::task::yield_now().await;

        let mut ext = Extensions::new();
        ext.insert(tag2.clone());
        let recovered = creds.headers(ext).await?;
        let tag3 = match recovered {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => {
                panic!("expected New after access boundary recovery")
            }
        };
        assert_ne!(tag2, tag3);
        assert_eq!(
            get_access_boundary_from_headers(recovered).as_deref(),
            Some("0x123")
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_access_boundary_invalid_header_value() {
        let server = Server::run();
        for invalid in ["bad\nvalue", "   ", "\t"] {
            server.expect(
                Expectation::matching(request::method_path("GET", "/allowedLocations"))
                    .times(1)
                    .respond_with(json_encoded(json!({
                        "encodedLocations": invalid,
                        "locations": ["us-east1"]
                    }))),
            );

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

            let url = server.url("/allowedLocations").to_string();
            let client = AccessBoundaryClient::new(Arc::new(mock), url);
            let err = client
                .fetch()
                .await
                .expect_err("invalid header value should be rejected during fetch");
            assert!(!err.is_transient(), "input={invalid:?}, err={err:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn test_invalid_boundary_fails_open_and_enters_cooldown() -> TestResult {
        let token_etag = EntityTag::new();
        let mut mock_creds = MockCredentials::new();
        mock_creds.expect_headers().returning(move |extensions| {
            if extensions.get::<EntityTag>() == Some(&token_etag) {
                return Ok(CacheableResource::NotModified);
            }
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: token_etag.clone(),
                data: headers,
            })
        });

        let mut mock_boundary = MockAccessBoundaryProvider::new();
        mock_boundary
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| {
                let err = HeaderValue::from_str("bad\nvalue").unwrap_err();
                Err(errors::non_retryable(err))
            });
        mock_boundary
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| Ok(Some(HeaderValue::from_static("0x123"))));
        mock_boundary
            .expect_fetch_access_boundary()
            .returning(|| Err(errors::non_retryable_from_str("invalid whitespace value")));

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_boundary);
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

        // Let the first fetch fail on the invalid header value and enter cooldown.
        tokio::task::yield_now().await;

        let res = creds.headers(Extensions::new()).await?;
        let tag1 = match res {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New"),
        };
        assert!(get_token_from_headers(res.clone()).is_some());
        assert!(
            get_access_boundary_from_headers(res).is_none(),
            "invalid boundary must fail open"
        );

        // Cache must not be poisoned for subsequent calls.
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // After cooldown, a valid fetch populates the boundary header.
        tokio::time::advance(COOLDOWN_INTERVAL).await;
        tokio::task::yield_now().await;

        let mut ext = Extensions::new();
        ext.insert(tag1);
        let recovered = creds.headers(ext).await?;
        let tag2 = match recovered {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New after recovery"),
        };
        assert_eq!(
            get_access_boundary_from_headers(recovered).as_deref(),
            Some("0x123")
        );

        // Refresh fails with an invalid value while a valid boundary is cached:
        // keep serving the valid boundary until TTL expiry, without poisoning headers().
        tokio::time::advance(DEFAULT_TTL - REFRESH_SLACK).await;
        tokio::task::yield_now().await;

        let mut ext = Extensions::new();
        ext.insert(tag2.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));
        assert_eq!(
            get_access_boundary_from_headers(creds.headers(Extensions::new()).await?).as_deref(),
            Some("0x123")
        );

        // Once TTL expires with invalid refreshes continuing, fail open cleanly.
        tokio::time::advance(REFRESH_SLACK + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;

        let mut ext = Extensions::new();
        ext.insert(tag2);
        let expired = creds.headers(ext).await?;
        assert!(get_token_from_headers(expired.clone()).is_some());
        assert!(
            get_access_boundary_from_headers(expired).is_none(),
            "expired boundary must fail open after invalid refresh"
        );

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn test_refresh_task_avoids_etag_churn_on_unchanged_and_none() -> TestResult {
        let token_etag = EntityTag::new();
        let mut mock_creds = MockCredentials::new();
        mock_creds.expect_headers().returning(move |extensions| {
            if extensions.get::<EntityTag>() == Some(&token_etag) {
                return Ok(CacheableResource::NotModified);
            }
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: token_etag.clone(),
                data: headers,
            })
        });

        let mut mock_boundary = MockAccessBoundaryProvider::new();
        mock_boundary
            .expect_fetch_access_boundary()
            .times(2)
            .returning(|| Ok(None));
        mock_boundary
            .expect_fetch_access_boundary()
            .times(2)
            .returning(|| Ok(Some(HeaderValue::from_static("0x123"))));

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_boundary);
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

        // Initial call before first fetch completes.
        let initial = creds.headers(Extensions::new()).await?;
        let tag1 = match initial {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New"),
        };
        assert!(get_access_boundary_from_headers(initial).is_none());

        // First fetch returns Ok(None): wait_for_boundary() must wake up, and ETag must not churn.
        creds.wait_for_boundary().await;
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // Second fetch also returns Ok(None): ETag must still not churn.
        tokio::time::advance(DEFAULT_TTL - REFRESH_SLACK).await;
        tokio::task::yield_now().await;
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // Third fetch returns "0x123": ETag rotates and header is emitted.
        tokio::time::advance(DEFAULT_TTL - REFRESH_SLACK).await;
        tokio::task::yield_now().await;
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        let updated = creds.headers(ext).await?;
        let tag2 = match updated {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New for 0x123"),
        };
        assert_ne!(tag1, tag2);
        assert_eq!(
            get_access_boundary_from_headers(updated).as_deref(),
            Some("0x123")
        );

        // Fourth fetch returns the same "0x123": ETag must not churn.
        tokio::time::advance(DEFAULT_TTL - REFRESH_SLACK).await;
        tokio::task::yield_now().await;
        let mut ext = Extensions::new();
        ext.insert(tag2.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // Advancing past the third fetch's original TTL proves the fourth fetch refreshed expiry.
        tokio::time::advance(REFRESH_SLACK + Duration::from_secs(1)).await;
        let mut ext = Extensions::new();
        ext.insert(tag2);
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));
        let fresh = creds.headers(Extensions::new()).await?;
        assert_eq!(
            get_access_boundary_from_headers(fresh).as_deref(),
            Some("0x123")
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_unexpected_not_modified_returns_error_without_panic() {
        let mut mock_creds = MockCredentials::new();
        mock_creds
            .expect_headers()
            .returning(|_| Ok(CacheableResource::NotModified));

        let (_tx, rx_header) = watch::channel(None);
        let access_boundary = AccessBoundary {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: None,
        };
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

        let err = creds
            .headers(Extensions::new())
            .await
            .expect_err("NotModified without entity tag should return an error");
        assert!(!err.is_transient(), "{err:?}");

        let mut mock_client_creds = MockCredentials::new();
        mock_client_creds
            .expect_headers()
            .returning(|_| Ok(CacheableResource::NotModified));
        let client =
            AccessBoundaryClient::new(Arc::new(mock_client_creds), "http://localhost".to_string());
        let err = client
            .fetch()
            .await
            .expect_err("NotModified without entity tag should return an error");
        assert!(!err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    #[parallel]
    async fn test_headers_does_not_hold_lock_across_await() -> TestResult {
        #[derive(Debug)]
        struct BarrierCredentials {
            barrier: Arc<tokio::sync::Barrier>,
            etag: EntityTag,
        }

        impl CredentialsProvider for BarrierCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                self.barrier.wait().await;
                let headers = HeaderMap::from_iter([(
                    AUTHORIZATION,
                    HeaderValue::from_static("Bearer test-token"),
                )]);
                Ok(CacheableResource::New {
                    entity_tag: self.etag.clone(),
                    data: headers,
                })
            }

            async fn universe_domain(&self) -> Option<String> {
                None
            }
        }

        impl AccessTokenCredentialsProvider for BarrierCredentials {
            async fn access_token(&self) -> Result<AccessToken> {
                unreachable!()
            }
        }

        for no_op in [false, true] {
            let inner = BarrierCredentials {
                barrier: Arc::new(tokio::sync::Barrier::new(2)),
                etag: EntityTag::new(),
            };

            let creds = if no_op {
                CredentialsWithAccessBoundary::new_no_op(inner)
            } else {
                let (_tx, rx_header) = watch::channel(None);
                let access_boundary = AccessBoundary {
                    rx_header,
                    no_boundary_tag: EntityTag::new(),
                    refresh_task: None,
                };
                CredentialsWithAccessBoundary::new_with_access_boundary(inner, access_boundary)
            };

            // If any lock is held across `self.credentials.headers(...).await`,
            // the two tasks deadlock on the barrier and this timeout fails.
            let (r1, r2) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(
                    creds.headers(Extensions::new()),
                    creds.headers(Extensions::new()),
                )
            })
            .await
            .expect("concurrent headers() calls must not deadlock on a lock held across .await");

            let h1 = r1?;
            let h2 = r2?;
            assert!(get_token_from_headers(h1.clone()).is_some());
            assert!(get_token_from_headers(h2.clone()).is_some());
            if let (
                CacheableResource::New { entity_tag: t1, .. },
                CacheableResource::New { entity_tag: t2, .. },
            ) = (h1, h2)
            {
                assert_eq!(t1, t2);
            } else {
                panic!("expected New from both concurrent calls");
            }
        }

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_concurrent_slow_credentials_never_serve_stale_token() -> TestResult {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        #[derive(Debug)]
        struct InterleavedCredentials {
            call_count: AtomicUsize,
            t1: EntityTag,
            t2: EntityTag,
            task_a_entered: Arc<Notify>,
            release_task_a: Arc<Notify>,
            task_c_entered: Arc<Notify>,
            release_task_c: Arc<Notify>,
        }

        impl CredentialsProvider for InterleavedCredentials {
            async fn headers(
                &self,
                extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                let call = self.call_count.fetch_add(1, Ordering::SeqCst);
                let inner_tag = extensions.get::<EntityTag>();
                match call {
                    0 => {
                        // Task A: fetches older T1 and pauses before returning to tag cache update.
                        assert_eq!(inner_tag, None);
                        self.task_a_entered.notify_one();
                        self.release_task_a.notified().await;
                        Ok(CacheableResource::New {
                            entity_tag: self.t1.clone(),
                            data: HeaderMap::from_iter([(
                                AUTHORIZATION,
                                HeaderValue::from_static("Bearer token-1"),
                            )]),
                        })
                    }
                    1 => {
                        // Task B: commits newer T2 while Task A is paused.
                        assert_eq!(inner_tag, None);
                        Ok(CacheableResource::New {
                            entity_tag: self.t2.clone(),
                            data: HeaderMap::from_iter([(
                                AUTHORIZATION,
                                HeaderValue::from_static("Bearer token-2"),
                            )]),
                        })
                    }
                    2 => {
                        // Task C: forwarded T2 for tag_b, pauses before returning NotModified.
                        assert_eq!(inner_tag, Some(&self.t2));
                        self.task_c_entered.notify_one();
                        self.release_task_c.notified().await;
                        Ok(CacheableResource::NotModified)
                    }
                    3 => {
                        // Caller D passing stale tag_a forwards T1; inner is at T2 so returns New(T2).
                        assert_eq!(inner_tag, Some(&self.t1));
                        Ok(CacheableResource::New {
                            entity_tag: self.t2.clone(),
                            data: HeaderMap::from_iter([(
                                AUTHORIZATION,
                                HeaderValue::from_static("Bearer token-2"),
                            )]),
                        })
                    }
                    4 => {
                        // Caller E passing refreshed tag_d forwards T2 and gets NotModified.
                        assert_eq!(inner_tag, Some(&self.t2));
                        Ok(CacheableResource::NotModified)
                    }
                    5 => {
                        // Caller F passing no tag gets fresh token-2.
                        assert_eq!(inner_tag, None);
                        Ok(CacheableResource::New {
                            entity_tag: self.t2.clone(),
                            data: HeaderMap::from_iter([(
                                AUTHORIZATION,
                                HeaderValue::from_static("Bearer token-2"),
                            )]),
                        })
                    }
                    other => panic!("unexpected headers() call #{other}"),
                }
            }

            async fn universe_domain(&self) -> Option<String> {
                None
            }
        }

        impl AccessTokenCredentialsProvider for InterleavedCredentials {
            async fn access_token(&self) -> Result<AccessToken> {
                unreachable!()
            }
        }

        let task_a_entered = Arc::new(Notify::new());
        let release_task_a = Arc::new(Notify::new());
        let task_c_entered = Arc::new(Notify::new());
        let release_task_c = Arc::new(Notify::new());

        let inner = InterleavedCredentials {
            call_count: AtomicUsize::new(0),
            t1: EntityTag::new(),
            t2: EntityTag::new(),
            task_a_entered: task_a_entered.clone(),
            release_task_a: release_task_a.clone(),
            task_c_entered: task_c_entered.clone(),
            release_task_c: release_task_c.clone(),
        };

        let (_tx, rx_header) = watch::channel(None);
        let access_boundary = AccessBoundary {
            rx_header,
            no_boundary_tag: EntityTag::new(),
            refresh_task: None,
        };
        let creds = Arc::new(CredentialsWithAccessBoundary::new_with_access_boundary(
            inner,
            access_boundary,
        ));

        // 1. Task A starts and pauses before returning stale New(T1, token-1).
        let creds_a = creds.clone();
        let task_a = tokio::spawn(async move { creds_a.headers(Extensions::new()).await });
        task_a_entered.notified().await;

        // 2. Task B completes with newer New(T2, token-2).
        let res_b = creds.headers(Extensions::new()).await?;
        let tag_b = match res_b {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New from Task B"),
        };
        assert_eq!(get_token_from_headers(res_b).as_deref(), Some("token-2"));

        // 3. Task C passes tag_b (forwards T2) and pauses before returning NotModified.
        let creds_c = creds.clone();
        let tag_b_for_c = tag_b.clone();
        let task_c = tokio::spawn(async move {
            let mut ext = Extensions::new();
            ext.insert(tag_b_for_c);
            creds_c.headers(ext).await
        });
        task_c_entered.notified().await;

        // 4. Task A resumes and finishes with its own stale New(T1, token-1).
        release_task_a.notify_one();
        let res_a = task_a.await??;
        let tag_a = match res_a {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New from Task A"),
        };
        assert_eq!(get_token_from_headers(res_a).as_deref(), Some("token-1"));

        // 5. Task C resumes: receives NotModified without ever being downgraded to token-1.
        release_task_c.notify_one();
        let res_c = task_c.await??;
        assert!(matches!(res_c, CacheableResource::NotModified), "{res_c:?}");

        // 6. Subsequent caller passing stale tag_a is upgraded to token-2 (never NotModified).
        let mut ext = Extensions::new();
        ext.insert(tag_a);
        let res_d = creds.headers(ext).await?;
        let tag_d = match res_d {
            CacheableResource::New { ref entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => {
                panic!("stale tag_a must not return NotModified")
            }
        };
        assert_eq!(get_token_from_headers(res_d).as_deref(), Some("token-2"));

        // 7. Subsequent caller passing tag_d receives NotModified.
        let mut ext = Extensions::new();
        ext.insert(tag_d);
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // 8. Subsequent caller passing no tag receives fresh token-2.
        let res_f = creds.headers(Extensions::new()).await?;
        assert_eq!(get_token_from_headers(res_f).as_deref(), Some("token-2"));

        Ok(())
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
