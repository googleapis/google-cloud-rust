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
use crate::errors::CredentialsError;
use crate::http_client::LazyClient;
use crate::internal::TargetEndpoint;
use crate::mds::client::Client as MDSClient;
use crate::universe_domain::is_default_universe_domain;
use crate::{Result, errors};
use bytes::Bytes;
use google_cloud_gax::Result as GaxResult;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::{ExponentialBackoff, ExponentialBackoffBuilder};
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_result::RetryResult;
use google_cloud_gax::retry_state::RetryState;
use google_cloud_gax::retry_throttler::{AdaptiveThrottler, SharedRetryThrottler};
use http::header::AUTHORIZATION;
use http::{Extensions, HeaderMap, HeaderValue, StatusCode};
use reqwest::Client;
use std::clone::Clone;
use std::fmt::Debug;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use tokio::sync::{OnceCell, watch};
use tokio::time::{Duration, Instant, sleep, sleep_until};

const DEFAULT_MDS_EMAIL_RETRY_ATTEMPTS: u32 = 5;

// Hard TTL for cached access boundary values: 6 hours.
const DEFAULT_TTL: Duration = Duration::from_secs(6 * 60 * 60);
// Proactive soft-refresh window before hard expiry: 1 hour (refresh at expireTime - 1h).
const REFRESH_SLACK: Duration = Duration::from_secs(60 * 60);
// Initial cooldown period after a failed lookup: 15 minutes.
const INITIAL_COOLDOWN: Duration = Duration::from_secs(15 * 60);
// Maximum cooldown period after consecutive failed lookups: 6 hours.
const MAX_COOLDOWN: Duration = Duration::from_secs(6 * 60 * 60);
// Total retry budget for a single lookup, including credential token fetch: 60 seconds.
const FETCH_TIMEOUT: Duration = Duration::from_secs(60);
// Per-attempt timeout cap within the 60-second lookup budget so stalled attempts can retry.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);

/// Regional endpoint suffixes where regional access boundaries do not apply.
const REGIONAL_ENDPOINT_SUFFIXES: &[&str] = &[
    ".rep.googleapis.com",
    ".rep.sandbox.googleapis.com",
    ".rep.mtls.googleapis.com",
    ".rep.mtls.sandbox.googleapis.com",
];

/// Auth, IAM, and STS service names excluded from regional access boundaries.
const EXCLUDED_SERVICES: &[&str] = &["iam", "iamcredentials", "sts"];

fn strip_ascii_suffix<'a>(value: &'a str, suffix: &str) -> Option<&'a str> {
    let split = value.len().checked_sub(suffix.len())?;
    let (prefix, tail) = value.split_at_checked(split)?;
    tail.eq_ignore_ascii_case(suffix).then_some(prefix)
}

fn is_valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Returns `true` if `raw` (a URL, authority, or host) identifies an eligible
/// global `*.googleapis.com` host for regional access boundaries.
fn is_rab_eligible_host(raw: &str) -> bool {
    let Ok(uri) = raw.parse::<http::Uri>() else {
        return false;
    };
    let Some(authority) = uri.authority() else {
        return false;
    };
    if authority.as_str().contains('@') {
        return false;
    }
    let host = authority.host();
    if authority.as_str().len() != host.len() && authority.port_u16().is_none() {
        return false;
    }
    // Normalize at most one trailing FQDN dot.
    let host = host.strip_suffix('.').unwrap_or(host);
    let Some(prefix) = strip_ascii_suffix(host, ".googleapis.com") else {
        return false;
    };
    if !prefix.split('.').all(is_valid_dns_label) {
        return false;
    }
    if REGIONAL_ENDPOINT_SUFFIXES
        .iter()
        .any(|suffix| strip_ascii_suffix(host, suffix).is_some())
    {
        return false;
    }
    let base_service = strip_ascii_suffix(prefix, ".sandbox").unwrap_or(prefix);
    let base_service = strip_ascii_suffix(base_service, ".mtls").unwrap_or(base_service);
    !EXCLUDED_SERVICES
        .iter()
        .any(|service| base_service.eq_ignore_ascii_case(service))
}

fn is_rab_eligible(extensions: &Extensions) -> bool {
    let Some(target) = extensions.get::<TargetEndpoint>() else {
        // Preserve backwards compatibility for direct callers and older
        // transports that do not populate `TargetEndpoint`.
        return true;
    };
    is_rab_eligible_host(target.endpoint()) && target.authority().is_none_or(is_rab_eligible_host)
}

#[derive(Debug)]
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug)]
struct RefreshHandle {
    /// A channel to keep track of the boundary state.
    /// - `None`: We haven't fetched anything yet (uninitialized).
    /// - `Some(...)`: We successfully talked to the IAM service or have a customer provided override.
    ///   These values come with a TTL so we know how long to keep them around.
    rx_header: watch::Receiver<Option<BoundaryValue>>,
    _abort_guard: AbortOnDrop,
}

#[derive(Debug)]
enum RefreshState {
    Idle,
    Running(RefreshHandle),
    Disabled,
}

enum AccessBoundary {
    Enabled {
        provider: Arc<dyn AccessBoundaryProvider>,
        cooldown: CooldownPolicy,
        state: Arc<Mutex<RefreshState>>,
        /// Stable entity tag representing the absence of an active access boundary
        /// (uninitialized, explicitly empty/disabled, or expired).
        no_boundary_tag: EntityTag,
    },
    #[cfg(test)]
    Static {
        rx_header: watch::Receiver<Option<BoundaryValue>>,
        no_boundary_tag: EntityTag,
    },
}

impl Debug for AccessBoundary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Enabled {
                state,
                no_boundary_tag,
                ..
            } => f
                .debug_struct("AccessBoundary::Enabled")
                .field("state", state)
                .field("no_boundary_tag", no_boundary_tag)
                .finish_non_exhaustive(),
            #[cfg(test)]
            Self::Static {
                rx_header,
                no_boundary_tag,
            } => f
                .debug_struct("AccessBoundary::Static")
                .field("rx_header", rx_header)
                .field("no_boundary_tag", no_boundary_tag)
                .finish(),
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
    #[cfg(test)]
    fn new(value: Option<(HeaderValue, EntityTag)>) -> Self {
        Self::new_at(value, Instant::now())
    }

    fn new_at(value: Option<(HeaderValue, EntityTag)>, now: Instant) -> Self {
        Self::with_expiry(value, now + DEFAULT_TTL)
    }

    fn with_expiry(value: Option<(HeaderValue, EntityTag)>, expires_at: Instant) -> Self {
        Self { value, expires_at }
    }

    fn is_expired_at(&self, now: Instant) -> bool {
        now >= self.expires_at
    }

    fn soft_refresh_at(&self) -> Instant {
        self.expires_at
            .checked_sub(REFRESH_SLACK)
            .unwrap_or(self.expires_at)
    }
}

fn is_effective_boundary_value(value: &HeaderValue) -> bool {
    !value.as_bytes().trim_ascii().is_empty()
}

fn normalize_boundary_value(value: Option<HeaderValue>) -> Option<HeaderValue> {
    value.filter(is_effective_boundary_value)
}

fn next_boundary_value_at(
    previous: Option<&BoundaryValue>,
    fetched: Option<HeaderValue>,
    now: Instant,
) -> BoundaryValue {
    let value = normalize_boundary_value(fetched).map(|header_val| {
        let tag = match previous.and_then(|b| b.value.as_ref()) {
            Some((prev, tag)) if prev == header_val => tag.clone(),
            _ => EntityTag::new(),
        };
        (header_val, tag)
    });
    BoundaryValue::new_at(value, now)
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
        Self::new_enabled_with_cooldown(provider, CooldownPolicy::default())
    }

    fn new_enabled_with_cooldown<T>(provider: T, cooldown: CooldownPolicy) -> Self
    where
        T: AccessBoundaryProvider + 'static,
    {
        Self::Enabled {
            provider: Arc::new(provider),
            cooldown,
            state: Arc::new(Mutex::new(RefreshState::Idle)),
            no_boundary_tag: EntityTag::new(),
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
        let (boundary, no_boundary_tag) = match self {
            Self::Enabled {
                provider,
                cooldown,
                state,
                no_boundary_tag,
            } => {
                let mut dead_handle = None;
                let snapshot = {
                    let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                    match &*guard {
                        RefreshState::Disabled => None,
                        RefreshState::Running(handle) if handle.rx_header.has_changed().is_ok() => {
                            handle.rx_header.borrow().clone()
                        }
                        RefreshState::Idle | RefreshState::Running(_) => {
                            let seed = match &*guard {
                                RefreshState::Running(handle) => handle.rx_header.borrow().clone(),
                                _ => None,
                            };
                            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                                let (tx_header, rx_header) = watch::channel(seed.clone());
                                let abort_handle = rt
                                    .spawn(refresh_task(
                                        provider.clone(),
                                        tx_header,
                                        cooldown.clone(),
                                        Arc::downgrade(state),
                                    ))
                                    .abort_handle();
                                let new_handle = RefreshHandle {
                                    rx_header,
                                    _abort_guard: AbortOnDrop(abort_handle),
                                };
                                dead_handle = Some(std::mem::replace(
                                    &mut *guard,
                                    RefreshState::Running(new_handle),
                                ));
                            }
                            seed
                        }
                    }
                };
                drop(dead_handle);
                (snapshot, no_boundary_tag)
            }
            #[cfg(test)]
            Self::Static {
                rx_header,
                no_boundary_tag,
            } => (rx_header.borrow().clone(), no_boundary_tag),
        };
        match boundary
            .as_ref()
            .filter(|b| !b.is_expired_at(now))
            .and_then(|b| b.value.as_ref())
            .filter(|(v, _)| is_effective_boundary_value(v))
        {
            Some((val, tag)) => (Some(val.clone()), tag.clone()),
            None => (None, no_boundary_tag.clone()),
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
    pub(crate) fn new(credentials: T, access_boundary_url: String) -> Self {
        let credentials = Arc::new(credentials);

        let provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&credentials),
            url: access_boundary_url,
            http_client: LazyClient::with_timeout(FETCH_TIMEOUT),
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
        let provider = MDSAccessBoundaryProvider::new(
            Arc::downgrade(&credentials),
            mds_client,
            iam_endpoint_override,
        );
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
        let mut rx = match &active.access_boundary {
            AccessBoundary::Enabled { state, .. } => {
                let guard = state.lock().unwrap_or_else(|e| e.into_inner());
                match &*guard {
                    RefreshState::Running(handle) => handle.rx_header.clone(),
                    RefreshState::Disabled => return,
                    RefreshState::Idle => {
                        panic!("wait_for_boundary called before headers() started the refresh task")
                    }
                }
            }
            AccessBoundary::Static { rx_header, .. } => rx_header.clone(),
        };
        if rx.borrow().is_some() {
            return;
        }
        let _ = rx.changed().await;
    }

    #[cfg(test)]
    pub(crate) fn has_refresh_task(&self) -> bool {
        let Some(active) = &self.boundary else {
            return false;
        };
        match &active.access_boundary {
            AccessBoundary::Enabled { state, .. } => matches!(
                &*state.lock().unwrap_or_else(|e| e.into_inner()),
                RefreshState::Running(handle) if handle.rx_header.has_changed().is_ok()
            ),
            AccessBoundary::Static { .. } => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_no_op(&self) -> bool {
        self.boundary.is_none()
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
        if !is_rab_eligible(&extensions) {
            return self.credentials.headers(extensions).await;
        }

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AccessBoundaryFetch {
    /// A trust boundary (or empty boundary) returned by IAM that should be refreshed on TTL.
    Value(Option<HeaderValue>),
    /// Trust boundary lookup is permanently disabled for this credential (for example,
    /// non-default universe domain or non-service-account MDS principal).
    Disabled,
}

// internal trait for testability and avoid dependency on reqwest
// which causes issues with tokio::time::advance and tokio::task::yield_now
#[async_trait::async_trait]
pub(crate) trait AccessBoundaryProvider: std::fmt::Debug + Send + Sync {
    async fn fetch_access_boundary(&self) -> Result<AccessBoundaryFetch>;

    /// Returns `true` when the underlying credentials have been dropped and no
    /// future lookup can succeed.
    fn is_credentials_dropped(&self) -> bool {
        false
    }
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
    async fn fetch_access_boundary(&self) -> Result<AccessBoundaryFetch> {
        let Some(credentials) = self.credentials.upgrade() else {
            return Err(errors::non_retryable_from_str("credentials dropped"));
        };
        let universe_domain = credentials.try_universe_domain().await?;
        if !universe_domain
            .as_deref()
            .is_some_and(is_default_universe_domain)
        {
            return Ok(AccessBoundaryFetch::Disabled);
        }
        let client = AccessBoundaryClient::new(credentials, self.url.clone())
            .with_http_client(self.http_client.clone());
        client
            .fetch()
            .await
            .map(|v| AccessBoundaryFetch::Value(Some(v)))
    }

    fn is_credentials_dropped(&self) -> bool {
        self.credentials.strong_count() == 0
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
    url: OnceCell<Option<String>>,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
    retry_throttler: SharedRetryThrottler,
    http_client: LazyClient,
}

impl<T> MDSAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    fn new(
        credentials: Weak<T>,
        mds_client: MDSClient,
        iam_endpoint_override: Option<String>,
    ) -> Self {
        let retry_policy = Aip194Strict
            .continue_on_too_many_requests()
            .continue_on_client_timeout()
            .with_attempt_limit(DEFAULT_MDS_EMAIL_RETRY_ATTEMPTS);
        Self {
            credentials,
            mds_client,
            iam_endpoint_override,
            url: OnceCell::new(),
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(ExponentialBackoff::default()),
            retry_throttler: Arc::new(Mutex::new(AdaptiveThrottler::default())),
            http_client: LazyClient::with_timeout(FETCH_TIMEOUT),
        }
    }
}

#[async_trait::async_trait]
impl<T> AccessBoundaryProvider for MDSAccessBoundaryProvider<T>
where
    T: dynamic::AccessTokenCredentialsProvider + 'static,
{
    async fn fetch_access_boundary(&self) -> Result<AccessBoundaryFetch> {
        let Some(credentials) = self.credentials.upgrade() else {
            return Err(errors::non_retryable_from_str("credentials dropped"));
        };
        let universe_domain = credentials.try_universe_domain().await?;
        if !universe_domain
            .as_deref()
            .is_some_and(is_default_universe_domain)
        {
            return Ok(AccessBoundaryFetch::Disabled);
        }

        let url = self
            .url
            .get_or_try_init(|| async {
                let email = self
                    .mds_client
                    .email()
                    .with_retry_policy(self.retry_policy.clone().into())
                    .with_backoff_policy(self.backoff_policy.clone().into())
                    .with_retry_throttler(self.retry_throttler.clone().into())
                    .send()
                    .await?;
                let email = email.trim();
                if !is_service_account_email(email) {
                    return Ok(None);
                }
                Ok(Some(service_account_lookup_url(
                    email,
                    self.iam_endpoint_override.as_deref(),
                )))
            })
            .await?;

        let Some(url) = url.as_ref() else {
            return Ok(AccessBoundaryFetch::Disabled);
        };
        let client = AccessBoundaryClient::new(credentials, url.clone())
            .with_http_client(self.http_client.clone());
        client
            .fetch()
            .await
            .map(|v| AccessBoundaryFetch::Value(Some(v)))
    }

    fn is_credentials_dropped(&self) -> bool {
        self.credentials.strong_count() == 0
    }
}

fn is_service_account_email(email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    if local.is_empty()
        || !local
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'+' | b':'))
    {
        return false;
    }
    let domain = domain.to_ascii_lowercase();
    let Some(subdomain) = domain.strip_suffix(".gserviceaccount.com") else {
        return false;
    };
    !subdomain.is_empty()
        && subdomain.split('.').all(|label| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

#[derive(serde::Deserialize)]
struct AllowedLocationsResponse {
    #[serde(default, rename = "encodedLocations")]
    encoded_locations: Option<String>,
}

/// Retry policy for access boundary lookups.
///
/// Retries only HTTP `500`, `502`, `503`, `504`, transient network/timeout
/// errors, and transient pre-RPC authentication errors. Never retries `4xx`,
/// `3xx`, other status codes, or malformed responses.
#[derive(Clone, Debug)]
struct AccessBoundaryRetryPolicy;

impl RetryPolicy for AccessBoundaryRetryPolicy {
    fn on_error(&self, state: &RetryState, error: GaxError) -> RetryResult {
        if error.is_transient_and_before_rpc() {
            return RetryResult::Continue(error);
        }
        if !state.idempotent {
            return RetryResult::Permanent(error);
        }
        if error.is_timeout() || error.is_io() {
            return RetryResult::Continue(error);
        }
        if error
            .http_status_code()
            .is_some_and(is_retryable_http_status)
        {
            return RetryResult::Continue(error);
        }
        RetryResult::Permanent(error)
    }
}

fn is_retryable_http_status(code: u16) -> bool {
    matches!(
        StatusCode::from_u16(code),
        Ok(StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT)
    )
}

fn is_transient_access_boundary_error(error: &GaxError) -> bool {
    error.is_transient_and_before_rpc()
        || error.is_timeout()
        || error.is_io()
        || error.is_exhausted()
        || error
            .http_status_code()
            .is_some_and(is_retryable_http_status)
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
    retry_throttler: SharedRetryThrottler,
    attempt_timeout: Duration,
}

impl<T> AccessBoundaryClient<T> {
    fn new(credentials: Arc<T>, url: String) -> Self {
        let retry_policy = AccessBoundaryRetryPolicy.with_time_limit(FETCH_TIMEOUT);
        let backoff_policy = ExponentialBackoff::default();
        let retry_throttler = Arc::new(Mutex::new(AdaptiveThrottler::default()));

        Self {
            credentials,
            url,
            http_client: LazyClient::with_timeout(FETCH_TIMEOUT),
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(backoff_policy),
            retry_throttler,
            attempt_timeout: ATTEMPT_TIMEOUT,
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
        let body = self.fetch_with_retry().await.map_err(|e| {
            let transient = is_transient_access_boundary_error(&e);
            CredentialsError::new(transient, "failed to fetch access boundary", e)
        })?;

        let resp: AllowedLocationsResponse = serde_json::from_slice(&body).map_err(|e| {
            CredentialsError::new(false, "failed to parse access boundary response", e)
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
        let client = self
            .http_client
            .get()
            .await
            .map_err(map_reqwest_error)?
            .clone();
        let sleep = async |d| tokio::time::sleep(d).await;

        let creds = self.credentials;
        let url = self.url;
        let attempt_timeout = self.attempt_timeout;
        let retry_policy = self.retry_policy;
        let now = Instant::now();
        let loop_deadline = retry_policy
            .remaining_time(&RetryState::new(true).set_start(now.into_std()))
            .map(|d| now + d);

        let inner = move |d: Option<Duration>| {
            let remaining = match (
                loop_deadline.map(|deadline| deadline.saturating_duration_since(Instant::now())),
                d,
            ) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let time_limit = remaining.map_or(attempt_timeout, |r| r.min(attempt_timeout));
            fetch_access_boundary_attempt(creds.clone(), client.clone(), url.clone(), time_limit)
        };

        retry_loop(
            inner,
            sleep,
            true, // fetch access boundary is idempotent
            self.retry_throttler,
            retry_policy,
            self.backoff_policy,
        )
        .await
    }
}

fn fetch_access_boundary_attempt<T>(
    creds: Arc<T>,
    client: Client,
    url: String,
    time_limit: Duration,
) -> std::pin::Pin<Box<dyn Future<Output = GaxResult<Bytes>> + Send>>
where
    T: dynamic::AccessTokenCredentialsProvider + Send + Sync + 'static,
{
    Box::pin(async move {
        if time_limit.is_zero() {
            return Err(GaxError::timeout(
                "access boundary lookup time limit exceeded",
            ));
        }
        let attempt = async move {
            let token = creds
                .access_token()
                .await
                .map_err(GaxError::authentication)?;
            fetch_access_boundary_call(&client, &url, token).await
        };
        match tokio::time::timeout(time_limit, attempt).await {
            Ok(r) => r,
            Err(e) => Err(GaxError::timeout(e)),
        }
    })
}

async fn fetch_access_boundary_call(
    client: &Client,
    url: &str,
    token: AccessToken,
) -> GaxResult<Bytes> {
    let mut auth_header = HeaderValue::from_str(&format!("Bearer {}", token.token))
        .map_err(|e| GaxError::authentication(errors::non_retryable(e)))?;
    auth_header.set_sensitive(true);

    let resp = client
        .get(url)
        .header(AUTHORIZATION, auth_header)
        .send()
        .await
        .map_err(map_reqwest_error)?;

    if !resp.status().is_success() {
        return Err(crate::errors::gax_error_from_http_response(resp).await);
    }

    resp.bytes().await.map_err(map_reqwest_error)
}

fn map_reqwest_error(err: reqwest::Error) -> GaxError {
    if err.is_builder() || err.is_redirect() {
        GaxError::binding(err)
    } else if err.is_timeout() {
        GaxError::timeout(err)
    } else if err.is_connect() {
        GaxError::connect(err)
    } else {
        GaxError::io(err)
    }
}

/// Computes the unjittered exponential cooldown for a 1-based consecutive failure count:
/// `15m -> 30m -> 60m -> 2h -> 4h -> 6h` (capped at `max`).
fn base_cooldown_with(initial: Duration, max: Duration, consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(31);
    initial.saturating_mul(1u32 << shift).min(max)
}

#[cfg(test)]
fn base_cooldown(consecutive_failures: u32) -> Duration {
    base_cooldown_with(INITIAL_COOLDOWN, MAX_COOLDOWN, consecutive_failures)
}

#[derive(Clone, Debug)]
struct CooldownPolicy {
    initial: Duration,
    max: Duration,
    jitter: Arc<dyn BackoffPolicy>,
}

impl Default for CooldownPolicy {
    fn default() -> Self {
        let jitter = ExponentialBackoffBuilder::new()
            .with_initial_delay(INITIAL_COOLDOWN / 2)
            .with_maximum_delay(MAX_COOLDOWN / 2)
            .with_scaling(2.0)
            .clamp();
        Self {
            initial: INITIAL_COOLDOWN,
            max: MAX_COOLDOWN,
            jitter: Arc::new(jitter),
        }
    }
}

impl CooldownPolicy {
    fn next_delay(&self, consecutive_failures: u32) -> Duration {
        let base = base_cooldown_with(self.initial, self.max, consecutive_failures);
        let half = base / 2;
        let state = RetryState::new(true).set_attempt_count(consecutive_failures);
        let jitter = self.jitter.on_failure(&state).min(half);
        half + jitter
    }
}

/// Polls `first` before `second`, resolving as soon as either completes.
///
/// Returns `None` if `first` completes first, or `Some(output)` if `second` completes first.
async fn select_biased<A, B, FA, FB>(first: FA, second: FB) -> Option<B>
where
    FA: Future<Output = A>,
    FB: Future<Output = B>,
{
    let mut first = pin!(first);
    let mut second = pin!(second);
    poll_fn(|cx| {
        if first.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        match second.as_mut().poll(cx) {
            Poll::Ready(val) => Poll::Ready(Some(val)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

async fn refresh_task<T>(
    provider: Arc<T>,
    tx_header: watch::Sender<Option<BoundaryValue>>,
    cooldown: CooldownPolicy,
    state: Weak<Mutex<RefreshState>>,
) where
    T: AccessBoundaryProvider + ?Sized,
{
    let mut consecutive_failures: u32 = 0;
    loop {
        if tx_header.is_closed() || provider.is_credentials_dropped() {
            return;
        }
        let Some(result) =
            select_biased(tx_header.closed(), provider.fetch_access_boundary()).await
        else {
            return;
        };
        match result {
            Ok(AccessBoundaryFetch::Value(val)) => {
                consecutive_failures = 0;
                let now = Instant::now();
                let next = {
                    let current = tx_header.borrow();
                    next_boundary_value_at(current.as_ref(), val, now)
                };
                let next_refresh = next.soft_refresh_at();
                if tx_header.send(Some(next)).is_err() {
                    return;
                }
                if select_biased(tx_header.closed(), sleep_until(next_refresh))
                    .await
                    .is_none()
                {
                    return;
                }
            }
            Ok(AccessBoundaryFetch::Disabled) => {
                if tx_header.borrow().is_some() {
                    let _ = tx_header.send(None);
                }
                let old = state.upgrade().map(|state| {
                    let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                    std::mem::replace(&mut *guard, RefreshState::Disabled)
                });
                drop(old);
                return;
            }
            Err(_e) => {
                if tx_header.is_closed() || provider.is_credentials_dropped() {
                    return;
                }
                consecutive_failures = consecutive_failures.saturating_add(1);
                let delay = cooldown.next_delay(consecutive_failures);
                if select_biased(tx_header.closed(), sleep(delay))
                    .await
                    .is_none()
                {
                    return;
                }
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

fn is_valid_segment(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && !s.contains(['?', '#', '\\'])
        && !s.chars().any(|c| c.is_whitespace() || c.is_control())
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
            location,
            "workloadIdentityPools",
            pool,
            "providers",
            provider,
        ] if is_valid_segment(project)
            && is_valid_segment(location)
            && is_valid_segment(pool)
            && is_valid_segment(provider) =>
        {
            Some(format!(
                "{iam_endpoint}/v1/projects/{project}/locations/{location}/workloadIdentityPools/{pool}/allowedLocations"
            ))
        }
        // Workforce Pool
        [
            "locations",
            location,
            "workforcePools",
            pool,
            "providers",
            provider,
        ] if is_valid_segment(location) && is_valid_segment(pool) && is_valid_segment(provider) => {
            Some(format!(
                "{iam_endpoint}/v1/locations/{location}/workforcePools/{pool}/allowedLocations"
            ))
        }
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::constants::DEFAULT_UNIVERSE_DOMAIN;
    use crate::credentials::EntityTag;
    use crate::credentials::tests::{
        MockCredentials, get_access_boundary_from_headers, get_mock_retry_throttler,
        get_token_from_headers,
    };
    use crate::errors::CredentialsError;
    use http::header::{AUTHORIZATION, HeaderValue};
    use http::{Extensions, HeaderMap};
    use httptest::{Expectation, Server, cycle, matchers::*, responders::*};
    use serde_json::json;
    use serial_test::parallel;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use test_case::test_case;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    type TestResult = anyhow::Result<()>;

    #[derive(Debug)]
    struct FixedFullJitterBackoff;

    impl BackoffPolicy for FixedFullJitterBackoff {
        fn on_failure(&self, state: &RetryState) -> std::time::Duration {
            base_cooldown(state.attempt_count) / 2
        }
    }

    fn deterministic_cooldown_policy() -> CooldownPolicy {
        CooldownPolicy {
            initial: INITIAL_COOLDOWN,
            max: MAX_COOLDOWN,
            jitter: Arc::new(FixedFullJitterBackoff),
        }
    }

    fn test_access_token() -> AccessToken {
        AccessToken {
            token: "test-token".to_string(),
        }
    }

    // Used by tests in other modules.
    mockall::mock! {
        #[derive(Debug)]
        pub AccessBoundaryProvider { }

        #[async_trait::async_trait]
        impl AccessBoundaryProvider for AccessBoundaryProvider {
            async fn fetch_access_boundary(&self) -> Result<AccessBoundaryFetch>;
        }
    }

    impl AccessBoundary {
        fn new_with_mock_provider<T>(provider: T) -> Self
        where
            T: AccessBoundaryProvider + 'static,
        {
            Self::new_enabled(provider)
        }

        fn new_with_mock_provider_and_cooldown<T>(provider: T, cooldown: CooldownPolicy) -> Self
        where
            T: AccessBoundaryProvider + 'static,
        {
            Self::new_enabled_with_cooldown(provider, cooldown)
        }

        fn header_value(&self) -> Option<HeaderValue> {
            let (val, _) = self.latest_header_value_and_entity_tag();
            val
        }

        fn rx_header(&self) -> Option<watch::Receiver<Option<BoundaryValue>>> {
            match self {
                Self::Enabled { state, .. } => {
                    let guard = state.lock().unwrap_or_else(|e| e.into_inner());
                    match &*guard {
                        RefreshState::Running(handle) => Some(handle.rx_header.clone()),
                        RefreshState::Idle | RefreshState::Disabled => None,
                    }
                }
                Self::Static { rx_header, .. } => Some(rx_header.clone()),
            }
        }

        fn is_disabled(&self) -> bool {
            match self {
                Self::Enabled { state, .. } => matches!(
                    &*state.lock().unwrap_or_else(|e| e.into_inner()),
                    RefreshState::Disabled
                ),
                Self::Static { .. } => false,
            }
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
    #[test_case("//iam.googleapis.com/projects/p1/locations/us-east1/workloadIdentityPools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/projects/p1/locations/us-east1/workloadIdentityPools/pool1/allowedLocations"), None; "workload_regional_location")]
    #[test_case("//iam.googleapis.com/locations/eu/workforcePools/pool1/providers/prov1", Some("https://iamcredentials.googleapis.com/v1/locations/eu/workforcePools/pool1/allowedLocations"), None; "workforce_regional_location")]
    #[test_case("projects/p1/locations//workloadIdentityPools/pool1/providers/prov1", None, None; "workload_empty_location_fails")]
    #[test_case("locations//workforcePools/pool1/providers/prov1", None, None; "workforce_empty_location_fails")]
    #[test_case("projects/p1/locations/../workloadIdentityPools/pool1/providers/prov1", None, None; "workload_dot_dot_location_fails")]
    #[test_case("projects/../locations/global/workloadIdentityPools/pool1/providers/prov1", None, None; "workload_dot_dot_project_fails")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/../providers/prov1", None, None; "workload_dot_dot_pool_fails")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/pool1/providers/..", None, None; "workload_dot_dot_provider_fails")]
    #[test_case("locations/./workforcePools/pool1/providers/prov1", None, None; "workforce_dot_location_fails")]
    #[test_case("projects/p1/locations/global?x=1/workloadIdentityPools/pool1/providers/prov1", None, None; "workload_query_in_location_fails")]
    #[test_case("locations/global/workforcePools/pool1#frag/providers/prov1", None, None; "workforce_fragment_in_pool_fails")]
    #[test_case("projects/p1/locations/us east1/workloadIdentityPools/pool1/providers/prov1", None, None; "workload_whitespace_in_location_fails")]
    #[test_case("locations/global/workforcePools/pool1/providers/prov\\1", None, None; "workforce_backslash_in_provider_fails")]
    #[test_case("projects/p1/locations/global/workloadIdentityPools/pool\n1/providers/prov1", None, None; "workload_control_char_in_pool_fails")]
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
        mock.expect_access_token()
            .returning(|| Ok(test_access_token()));
        mock.expect_universe_domain()
            .returning(|| Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string()));

        let url = server.url("/allowedLocations").to_string();

        let creds = CredentialsWithAccessBoundary::new(mock, url);

        // First headers() triggers the lazy background fetch and returns immediately.
        let cached_headers = creds.headers(Extensions::new()).await?;
        assert!(get_token_from_headers(cached_headers).is_some());

        // Wait for the background task to fetch the access boundary.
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
                "/v1/projects/-/serviceAccounts/some-sa@my-project.iam.gserviceaccount.com/allowedLocations",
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
                .respond_with(mds_status(200).body("some-sa@my-project.iam.gserviceaccount.com\n")),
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
        mock.expect_access_token()
            .returning(|| Ok(test_access_token()));
        mock.expect_universe_domain()
            .returning(|| Some(crate::constants::DEFAULT_UNIVERSE_DOMAIN.to_string()));

        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let mds_client = MDSClient::new(Some(endpoint.clone()));

        let creds = CredentialsWithAccessBoundary::new_for_mds(mock, mds_client, Some(endpoint));

        // First headers() triggers the lazy background fetch and returns immediately.
        let cached_headers = creds.headers(Extensions::new()).await?;
        assert!(get_token_from_headers(cached_headers).is_some());

        // Wait for the background task to fetch the access boundary.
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
        mock.expect_access_token()
            .times(1)
            .returning(|| Ok(test_access_token()));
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
        mock.expect_access_token()
            .times(1)
            .returning(|| Ok(test_access_token()));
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
        mock.expect_access_token()
            .returning(|| Ok(test_access_token()));

        let url = server.url("/allowedLocations").to_string();
        let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
        client.retry_policy = Arc::new(AccessBoundaryRetryPolicy.with_attempt_limit(3));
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
        mock.expect_access_token()
            .return_once(|| Ok(test_access_token()));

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
        let creds = CredentialsWithAccessBoundary::new_no_op(mock);
        assert!(creds.is_no_op());
        assert!(!creds.has_refresh_task());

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
        let access_boundary = AccessBoundary::Static {
            rx_header,
            no_boundary_tag: EntityTag::new(),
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
            .return_once(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x123",
                ))))
            });

        let (tx, rx) = watch::channel(None);

        tokio::spawn(async move {
            refresh_task(
                Arc::new(mock_provider),
                tx,
                deterministic_cooldown_policy(),
                Weak::new(),
            )
            .await;
        });

        // allow task to start and fail the first request
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;

        let val = rx.borrow().clone();
        assert!(val.is_none(), "should be None on startup/error: {val:?}");

        // advance 15 minutes (1st cooldown), next call fails
        tokio::time::advance(INITIAL_COOLDOWN).await;
        tokio::task::yield_now().await;

        let val = rx.borrow().clone();
        assert!(
            val.is_none(),
            "should still be None after second error: {val:?}"
        );

        // advance 30 minutes (2nd exponential cooldown), third call succeeds
        tokio::time::advance(INITIAL_COOLDOWN * 2).await;
        tokio::task::yield_now().await;

        let val = rx.borrow().clone();
        let val = val.as_ref().and_then(|v| v.value.as_ref().map(|(h, _)| h));
        assert_eq!(val, Some(&HeaderValue::from_static("0x123")), "{val:?}");
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn expired_access_boundary_returns_none() {
        let (tx, rx_header) = watch::channel(None);
        let access_boundary = AccessBoundary::Static {
            rx_header,
            no_boundary_tag: EntityTag::new(),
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
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "old-value",
                ))))
            });

        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "new-value",
                ))))
            });

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        // Trigger lazy refresh task and allow it to complete the first request.
        assert!(access_boundary.header_value().is_none());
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
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x123",
                ))))
            });
        mock_boundary
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x321",
                ))))
            });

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
        mock.expect_access_token()
            .returning(|| Ok(test_access_token()));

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

        let creds = CredentialsWithAccessBoundary::new(mock, "http://localhost".to_string());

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

        let provider = MDSAccessBoundaryProvider::new(Arc::downgrade(&mock), mds_client, None);

        let val = provider.fetch_access_boundary().await?;
        assert_eq!(
            val,
            AccessBoundaryFetch::Disabled,
            "Expected Disabled for non-default universe domain: {val:?}"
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
            .respond_with(
                crate::mds::test_helpers::mds_status(200)
                    .body("sa@my-project.iam.gserviceaccount.com"),
            ),
        );
        server.expect(
            Expectation::matching(request::path(
                "/v1/projects/-/serviceAccounts/sa@my-project.iam.gserviceaccount.com/allowedLocations",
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
        mock.expect_access_token()
            .returning(|| Ok(test_access_token()));
        let mock = Arc::new(mock);

        let iam_provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            url: server.url_str("/allowedLocations"),
            http_client: LazyClient::new(),
        };
        assert_eq!(
            iam_provider.fetch_access_boundary().await?,
            AccessBoundaryFetch::Value(Some(HeaderValue::from_static("0x1")))
        );

        let base = format!("http://{}", server.addr());
        let mds_provider = MDSAccessBoundaryProvider::new(
            Arc::downgrade(&mock),
            MDSClient::new(Some(base.clone())),
            Some(base),
        );
        assert_eq!(
            mds_provider.fetch_access_boundary().await?,
            AccessBoundaryFetch::Value(Some(HeaderValue::from_static("0x2")))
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

        let mds_provider = MDSAccessBoundaryProvider::new(
            Arc::downgrade(&creds),
            MDSClient::new(Some("http://127.0.0.1:1".to_string())),
            None,
        );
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
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x123",
                ))))
            });

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        // Trigger the lazy refresh task.
        assert!(access_boundary.header_value().is_none());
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
            let provider = MDSAccessBoundaryProvider::new(weak_creds, MDSClient::new(None), None);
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
                    .respond_with(
                        mds_status(200).body("some-sa@my-project.iam.gserviceaccount.com"),
                    ),
            );
            "/v1/projects/-/serviceAccounts/some-sa@my-project.iam.gserviceaccount.com/allowedLocations"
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
        mock.expect_access_token().returning(move || {
            let _keep_alive = &sentinel;
            Ok(test_access_token())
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
            CredentialsWithAccessBoundary::new(mock, url)
        };
        let _ = creds.headers(Extensions::new()).await?;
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
        let url = server
            .url("/v1/projects/-/serviceAccounts/test@example.com/allowedLocations")
            .to_string();
        let Err(err) = fetch_access_boundary_call(&client, &url, test_access_token()).await else {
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
        let access_boundary = AccessBoundary::Static {
            rx_header,
            no_boundary_tag: no_boundary_tag.clone(),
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

        let fetch_result = Arc::new(std::sync::Mutex::new(Ok(AccessBoundaryFetch::Value(Some(
            HeaderValue::from_static("0x123"),
        )))));
        let fetch_result_for_mock = fetch_result.clone();
        let mut mock_boundary = MockAccessBoundaryProvider::new();
        mock_boundary
            .expect_fetch_access_boundary()
            .returning(move || fetch_result_for_mock.lock().unwrap().clone());

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_boundary);
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

        let _ = creds.headers(Extensions::new()).await?;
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
        *fetch_result.lock().unwrap() = Ok(AccessBoundaryFetch::Value(Some(
            HeaderValue::from_static("0x123"),
        )));
        tokio::time::advance(MAX_COOLDOWN).await;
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
            mock.expect_access_token()
                .return_once(|| Ok(test_access_token()));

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
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x123",
                ))))
            });
        mock_boundary
            .expect_fetch_access_boundary()
            .returning(|| Err(errors::non_retryable_from_str("invalid whitespace value")));

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_boundary);
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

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

        // Let the first fetch fail on the invalid header value and enter cooldown.
        tokio::task::yield_now().await;

        // Cache must not be poisoned for subsequent calls.
        let mut ext = Extensions::new();
        ext.insert(tag1.clone());
        assert!(matches!(
            creds.headers(ext).await?,
            CacheableResource::NotModified
        ));

        // After cooldown, a valid fetch populates the boundary header.
        tokio::time::advance(INITIAL_COOLDOWN).await;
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
            .returning(|| Ok(AccessBoundaryFetch::Value(None)));
        mock_boundary
            .expect_fetch_access_boundary()
            .times(2)
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x123",
                ))))
            });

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
        let access_boundary = AccessBoundary::Static {
            rx_header,
            no_boundary_tag: EntityTag::new(),
        };
        let creds =
            CredentialsWithAccessBoundary::new_with_access_boundary(mock_creds, access_boundary);

        let err = creds
            .headers(Extensions::new())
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
                let access_boundary = AccessBoundary::Static {
                    rx_header,
                    no_boundary_tag: EntityTag::new(),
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
        let access_boundary = AccessBoundary::Static {
            rx_header,
            no_boundary_tag: EntityTag::new(),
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

    #[test]
    #[parallel]
    fn base_cooldown_progression_and_cap() {
        assert_eq!(base_cooldown(1), Duration::from_secs(15 * 60));
        assert_eq!(base_cooldown(2), Duration::from_secs(30 * 60));
        assert_eq!(base_cooldown(3), Duration::from_secs(60 * 60));
        assert_eq!(base_cooldown(4), Duration::from_secs(2 * 60 * 60));
        assert_eq!(base_cooldown(5), Duration::from_secs(4 * 60 * 60));
        assert_eq!(base_cooldown(6), Duration::from_secs(6 * 60 * 60));
        assert_eq!(base_cooldown(7), Duration::from_secs(6 * 60 * 60));
        assert_eq!(base_cooldown(u32::MAX), Duration::from_secs(6 * 60 * 60));
    }

    #[test]
    #[parallel]
    fn default_cooldown_policy_applies_bounded_jitter() {
        let policy = CooldownPolicy::default();
        for failure in 1..=7 {
            let base = base_cooldown(failure);
            let min = base / 2;
            let mut samples = Vec::with_capacity(64);
            for _ in 0..64 {
                let d = policy.next_delay(failure);
                assert!(
                    d >= min && d <= base,
                    "failure={failure}: delay {d:?} outside [{min:?}, {base:?}]"
                );
                samples.push(d);
            }
            let first = samples[0];
            assert!(
                samples.iter().any(|&s| s != first),
                "failure={failure}: expected jittered cooldown samples to vary"
            );
        }
    }

    #[test]
    #[parallel]
    fn access_boundary_retry_policy_classification() {
        let policy = AccessBoundaryRetryPolicy;
        let idempotent = RetryState::new(true);
        let non_idempotent = RetryState::new(false);

        for code in [500, 502, 503, 504] {
            let err = GaxError::http(code, HeaderMap::new(), Bytes::new());
            assert!(
                policy.on_error(&idempotent, err).is_continue(),
                "HTTP {code} should be retried"
            );
        }
        for code in [301, 302, 400, 401, 403, 404, 408, 429, 501, 505] {
            let err = GaxError::http(code, HeaderMap::new(), Bytes::new());
            assert!(
                policy.on_error(&idempotent, err).is_permanent(),
                "HTTP {code} must not be retried"
            );
        }

        assert!(
            policy
                .on_error(&idempotent, GaxError::timeout("timed out"))
                .is_continue()
        );
        assert!(
            policy
                .on_error(&idempotent, GaxError::io("reset"))
                .is_continue()
        );
        assert!(
            policy
                .on_error(&idempotent, GaxError::connect("refused"))
                .is_continue()
        );
        assert!(
            policy
                .on_error(
                    &idempotent,
                    GaxError::authentication(CredentialsError::from_msg(true, "transient")),
                )
                .is_continue()
        );
        assert!(
            policy
                .on_error(
                    &idempotent,
                    GaxError::authentication(CredentialsError::from_msg(false, "permanent")),
                )
                .is_permanent()
        );
        assert!(
            policy
                .on_error(&idempotent, GaxError::deser("bad json"))
                .is_permanent()
        );
        assert!(
            policy
                .on_error(&idempotent, GaxError::binding("bad url"))
                .is_permanent()
        );
        assert!(
            policy
                .on_error(
                    &non_idempotent,
                    GaxError::http(503, HeaderMap::new(), Bytes::new()),
                )
                .is_permanent()
        );
    }

    #[tokio::test]
    #[parallel]
    async fn fetch_retries_retryable_5xx_statuses() -> TestResult {
        for status in [500, 502, 503, 504] {
            let server = Server::run();
            server.expect(
                Expectation::matching(request::method_path("GET", "/allowedLocations"))
                    .times(3)
                    .respond_with(cycle![
                        status_code(status).body("retryable error"),
                        status_code(status).body("retryable error"),
                        json_encoded(json!({
                            "encodedLocations": "0x123",
                            "locations": ["us-east1"]
                        }))
                    ]),
            );

            let mut mock = MockCredentials::new();
            mock.expect_access_token()
                .returning(|| Ok(test_access_token()));

            let url = server.url("/allowedLocations").to_string();
            let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
            client.backoff_policy = Arc::new(test_backoff_policy());
            client.retry_throttler = Arc::new(std::sync::Mutex::new(get_mock_retry_throttler()));

            let val = client.fetch().await?;
            assert_eq!(val, HeaderValue::from_static("0x123"), "HTTP {status}");
        }
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn fetch_never_retries_non_retryable_statuses() {
        for status in [302, 400, 401, 403, 404, 429] {
            let server = Server::run();
            let responder = if status == 302 {
                status_code(302)
                    .insert_header("Location", server.url("/redirected").to_string())
                    .body("redirect")
            } else {
                status_code(status).body("client error")
            };
            server.expect(
                Expectation::matching(request::method_path("GET", "/allowedLocations"))
                    .times(1)
                    .respond_with(responder),
            );

            let mut mock = MockCredentials::new();
            mock.expect_access_token()
                .times(1)
                .returning(|| Ok(test_access_token()));

            let url = server.url("/allowedLocations").to_string();
            let mut client = AccessBoundaryClient::new(Arc::new(mock), url);
            client.backoff_policy = Arc::new(test_backoff_policy());
            client.retry_throttler = Arc::new(std::sync::Mutex::new(get_mock_retry_throttler()));

            let err = client.fetch().await.unwrap_err();
            assert!(!err.is_transient(), "HTTP {status}: {err:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn fetch_includes_credential_token_fetch_in_timeout_budget() {
        #[derive(Debug)]
        struct SlowTokenCredentials {
            calls: Arc<AtomicUsize>,
        }

        impl CredentialsProvider for SlowTokenCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                unreachable!()
            }

            async fn universe_domain(&self) -> Option<String> {
                None
            }
        }

        impl AccessTokenCredentialsProvider for SlowTokenCredentials {
            async fn access_token(&self) -> Result<AccessToken> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                sleep(Duration::from_secs(300)).await;
                unreachable!("should time out before slow token fetch completes")
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let creds = Arc::new(SlowTokenCredentials {
            calls: calls.clone(),
        });

        let mut client =
            AccessBoundaryClient::new(creds, "http://127.0.0.1:1/allowedLocations".to_string());
        client.backoff_policy = Arc::new(test_backoff_policy());
        client.retry_throttler = Arc::new(std::sync::Mutex::new(get_mock_retry_throttler()));

        let start = Instant::now();
        let err = client.fetch().await.unwrap_err();
        let elapsed = start.elapsed();

        assert!(err.is_transient(), "{err:?}");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            6,
            "expected 6 attempts of {ATTEMPT_TIMEOUT:?} within {FETCH_TIMEOUT:?} budget"
        );
        assert_eq!(
            elapsed, FETCH_TIMEOUT,
            "slow token fetch must be bounded by the {FETCH_TIMEOUT:?} lookup budget"
        );
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn soft_refresh_failure_serves_cached_header_until_hard_expiry() {
        let mut seq = mockall::Sequence::new();
        let mut mock_provider = MockAccessBoundaryProvider::new();

        // t = 0: initial fetch succeeds.
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x111",
                ))))
            });
        // t = 5h, 5h15m, 5h45m: soft refresh and first two cooldown retries fail.
        mock_provider
            .expect_fetch_access_boundary()
            .times(3)
            .in_sequence(&mut seq)
            .returning(|| Err(CredentialsError::from_msg(true, "iam unavailable")));
        // t = 6h45m: recovery succeeds.
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x222",
                ))))
            });

        let access_boundary = AccessBoundary::new_with_mock_provider_and_cooldown(
            mock_provider,
            deterministic_cooldown_policy(),
        );

        assert!(access_boundary.header_value().is_none());
        tokio::task::yield_now().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x111"))
        );

        // t = 5h: soft refresh fails; cached header stays valid.
        tokio::time::advance(DEFAULT_TTL - REFRESH_SLACK).await;
        tokio::task::yield_now().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x111"))
        );

        // t = 5h15m: 1st cooldown retry fails; cached header stays valid.
        tokio::time::advance(INITIAL_COOLDOWN).await;
        tokio::task::yield_now().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x111"))
        );

        // t = 5h45m: 2nd cooldown retry fails; cached header stays valid until 6h hard expiry.
        tokio::time::advance(INITIAL_COOLDOWN * 2).await;
        tokio::task::yield_now().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x111"))
        );

        // t = 6h: past hard expiry; fails open.
        tokio::time::advance(Duration::from_secs(15 * 60)).await;
        tokio::task::yield_now().await;
        assert!(access_boundary.header_value().is_none());

        // t = 6h45m: 3rd cooldown (1h after 5h45m) recovers.
        tokio::time::advance(Duration::from_secs(45 * 60)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x222"))
        );
    }

    async fn read_http_request_headers(stream: &mut tokio::net::TcpStream) -> bool {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 256];
        loop {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return false,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        return true;
                    }
                }
            }
        }
    }

    #[tokio::test]
    #[parallel]
    async fn provider_lazily_initializes_and_reuses_http_client() -> TestResult {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_server = accepted.clone();

        let server_task = tokio::spawn(async move {
            let bodies = [
                r#"{"encodedLocations":"0x111","locations":["us-east1"]}"#,
                r#"{"encodedLocations":"0x222","locations":["us-east1"]}"#,
            ];
            let mut served = 0;
            while served < bodies.len() {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                accepted_server.fetch_add(1, Ordering::SeqCst);
                while served < bodies.len() {
                    if !read_http_request_headers(&mut stream).await {
                        break;
                    }
                    let body = bodies[served];
                    served += 1;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    if stream.write_all(resp.as_bytes()).await.is_err()
                        || stream.flush().await.is_err()
                    {
                        break;
                    }
                }
            }
        });

        let mut mock = MockCredentials::new();
        mock.expect_access_token()
            .returning(|| Ok(test_access_token()));
        mock.expect_universe_domain()
            .returning(|| Some(DEFAULT_UNIVERSE_DOMAIN.to_string()));
        let mock = Arc::new(mock);

        let provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            url: format!("http://{addr}/allowedLocations"),
            http_client: LazyClient::with_timeout(FETCH_TIMEOUT),
        };

        assert!(
            !provider.http_client.is_initialized(),
            "HTTP client must be initialized lazily on first lookup"
        );

        let first = provider.fetch_access_boundary().await?;
        assert_eq!(
            first,
            AccessBoundaryFetch::Value(Some(HeaderValue::from_static("0x111")))
        );
        assert!(provider.http_client.is_initialized());

        let second = provider.fetch_access_boundary().await?;
        assert_eq!(
            second,
            AccessBoundaryFetch::Value(Some(HeaderValue::from_static("0x222")))
        );

        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "reused reqwest::Client should pool and reuse the keep-alive TCP connection"
        );

        let _ = server_task.await;
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_mds_provider_non_sa_email_permanently_disabled() -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_status;

        for email in [
            "user@gmail.com",
            "principal://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/subject/s",
            "not-an-email",
            "",
            "../evil@foo.gserviceaccount.com",
        ] {
            let server = Server::run();
            server.expect(
                Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                    .times(1)
                    .respond_with(mds_status(200).body(email)),
            );

            let mut mock = MockCredentials::new();
            mock.expect_headers().times(0);
            mock.expect_access_token().times(0);
            mock.expect_universe_domain()
                .returning(|| Some(DEFAULT_UNIVERSE_DOMAIN.to_string()));
            let mock = Arc::new(mock);

            let endpoint = server
                .url("/")
                .to_string()
                .trim_end_matches('/')
                .to_string();
            let provider = MDSAccessBoundaryProvider::new(
                Arc::downgrade(&mock),
                MDSClient::new(Some(endpoint.clone())),
                Some(endpoint),
            );

            assert_eq!(
                provider.fetch_access_boundary().await?,
                AccessBoundaryFetch::Disabled,
                "email={email:?}"
            );
            // Second call must stay disabled without hitting MDS /email or IAM again.
            assert_eq!(
                provider.fetch_access_boundary().await?,
                AccessBoundaryFetch::Disabled,
                "email={email:?}"
            );
        }

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn test_refresh_task_exits_permanently_when_disabled() {
        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);

        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .return_once(move || {
                let _keep_alive = &sentinel;
                Ok(AccessBoundaryFetch::Disabled)
            });

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        assert!(access_boundary.header_value().is_none());
        tokio::task::yield_now().await;
        assert!(access_boundary.header_value().is_none());
        assert!(access_boundary.is_disabled());
        assert!(
            weak_sentinel.upgrade().is_none(),
            "refresh task should exit and drop its provider when permanently disabled"
        );

        // Advancing well past cooldown and TTL must not trigger another fetch (.times(1)).
        tokio::time::advance(Duration::from_secs(24 * 60 * 60)).await;
        tokio::task::yield_now().await;
        assert!(access_boundary.header_value().is_none());
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn test_mds_credentials_non_sa_permanently_disables_rab() -> TestResult {
        use crate::mds::MDS_DEFAULT_URI;
        use crate::mds::test_helpers::mds_status;

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                .times(1)
                .respond_with(mds_status(200).body("user@gmail.com")),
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
        mock.expect_access_token().times(0);
        mock.expect_universe_domain()
            .returning(|| Some(DEFAULT_UNIVERSE_DOMAIN.to_string()));

        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let mds_client = MDSClient::new(Some(endpoint.clone()));
        let creds = CredentialsWithAccessBoundary::new_for_mds(mock, mds_client, Some(endpoint));

        // First headers() triggers the lazy refresh task; wait_for_boundary completes once it exits on Disabled.
        let _ = creds.headers(Extensions::new()).await?;
        creds.wait_for_boundary().await;

        let cached_headers = creds.headers(Extensions::new()).await?;
        let token = get_token_from_headers(cached_headers.clone());
        assert_eq!(token.as_deref(), Some("test-token"));
        let access_boundary = get_access_boundary_from_headers(cached_headers);
        assert!(access_boundary.is_none(), "{access_boundary:?}");

        Ok(())
    }

    #[test]
    #[parallel]
    fn futures_are_send() {
        fn assert_send<F: Future + Send>(_: F) {}

        let mock = Arc::new(MockCredentials::new());
        let client = AccessBoundaryClient::new(
            mock.clone(),
            "http://localhost/allowedLocations".to_string(),
        );
        assert_send(client.fetch());

        let (tx, _rx) = watch::channel(None);
        let provider = Arc::new(IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&mock),
            url: "http://localhost/allowedLocations".to_string(),
            http_client: LazyClient::with_timeout(FETCH_TIMEOUT),
        });
        assert_send(refresh_task(
            provider,
            tx,
            CooldownPolicy::default(),
            Weak::new(),
        ));
    }

    #[tokio::test]
    #[parallel]
    async fn test_access_boundary_providers_skip_when_universe_domain_is_none() -> TestResult {
        #[derive(Debug)]
        struct NoUniverseCredentials;

        impl CredentialsProvider for NoUniverseCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                unreachable!()
            }

            async fn try_universe_domain(&self) -> Result<Option<String>> {
                Ok(None)
            }
        }

        impl AccessTokenCredentialsProvider for NoUniverseCredentials {
            async fn access_token(&self) -> Result<AccessToken> {
                unreachable!()
            }
        }

        let server = Server::run();
        server.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(500)),
        );
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();

        let creds = Arc::new(NoUniverseCredentials);

        let iam_provider = IAMAccessBoundaryProvider {
            credentials: Arc::downgrade(&creds),
            url: server.url("/allowedLocations").to_string(),
            http_client: LazyClient::with_timeout(FETCH_TIMEOUT),
        };
        assert_eq!(
            iam_provider.fetch_access_boundary().await?,
            AccessBoundaryFetch::Disabled
        );

        let mds_provider = MDSAccessBoundaryProvider::new(
            Arc::downgrade(&creds),
            MDSClient::new(Some(endpoint.clone())),
            Some(endpoint),
        );
        assert_eq!(
            mds_provider.fetch_access_boundary().await?,
            AccessBoundaryFetch::Disabled
        );

        Ok(())
    }

    #[test]
    #[parallel]
    fn access_boundary_works_without_tokio_runtime() {
        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider.expect_fetch_access_boundary().times(0);

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);
        assert!(access_boundary.header_value().is_none());
        drop(access_boundary);
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn access_boundary_does_not_fetch_eagerly_and_drops_unused_provider() {
        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);

        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(0)
            .returning(move || {
                let _keep_alive = &sentinel;
                unreachable!("fetch_access_boundary should not be called eagerly")
            });

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);
        tokio::task::yield_now().await;
        tokio::time::advance(2 * DEFAULT_TTL).await;
        tokio::task::yield_now().await;
        assert!(weak_sentinel.upgrade().is_some());

        drop(access_boundary);
        assert!(
            weak_sentinel.upgrade().is_none(),
            "dropping unused AccessBoundary should release provider immediately"
        );
    }

    #[tokio::test]
    #[parallel]
    async fn access_boundary_cold_start_does_not_block_on_slow_provider() {
        #[derive(Debug)]
        struct BlockingProvider {
            started: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
        }

        #[async_trait::async_trait]
        impl AccessBoundaryProvider for BlockingProvider {
            async fn fetch_access_boundary(&self) -> Result<AccessBoundaryFetch> {
                self.started.notify_one();
                self.release.notified().await;
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0xabc",
                ))))
            }
        }

        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let access_boundary = AccessBoundary::new_with_mock_provider(BlockingProvider {
            started: started.clone(),
            release: release.clone(),
        });

        assert!(access_boundary.header_value().is_none());
        started.notified().await;
        assert!(access_boundary.header_value().is_none());

        release.notify_one();
        let mut rx = access_boundary.rx_header().unwrap();
        let _ = rx.changed().await;
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0xabc"))
        );
    }

    #[test]
    #[parallel]
    fn access_boundary_respawns_after_runtime_drop() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();

        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(2)
            .returning(move || {
                let n = calls_clone.fetch_add(1, Ordering::SeqCst);
                let val = HeaderValue::from_str(&format!("0x{}", n + 1)).unwrap();
                Ok(AccessBoundaryFetch::Value(Some(val)))
            });

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt1.block_on(async {
            assert!(access_boundary.header_value().is_none());
            let mut rx = access_boundary.rx_header().unwrap();
            let _ = rx.changed().await;
            assert_eq!(
                access_boundary.header_value(),
                Some(HeaderValue::from_static("0x1"))
            );
        });
        drop(rt1);

        // Outside a runtime, the previous valid cached boundary is preserved.
        assert_eq!(
            access_boundary.header_value(),
            Some(HeaderValue::from_static("0x1"))
        );

        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt2.block_on(async {
            // Calling inside a new runtime respawns the task while serving the valid cached value.
            assert_eq!(
                access_boundary.header_value(),
                Some(HeaderValue::from_static("0x1"))
            );
            let mut rx = access_boundary.rx_header().unwrap();
            let _ = rx.changed().await;
            assert_eq!(
                access_boundary.header_value(),
                Some(HeaderValue::from_static("0x2"))
            );
        });
    }

    #[tokio::test]
    #[parallel]
    async fn access_boundary_disabled_does_not_respawn() {
        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .returning(|| Ok(AccessBoundaryFetch::Disabled));

        let access_boundary = AccessBoundary::new_with_mock_provider(mock_provider);

        // First call starts the task.
        assert!(access_boundary.header_value().is_none());
        if let Some(mut rx) = access_boundary.rx_header() {
            let _ = rx.changed().await;
        }
        assert!(access_boundary.is_disabled());

        // Subsequent calls return None without respawning (enforced by .times(1)).
        assert!(access_boundary.header_value().is_none());
        tokio::task::yield_now().await;
        assert!(access_boundary.header_value().is_none());
        assert!(access_boundary.is_disabled());
    }

    #[test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    fn builders_succeed_without_tokio_runtime() -> TestResult {
        use crate::credentials::tests::PKCS8_PK;
        use crate::credentials::{
            external_account, external_account_authorized_user, impersonated, mds, service_account,
        };

        let sa_key = json!({
            "type": "service_account",
            "client_email": "sa@project.iam.gserviceaccount.com",
            "private_key_id": "key-id",
            "private_key": PKCS8_PK.as_str(),
            "project_id": "project",
        });
        let _ = service_account::Builder::new(sa_key.clone()).build()?;
        let _ = service_account::Builder::new(sa_key.clone()).build_access_token_credentials()?;
        let _ = service_account::Builder::new(sa_key).build_signer()?;

        let ea_config = json!({
            "type": "external_account",
            "audience": "//iam.googleapis.com/projects/p/locations/global/workloadIdentityPools/pool/providers/prov",
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_url": "https://sts.googleapis.com/v1/token",
            "credential_source": { "file": "/nonexistent" }
        });
        let _ = external_account::Builder::new(ea_config.clone()).build()?;
        let _ = external_account::Builder::new(ea_config).build_access_token_credentials()?;

        let eaau_config = json!({
            "type": "external_account_authorized_user",
            "audience": "//iam.googleapis.com/locations/global/workforcePools/pool/providers/prov",
            "client_id": "client-id",
            "client_secret": "client-secret",
            "refresh_token": "refresh-token",
        });
        let _ = external_account_authorized_user::Builder::new(eaau_config.clone()).build()?;
        let _ = external_account_authorized_user::Builder::new(eaau_config)
            .build_access_token_credentials()?;

        let imp_config = json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@project.iam.gserviceaccount.com:generateAccessToken",
            "source_credentials": {
                "type": "authorized_user",
                "client_id": "client-id",
                "client_secret": "client-secret",
                "refresh_token": "refresh-token",
            },
        });
        let _ = impersonated::Builder::new(imp_config.clone()).build()?;
        let _ = impersonated::Builder::new(imp_config.clone()).build_access_token_credentials()?;
        let _ = impersonated::Builder::new(imp_config).build_signer()?;

        let _ = mds::Builder::default().build()?;
        let _ = mds::Builder::default().build_access_token_credentials()?;
        let _ = mds::Builder::default().build_signer()?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn access_token_does_not_trigger_access_boundary_lookup() -> TestResult {
        use crate::mds::{MDS_DEFAULT_URI, MDS_UNIVERSE_DOMAIN_URI};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/allowedLocations"))
                .times(0)
                .respond_with(status_code(500)),
        );
        server.expect(
            Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                .times(0)
                .respond_with(status_code(500)),
        );
        server.expect(
            Expectation::matching(request::path(MDS_UNIVERSE_DOMAIN_URI))
                .times(0)
                .respond_with(status_code(500)),
        );

        let mut mock_iam = MockCredentials::new();
        mock_iam.expect_access_token().times(1).returning(|| {
            Ok(AccessToken {
                token: "iam-token".to_string(),
            })
        });
        let iam_creds = CredentialsWithAccessBoundary::new(
            mock_iam,
            server.url("/allowedLocations").to_string(),
        );
        let token = iam_creds.access_token().await?;
        assert_eq!(token.token, "iam-token");

        let mut mock_mds = MockCredentials::new();
        mock_mds.expect_access_token().times(1).returning(|| {
            Ok(AccessToken {
                token: "mds-token".to_string(),
            })
        });
        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let mds_creds = CredentialsWithAccessBoundary::new_for_mds(
            mock_mds,
            MDSClient::new(Some(endpoint.clone())),
            Some(endpoint),
        );
        let token = mds_creds.access_token().await?;
        assert_eq!(token.token, "mds-token");

        tokio::task::yield_now().await;
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    #[cfg(google_cloud_unstable_trust_boundaries)]
    async fn mds_universe_domain_check_before_headers_does_not_trigger_rab() -> TestResult {
        use crate::credentials::mds;
        use crate::mds::test_helpers::mds_status;
        use crate::mds::{MDS_DEFAULT_URI, MDS_UNIVERSE_DOMAIN_URI};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(MDS_UNIVERSE_DOMAIN_URI))
                .times(1)
                .respond_with(mds_status(404)),
        );
        server.expect(
            Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/token")))
                .times(0)
                .respond_with(status_code(500)),
        );
        server.expect(
            Expectation::matching(request::path(format!("{MDS_DEFAULT_URI}/email")))
                .times(0)
                .respond_with(status_code(500)),
        );

        let endpoint = server
            .url("/")
            .to_string()
            .trim_end_matches('/')
            .to_string();
        let creds = mds::Builder::default().with_endpoint(endpoint).build()?;
        let ud = creds.try_universe_domain().await?;
        assert_eq!(ud.as_deref(), Some(DEFAULT_UNIVERSE_DOMAIN));

        tokio::task::yield_now().await;
        drop(creds);
        Ok(())
    }

    #[test_case("storage.googleapis.com", true; "global service")]
    #[test_case("www.googleapis.com", true; "www global")]
    #[test_case("private.googleapis.com", true; "vpc-sc private")]
    #[test_case("restricted.googleapis.com", true; "vpc-sc restricted")]
    #[test_case("storage-myep.p.googleapis.com", true; "psc endpoint")]
    #[test_case("us-central1-pubsub.googleapis.com", true; "locational endpoint")]
    #[test_case("storage.mtls.googleapis.com", true; "global mtls")]
    #[test_case("storage.sandbox.googleapis.com", true; "global sandbox")]
    #[test_case("storage.mtls.sandbox.googleapis.com", true; "global mtls sandbox")]
    #[test_case("replication.googleapis.com", true; "service name containing rep")]
    #[test_case("STORAGE.GOOGLEAPIS.COM", true; "uppercase global")]
    #[test_case("storage.googleapis.com:443", true; "global with port")]
    #[test_case("storage.googleapis.com.", true; "global with trailing dot")]
    #[test_case("https://storage.googleapis.com:443/v1/b", true; "global full url")]
    #[test_case("storage.us-central1.rep.googleapis.com", false; "regional rep")]
    #[test_case("storage.us-central1.rep.sandbox.googleapis.com", false; "regional rep sandbox")]
    #[test_case("storage.us-central1.rep.mtls.googleapis.com", false; "regional rep mtls")]
    #[test_case("storage.us-central1.rep.mtls.sandbox.googleapis.com", false; "regional rep mtls sandbox")]
    #[test_case("STORAGE.US-CENTRAL1.REP.GOOGLEAPIS.COM.:443", false; "regional uppercase dot port")]
    #[test_case("https://storage.us-central1.rep.googleapis.com/v1/b", false; "regional full url")]
    #[test_case("iam.googleapis.com", false; "iam")]
    #[test_case("iamcredentials.googleapis.com", false; "iamcredentials")]
    #[test_case("sts.googleapis.com", false; "sts")]
    #[test_case("IAM.GOOGLEAPIS.COM.:443", false; "iam uppercase dot port")]
    #[test_case("https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/a", false; "iamcredentials url")]
    #[test_case("iam.mtls.googleapis.com", false; "iam mtls")]
    #[test_case("iamcredentials.sandbox.googleapis.com", false; "iamcredentials sandbox")]
    #[test_case("sts.mtls.sandbox.googleapis.com", false; "sts mtls sandbox")]
    #[test_case("storage.my-tpc.com", false; "tpc domain")]
    #[test_case("localhost", false; "localhost")]
    #[test_case("http://localhost:8080", false; "localhost url")]
    #[test_case("127.0.0.1:8080", false; "ipv4")]
    #[test_case("[::1]:8080", false; "ipv6")]
    #[test_case("googleapis.com", false; "bare googleapis.com")]
    #[test_case(".googleapis.com", false; "leading dot")]
    #[test_case("storage.notgoogleapis.com", false; "missing dot boundary")]
    #[test_case("storage.googleapis.com.evil.com", false; "extra suffix")]
    #[test_case("storage.googleapis.com..", false; "double trailing dot")]
    #[test_case("storage..googleapis.com", false; "empty dns label")]
    #[test_case("https://user@storage.googleapis.com", false; "userinfo rejected")]
    #[test_case("storage.googleapis.com:abc", false; "invalid port")]
    #[test_case("", false; "empty host")]
    fn test_is_rab_eligible_host(host: &str, want: bool) {
        assert_eq!(is_rab_eligible_host(host), want, "host={host:?}");
    }

    #[test_case(None, true; "absent target endpoint defaults eligible")]
    #[test_case(Some(TargetEndpoint::new("storage.googleapis.com")), true; "endpoint only eligible")]
    #[test_case(Some(TargetEndpoint::new("private.googleapis.com").with_authority("storage.googleapis.com")), true; "vpc-sc to storage eligible")]
    #[test_case(Some(TargetEndpoint::new("private.googleapis.com").with_authority("iam.googleapis.com")), false; "vpc-sc to iam skipped")]
    #[test_case(Some(TargetEndpoint::new("private.googleapis.com").with_authority("iamcredentials.googleapis.com")), false; "vpc-sc to iamcredentials skipped")]
    #[test_case(Some(TargetEndpoint::new("private.googleapis.com").with_authority("sts.googleapis.com")), false; "vpc-sc to sts skipped")]
    #[test_case(Some(TargetEndpoint::new("storage.us-central1.rep.mtls.googleapis.com").with_authority("storage.googleapis.com")), false; "regional mtls endpoint with global authority skipped")]
    #[test_case(Some(TargetEndpoint::new("127.0.0.1").with_authority("storage.googleapis.com")), false; "non-googleapis endpoint with global authority skipped")]
    fn test_is_rab_eligible(target: Option<TargetEndpoint>, want: bool) {
        let mut extensions = Extensions::new();
        if let Some(target) = target {
            extensions.insert(target);
        }
        assert_eq!(
            is_rab_eligible(&extensions),
            want,
            "extensions={extensions:?}"
        );
    }

    #[test_case(TargetEndpoint::new("storage.us-central1.rep.googleapis.com"); "regional endpoint")]
    #[test_case(TargetEndpoint::new("storage.us-central1.rep.sandbox.googleapis.com"); "regional sandbox endpoint")]
    #[test_case(TargetEndpoint::new("storage.us-central1.rep.mtls.googleapis.com"); "regional mtls endpoint")]
    #[test_case(TargetEndpoint::new("storage.us-central1.rep.mtls.sandbox.googleapis.com"); "regional mtls sandbox endpoint")]
    #[test_case(TargetEndpoint::new("iam.googleapis.com"); "iam endpoint")]
    #[test_case(TargetEndpoint::new("iamcredentials.googleapis.com"); "iamcredentials endpoint")]
    #[test_case(TargetEndpoint::new("sts.googleapis.com"); "sts endpoint")]
    #[test_case(TargetEndpoint::new("private.googleapis.com").with_authority("iam.googleapis.com"); "vpc-sc iam endpoint")]
    #[test_case(TargetEndpoint::new("localhost:8080"); "emulator endpoint")]
    #[test_case(TargetEndpoint::new("storage.my-tpc.com"); "tpc endpoint")]
    #[tokio::test]
    async fn ineligible_target_skips_rab_lookup_and_injection(
        target: TargetEndpoint,
    ) -> TestResult {
        let mut mock_creds = MockCredentials::new();
        mock_creds.expect_headers().returning(|_extensions| {
            let headers = HeaderMap::from_iter([(
                AUTHORIZATION,
                HeaderValue::from_static("Bearer test-token"),
            )]);
            Ok(CacheableResource::New {
                entity_tag: EntityTag::new(),
                data: headers,
            })
        });

        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider.expect_fetch_access_boundary().times(0);

        let creds = CredentialsWithAccessBoundary::new_with_access_boundary(
            mock_creds,
            AccessBoundary::new_enabled(mock_provider),
        );

        let mut extensions = Extensions::new();
        extensions.insert(target);
        let headers = creds.headers(extensions).await?;
        tokio::task::yield_now().await;

        assert!(!creds.has_refresh_task());
        assert!(get_token_from_headers(headers.clone()).is_some());
        assert!(
            get_access_boundary_from_headers(headers).is_none(),
            "ineligible target must not inject x-allowed-locations"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    #[parallel]
    async fn mixed_eligible_and_ineligible_targets_gate_injection_and_etags() -> TestResult {
        let token_etag = EntityTag::new();
        let mut mock_creds = MockCredentials::new();
        mock_creds.expect_headers().returning(move |extensions| {
            let user_etag = extensions.get::<EntityTag>();
            if user_etag == Some(&token_etag) {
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

        let mut mock_provider = MockAccessBoundaryProvider::new();
        mock_provider
            .expect_fetch_access_boundary()
            .times(1)
            .return_once(|| {
                Ok(AccessBoundaryFetch::Value(Some(HeaderValue::from_static(
                    "0x123",
                ))))
            });

        let creds = CredentialsWithAccessBoundary::new_with_access_boundary(
            mock_creds,
            AccessBoundary::new_enabled(mock_provider),
        );

        // Calling an ineligible host first must not start the RAB lookup task.
        let mut regional_ext = Extensions::new();
        regional_ext.insert(TargetEndpoint::new(
            "storage.us-central1.rep.googleapis.com",
        ));
        let res = creds.headers(regional_ext).await?;
        tokio::task::yield_now().await;
        assert!(!creds.has_refresh_task());
        assert!(get_access_boundary_from_headers(res).is_none());

        // Calling an eligible host starts the background lookup lazily.
        let mut global_ext = Extensions::new();
        global_ext.insert(TargetEndpoint::new("storage.googleapis.com"));
        let _ = creds.headers(global_ext.clone()).await?;
        assert!(creds.has_refresh_task());
        creds.wait_for_boundary().await;

        let global_res = creds.headers(global_ext.clone()).await?;
        let global_etag = match &global_res {
            CacheableResource::New { entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => panic!("expected New"),
        };
        assert_eq!(
            get_access_boundary_from_headers(global_res).as_deref(),
            Some("0x123")
        );

        // Even after RAB is populated and when passing the eligible ETag, an
        // ineligible target must NOT return NotModified or inject RAB.
        let mut regional_with_global_tag = Extensions::new();
        regional_with_global_tag.insert(TargetEndpoint::new(
            "storage.us-central1.rep.googleapis.com",
        ));
        regional_with_global_tag.insert(global_etag);
        let regional_res = creds.headers(regional_with_global_tag).await?;
        let regional_etag = match &regional_res {
            CacheableResource::New { entity_tag, .. } => entity_tag.clone(),
            CacheableResource::NotModified => {
                panic!("ineligible host must not match eligible ETag")
            }
        };
        assert!(get_access_boundary_from_headers(regional_res).is_none());

        // Passing the ineligible ETag back to an eligible target must return
        // New headers with x-allowed-locations instead of NotModified.
        let mut global_with_regional_tag = global_ext;
        global_with_regional_tag.insert(regional_etag);
        let global_res = creds.headers(global_with_regional_tag).await?;
        assert_eq!(
            get_access_boundary_from_headers(global_res).as_deref(),
            Some("0x123")
        );

        // Absent TargetEndpoint remains eligible (backwards compatibility).
        let absent_res = creds.headers(Extensions::new()).await?;
        assert_eq!(
            get_access_boundary_from_headers(absent_res).as_deref(),
            Some("0x123")
        );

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
