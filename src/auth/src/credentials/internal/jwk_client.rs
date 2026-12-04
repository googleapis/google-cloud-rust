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

use crate::Result;
use crate::errors::CredentialsError;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_throttler::{AdaptiveThrottler, SharedRetryThrottler};
use jsonwebtoken::{
    Algorithm, AlgorithmFamily, DecodingKey,
    jwk::{Jwk, JwkSet, KeyAlgorithm, PublicKeyUse},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::{
    sync::{Mutex, OnceCell, RwLock},
    time::Instant,
};

const IAP_JWK_URL: &str = "https://www.gstatic.com/iap/verify/public_key-jwk";
const OAUTH2_JWK_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(3600);
const MAX_CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_UNKNOWN_KID_COOLDOWN: Duration = Duration::from_secs(60);
const DEFAULT_FAILURE_COOLDOWN: Duration = Duration::from_secs(5);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_RETRY_ATTEMPTS: u32 = 3;
const DEFAULT_RETRY_TIME_LIMIT: Duration = Duration::from_secs(30);
const MAX_JWKS_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug)]
struct CachedKey {
    key: DecodingKey,
    alg: Option<KeyAlgorithm>,
}

impl CachedKey {
    fn decoding_key(&self, alg: Algorithm) -> Result<DecodingKey> {
        if let Some(key_alg) = self.alg
            && key_alg != KeyAlgorithm::from(alg)
        {
            return Err(CredentialsError::from_msg(
                false,
                format!("JWK algorithm `{key_alg:?}` does not match token algorithm `{alg:?}`"),
            ));
        }
        Ok(self.key.clone())
    }
}

#[derive(Clone, Debug)]
struct CachedJwkSet {
    keys: HashMap<String, CachedKey>,
    expires_at: Instant,
    fetched_at: Instant,
}

#[derive(Clone, Debug)]
struct CachedFailure {
    failed_at: Instant,
    is_transient: bool,
    message: String,
}

#[derive(Clone, Debug, Default)]
struct UrlCacheState {
    jwk_set: Option<CachedJwkSet>,
    last_failure: Option<CachedFailure>,
}

enum CacheLookup {
    Hit(Result<DecodingKey>),
    ThrottledUnknownKid,
    FailureCooldown(CredentialsError),
    Miss,
}

#[derive(Clone, Debug)]
pub struct JwkClient {
    cache: Arc<RwLock<HashMap<String, UrlCacheState>>>, // JWKS URL -> Cached state
    refresh_locks: Arc<RwLock<HashMap<String, Arc<Mutex<()>>>>>, // JWKS URL -> Refresh lock
    http_client: Arc<OnceCell<reqwest::Client>>,
    ttl: Duration,
    unknown_kid_cooldown: Duration,
    failure_cooldown: Duration,
    connect_timeout: Duration,
    request_timeout: Duration,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
    retry_throttler: SharedRetryThrottler,
}

impl JwkClient {
    pub fn new() -> Self {
        let retry_policy = Aip194Strict
            .continue_on_too_many_requests()
            .continue_on_client_timeout()
            .with_attempt_limit(DEFAULT_RETRY_ATTEMPTS)
            .with_time_limit(DEFAULT_RETRY_TIME_LIMIT);
        Self {
            cache: Arc::new(RwLock::new(HashMap::new())),
            refresh_locks: Arc::new(RwLock::new(HashMap::new())),
            http_client: Arc::new(OnceCell::new()),
            ttl: DEFAULT_CACHE_TTL,
            unknown_kid_cooldown: DEFAULT_UNKNOWN_KID_COOLDOWN,
            failure_cooldown: DEFAULT_FAILURE_COOLDOWN,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(ExponentialBackoff::default()),
            retry_throttler: Arc::new(StdMutex::new(AdaptiveThrottler::default())),
        }
    }

    pub async fn get_or_load_cert(
        &self,
        key_id: &str,
        alg: Algorithm,
        jwks_url: Option<&str>,
    ) -> Result<DecodingKey> {
        let jwks_url = self.resolve_jwks_url(alg, jwks_url)?;

        // A read lock is shared, so concurrent lookups of cached keys don't wait for each other.
        match self.lookup_cached(&jwks_url, key_id, alg).await {
            CacheLookup::Hit(res) => return res,
            CacheLookup::ThrottledUnknownKid => return Err(missing_kid_error()),
            CacheLookup::FailureCooldown(err) => return Err(err),
            CacheLookup::Miss => {}
        }

        // Serialize refreshes per URL so distinct JWKS endpoints do not block each other while
        // concurrent misses for the same URL coalesce into a single outbound fetch.
        let refresh_lock = self.refresh_lock_for_url(&jwks_url).await;
        let _refresh_guard = refresh_lock.lock().await;

        match self.lookup_cached(&jwks_url, key_id, alg).await {
            CacheLookup::Hit(res) => return res,
            CacheLookup::ThrottledUnknownKid => return Err(missing_kid_error()),
            CacheLookup::FailureCooldown(err) => return Err(err),
            CacheLookup::Miss => {}
        }

        let (jwk_set, ttl) = match self.fetch_certs(&jwks_url).await {
            Ok(fetched) => fetched,
            Err(err) => {
                let failure = CachedFailure {
                    failed_at: Instant::now(),
                    is_transient: err.is_transient(),
                    message: err.to_string(),
                };
                // Record a brief per-URL failure cooldown without discarding still-valid keys.
                self.cache
                    .write()
                    .await
                    .entry(jwks_url)
                    .or_default()
                    .last_failure = Some(failure);
                return Err(err);
            }
        };

        let now = Instant::now();
        let (keys, requested_key_err) = parse_jwk_set(&jwk_set, key_id);
        let result = match keys.get(key_id) {
            Some(cached) => cached.decoding_key(alg),
            None => match requested_key_err {
                Some(err) => Err(err),
                None => Err(missing_kid_error()),
            },
        };

        let entry = CachedJwkSet {
            keys,
            expires_at: now.checked_add(ttl.min(MAX_CACHE_TTL)).unwrap_or(now),
            fetched_at: now,
        };
        let mut cache = self.cache.write().await;
        let state = cache.entry(jwks_url).or_default();
        state.jwk_set = Some(entry);
        state.last_failure = None;

        result
    }

    async fn refresh_lock_for_url(&self, jwks_url: &str) -> Arc<Mutex<()>> {
        if let Some(lock) = self.refresh_locks.read().await.get(jwks_url) {
            return lock.clone();
        }
        let mut locks = self.refresh_locks.write().await;
        locks
            .entry(jwks_url.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn lookup_cached(&self, jwks_url: &str, key_id: &str, alg: Algorithm) -> CacheLookup {
        let cache = self.cache.read().await;
        let Some(state) = cache.get(jwks_url) else {
            return CacheLookup::Miss;
        };
        lookup_url_state(
            state,
            key_id,
            alg,
            Instant::now(),
            self.unknown_kid_cooldown,
            self.failure_cooldown,
        )
    }

    fn resolve_jwks_url(&self, alg: Algorithm, jwks_url: Option<&str>) -> Result<String> {
        let default_url = match alg {
            Algorithm::RS256 => OAUTH2_JWK_URL,
            Algorithm::ES256 => IAP_JWK_URL,
            _ => {
                return Err(CredentialsError::from_msg(
                    false,
                    format!(
                        "unexpected signing algorithm: expected either RS256 or ES256: found {alg:?}"
                    ),
                ));
            }
        };
        Ok(jwks_url.unwrap_or(default_url).to_string())
    }

    async fn http_client(&self) -> Result<&reqwest::Client> {
        self.http_client
            .get_or_try_init(|| async {
                crate::http_client::builder()
                    .connect_timeout(self.connect_timeout)
                    .timeout(self.request_timeout)
                    .build()
                    .map_err(|e| crate::errors::from_http_error(e, "failed to build HTTP client"))
            })
            .await
    }

    async fn fetch_certs(&self, jwks_url: &str) -> Result<(JwkSet, Duration)> {
        let client = self.http_client().await?.clone();
        let url = jwks_url.to_string();
        let sleep = async |d| tokio::time::sleep(d).await;
        let request_timeout = self.request_timeout;

        let (headers, body) = retry_loop(
            async move |remaining| {
                let request = client.get(url.as_str());
                let request = match remaining {
                    Some(r) if r < request_timeout => request.timeout(r),
                    _ => request,
                };
                let response = request.send().await.map_err(map_reqwest_error)?;

                if !response.status().is_success() {
                    return Err(crate::errors::gax_error_from_http_response(response).await);
                }

                let headers = response.headers().clone();
                let body = read_bounded_body(response, MAX_JWKS_RESPONSE_BYTES).await?;
                Ok((headers, body))
            },
            sleep,
            true, // GET JWKS is idempotent
            self.retry_throttler.clone(),
            self.retry_policy.clone(),
            self.backoff_policy.clone(),
        )
        .await
        .map_err(|e| crate::errors::from_gax_error(e, "failed to fetch JWK set"))?;

        let jwk_set: JwkSet = serde_json::from_slice(&body)
            .map_err(|e| CredentialsError::new(false, "failed to parse JWK set", e))?;
        let ttl = parse_cache_ttl(&headers, self.ttl);

        Ok((jwk_set, ttl))
    }
}

fn missing_kid_error() -> CredentialsError {
    CredentialsError::from_msg(false, "JWKS did not contain a matching `kid`")
}

fn map_reqwest_error(e: reqwest::Error) -> GaxError {
    if e.is_timeout() {
        GaxError::timeout(e)
    } else if e.is_builder() {
        GaxError::ser(e)
    } else {
        GaxError::io(e)
    }
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, GaxError> {
    if response
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        return Err(GaxError::deser(CredentialsError::from_msg(
            false,
            format!("JWK set response exceeds maximum size of {max_bytes} bytes"),
        )));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(map_reqwest_error)? {
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(GaxError::deser(CredentialsError::from_msg(
                false,
                format!("JWK set response exceeds maximum size of {max_bytes} bytes"),
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn lookup_url_state(
    state: &UrlCacheState,
    key_id: &str,
    alg: Algorithm,
    now: Instant,
    unknown_kid_cooldown: Duration,
    failure_cooldown: Duration,
) -> CacheLookup {
    if let Some(entry) = &state.jwk_set {
        match lookup_cache_entry(entry, key_id, alg, now, unknown_kid_cooldown) {
            CacheLookup::Hit(res) => return CacheLookup::Hit(res),
            CacheLookup::ThrottledUnknownKid => return CacheLookup::ThrottledUnknownKid,
            CacheLookup::FailureCooldown(err) => return CacheLookup::FailureCooldown(err),
            CacheLookup::Miss => {}
        }
    }
    if let Some(failure) = &state.last_failure
        && now.saturating_duration_since(failure.failed_at) < failure_cooldown
    {
        return CacheLookup::FailureCooldown(CredentialsError::from_msg(
            failure.is_transient,
            failure.message.clone(),
        ));
    }
    CacheLookup::Miss
}

fn lookup_cache_entry(
    entry: &CachedJwkSet,
    key_id: &str,
    alg: Algorithm,
    now: Instant,
    unknown_kid_cooldown: Duration,
) -> CacheLookup {
    match entry.keys.get(key_id) {
        Some(cached) => {
            if entry.expires_at > now {
                CacheLookup::Hit(cached.decoding_key(alg))
            } else {
                CacheLookup::Miss
            }
        }
        None => {
            // Check unknown-kid cooldown before cache expiry so `no-cache`, `max-age=0`,
            // or `Age >= max-age` responses cannot defeat unknown-kid fetch throttling.
            if now.saturating_duration_since(entry.fetched_at) < unknown_kid_cooldown {
                CacheLookup::ThrottledUnknownKid
            } else {
                CacheLookup::Miss
            }
        }
    }
}

fn parse_jwk(jwk: &Jwk) -> Result<CachedKey> {
    if let Some(ref key_use) = jwk.common.public_key_use
        && *key_use != PublicKeyUse::Signature
    {
        return Err(CredentialsError::from_msg(
            false,
            format!("unsupported JWK public key use: {key_use:?}"),
        ));
    }
    let key = DecodingKey::from_jwk(jwk)
        .map_err(|e| CredentialsError::new(false, "failed to parse JWK", e))?;
    if !matches!(key.family(), AlgorithmFamily::Rsa | AlgorithmFamily::Ec) {
        return Err(CredentialsError::from_msg(
            false,
            format!("unsupported JWK key family: {:?}", key.family()),
        ));
    }
    Ok(CachedKey {
        key,
        alg: jwk.common.key_algorithm,
    })
}

fn parse_jwk_set(
    jwk_set: &JwkSet,
    requested_kid: &str,
) -> (HashMap<String, CachedKey>, Option<CredentialsError>) {
    let mut keys = HashMap::new();
    let mut requested_key_err = None;
    for jwk in &jwk_set.keys {
        let Some(kid) = jwk.common.key_id.as_deref() else {
            continue;
        };
        if keys.contains_key(kid) {
            continue;
        }
        match parse_jwk(jwk) {
            Ok(key) => {
                keys.insert(kid.to_string(), key);
            }
            Err(err) if kid == requested_kid && requested_key_err.is_none() => {
                requested_key_err = Some(err);
            }
            Err(_) => {}
        }
    }
    (keys, requested_key_err)
}

fn parse_cache_ttl(headers: &http::HeaderMap, default_ttl: Duration) -> Duration {
    let mut max_age: Option<u64> = None;

    for value in headers.get_all(reqwest::header::CACHE_CONTROL) {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for directive in value.split(',') {
            let directive = directive.trim();
            if directive.eq_ignore_ascii_case("no-store")
                || directive.eq_ignore_ascii_case("no-cache")
            {
                return Duration::ZERO;
            }
            if let Some((name, raw_val)) = directive.split_once('=')
                && name.trim().eq_ignore_ascii_case("max-age")
            {
                let trimmed = raw_val.trim();
                let unquoted = trimmed
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(trimmed);
                if let Ok(secs) = unquoted.parse::<u64>() {
                    max_age = Some(max_age.map_or(secs, |prev| prev.min(secs)));
                }
            }
        }
    }

    let Some(max_age) = max_age else {
        return default_ttl;
    };

    let age = headers
        .get(reqwest::header::AGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0);

    Duration::from_secs(max_age.saturating_sub(age)).min(MAX_CACHE_TTL)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::credentials::tests::{get_mock_backoff_policy, get_mock_retry_throttler};
    use base64::Engine;
    use httptest::cycle;
    use httptest::matchers::{all_of, request};
    use httptest::responders::{json_encoded, status_code};
    use httptest::{Expectation, Server};
    use jsonwebtoken::Algorithm;
    use p256::elliptic_curve::sec1::ToSec1Point;
    use rsa::traits::PublicKeyParts;
    use serial_test::parallel;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    impl JwkClient {
        fn with_ttl(ttl: Duration) -> Self {
            Self { ttl, ..Self::new() }
        }

        fn with_unknown_kid_cooldown(mut self, unknown_kid_cooldown: Duration) -> Self {
            self.unknown_kid_cooldown = unknown_kid_cooldown;
            self
        }

        fn with_failure_cooldown(mut self, failure_cooldown: Duration) -> Self {
            self.failure_cooldown = failure_cooldown;
            self
        }

        fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
            self.request_timeout = request_timeout;
            self
        }

        fn with_retry_policy(mut self, retry_policy: impl RetryPolicy + 'static) -> Self {
            self.retry_policy = Arc::new(retry_policy);
            self
        }

        fn with_fast_retries(mut self) -> Self {
            self.backoff_policy = Arc::new(get_mock_backoff_policy());
            self.retry_throttler = Arc::new(StdMutex::new(get_mock_retry_throttler()));
            self
        }
    }

    const TEST_KEY_ID: &str = "test-key-id";

    fn create_rsa256_jwk_set_response_with_kids(kids: &[&str]) -> serde_json::Value {
        let pub_cert = crate::credentials::tests::RSA_PRIVATE_KEY.to_public_key();
        let e = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_cert.e().to_bytes_be());
        let n = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_cert.n().to_bytes_be());
        let keys: Vec<_> = kids
            .iter()
            .map(|kid| {
                serde_json::json!({
                    "e": e,
                    "kid": kid,
                    "use": "sig",
                    "kty": "RSA",
                    "n": n,
                    "alg": "RS256"
                })
            })
            .collect();
        serde_json::json!({ "keys": keys })
    }

    pub(crate) fn create_rsa256_jwk_set_response() -> serde_json::Value {
        create_rsa256_jwk_set_response_with_kids(&[TEST_KEY_ID])
    }

    pub(crate) fn create_es256_jwk_set_response() -> serde_json::Value {
        let pk = crate::credentials::tests::ES256_PRIVATE_KEY.public_key();
        let encoded_point = pk.to_sec1_point(false);
        serde_json::json!({
            "keys": [
                {
                    "kid": TEST_KEY_ID,
                    "use": "sig",
                    "kty": "EC",
                    "crv": "P-256",
                    "x": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(encoded_point.x().unwrap()),
                    "y": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(encoded_point.y().unwrap()),
                    "alg": "ES256"
                }
            ]
        })
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_success() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(response.clone())),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Second call, should use cache
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_concurrent_loads() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        // Concurrent cold-start misses serialize on `refresh_lock` and coalesce into one fetch.
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(httptest::responders::delay_and_then(
                    Duration::from_millis(100),
                    json_encoded(response),
                )),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        let (first, second) = tokio::join!(
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
        );
        first?;
        second?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_kid_not_found() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(response.clone())),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        let result = client
            .get_or_load_cert("unknown-kid", Algorithm::RS256, Some(&jwks_url))
            .await;

        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(
            err.to_string()
                .contains("JWKS did not contain a matching `kid`")
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_fetch_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(status_code(500)),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        let result = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await;

        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(err.to_string().contains("failed to fetch JWK set"));

        Ok(())
    }

    #[test]
    #[parallel]
    fn test_resolve_jwks_url() -> TestResult {
        let client = JwkClient::new();

        // Custom URL with allowed algorithms
        let url = "https://example.com/jwks";
        assert_eq!(
            client
                .resolve_jwks_url(Algorithm::RS256, Some(url))
                .unwrap(),
            url
        );
        assert_eq!(
            client
                .resolve_jwks_url(Algorithm::ES256, Some(url))
                .unwrap(),
            url
        );

        // Default for RS256
        assert_eq!(
            client.resolve_jwks_url(Algorithm::RS256, None).unwrap(),
            OAUTH2_JWK_URL
        );

        // Default for ES256
        assert_eq!(
            client.resolve_jwks_url(Algorithm::ES256, None).unwrap(),
            IAP_JWK_URL
        );

        // Unsupported algorithm rejected with both default and custom URL
        let result = client.resolve_jwks_url(Algorithm::HS256, None);
        assert!(result.is_err(), "{result:?}");
        let result = client.resolve_jwks_url(Algorithm::HS256, Some(url));
        assert!(result.is_err(), "{result:?}");
        let result = client.resolve_jwks_url(Algorithm::RS384, Some(url));
        assert!(result.is_err(), "{result:?}");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_cache_expiration() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(2)
                .respond_with(json_encoded(response.clone())),
        );

        let client = JwkClient::with_ttl(Duration::from_millis(200));
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL and cache it.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;
        let first_http_client = client
            .http_client
            .get()
            .expect("http client initialized after first fetch")
            as *const reqwest::Client;

        // Second call, should still be cached.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Wait for the cache to expire.
        tokio::time::sleep(Duration::from_millis(250)).await;

        // This call should fetch from URL again using the same reqwest::Client instance.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;
        let second_http_client = client
            .http_client
            .get()
            .expect("http client initialized after second fetch")
            as *const reqwest::Client;
        assert_eq!(first_http_client, second_http_client);

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_es256_success() -> TestResult {
        let server = Server::run();
        let response = create_es256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(response.clone())),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::ES256, Some(&jwks_url))
            .await?;

        // Second call, should use cache
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::ES256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_retries_transient_errors() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(3)
                .respond_with(cycle![
                    status_code(503).body("unavailable"),
                    status_code(429).body("rate limited"),
                    json_encoded(response),
                ]),
        );

        let client = JwkClient::new().with_fast_retries();
        let jwks_url = format!("http://{}/certs", server.addr());

        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_retry_exhausted() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(3)
                .respond_with(status_code(503).body("unavailable")),
        );

        let client = JwkClient::new().with_fast_retries();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");
        assert!(
            err.to_string().contains("failed to fetch JWK set"),
            "{err:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_does_not_retry_permanent_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(1)
                .respond_with(status_code(404).body("not found")),
        );

        let client = JwkClient::new().with_fast_retries();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(
            err.to_string().contains("failed to fetch JWK set"),
            "{err:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_does_not_follow_redirects() -> TestResult {
        let trap_server = Server::run();
        trap_server.expect(
            Expectation::matching(request::path("/trap"))
                .times(0)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(1)
                .respond_with(
                    status_code(302)
                        .insert_header("Location", format!("http://{}/trap", trap_server.addr())),
                ),
        );

        let client = JwkClient::new().with_fast_retries();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(
            err.to_string().contains("failed to fetch JWK set"),
            "{err:?}"
        );

        Ok(())
    }

    #[test_case(None; "stalled headers")]
    #[test_case(Some(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"keys\":["); "stalled body")]
    #[tokio::test]
    async fn test_get_or_load_cert_timeout_and_retry(
        partial_response: Option<&'static [u8]>,
    ) -> TestResult {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        let accept_task = tokio::spawn(async move {
            let mut held_sockets = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                attempts_clone.fetch_add(1, Ordering::SeqCst);
                if let Some(bytes) = partial_response {
                    read_http_request(&stream).await;
                    write_all_tcp(&stream, bytes).await;
                }
                // Keep socket open without completing the response to trigger client timeout.
                held_sockets.push(stream);
            }
        });

        let retry_policy = Aip194Strict
            .continue_on_client_timeout()
            .with_attempt_limit(2);
        let client = JwkClient::new()
            .with_request_timeout(Duration::from_millis(100))
            .with_retry_policy(retry_policy)
            .with_fast_retries();
        let jwks_url = format!("http://{addr}/certs");

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        accept_task.abort();

        assert!(err.is_transient(), "{err:?}");
        assert!(
            err.to_string().contains("failed to fetch JWK set"),
            "{err:?}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        Ok(())
    }

    #[test_case(&[], None, Duration::from_secs(3600); "missing header uses default")]
    #[test_case(&["public, max-age=22471, must-revalidate, no-transform"], None, Duration::from_secs(22471); "google standard max-age")]
    #[test_case(&["public, s-maxage=600, max-age=300"], None, Duration::from_secs(300); "ignores s-maxage")]
    #[test_case(&["public, s-maxage=600"], None, Duration::from_secs(3600); "only s-maxage falls back to default")]
    #[test_case(&["MAX-AGE=\"120\""], None, Duration::from_secs(120); "case insensitive quoted max-age")]
    #[test_case(&["max-age=0"], None, Duration::ZERO; "zero max-age")]
    #[test_case(&["no-store, max-age=3600"], None, Duration::ZERO; "no-store overrides max-age")]
    #[test_case(&["max-age=3600, no-cache"], None, Duration::ZERO; "no-cache overrides max-age")]
    #[test_case(&["max-age=100"], Some("40"), Duration::from_secs(60); "subtracts age")]
    #[test_case(&["max-age=100"], Some("150"), Duration::ZERO; "age exceeding max-age saturates at zero")]
    #[test_case(&["max-age=18446744073709551615"], None, MAX_CACHE_TTL; "u64 max clamped to max ttl")]
    #[test_case(&["max-age=invalid"], None, Duration::from_secs(3600); "invalid max-age falls back")]
    #[test_case(&["max-age=-5"], None, Duration::from_secs(3600); "negative max-age falls back")]
    #[test_case(&["public", "max-age=45"], None, Duration::from_secs(45); "multiple cache-control headers")]
    #[parallel]
    fn test_parse_cache_ttl(
        cache_control_values: &[&str],
        age_value: Option<&str>,
        expected: Duration,
    ) {
        let mut headers = http::HeaderMap::new();
        for value in cache_control_values {
            headers.append(
                reqwest::header::CACHE_CONTROL,
                http::HeaderValue::from_str(value).unwrap(),
            );
        }
        if let Some(age) = age_value {
            headers.insert(
                reqwest::header::AGE,
                http::HeaderValue::from_str(age).unwrap(),
            );
        }
        let got = parse_cache_ttl(&headers, Duration::from_secs(3600));
        assert_eq!(got, expected);
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_respects_cache_control_max_age() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(2)
                .respond_with(
                    status_code(200)
                        .insert_header("Content-Type", "application/json")
                        .insert_header("Cache-Control", "public, max-age=1")
                        .body(serde_json::to_string(&response)?),
                ),
        );

        // Default TTL is 1h, so a refetch after ~1.1s proves Cache-Control max-age=1 was honored.
        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        tokio::time::sleep(Duration::from_millis(1100)).await;

        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_respects_cache_control_no_store() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(2)
                .respond_with(
                    status_code(200)
                        .insert_header("Content-Type", "application/json")
                        .insert_header("Cache-Control", "no-store")
                        .body(serde_json::to_string(&response)?),
                ),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_rejects_oversized_response() -> TestResult {
        // Content-Length exceeding MAX_JWKS_RESPONSE_BYTES is rejected without retries.
        let server = Server::run();
        let oversized = vec![b' '; MAX_JWKS_RESPONSE_BYTES + 1];
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(1)
                .respond_with(status_code(200).body(oversized)),
        );

        let client = JwkClient::new().with_fast_retries();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(
            format!("{err:?}").contains("exceeds maximum size"),
            "{err:?}"
        );

        // Streamed response without Content-Length is also capped chunk-by-chunk.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();
        let server_task = tokio::spawn(async move {
            let mut held_sockets = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                attempts_clone.fetch_add(1, Ordering::SeqCst);
                read_http_request(&stream).await;
                let mut payload = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
                payload.resize(payload.len() + MAX_JWKS_RESPONSE_BYTES + 1, b' ');
                write_all_tcp(&stream, &payload).await;
                held_sockets.push(stream);
            }
        });

        let streamed_url = format!("http://{addr}/certs");
        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&streamed_url))
            .await
            .unwrap_err();
        server_task.abort();
        assert!(!err.is_transient(), "{err:?}");
        assert!(
            format!("{err:?}").contains("exceeds maximum size"),
            "{err:?}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_unknown_kid_throttling_and_key_rotation() -> TestResult {
        let server = Server::run();
        let initial_response = create_rsa256_jwk_set_response_with_kids(&[TEST_KEY_ID]);
        let rotated_response =
            create_rsa256_jwk_set_response_with_kids(&[TEST_KEY_ID, "rotated-key-id"]);
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(2)
                .respond_with(cycle![
                    json_encoded(initial_response),
                    json_encoded(rotated_response),
                ]),
        );

        let client = JwkClient::new().with_unknown_kid_cooldown(Duration::from_millis(200));
        let jwks_url = format!("http://{}/certs", server.addr());

        // Fetch #1 populates cache with TEST_KEY_ID.
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Repeated and concurrent unknown `kid` lookups within cooldown do NOT trigger fetches.
        let (r1, r2, r3) = tokio::join!(
            client.get_or_load_cert("unknown-1", Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert("unknown-2", Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert("unknown-3", Algorithm::RS256, Some(&jwks_url)),
        );
        for res in [r1, r2, r3] {
            let err = res.unwrap_err();
            assert!(
                err.to_string()
                    .contains("JWKS did not contain a matching `kid`"),
                "{err:?}"
            );
        }

        // Cached valid key continues to succeed without hitting the server.
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Once the unknown-kid cooldown expires, a rotated key triggers Fetch #2 and succeeds.
        tokio::time::sleep(Duration::from_millis(250)).await;
        client
            .get_or_load_cert("rotated-key-id", Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[test_case("no-cache", None; "no-cache")]
    #[test_case("max-age=0", None; "max-age zero")]
    #[test_case("max-age=10", Some("10"); "age meets max-age")]
    #[tokio::test]
    async fn test_get_or_load_cert_unknown_kid_throttled_when_zero_ttl(
        cache_control: &'static str,
        age: Option<&'static str>,
    ) -> TestResult {
        let server = Server::run();
        let initial_body =
            serde_json::to_string(&create_rsa256_jwk_set_response_with_kids(&[TEST_KEY_ID]))?;
        let rotated_body = serde_json::to_string(&create_rsa256_jwk_set_response_with_kids(&[
            TEST_KEY_ID,
            "rotated-key-id",
        ]))?;

        let make_response = |body: String| {
            let mut responder = status_code(200)
                .insert_header("Content-Type", "application/json")
                .insert_header("Cache-Control", cache_control);
            if let Some(age_val) = age {
                responder = responder.insert_header("Age", age_val);
            }
            responder.body(body)
        };

        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(3)
                .respond_with(cycle![
                    make_response(initial_body.clone()),
                    make_response(initial_body),
                    make_response(rotated_body),
                ]),
        );

        let client = JwkClient::new().with_unknown_kid_cooldown(Duration::from_millis(200));
        let jwks_url = format!("http://{}/certs", server.addr());

        // Fetch #1 populates cache with ttl == 0.
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Unknown `kid` lookups within cooldown are still throttled despite ttl == 0.
        for kid in ["unknown-1", "unknown-2"] {
            let err = client
                .get_or_load_cert(kid, Algorithm::RS256, Some(&jwks_url))
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("JWKS did not contain a matching `kid`"),
                "{err:?}"
            );
        }

        // Known `kid` still honors zero-TTL revalidation (Fetch #2).
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // After cooldown elapses, a rotated key triggers Fetch #3 and succeeds.
        tokio::time::sleep(Duration::from_millis(250)).await;
        client
            .get_or_load_cert("rotated-key-id", Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_lookup_cache_entry_zero_ttl_cooldown_boundaries() -> TestResult {
        let jwk_set: JwkSet = serde_json::from_value(create_rsa256_jwk_set_response())?;
        let (keys, err) = parse_jwk_set(&jwk_set, TEST_KEY_ID);
        assert!(err.is_none(), "{err:?}");

        let fetched_at = Instant::now();
        let entry = CachedJwkSet {
            keys,
            expires_at: fetched_at, // simulates `no-cache` / `max-age=0` / `Age >= max-age`
            fetched_at,
        };

        // Known `kid` with zero TTL returns Miss (revalidates).
        assert!(matches!(
            lookup_cache_entry(
                &entry,
                TEST_KEY_ID,
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
            ),
            CacheLookup::Miss
        ));

        // Unknown `kid` stays throttled throughout the 60s cooldown.
        assert!(matches!(
            lookup_cache_entry(
                &entry,
                "unknown-kid",
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
            ),
            CacheLookup::ThrottledUnknownKid
        ));

        tokio::time::advance(Duration::from_secs(59)).await;
        assert!(matches!(
            lookup_cache_entry(
                &entry,
                "unknown-kid",
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
            ),
            CacheLookup::ThrottledUnknownKid
        ));

        // Once 60s has elapsed, unknown `kid` returns Miss to allow key rotation.
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(matches!(
            lookup_cache_entry(
                &entry,
                "unknown-kid",
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
            ),
            CacheLookup::Miss
        ));

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_lookup_url_state_failure_cooldown_paused_time() -> TestResult {
        let jwk_set: JwkSet = serde_json::from_value(create_rsa256_jwk_set_response())?;
        let (keys, err) = parse_jwk_set(&jwk_set, TEST_KEY_ID);
        assert!(err.is_none(), "{err:?}");

        let fetched_at = Instant::now();
        let entry = CachedJwkSet {
            keys,
            expires_at: fetched_at + Duration::from_secs(3600),
            fetched_at,
        };

        // Advance past unknown_kid_cooldown so a rotated kid would normally trigger a refresh,
        // then record a recent failed refresh without discarding valid cached keys.
        tokio::time::advance(DEFAULT_UNKNOWN_KID_COOLDOWN + Duration::from_secs(1)).await;
        let state = UrlCacheState {
            jwk_set: Some(entry),
            last_failure: Some(CachedFailure {
                failed_at: Instant::now(),
                is_transient: true,
                message: "failed to fetch JWK set".to_string(),
            }),
        };

        // Valid cached key still returns Hit despite the failed refresh.
        assert!(matches!(
            lookup_url_state(
                &state,
                TEST_KEY_ID,
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
                DEFAULT_FAILURE_COOLDOWN,
            ),
            CacheLookup::Hit(Ok(_))
        ));

        // A key requiring refresh fails fast during the 5s failure cooldown.
        match lookup_url_state(
            &state,
            "rotated-key-id",
            Algorithm::RS256,
            Instant::now(),
            DEFAULT_UNKNOWN_KID_COOLDOWN,
            DEFAULT_FAILURE_COOLDOWN,
        ) {
            CacheLookup::FailureCooldown(err) => {
                assert!(err.is_transient(), "{err:?}");
                assert!(err.to_string().contains("failed to fetch JWK set"));
            }
            other => panic!(
                "expected FailureCooldown, got {:?}",
                std::mem::discriminant(&other)
            ),
        }

        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(matches!(
            lookup_url_state(
                &state,
                "rotated-key-id",
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
                DEFAULT_FAILURE_COOLDOWN,
            ),
            CacheLookup::FailureCooldown(_)
        ));

        // Once 5s failure cooldown expires, refresh is permitted again.
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(matches!(
            lookup_url_state(
                &state,
                "rotated-key-id",
                Algorithm::RS256,
                Instant::now(),
                DEFAULT_UNKNOWN_KID_COOLDOWN,
                DEFAULT_FAILURE_COOLDOWN,
            ),
            CacheLookup::Miss
        ));

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_concurrent_failure_cooldown_and_recovery() -> TestResult {
        let server = Server::run();
        let initial_response = create_rsa256_jwk_set_response_with_kids(&[TEST_KEY_ID]);
        let rotated_response =
            create_rsa256_jwk_set_response_with_kids(&[TEST_KEY_ID, "rotated-key-id"]);
        // Expect exactly:
        // - 3 attempts for the 1st concurrent caller's retry loop (all 4 queued waiters fail fast),
        // - 1 successful fetch after failure cooldown expires,
        // - 3 attempts when a later key-rotation refresh fails (preserving cached TEST_KEY_ID),
        // - 1 successful fetch after failure cooldown expires again.
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(8)
                .respond_with(cycle![
                    httptest::responders::delay_and_then(
                        Duration::from_millis(50),
                        status_code(503).body("unavailable"),
                    ),
                    status_code(503).body("unavailable"),
                    status_code(503).body("unavailable"),
                    json_encoded(initial_response),
                    status_code(503).body("unavailable"),
                    status_code(503).body("unavailable"),
                    status_code(503).body("unavailable"),
                    json_encoded(rotated_response),
                ]),
        );

        let client = JwkClient::new()
            .with_fast_retries()
            .with_unknown_kid_cooldown(Duration::from_millis(100))
            .with_failure_cooldown(Duration::from_millis(200));
        let jwks_url = format!("http://{}/certs", server.addr());

        // 5 concurrent cold-start callers behind a failing endpoint must NOT issue 5x3 attempts.
        let (r1, r2, r3, r4, r5) = tokio::join!(
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
            client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url)),
        );
        for res in [r1, r2, r3, r4, r5] {
            let err = res.unwrap_err();
            assert!(err.is_transient(), "{err:?}");
            assert!(
                err.to_string().contains("failed to fetch JWK set"),
                "{err:?}"
            );
        }

        // Another caller during failure cooldown fails fast without touching the server.
        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        // After the failure cooldown elapses, retry succeeds (request #4).
        tokio::time::sleep(Duration::from_millis(250)).await;
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Wait past unknown-kid cooldown, then trigger a failing rotation refresh (requests #5-7).
        tokio::time::sleep(Duration::from_millis(150)).await;
        let err = client
            .get_or_load_cert("rotated-key-id", Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        // Valid cached key MUST remain usable while the failure cooldown is active!
        client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Another rotated-key lookup during failure cooldown fails fast without hitting server.
        let err = client
            .get_or_load_cert("rotated-key-id", Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");

        // Once the failure cooldown elapses, rotated key refresh succeeds (request #8).
        tokio::time::sleep(Duration::from_millis(250)).await;
        client
            .get_or_load_cert("rotated-key-id", Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_distinct_urls_refresh_concurrently() -> TestResult {
        let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url1 = format!("http://{}/certs1", listener1.local_addr()?);
        let url2 = format!("http://{}/certs2", listener2.local_addr()?);

        // Both listeners wait on a 2-party barrier before responding: a single global
        // refresh lock would deadlock here until the timeout fires.
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let rsa_body = serde_json::to_string(&create_rsa256_jwk_set_response())?;
        let es_body = serde_json::to_string(&create_es256_jwk_set_response())?;

        let spawn_barrier_server = |listener: tokio::net::TcpListener,
                                    barrier: Arc<tokio::sync::Barrier>,
                                    body: String| {
            tokio::spawn(async move {
                if let Ok((stream, _)) = listener.accept().await {
                    read_http_request(&stream).await;
                    barrier.wait().await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    write_all_tcp(&stream, response.as_bytes()).await;
                }
            })
        };

        let t1 = spawn_barrier_server(listener1, barrier.clone(), rsa_body);
        let t2 = spawn_barrier_server(listener2, barrier, es_body);

        let client = JwkClient::new().with_request_timeout(Duration::from_secs(2));
        let (res1, res2) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                client.get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&url1)),
                client.get_or_load_cert(TEST_KEY_ID, Algorithm::ES256, Some(&url2)),
            )
        })
        .await?;
        t1.abort();
        t2.abort();

        res1?;
        res2?;

        Ok(())
    }

    async fn read_http_request(stream: &tokio::net::TcpStream) {
        let mut received = Vec::new();
        let mut buf = [0u8; 1024];
        while !received.windows(4).any(|w| w == b"\r\n\r\n") {
            if stream.readable().await.is_err() {
                break;
            }
            match stream.try_read(&mut buf) {
                Ok(0) => break,
                Ok(n) => received.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => break,
            }
        }
    }

    async fn write_all_tcp(stream: &tokio::net::TcpStream, payload: &[u8]) {
        let mut written = 0;
        while written < payload.len() {
            if stream.writable().await.is_err() {
                break;
            }
            match stream.try_write(&payload[written..]) {
                Ok(0) => break,
                Ok(n) => written += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => break,
            }
        }
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_rejects_invalid_jwk_metadata() -> TestResult {
        let server = Server::run();
        let pub_cert = crate::credentials::tests::RSA_PRIVATE_KEY.to_public_key();
        let e = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_cert.e().to_bytes_be());
        let n = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_cert.n().to_bytes_be());
        let response = serde_json::json!({
            "keys": [
                {
                    "kid": "sym-kid",
                    "kty": "oct",
                    "k": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"super-secret-key"),
                    "alg": "HS256"
                },
                {
                    "kid": "rs384-kid",
                    "kty": "RSA",
                    "use": "sig",
                    "alg": "RS384",
                    "e": e,
                    "n": n,
                },
                {
                    "kid": "enc-kid",
                    "kty": "RSA",
                    "use": "enc",
                    "alg": "RS256",
                    "e": e,
                    "n": n,
                },
                {
                    "kid": "no-use-kid",
                    "kty": "RSA",
                    "alg": "RS256",
                    "e": e,
                    "n": n,
                }
            ]
        });
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(2)
                .respond_with(json_encoded(response)),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert("sym-kid", Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported JWK key family"),
            "{err:?}"
        );

        let err = client
            .get_or_load_cert("rs384-kid", Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("does not match token algorithm"),
            "{err:?}"
        );

        // Omitted `use` field remains accepted from the cached JWK set.
        let _key = client
            .get_or_load_cert("no-use-kid", Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Fresh client verifies `use: "enc"` is rejected during JWK parsing.
        let fresh_client = JwkClient::new();
        let err = fresh_client
            .get_or_load_cert("enc-kid", Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported JWK public key use"),
            "{err:?}"
        );

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_fetch_certs_redacts_error_body() -> TestResult {
        use crate::errors::tests::{CANARY_SECRET, assert_error_chain_redacts};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/certs"))
                .times(1)
                .respond_with(status_code(403).body(format!("raw jwks error {CANARY_SECRET}"))),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(err.to_string().contains("failed to fetch JWK set"), "{err}");
        assert_error_chain_redacts(&err, CANARY_SECRET);

        Ok(())
    }
}
