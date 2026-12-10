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
use google_cloud_gax::Result as GaxResult;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::error::Error as GaxError;
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicy, RetryPolicyExt};
use google_cloud_gax::retry_throttler::{AdaptiveThrottler, SharedRetryThrottler};
use jsonwebtoken::{Algorithm, DecodingKey, jwk::JwkSet};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{OnceCell, RwLock};

const IAP_JWK_URL: &str = "https://www.gstatic.com/iap/verify/public_key-jwk";
const OAUTH2_JWK_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";
const CACHE_TTL: Duration = Duration::from_secs(3600);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_ATTEMPT_LIMIT: u32 = 3;
const RETRY_TIME_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
struct CacheEntry {
    key: DecodingKey,
    expires_at: Instant,
}

#[derive(Clone, Debug)]
pub struct JwkClient {
    cache: Arc<RwLock<HashMap<String, CacheEntry>>>, // KeyID -> Certificate
    ttl: Duration,
    http_client: Arc<OnceCell<reqwest::Client>>,
    connect_timeout: Duration,
    request_timeout: Duration,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
    retry_throttler: SharedRetryThrottler,
}

impl Default for JwkClient {
    fn default() -> Self {
        let retry_policy = Aip194Strict
            .continue_on_too_many_requests()
            .continue_on_client_timeout()
            .with_attempt_limit(RETRY_ATTEMPT_LIMIT)
            .with_time_limit(RETRY_TIME_LIMIT);
        Self {
            cache: Arc::new(RwLock::new(HashMap::new())),
            ttl: CACHE_TTL,
            http_client: Arc::new(OnceCell::new()),
            connect_timeout: CONNECT_TIMEOUT,
            request_timeout: REQUEST_TIMEOUT,
            retry_policy: Arc::new(retry_policy),
            backoff_policy: Arc::new(ExponentialBackoff::default()),
            retry_throttler: Arc::new(Mutex::new(AdaptiveThrottler::default())),
        }
    }
}

impl JwkClient {
    pub async fn get_or_load_cert(
        &self,
        key_id: String,
        alg: Algorithm,
        jwks_url: Option<String>,
    ) -> Result<DecodingKey> {
        let key_id_str = key_id.as_str();
        // A read lock is shared, so concurrent lookups of cached keys don't wait for each other.
        if let Some(entry) = self.cache.read().await.get(key_id_str)
            && entry.expires_at > Instant::now()
        {
            return Ok(entry.key.clone());
        }

        // Fetch without holding the lock, so a slow fetch doesn't block lookups of cached keys.
        // Concurrent misses for the same key may each fetch it, which is harmless.
        let jwks_url = self.resolve_jwks_url(alg, jwks_url)?;
        let jwk_set: JwkSet = self.fetch_certs(jwks_url).await?;
        let jwk = jwk_set.find(key_id_str).ok_or_else(|| {
            CredentialsError::from_msg(false, "JWKS did not contain a matching `kid`")
        })?;

        let key = DecodingKey::from_jwk(jwk)
            .map_err(|e| CredentialsError::new(false, "failed to parse JWK", e))?;

        let entry = CacheEntry {
            key: key.clone(),
            expires_at: Instant::now() + self.ttl,
        };
        self.cache.write().await.insert(key_id, entry);

        Ok(key)
    }

    fn resolve_jwks_url(&self, alg: Algorithm, jwks_url: Option<String>) -> Result<String> {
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
        Ok(jwks_url.unwrap_or_else(|| default_url.to_string()))
    }

    async fn http_client(&self) -> Result<&reqwest::Client> {
        self.http_client
            .get_or_try_init(|| async {
                reqwest::Client::builder()
                    .connect_timeout(self.connect_timeout)
                    .timeout(self.request_timeout)
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(|e| crate::errors::from_http_error(e, "failed to build HTTP client"))
            })
            .await
    }

    async fn fetch_certs(&self, jwks_url: String) -> Result<JwkSet> {
        let client = self.http_client().await?.clone();
        let sleep = async |d| tokio::time::sleep(d).await;

        let inner = async move |remaining_time: Option<Duration>| {
            let attempt = fetch_certs_once(&client, &jwks_url);
            match remaining_time {
                Some(timeout) => match tokio::time::timeout(timeout, attempt).await {
                    Ok(res) => res,
                    Err(e) => Err(GaxError::timeout(e)),
                },
                None => attempt.await,
            }
        };

        retry_loop(
            inner,
            sleep,
            true, // GET JWKS is idempotent
            self.retry_throttler.clone(),
            self.retry_policy.clone(),
            self.backoff_policy.clone(),
        )
        .await
        .map_err(|e| crate::errors::from_gax_error(e, "failed to fetch JWK set"))
    }
}

async fn fetch_certs_once(client: &reqwest::Client, jwks_url: &str) -> GaxResult<JwkSet> {
    let response = client.get(jwks_url).send().await.map_err(GaxError::io)?;

    let status = response.status();
    if !status.is_success() {
        let err_headers = response.headers().clone();
        let err_payload = response
            .bytes()
            .await
            .map_err(|e| GaxError::transport(err_headers.clone(), e))?;
        return Err(GaxError::http(status.as_u16(), err_headers, err_payload));
    }

    response.json::<JwkSet>().await.map_err(|e| {
        if e.is_decode() {
            GaxError::deser(e)
        } else {
            GaxError::io(e)
        }
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use base64::Engine;
    use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
    use httptest::cycle;
    use httptest::matchers::{all_of, request};
    use httptest::responders::{delay_and_then, json_encoded, status_code};
    use httptest::{Expectation, Server};
    use jsonwebtoken::Algorithm;
    use p256::elliptic_curve::sec1::ToSec1Point;
    use rsa::traits::PublicKeyParts;
    use serial_test::parallel;
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    impl JwkClient {
        fn with_ttl(ttl: Duration) -> Self {
            Self {
                ttl,
                ..Self::default()
            }
        }

        fn with_request_timeout(mut self, timeout: Duration) -> Self {
            self.request_timeout = timeout;
            self
        }

        fn with_fast_backoff(mut self) -> Self {
            self.backoff_policy = Arc::new(
                ExponentialBackoffBuilder::new()
                    .with_initial_delay(Duration::from_millis(1))
                    .with_maximum_delay(Duration::from_millis(1))
                    .build()
                    .expect("hard-coded backoff policy succeeds"),
            );
            self
        }
    }

    const TEST_KEY_ID: &str = "test-key-id";

    pub(crate) fn create_rsa256_jwk_set_response() -> serde_json::Value {
        let pub_cert = crate::credentials::tests::RSA_PRIVATE_KEY.to_public_key();
        serde_json::json!({
            "keys": [
                {
                    "e": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_cert.e().to_bytes_be()),
                    "kid": TEST_KEY_ID,
                    "use": "sig",
                    "kty": "RSA",
                    "n": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(pub_cert.n().to_bytes_be()),
                    "alg": "RS256"
                }
            ]
        })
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

        let client = JwkClient::default();
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL
        let _key = client
            .get_or_load_cert(
                TEST_KEY_ID.to_string(),
                Algorithm::RS256,
                Some(jwks_url.clone()),
            )
            .await?;

        // Second call, should use cache
        let _key = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_concurrent_loads() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        // The delay keeps the first fetch in flight while the second call runs. Each call may
        // fetch: neither finds the key cached when it starts.
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1..=2)
                .respond_with(httptest::responders::delay_and_then(
                    Duration::from_millis(100),
                    json_encoded(response),
                )),
        );

        let client = JwkClient::default();
        let jwks_url = format!("http://{}/certs", server.addr());

        let (first, second) = tokio::join!(
            client.get_or_load_cert(
                TEST_KEY_ID.to_string(),
                Algorithm::RS256,
                Some(jwks_url.clone()),
            ),
            client.get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url)),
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

        let client = JwkClient::default();
        let jwks_url = format!("http://{}/certs", server.addr());

        let result = client
            .get_or_load_cert("unknown-kid".to_string(), Algorithm::RS256, Some(jwks_url))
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
                .respond_with(httptest::responders::status_code(500)),
        );

        let client = JwkClient::default();
        let jwks_url = format!("http://{}/certs", server.addr());

        let result = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await;

        assert!(result.is_err(), "{result:?}");
        let err = result.unwrap_err();
        assert!(err.to_string().contains("failed to fetch JWK set"));

        Ok(())
    }

    #[test]
    #[parallel]
    fn test_resolve_jwks_url() -> TestResult {
        let client = JwkClient::default();

        // Custom URL
        let url = "https://example.com/jwks".to_string();
        assert_eq!(
            client
                .resolve_jwks_url(Algorithm::RS256, Some(url.clone()))
                .unwrap(),
            url
        );
        assert_eq!(
            client
                .resolve_jwks_url(Algorithm::ES256, Some(url.clone()))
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

        // Unsupported algorithm (with or without custom URL)
        let result = client.resolve_jwks_url(Algorithm::HS256, None);
        assert!(result.is_err(), "{result:?}");
        let result = client.resolve_jwks_url(Algorithm::HS256, Some(url));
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

        let client = JwkClient::with_ttl(Duration::from_secs(1));
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL and cache it.
        let _key = client
            .get_or_load_cert(
                TEST_KEY_ID.to_string(),
                Algorithm::RS256,
                Some(jwks_url.clone()),
            )
            .await?;

        // Second call, should still be cached.
        let _key = client
            .get_or_load_cert(
                TEST_KEY_ID.to_string(),
                Algorithm::RS256,
                Some(jwks_url.clone()),
            )
            .await?;

        // Wait for the cache to expire.
        tokio::time::sleep(Duration::from_secs(2)).await;

        // This call should fetch from URL again.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await?;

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

        let client = JwkClient::default();
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL
        let _key = client
            .get_or_load_cert(
                TEST_KEY_ID.to_string(),
                Algorithm::ES256,
                Some(jwks_url.clone()),
            )
            .await?;

        // Second call, should use cache
        let _key = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::ES256, Some(jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_reuses_lazy_http_client() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(2)
                .respond_with(json_encoded(response)),
        );

        let client = JwkClient::with_ttl(Duration::ZERO);
        assert!(
            client.http_client.get().is_none(),
            "HTTP client should be initialized lazily"
        );

        let jwks_url = format!("http://{}/certs", server.addr());
        let _key = client
            .get_or_load_cert(
                TEST_KEY_ID.to_string(),
                Algorithm::RS256,
                Some(jwks_url.clone()),
            )
            .await?;
        let first_ptr = client.http_client.get().expect("client initialized") as *const _;

        let _key = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await?;
        let second_ptr = client.http_client.get().expect("client initialized") as *const _;

        assert_eq!(first_ptr, second_ptr);
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_does_not_follow_redirects() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(
                    status_code(302)
                        .insert_header("Location", server.url("/redirected").to_string()),
                ),
        );

        let client = JwkClient::default().with_fast_backoff();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(err.to_string().contains("failed to fetch JWK set"), "{err}");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_request_timeout_retries_and_fails() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(RETRY_ATTEMPT_LIMIT as usize)
                .respond_with(delay_and_then(
                    Duration::from_millis(200),
                    json_encoded(create_rsa256_jwk_set_response()),
                )),
        );

        let client = JwkClient::default()
            .with_request_timeout(Duration::from_millis(50))
            .with_fast_backoff();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");
        assert!(err.to_string().contains("failed to fetch JWK set"), "{err}");

        Ok(())
    }

    #[tokio::test]
    #[test_case(502)]
    #[test_case(503)]
    #[test_case(429)]
    #[parallel]
    async fn test_retries_transient_http_errors_and_recovers(code: u16) -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(3)
                .respond_with(cycle![
                    status_code(code),
                    status_code(code),
                    json_encoded(response),
                ]),
        );

        let client = JwkClient::default().with_fast_backoff();
        let jwks_url = format!("http://{}/certs", server.addr());

        let _key = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_retries_exhausted_returns_transient_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(RETRY_ATTEMPT_LIMIT as usize)
                .respond_with(status_code(503)),
        );

        let client = JwkClient::default().with_fast_backoff();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await
            .unwrap_err();
        assert!(err.is_transient(), "{err:?}");
        assert!(err.to_string().contains("failed to fetch JWK set"), "{err}");

        Ok(())
    }

    #[tokio::test]
    #[test_case(403)]
    #[test_case(404)]
    #[parallel]
    async fn test_does_not_retry_permanent_http_errors(code: u16) -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(status_code(code)),
        );

        let client = JwkClient::default().with_fast_backoff();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_does_not_retry_invalid_json() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(status_code(200).body("not valid json")),
        );

        let client = JwkClient::default().with_fast_backoff();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID.to_string(), Algorithm::RS256, Some(jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");

        Ok(())
    }
}
