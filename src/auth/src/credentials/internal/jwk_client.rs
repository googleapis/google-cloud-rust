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
use crate::http_client::LazyClient;
use jsonwebtoken::{
    Algorithm, AlgorithmFamily, DecodingKey,
    jwk::{Jwk, JwkSet, KeyAlgorithm, PublicKeyUse},
};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

const IAP_JWK_URL: &str = "https://www.gstatic.com/iap/verify/public_key-jwk";
const OAUTH2_JWK_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";
const CACHE_TTL: Duration = Duration::from_secs(3600);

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
struct CacheEntry {
    key: CachedKey,
    expires_at: Instant,
}

#[derive(Clone, Debug)]
pub struct JwkClient {
    cache: Arc<RwLock<HashMap<String, CacheEntry>>>, // KeyID -> Certificate
    ttl: Duration,
    http_client: LazyClient,
}

impl JwkClient {
    pub fn new() -> Self {
        Self {
            cache: Arc::new(RwLock::new(HashMap::new())),
            ttl: CACHE_TTL,
            http_client: LazyClient::new(),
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
        if let Some(entry) = self.cache.read().await.get(key_id)
            && entry.expires_at > Instant::now()
        {
            return entry.key.decoding_key(alg);
        }

        // Fetch without holding the lock, so a slow fetch doesn't block lookups of cached keys.
        // Concurrent misses for the same key may each fetch it, which is harmless.
        let jwk_set: JwkSet = self.fetch_certs(&jwks_url).await?;
        let jwk = jwk_set.find(key_id).ok_or_else(|| {
            CredentialsError::from_msg(false, "JWKS did not contain a matching `kid`")
        })?;

        let cached = parse_jwk(jwk)?;
        let key = cached.decoding_key(alg)?;

        let entry = CacheEntry {
            key: cached,
            expires_at: Instant::now() + self.ttl,
        };
        self.cache.write().await.insert(key_id.to_string(), entry);

        Ok(key)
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

    async fn fetch_certs(&self, jwks_url: &str) -> Result<JwkSet> {
        let client = self
            .http_client
            .get()
            .await
            .map_err(|e| crate::errors::from_http_error(e, "failed to fetch JWK set"))?;
        // TODO(#3592): add retries
        let response = client
            .get(jwks_url)
            .send()
            .await
            .map_err(|e| crate::errors::from_http_error(e, "failed to fetch JWK set"))?;

        if !response.status().is_success() {
            let err = crate::errors::from_http_response(response, "failed to fetch JWK set").await;
            return Err(err);
        }

        let jwk_set: JwkSet = response
            .json()
            .await
            .map_err(|e| CredentialsError::new(!e.is_decode(), "failed to parse JWK set", e))?;

        Ok(jwk_set)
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use base64::Engine;
    use httptest::matchers::{all_of, request};
    use httptest::responders::json_encoded;
    use httptest::{Expectation, Server};
    use jsonwebtoken::Algorithm;
    use p256::elliptic_curve::sec1::ToSec1Point;
    use rsa::traits::PublicKeyParts;
    use serial_test::parallel;

    type TestResult = anyhow::Result<()>;

    impl JwkClient {
        fn with_ttl(ttl: Duration) -> Self {
            Self {
                cache: Arc::new(RwLock::new(HashMap::new())),
                ttl,
                http_client: LazyClient::new(),
            }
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
                .respond_with(httptest::responders::status_code(500)),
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

        let client = JwkClient::with_ttl(Duration::from_secs(1));
        let jwks_url = format!("http://{}/certs", server.addr());

        // First call, should fetch from URL and cache it.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Second call, should still be cached.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await?;

        // Wait for the cache to expire.
        tokio::time::sleep(Duration::from_secs(2)).await;

        // This call should fetch from URL again.
        let _key = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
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
                .times(4)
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

        let err = client
            .get_or_load_cert("enc-kid", Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported JWK public key use"),
            "{err:?}"
        );

        // Omitted `use` field remains accepted.
        let _key = client
            .get_or_load_cert("no-use-kid", Algorithm::RS256, Some(&jwks_url))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_get_or_load_cert_does_not_follow_redirects() -> TestResult {
        let trap = Server::run();
        trap.expect(
            Expectation::matching(httptest::matchers::any())
                .times(0)
                .respond_with(httptest::responders::status_code(200)),
        );

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(
                    httptest::responders::status_code(302)
                        .insert_header("Location", trap.url("/steal").to_string()),
                ),
        );

        let client = JwkClient::new();
        let jwks_url = format!("http://{}/certs", server.addr());

        let err = client
            .get_or_load_cert(TEST_KEY_ID, Algorithm::RS256, Some(&jwks_url))
            .await
            .unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(err.to_string().contains("302"), "{err}");

        Ok(())
    }
}
