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

//! Verify [Cloud Identity-Aware Proxy (IAP) signed headers].
//!
//! [Verifier] validates the `X-Goog-IAP-JWT-Assertion` JSON Web Token (JWT)
//! sent by Cloud IAP to backend applications. It verifies the `ES256` signature
//! against the IAP JSON Web Key Set (JWKS) and validates the `iss`, `aud`,
//! `exp`, `nbf`, and `iat` claims.
//!
//! ## Example: Verifying an IAP signed header
//!
//! ```
//! # use google_cloud_auth::credentials::idtoken::verifier::iap;
//! # async fn sample() -> anyhow::Result<()> {
//! let audience = "/projects/123456789/global/backendServices/987654321";
//! let verifier = iap::Builder::new([audience]).build()?;
//!
//! async fn verify_iap_header(verifier: &iap::Verifier, token: &str) -> anyhow::Result<()> {
//!     let claims = verifier.verify(token).await?;
//!     println!("Authenticated user: {:?}", claims.get("email"));
//!     Ok(())
//! }
//! # let _ = verify_iap_header;
//! # Ok(())
//! # }
//! ```
//! [Cloud Identity-Aware Proxy (IAP) signed headers]: https://cloud.google.com/iap/docs/signed-headers-howto

use super::{Error, JwtVerifier, Map, Value};
use crate::BuildResult;
use crate::build_errors::Error as BuilderError;
use jsonwebtoken::Algorithm;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Asymmetric signing algorithm used by Cloud IAP signed headers.
const IAP_SIGNING_ALGORITHM: Algorithm = Algorithm::ES256;

/// Default JWKS URL for Cloud IAP signed headers.
const DEFAULT_JWKS_URL: &str = "https://www.gstatic.com/iap/verify/public_key-jwk";

/// Issuer for Cloud IAP signed headers.
const IAP_ISSUER: &str = "https://cloud.google.com/iap";

/// Issuers accepted in Cloud IAP signed headers.
const IAP_ISSUERS: &[&str] = &[IAP_ISSUER];

/// Default acceptable clock skew recommended by Cloud IAP documentation.
const DEFAULT_CLOCK_SKEW: Duration = Duration::from_secs(30);

/// Builder for constructing a Cloud IAP [Verifier].
#[derive(Debug)]
pub struct Builder {
    audiences: Vec<String>,
    jwks_url: Option<String>,
    clock_skew: Duration,
}

impl Builder {
    /// Creates a new [Builder] with the expected target IAP audience(s).
    ///
    /// For example, `/projects/<project-number>/global/backendServices/<service-id>`
    /// or `/projects/<project-number>/apps/<app-id>`.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::idtoken::verifier::iap::Builder;
    /// # fn sample() -> anyhow::Result<()> {
    /// let verifier = Builder::new(["/projects/123456789/global/backendServices/987654321"])
    ///     .build()?;
    /// # let _ = verifier;
    /// # Ok(())
    /// # }
    /// ```
    pub fn new<I, S>(audiences: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let audiences = audiences.into_iter().map(Into::into).collect();
        Self {
            audiences,
            jwks_url: None,
            clock_skew: DEFAULT_CLOCK_SKEW,
        }
    }

    /// Sets a custom JSON Web Key Set (JWKS) URL containing the public keys
    /// used to verify the IAP JWT signature.
    ///
    /// If not provided, the default Cloud IAP certs URL
    /// (`https://www.gstatic.com/iap/verify/public_key-jwk`) is used.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::idtoken::verifier::iap::Builder;
    /// # fn sample() -> anyhow::Result<()> {
    /// let verifier = Builder::new(["/projects/123456789/global/backendServices/987654321"])
    ///     .with_jwks_url("https://www.gstatic.com/iap/verify/public_key-jwk")
    ///     .build()?;
    /// # let _ = verifier;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_jwks_url<S: Into<String>>(mut self, jwks_url: S) -> Self {
        self.jwks_url = Some(jwks_url.into());
        self
    }

    /// Sets the acceptable clock skew when verifying the token's timestamps.
    ///
    /// This accounts for clock differences between IAP and the verifier.
    /// Sub-second precision is truncated to whole seconds. The default value
    /// is 30 seconds.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::idtoken::verifier::iap::Builder;
    /// # use std::time::Duration;
    /// # fn sample() -> anyhow::Result<()> {
    /// let verifier = Builder::new(["/projects/123456789/global/backendServices/987654321"])
    ///     .with_clock_skew(Duration::from_secs(60))
    ///     .build()?;
    /// # let _ = verifier;
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_clock_skew(mut self, clock_skew: Duration) -> Self {
        self.clock_skew = clock_skew;
        self
    }

    /// Builds a Cloud IAP [Verifier] with the configured settings.
    ///
    /// # Errors
    ///
    /// Returns a [BuilderError] if `audiences` is empty or contains an empty
    /// or whitespace-only string.
    pub fn build(self) -> BuildResult<Verifier> {
        if self.audiences.is_empty() || self.audiences.iter().any(|a| a.trim().is_empty()) {
            return Err(BuilderError::missing_field("audiences"));
        }
        Ok(Verifier {
            inner: JwtVerifier::new(
                IAP_SIGNING_ALGORITHM,
                IAP_ISSUERS,
                self.audiences,
                self.jwks_url
                    .unwrap_or_else(|| DEFAULT_JWKS_URL.to_string()),
                self.clock_skew,
            ),
        })
    }
}

/// Verifies [Cloud Identity-Aware Proxy (IAP) signed-header JWTs].
///
/// Re-use a single `Verifier` instance across requests to benefit from public
/// key caching.
///
/// # Example
///
/// ```
/// # use google_cloud_auth::credentials::idtoken::verifier::iap::{Builder, Verifier};
/// # fn build_verifier() -> anyhow::Result<Verifier> {
/// let verifier = Builder::new(["/projects/123456789/global/backendServices/987654321"])
///     .build()?;
/// # Ok(verifier)
/// # }
///
/// async fn verify_iap_jwt(verifier: &Verifier, token: &str) -> anyhow::Result<()> {
///     let claims = verifier.verify(token).await?;
///     println!("Verified claims: {:?}", claims);
///     Ok(())
/// }
/// ```
///
/// [Cloud Identity-Aware Proxy (IAP) signed-header JWTs]: https://cloud.google.com/iap/docs/signed-headers-howto
#[derive(Debug)]
pub struct Verifier {
    inner: JwtVerifier,
}

impl Verifier {
    /// Verifies the Cloud IAP JWT and returns its decoded claims.
    ///
    /// # Errors
    ///
    /// Returns an [Error] if:
    /// - The token header cannot be decoded ([`Error::is_decode`]).
    /// - The signing algorithm is not `ES256`, the `kid` header is missing or
    ///   empty, the cryptographic signature is invalid, or the `iss`, `aud`,
    ///   `exp`, `nbf`, or `iat` claims fail validation ([`Error::is_invalid`]).
    /// - Fetching or parsing the IAP JWKS fails ([`Error::is_load_cert`]).
    pub async fn verify(&self, token: &str) -> std::result::Result<Map<String, Value>, Error> {
        let claims = self.inner.verify(token).await?;
        validate_iat(&claims, self.inner.clock_skew)?;
        Ok(claims)
    }
}

fn validate_iat(
    claims: &Map<String, Value>,
    clock_skew: Duration,
) -> std::result::Result<(), Error> {
    let iat = claims
        .get("iat")
        .ok_or_else(|| Error::invalid_field("iat", "iat claim is missing"))?
        .as_u64()
        .ok_or_else(|| Error::invalid_field("iat", "iat claim must be a non-negative integer"))?;

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let max_iat = now.saturating_add(clock_skew.as_secs());
    if iat > max_iat {
        return Err(Error::invalid_field(
            "iat",
            format!("iat claim ({iat}) is in the future"),
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::idtoken::tests::{
        TEST_KEY_ID, generate_test_id_token, generate_test_id_token_es256_with_claims,
    };
    use crate::credentials::internal::jwk_client::tests::create_es256_jwk_set_response;
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use httptest::matchers::{all_of, request};
    use httptest::responders::{json_encoded, status_code};
    use httptest::{Expectation, Server};
    use jsonwebtoken::Header;
    use p256::ecdsa::signature::Signer as _;
    use p256::ecdsa::{Signature, SigningKey};
    use serde_json::json;
    use static_assertions::assert_impl_all;
    use std::collections::HashMap;
    use std::panic::{RefUnwindSafe, UnwindSafe};
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    const TEST_IAP_AUDIENCE: &str = "/projects/123456789/global/backendServices/987654321";

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after UNIX_EPOCH")
            .as_secs()
    }

    fn sign_es256_with_key(kid: Option<&str>, claims: &Value, key: &SigningKey) -> String {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = kid.map(str::to_string);
        let signing_input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).expect("header serializes")),
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).expect("claims serialize")),
        );
        let sig: Signature = key.sign(signing_input.as_bytes());
        format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()))
    }

    fn sign_es256_raw(kid: Option<&str>, claims: &Value) -> String {
        let key = SigningKey::from(crate::credentials::tests::ES256_PRIVATE_KEY.clone());
        sign_es256_with_key(kid, claims, &key)
    }

    fn generate_iap_token(audience: &str) -> String {
        let now = now_secs();
        sign_es256_raw(
            Some(TEST_KEY_ID),
            &json!({
                "iss": IAP_ISSUER,
                "aud": audience,
                "sub": "accounts.google.com:123456789",
                "email": "alice@example.com",
                "iat": now,
                "exp": now + 600,
            }),
        )
    }

    fn token_with_algorithm(alg: Algorithm, kid: &str) -> String {
        let mut header = Header::new(alg);
        header.kid = Some(kid.to_string());
        let encoded_header =
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).expect("header serializes"));
        let encoded_payload = URL_SAFE_NO_PAD.encode(b"{}");
        let encoded_sig = URL_SAFE_NO_PAD.encode(b"sig");
        format!("{encoded_header}.{encoded_payload}.{encoded_sig}")
    }

    #[test]
    fn test_build_default_jwks_url_pinned() -> TestResult {
        let verifier = Builder::new([TEST_IAP_AUDIENCE]).build()?;
        assert_eq!(verifier.inner.jwks_url, DEFAULT_JWKS_URL);

        let custom = "https://example.com/jwks";
        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(custom)
            .build()?;
        assert_eq!(verifier.inner.jwks_url, custom);

        Ok(())
    }

    #[test]
    fn test_build_empty_audiences_fails() {
        let err = Builder::new::<[&str; 0], _>([]).build().unwrap_err();
        assert!(err.is_missing_field(), "{err:?}");
        assert!(err.to_string().contains("audiences"), "{err}");
    }

    #[test]
    fn test_build_blank_audience_fails() {
        for audiences in [
            vec![""],
            vec!["   "],
            vec![TEST_IAP_AUDIENCE, ""],
            vec![TEST_IAP_AUDIENCE, " \t "],
        ] {
            let err = Builder::new(audiences.clone()).build().unwrap_err();
            assert!(err.is_missing_field(), "{audiences:?}: {err:?}");
            assert!(
                err.to_string().contains("audiences"),
                "{audiences:?}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn test_verify_success() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let token = generate_iap_token(TEST_IAP_AUDIENCE);
        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        // Real IAP tokens omit `email_verified`; verify succeeds and caches key.
        let claims = verifier.verify(&token).await?;
        assert_eq!(claims.get("iss").and_then(Value::as_str), Some(IAP_ISSUER));
        assert_eq!(
            claims.get("aud").and_then(Value::as_str),
            Some(TEST_IAP_AUDIENCE)
        );
        assert_eq!(
            claims.get("email").and_then(Value::as_str),
            Some("alice@example.com")
        );
        assert!(claims.get("email_verified").is_none());

        // Second verification hits cache without another HTTP request.
        let claims = verifier.verify(&token).await?;
        assert_eq!(claims.get("iss").and_then(Value::as_str), Some(IAP_ISSUER));

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_multiple_audience_success() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let audiences = [
            "/projects/123456789/global/backendServices/111",
            "/projects/123456789/global/backendServices/222",
        ];
        let verifier = Builder::new(audiences)
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        for audience in audiences {
            let token = generate_iap_token(audience);
            let claims = verifier.verify(&token).await?;
            assert_eq!(claims.get("aud").and_then(Value::as_str), Some(audience));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_rs256_oauth2_token_rejected() -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let token = generate_test_id_token(TEST_IAP_AUDIENCE);

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[test_case(Algorithm::RS256)]
    #[test_case(Algorithm::RS384)]
    #[test_case(Algorithm::RS512)]
    #[test_case(Algorithm::PS256)]
    #[test_case(Algorithm::HS256)]
    #[test_case(Algorithm::HS384)]
    #[test_case(Algorithm::HS512)]
    #[test_case(Algorithm::ES384)]
    #[test_case(Algorithm::EdDSA)]
    #[tokio::test]
    async fn test_verify_disallowed_algorithm_with_custom_jwks_url(alg: Algorithm) -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let token = token_with_algorithm(alg, TEST_KEY_ID);
        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[test_case(Algorithm::RS256)]
    #[test_case(Algorithm::HS256)]
    #[tokio::test]
    async fn test_verify_disallowed_algorithm_default_jwks_url(alg: Algorithm) -> TestResult {
        let verifier = Builder::new([TEST_IAP_AUDIENCE]).build()?;
        let token = token_with_algorithm(alg, TEST_KEY_ID);

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_disallowed_algorithm_with_cached_kid() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        // Populate cache with a valid ES256 IAP token.
        let valid_token = generate_iap_token(TEST_IAP_AUDIENCE);
        verifier.verify(&valid_token).await?;

        for alg in [
            Algorithm::RS256,
            Algorithm::HS256,
            Algorithm::ES384,
            Algorithm::PS256,
        ] {
            let token = token_with_algorithm(alg, TEST_KEY_ID);
            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "{alg:?}: {err:?}");
        }

        Ok(())
    }

    #[test_case("https://accounts.google.com")]
    #[test_case("accounts.google.com")]
    #[test_case("https://wrong-issuer.example.com")]
    #[tokio::test]
    async fn test_verify_invalid_issuer(issuer: &str) -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let mut claims = HashMap::new();
        claims.insert("iss", issuer.into());
        let token = generate_test_id_token_es256_with_claims(TEST_IAP_AUDIENCE, claims);

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`iss`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_invalid_audience() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let token = generate_iap_token(TEST_IAP_AUDIENCE);
        let verifier = Builder::new(["/projects/123456789/global/backendServices/other"])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`aud`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_missing_required_claims() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;
        let now = now_secs();

        let cases = [
            (
                "iss",
                json!({ "aud": TEST_IAP_AUDIENCE, "iat": now, "exp": now + 600 }),
            ),
            (
                "aud",
                json!({ "iss": IAP_ISSUER, "iat": now, "exp": now + 600 }),
            ),
            (
                "exp",
                json!({ "iss": IAP_ISSUER, "aud": TEST_IAP_AUDIENCE, "iat": now }),
            ),
            (
                "iat",
                json!({ "iss": IAP_ISSUER, "aud": TEST_IAP_AUDIENCE, "exp": now + 600 }),
            ),
        ];

        for (missing_claim, payload) in cases {
            let token = sign_es256_raw(Some(TEST_KEY_ID), &payload);
            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "missing {missing_claim}: {err:?}");
            assert!(
                err.to_string().contains(&format!("`{missing_claim}`")),
                "missing {missing_claim}: {err}"
            );
        }

        Ok(())
    }

    #[test_case(json!("not-a-number"))]
    #[test_case(json!(-10))]
    #[test_case(json!(12.34))]
    #[test_case(json!(null))]
    #[tokio::test]
    async fn test_verify_invalid_iat_type(iat_value: Value) -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let now = now_secs();
        let token = sign_es256_raw(
            Some(TEST_KEY_ID),
            &json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": iat_value,
                "exp": now + 600,
            }),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`iat`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_future_iat_rejected() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let now = now_secs();
        let token = sign_es256_raw(
            Some(TEST_KEY_ID),
            &json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now + 120,
                "exp": now + 720,
            }),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`iat`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_expired_token() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let now = now_secs();
        let token = sign_es256_raw(
            Some(TEST_KEY_ID),
            &json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now - 3600,
                "exp": now - 600,
            }),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_future_nbf_rejected() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let now = now_secs();
        let token = sign_es256_raw(
            Some(TEST_KEY_ID),
            &json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now,
                "nbf": now + 120,
                "exp": now + 720,
            }),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_invalid_signature_rejected() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        // Tampered payload with original signature.
        let valid_token = generate_iap_token(TEST_IAP_AUDIENCE);
        let parts: Vec<&str> = valid_token.split('.').collect();
        let now = now_secs();
        let tampered_payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "email": "attacker@example.com",
                "iat": now,
                "exp": now + 600,
            }))
            .expect("payload serializes"),
        );
        let tampered_token = format!("{}.{}.{}", parts[0], tampered_payload, parts[2]);
        let err = verifier.verify(&tampered_token).await.unwrap_err();
        assert!(err.is_invalid(), "tampered payload: {err:?}");

        // Validly structured ES256 JWT signed with a different P-256 key.
        let other_key = SigningKey::from_bytes(&[7u8; 32].into())
            .expect("fixed non-zero scalar is a valid P-256 key");
        let wrong_key_token = sign_es256_with_key(
            Some(TEST_KEY_ID),
            &json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now,
                "exp": now + 600,
            }),
            &other_key,
        );
        let err = verifier.verify(&wrong_key_token).await.unwrap_err();
        assert!(err.is_invalid(), "wrong signing key: {err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_default_clock_skew_30s() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;
        let now = now_secs();

        // Within default 30s skew: exp -15s, iat +15s, and nbf +15s are accepted.
        let accepted_cases = [
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now - 600,
                "exp": now - 15,
            }),
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now + 15,
                "exp": now + 600,
            }),
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now,
                "nbf": now + 15,
                "exp": now + 600,
            }),
        ];
        for payload in accepted_cases {
            let token = sign_es256_raw(Some(TEST_KEY_ID), &payload);
            verifier.verify(&token).await?;
        }

        // Beyond default 30s skew (and below jsonwebtoken's 60s default):
        // exp -45s, iat +45s, and nbf +45s are rejected.
        let rejected_cases = [
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now - 600,
                "exp": now - 45,
            }),
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now + 45,
                "exp": now + 600,
            }),
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now,
                "nbf": now + 45,
                "exp": now + 600,
            }),
        ];
        for payload in rejected_cases {
            let token = sign_es256_raw(Some(TEST_KEY_ID), &payload);
            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "{payload}: {err:?}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_custom_clock_skew() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(2)
                .respond_with(json_encoded(create_es256_jwk_set_response())),
        );

        let now = now_secs();
        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_clock_skew(Duration::from_secs(60))
            .build()?;

        // Custom 60s skew applies to exp, iat, and nbf.
        let cases = [
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now - 600,
                "exp": now - 45,
            }),
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now + 45,
                "exp": now + 600,
            }),
            json!({
                "iss": IAP_ISSUER,
                "aud": TEST_IAP_AUDIENCE,
                "iat": now,
                "nbf": now + 45,
                "exp": now + 600,
            }),
        ];
        for payload in cases {
            let token = sign_es256_raw(Some(TEST_KEY_ID), &payload);
            verifier.verify(&token).await?;
        }

        // Large clock skew values do not panic on leeway arithmetic.
        let max_skew_verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_clock_skew(Duration::MAX)
            .build()?;
        let token = generate_iap_token(TEST_IAP_AUDIENCE);
        max_skew_verifier.verify(&token).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_decode_error() -> TestResult {
        let verifier = Builder::new([TEST_IAP_AUDIENCE]).build()?;
        let err = verifier.verify("invalid.token.format").await.unwrap_err();
        assert!(err.is_decode(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_missing_or_empty_kid() -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let now = now_secs();
        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        for kid in [None, Some("")] {
            let token = sign_es256_raw(
                kid,
                &json!({
                    "iss": IAP_ISSUER,
                    "aud": TEST_IAP_AUDIENCE,
                    "iat": now,
                    "exp": now + 600,
                }),
            );

            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "kid={kid:?}: {err:?}");
            assert!(err.to_string().contains("`kid`"), "kid={kid:?}: {err}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_load_cert_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs")])
                .times(1)
                .respond_with(status_code(404)),
        );

        let token = generate_iap_token(TEST_IAP_AUDIENCE);
        let verifier = Builder::new([TEST_IAP_AUDIENCE])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build()?;

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_load_cert(), "{err:?}");

        Ok(())
    }

    #[test]
    fn test_auto_traits() -> TestResult {
        assert_impl_all!(Builder: Send, Sync, UnwindSafe, RefUnwindSafe);
        assert_impl_all!(Verifier: Send, Sync);

        fn assert_send<T: Send>(_: T) {}
        let verifier = Builder::new([TEST_IAP_AUDIENCE]).build()?;
        let _ = move || {
            assert_send(verifier.verify("token"));
        };
        Ok(())
    }
}
