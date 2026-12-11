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

//! Verify [OIDC ID tokens].
//!
//! [Verifier] is used to validate an OIDC ID token.
//! This includes verifying the token's signature against the appropriate
//! JSON Web Key Set (JWKS), and validating its claims, such as audience and issuer.
//!
//! Use [iap::Verifier] to verify [Cloud Identity-Aware Proxy (IAP) signed headers].
//!
//! ## Example: Verifying an ID token
//!
//! ```
//! # use google_cloud_auth::credentials::idtoken;
//! # use google_cloud_auth::credentials::idtoken::verifier::Verifier;
//! # use std::time::Duration;
//! let audience = "https://my-service.a.run.app";
//! let verifier = idtoken::verifier::Builder::new([audience]).build();
//!
//! async fn verify_my_token(verifier: &Verifier, token: &str) -> anyhow::Result<()> {
//!     let claims = verifier.verify(token).await?;
//!
//!     println!("Hello: {:?}", claims["email"]);
//! #   Ok(())
//! }
//! ```
//! [OIDC ID Tokens]: https://cloud.google.com/docs/authentication/token-types#identity-tokens
//! [Cloud Identity-Aware Proxy (IAP) signed headers]: https://cloud.google.com/iap/docs/signed-headers-howto

pub mod iap;

use crate::credentials::internal::jwk_client::JwkClient;
use jsonwebtoken::{Algorithm, Validation};
/// Represents the claims in an ID token.
pub use serde_json::Map;
/// Represents a claim value in an ID token.
pub use serde_json::Value;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Asymmetric signing algorithm accepted in Google OIDC ID tokens.
const ALLOWED_ALGORITHM: Algorithm = Algorithm::RS256;

/// Default JWKS URL for Google OIDC ID tokens.
const DEFAULT_JWKS_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";

/// Issuers accepted in Google OIDC ID tokens.
const ID_TOKEN_ISSUERS: &[&str] = &["https://accounts.google.com", "accounts.google.com"];

/// Builder for constructing an OIDC ID token [Verifier].
pub struct Builder {
    audiences: Vec<String>,
    email: Option<String>,
    jwks_url: Option<String>,
    clock_skew: Option<Duration>,
}

impl Builder {
    /// Create a [Verifier] for ID Tokens with a list of target
    /// audiences for the token verification.
    pub fn new<I, S>(audiences: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let audiences = audiences
            .into_iter()
            .map(|s| s.into())
            .collect::<Vec<String>>();
        Self {
            audiences,
            email: None,
            jwks_url: None,
            clock_skew: None,
        }
    }

    /// The email address of the service account that signed the ID token.
    ///
    /// If provided, the verifier will check that the `email` claim in the
    /// ID token matches this value and that the `email_verified` claim is `true`.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::idtoken::verifier::Builder;
    /// let verifier = Builder::new(["https://my-service.a.run.app"])
    ///     .with_email("service-account@example.com")
    ///     .build();
    /// ```
    pub fn with_email<S: Into<String>>(mut self, email: S) -> Self {
        self.email = Some(email.into());
        self
    }

    /// The URL of the JSON Web Key Set (JWKS) that contains the public keys
    /// that can be used to verify the signature of the ID token.
    ///
    /// If not provided, the default Google OAuth2 certs URL
    /// (`https://www.googleapis.com/oauth2/v3/certs`) will be used.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::idtoken::verifier::Builder;
    /// let verifier = Builder::new(["https://my-service.a.run.app"])
    ///     .with_jwks_url("https://www.googleapis.com/oauth2/v3/certs")
    ///     .build();
    /// ```
    pub fn with_jwks_url<S: Into<String>>(mut self, jwks_url: S) -> Self {
        self.jwks_url = Some(jwks_url.into());
        self
    }

    /// The acceptable clock skew when verifying the token's timestamps.
    ///
    /// This value is used to account for clock differences between the token
    /// issuer and the verifier. The default value is 10 seconds.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_auth::credentials::idtoken::verifier::Builder;
    /// # use std::time::Duration;
    /// let verifier = Builder::new(["https://my-service.a.run.app"])
    ///     .with_clock_skew(Duration::from_secs(60))
    ///     .build();
    /// ```
    pub fn with_clock_skew(mut self, clock_skew: Duration) -> Self {
        self.clock_skew = Some(clock_skew);
        self
    }

    /// Returns a [Verifier] instance with the configured settings.
    pub fn build(self) -> Verifier {
        Verifier {
            // TODO(#3591): Support TPC/REP that can have different issuers
            inner: JwtVerifier::new(
                ALLOWED_ALGORITHM,
                ID_TOKEN_ISSUERS,
                self.audiences,
                self.jwks_url
                    .unwrap_or_else(|| DEFAULT_JWKS_URL.to_string()),
                self.clock_skew.unwrap_or_else(|| Duration::from_secs(10)),
            ),
            email: self.email,
        }
    }
}

/// Verifier is used to verify [OIDC ID Tokens].
///
/// # Example
///
/// ```
/// # use google_cloud_auth::credentials::idtoken::verifier::Builder;
/// # use std::time::Duration;
/// async fn verify_id_token(token: &str) {
///     let verifier = Builder::new(["https://my-service.a.run.app"]).build();
///
///     let claims = verifier.verify(token).await.expect("Failed to verify ID token");
///     println!("Verified claims: {:?}", claims);
/// }
/// ```
///
/// [OIDC ID Tokens]: https://cloud.google.com/docs/authentication/token-types#identity-tokens
#[derive(Debug)]
pub struct Verifier {
    inner: JwtVerifier,
    email: Option<String>,
}

impl Verifier {
    /// Verifies the ID token and returns the claims.
    pub async fn verify(&self, token: &str) -> std::result::Result<Map<String, Value>, Error> {
        let claims = self.inner.verify(token).await?;
        if let Some(email) = &self.email {
            let email_verified = claims
                .get("email_verified")
                .ok_or_else(|| {
                    Error::invalid_field("email_verified", "email_verified claim is missing")
                })?
                .as_bool()
                .ok_or_else(|| {
                    Error::invalid_field("email_verified", "email_verified claim is not a boolean")
                })?;
            if !email_verified {
                return Err(Error::invalid_field(
                    "email_verified",
                    "email_verified claim value is `false`",
                ));
            }
            let token_email = claims
                .get("email")
                .ok_or_else(|| Error::invalid_field("email", "email claim is missing"))?
                .as_str()
                .ok_or_else(|| Error::invalid_field("email", "email claim is not a string"))?;
            if !email.eq(token_email) {
                let err_msg = format!("expected `{email}`, but found `{token_email}`");
                return Err(Error::invalid_field("email", err_msg));
            }
        }

        Ok(claims)
    }
}

/// Shared JWT verification logic pinned to a single signing algorithm, issuer set, and JWKS URL.
#[derive(Debug)]
struct JwtVerifier {
    jwk_client: JwkClient,
    algorithm: Algorithm,
    issuers: &'static [&'static str],
    audiences: Vec<String>,
    jwks_url: String,
    clock_skew: Duration,
}

impl JwtVerifier {
    fn new(
        algorithm: Algorithm,
        issuers: &'static [&'static str],
        audiences: Vec<String>,
        jwks_url: String,
        clock_skew: Duration,
    ) -> Self {
        Self {
            jwk_client: JwkClient::default(),
            algorithm,
            issuers,
            audiences,
            jwks_url,
            clock_skew,
        }
    }

    async fn verify(&self, token: &str) -> std::result::Result<Map<String, Value>, Error> {
        let header = jsonwebtoken::decode_header(token).map_err(Error::decode)?;

        let alg = header.alg;
        if alg != self.algorithm {
            return Err(Error::invalid_field(
                "alg",
                format!(
                    "unexpected signing algorithm: expected {:?}, found {alg:?}",
                    self.algorithm
                ),
            ));
        }

        let key_id = header
            .kid
            .filter(|k| !k.is_empty())
            .ok_or_else(|| Error::invalid_field("kid", "kid header is missing"))?;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let mut validation = Validation::new(self.algorithm);
        validation.leeway = self.clock_skew.as_secs().min(now / 2);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);
        validation.validate_nbf = true;
        validation.set_issuer(self.issuers);
        validation.set_audience(&self.audiences);

        let cert = self
            .jwk_client
            .get_or_load_cert(key_id, self.algorithm, Some(self.jwks_url.clone()))
            .await
            .map_err(Error::load_cert)?;

        let token =
            jsonwebtoken::decode::<Map<String, Value>>(token, &cert, &validation).map_err(|e| {
                match e.kind() {
                    jsonwebtoken::errors::ErrorKind::InvalidIssuer => {
                        Error::invalid_field("iss", e)
                    }
                    jsonwebtoken::errors::ErrorKind::InvalidAudience => {
                        Error::invalid_field("aud", e)
                    }
                    jsonwebtoken::errors::ErrorKind::MissingRequiredClaim(field)
                    | jsonwebtoken::errors::ErrorKind::InvalidClaimFormat(field) => {
                        let field = field.clone();
                        Error::invalid_field(field, e)
                    }
                    _ => Error::invalid(e),
                }
            })?;

        Ok(token.claims)
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// The error type for [Verifier] and [iap::Verifier] errors.
#[derive(thiserror::Error, Debug)]
#[error(transparent)]
pub struct Error(ErrorKind);

impl Error {
    /// A problem decoding JWT token.
    pub fn is_decode(&self) -> bool {
        matches!(self.0, ErrorKind::Decode(_))
    }

    /// A problem validating JWT token accordingly to set criteria.
    pub fn is_invalid(&self) -> bool {
        matches!(self.0, ErrorKind::Invalid(_)) || matches!(self.0, ErrorKind::InvalidField(_, _))
    }

    /// A problem fetching certificates to validate the JWT token.
    pub fn is_load_cert(&self) -> bool {
        matches!(self.0, ErrorKind::LoadingCertificate(_))
    }

    /// A problem to decode the JWT token.
    fn decode<T>(source: T) -> Error
    where
        T: Into<BoxError>,
    {
        Error(ErrorKind::Decode(source.into()))
    }

    /// A problem fetching certificates to validate the JWT token.
    fn load_cert<T>(source: T) -> Error
    where
        T: Into<BoxError>,
    {
        Error(ErrorKind::LoadingCertificate(source.into()))
    }

    /// Validation error of the JWT Token.
    fn invalid<T>(source: T) -> Error
    where
        T: Into<BoxError>,
    {
        Error(ErrorKind::Invalid(source.into()))
    }

    /// Validation error of the JWT Token on a specific field.
    fn invalid_field<S: Into<String>, T>(field: S, source: T) -> Error
    where
        T: Into<BoxError>,
    {
        Error(ErrorKind::InvalidField(field.into(), source.into()))
    }
}

#[derive(thiserror::Error, Debug)]
enum ErrorKind {
    #[error("cannot decode JWT token: {0}")]
    Decode(#[source] BoxError),
    #[error("JWT token is invalid: {0}")]
    Invalid(#[source] BoxError),
    #[error("JWT token `{0}` field is invalid: {1}")]
    InvalidField(String, #[source] BoxError),
    #[error("Failed to fetch certificate: {0}")]
    LoadingCertificate(#[source] BoxError),
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::credentials::idtoken::tests::{
        TEST_KEY_ID, generate_test_id_token, generate_test_id_token_es256,
        generate_test_id_token_es256_with_claims, generate_test_id_token_with_claims,
    };
    use crate::credentials::internal::jwk_client::tests::create_rsa256_jwk_set_response;
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use httptest::matchers::{all_of, request};
    use httptest::responders::{json_encoded, status_code};
    use httptest::{Expectation, Server};
    use jsonwebtoken::{EncodingKey, Header};
    use rsa::pkcs1::EncodeRsaPrivateKey;
    use static_assertions::assert_impl_all;
    use std::collections::HashMap;
    use std::panic::{RefUnwindSafe, UnwindSafe};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    #[tokio::test]
    async fn test_verify_success() -> TestResult {
        let server = Server::run();
        let response = create_rsa256_jwk_set_response();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(response.clone())),
        );

        let audience = "https://example.com";
        let token = generate_test_id_token(audience);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let claims = verifier.verify(token).await?;
        assert!(!claims.is_empty(), "{token:?}");

        let claims = verifier.verify(token).await?;
        assert!(!claims.is_empty(), "{token:?}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_invalid_audience() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let token = generate_test_id_token(audience);
        let token = token.as_str();

        let verifier = Builder::new(["https://wrong-audience.com"])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let result = verifier.verify(token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_invalid());

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_multiple_audience_success() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audiences = ["https://example.com", "https://another_example.com"];
        let verifier = Builder::new(audiences)
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        for audience in audiences {
            let token = generate_test_id_token(audience);
            let token = token.as_str();
            let claims = verifier.verify(token).await?;
            assert!(!claims.is_empty(), "{token:?}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_invalid_issuer() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let mut claims = HashMap::new();
        claims.insert("iss", "https://wrong-issuer.com".into());
        let token = generate_test_id_token_with_claims(audience, claims);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let result = verifier.verify(token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_invalid());

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_email_success() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let email = "test@example.com";
        let mut claims = HashMap::new();
        claims.insert("email", email.into());
        claims.insert("email_verified", true.into());
        let token = generate_test_id_token_with_claims(audience, claims);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_email(email)
            .build();

        let claims = verifier.verify(token).await?;
        assert_eq!(claims["email"].as_str().unwrap(), email);

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_email_mismatch() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let email = "test@example.com";
        let mut claims = HashMap::new();
        claims.insert("email", email.into());
        claims.insert("email_verified", true.into());
        let token = generate_test_id_token_with_claims(audience, claims);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_email("wrong@example.com")
            .build();

        let result = verifier.verify(token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_invalid());
        Ok(())
    }

    #[tokio::test]
    async fn test_verify_expired_token() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let mut claims = HashMap::new();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        claims.insert("exp", (now.as_secs() - 3600).into()); // expired 1 hour ago
        let token = generate_test_id_token_with_claims(audience, claims);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let result = verifier.verify(token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_invalid());

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_email_not_verified() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let email = "test@example.com";
        let mut claims = HashMap::new();
        claims.insert("email", email.into());
        claims.insert("email_verified", false.into());
        let token = generate_test_id_token_with_claims(audience, claims);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_email(email)
            .build();

        let result = verifier.verify(token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_invalid());
        Ok(())
    }

    #[tokio::test]
    async fn test_verify_missing_email_verified() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let email = "test@example.com";
        let mut claims = HashMap::new();
        claims.insert("email", email.into());
        let token = generate_test_id_token_with_claims(audience, claims);

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_email(email)
            .build();

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`email_verified`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_missing_email() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let mut claims = HashMap::new();
        claims.insert("email_verified", true.into());
        let token = generate_test_id_token_with_claims(audience, claims);

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_email("test@example.com")
            .build();

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`email`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_invalid_email_claim_types() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_email("test@example.com")
            .build();

        let mut bad_verified = HashMap::new();
        bad_verified.insert("email", "test@example.com".into());
        bad_verified.insert("email_verified", "true".into());
        let token = generate_test_id_token_with_claims(audience, bad_verified);
        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`email_verified`"), "{err}");

        let mut bad_email = HashMap::new();
        bad_email.insert("email", 123.into());
        bad_email.insert("email_verified", true.into());
        let token = generate_test_id_token_with_claims(audience, bad_email);
        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`email`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_clock_skew() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let mut claims = HashMap::new();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        claims.insert("exp", (now.as_secs() - 5).into()); // expired 5 seconds ago
        let token = generate_test_id_token_with_claims(audience, claims);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .with_clock_skew(Duration::from_secs(60))
            .build();

        let _claims = verifier.verify(token).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_decode_error() -> TestResult {
        let audience = "https://example.com";
        let verifier = Builder::new([audience]).build();
        let invalid_token = "invalid.token.format";

        let result = verifier.verify(invalid_token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_decode());

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_missing_kid() -> TestResult {
        let header = Header::new(Algorithm::RS256);
        let claims: HashMap<&str, Value> = HashMap::new();

        let private_cert = crate::credentials::tests::RSA_PRIVATE_KEY
            .to_pkcs1_der()
            .expect("Failed to encode private key to PKCS#1 DER");

        let private_key = EncodingKey::from_rsa_der(private_cert.as_bytes());

        let token =
            jsonwebtoken::encode(&header, &claims, &private_key).expect("failed to encode jwt");

        let verifier = Builder::new(["https://example.com"]).build();

        let result = verifier.verify(&token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_invalid());

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_load_cert_error() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(status_code(404)),
        );

        let audience = "https://example.com";
        let token = generate_test_id_token(audience);
        let token = token.as_str();

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let result = verifier.verify(token).await;
        assert!(result.is_err(), "{result:?}");
        assert!(result.unwrap_err().is_load_cert());

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_es256_rejected() -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let audience = "https://example.com";
        let token = generate_test_id_token_es256(audience);

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_iap_es256_token_rejected() -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let audience = "https://example.com";
        let mut claims = HashMap::new();
        claims.insert("iss", "https://cloud.google.com/iap".into());
        let token = generate_test_id_token_es256_with_claims(audience, claims);

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_iap_issuer_rs256_rejected() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let mut claims = HashMap::new();
        claims.insert("iss", "https://cloud.google.com/iap".into());
        let token = generate_test_id_token_with_claims(audience, claims);

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`iss`"), "{err}");

        Ok(())
    }

    fn token_with_algorithm(alg: Algorithm, kid: &str) -> String {
        let mut header = Header::new(alg);
        header.kid = Some(kid.to_string());
        let encoded_header = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
        let encoded_payload = URL_SAFE_NO_PAD.encode(b"{}");
        let encoded_sig = URL_SAFE_NO_PAD.encode(b"sig");
        format!("{encoded_header}.{encoded_payload}.{encoded_sig}")
    }

    #[test_case(Algorithm::HS256)]
    #[test_case(Algorithm::HS384)]
    #[test_case(Algorithm::HS512)]
    #[test_case(Algorithm::RS384)]
    #[test_case(Algorithm::RS512)]
    #[test_case(Algorithm::PS256)]
    #[test_case(Algorithm::ES256)]
    #[test_case(Algorithm::ES384)]
    #[test_case(Algorithm::EdDSA)]
    #[tokio::test]
    async fn test_verify_disallowed_algorithm_with_custom_jwks_url(alg: Algorithm) -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let verifier = Builder::new(["https://example.com"])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let token = token_with_algorithm(alg, TEST_KEY_ID);
        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_hs256_signed_token_rejected_with_custom_jwks_url() -> TestResult {
        // Server has no expectations, so any HTTP request fails the test.
        let server = Server::run();
        let audience = "https://example.com";
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();

        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some(TEST_KEY_ID.to_string());
        let claims = serde_json::json!({
            "aud": audience,
            "iss": "accounts.google.com",
            "exp": now + 3600,
            "iat": now,
        });
        let token =
            jsonwebtoken::encode(&header, &claims, &EncodingKey::from_secret(b"test-secret")?)?;

        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let err = verifier.verify(&token).await.unwrap_err();
        assert!(err.is_invalid(), "{err:?}");
        assert!(err.to_string().contains("`alg`"), "{err}");

        Ok(())
    }

    #[test_case(Algorithm::HS256)]
    #[test_case(Algorithm::ES256)]
    #[tokio::test]
    async fn test_verify_disallowed_algorithm_default_jwks_url(alg: Algorithm) -> TestResult {
        let verifier = Builder::new(["https://example.com"]).build();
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
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        // Populate the cache with a valid RS256 token.
        let valid_token = generate_test_id_token(audience);
        verifier.verify(&valid_token).await?;

        // Tokens using disallowed algorithms must still be rejected even for a cached kid.
        for alg in [
            Algorithm::HS256,
            Algorithm::RS384,
            Algorithm::PS256,
            Algorithm::ES256,
        ] {
            let token = token_with_algorithm(alg, TEST_KEY_ID);
            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "{alg:?}: {err:?}");
        }

        Ok(())
    }

    fn sign_rs256_raw(claims: &Value) -> String {
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(TEST_KEY_ID.to_string());
        let private_cert = crate::credentials::tests::RSA_PRIVATE_KEY
            .to_pkcs1_der()
            .expect("Failed to encode private key to PKCS#1 DER");
        let private_key = EncodingKey::from_rsa_der(private_cert.as_bytes());
        jsonwebtoken::encode(&header, claims, &private_key).expect("failed to encode jwt")
    }

    #[tokio::test]
    async fn test_verify_missing_or_null_required_claims() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();

        let cases = [
            (
                "iss",
                serde_json::json!({ "aud": audience, "exp": now + 3600 }),
            ),
            (
                "iss",
                serde_json::json!({ "iss": null, "aud": audience, "exp": now + 3600 }),
            ),
            (
                "aud",
                serde_json::json!({ "iss": "accounts.google.com", "exp": now + 3600 }),
            ),
            (
                "aud",
                serde_json::json!({ "iss": "accounts.google.com", "aud": null, "exp": now + 3600 }),
            ),
            (
                "exp",
                serde_json::json!({ "iss": "accounts.google.com", "aud": audience }),
            ),
            (
                "exp",
                serde_json::json!({ "iss": "accounts.google.com", "aud": audience, "exp": null }),
            ),
        ];

        for (field, payload) in cases {
            let token = sign_rs256_raw(&payload);
            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "{field} ({payload}): {err:?}");
            assert!(
                err.to_string().contains(&format!("`{field}`")),
                "{field} ({payload}): {err}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_invalid_nbf_rejected() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        let cases: [Value; 3] = [(now + 120).into(), Value::Null, "not-a-timestamp".into()];
        for nbf in cases {
            let mut claims = HashMap::new();
            claims.insert("nbf", nbf.clone());
            let token = generate_test_id_token_with_claims(audience, claims);

            let err = verifier.verify(&token).await.unwrap_err();
            assert!(err.is_invalid(), "nbf={nbf}: {err:?}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_verify_valid_nbf_accepted() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![request::path("/certs"),])
                .times(1)
                .respond_with(json_encoded(create_rsa256_jwk_set_response())),
        );

        let audience = "https://example.com";
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let verifier = Builder::new([audience])
            .with_jwks_url(format!("http://{}/certs", server.addr()))
            .build();

        // Omitted nbf, past nbf, and slightly-future nbf within default 10s skew all pass.
        for nbf in [None, Some(now - 60), Some(now + 5)] {
            let mut claims = HashMap::new();
            if let Some(nbf) = nbf {
                claims.insert("nbf", nbf.into());
            }
            let token = generate_test_id_token_with_claims(audience, claims);
            verifier.verify(&token).await?;
        }

        Ok(())
    }

    #[test]
    fn test_build_default_jwks_url_pinned() {
        let verifier = Builder::new(["https://example.com"]).build();
        assert_eq!(verifier.inner.jwks_url, DEFAULT_JWKS_URL);

        let custom = "https://example.com/jwks";
        let verifier = Builder::new(["https://example.com"])
            .with_jwks_url(custom)
            .build();
        assert_eq!(verifier.inner.jwks_url, custom);
    }

    #[test]
    fn test_auto_traits() {
        assert_impl_all!(Builder: Send, Sync, UnwindSafe, RefUnwindSafe);
        assert_impl_all!(Verifier: Send, Sync);

        fn assert_send<T: Send>(_: T) {}
        let verifier = Builder::new(["https://example.com"]).build();
        let _ = move || {
            assert_send(verifier.verify("token"));
        };
    }
}
