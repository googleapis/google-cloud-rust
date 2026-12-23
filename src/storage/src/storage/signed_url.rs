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

use crate::{error::SigningError, signed_url::UrlStyle, storage::client::ENCODED_CHARS};
use google_cloud_auth::signer::Signer;
use jiff::Timestamp;
use percent_encoding::{AsciiSet, utf8_percent_encode};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// The set of characters to percent-encode in signed URL object names.
///
/// Same as [`ENCODED_CHARS`], except `/` is left unencoded as it is the
/// [resource path] separator. Encoding all other non-unreserved
/// characters means URL parsers and HTTP clients send the path unchanged, so it
/// matches the canonical URI that we sign.
///
/// [resource path]: https://cloud.google.com/storage/docs/authentication/canonical-requests#resource-path
const PATH_ENCODE_SET: AsciiSet = ENCODED_CHARS.remove(b'/');

/// Creates [Signed URLs].
///
/// This builder allows you to generate signed URLs for Google Cloud Storage objects and buckets.
/// [Signed URLs] provide a way to give time-limited read or write access to specific resources
/// without sharing your credentials.
///
/// This implementation uses the [V4 signing process].
///
/// # Example: Generating a Signed URL
///
/// ## Generating a Signed URL for Downloading an Object (GET)
///
/// ```
/// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
/// use std::time::Duration;
/// use google_cloud_auth::signer::Signer;
/// # async fn run(signer: &Signer) -> anyhow::Result<()> {
/// let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
///     .with_method(http::Method::GET)
///     .with_expiration(Duration::from_secs(3600)) // 1 hour
///     .sign_with(signer)
///     .await?;
///
/// println!("Signed URL: {}", url);
/// # Ok(())
/// # }
/// ```
///
/// ## Generating a Signed URL for Uploading an Object (PUT)
///
/// ```
/// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
/// use std::time::Duration;
/// # use google_cloud_auth::signer::Signer;
///
/// # async fn run(signer: &Signer) -> anyhow::Result<()> {
/// let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
///     .with_method(http::Method::PUT)
///     .with_expiration(Duration::from_secs(3600)) // 1 hour
///     .with_header("content-type", "application/json") // Optional: Enforce content type
///     .sign_with(signer)
///     .await?;
///
/// println!("Upload URL: {}", url);
/// # Ok(())
/// # }
/// ```
///
/// # Example: Creating a Signer
///
/// You can use `google-cloud-auth` to create a `Signer`.
///
/// ## Using [Application Default Credentials] (ADC)
///
/// This is the recommended way for most applications. It automatically finds credentials
/// from the environment. See how [Application Default Credentials] works.
///
/// ```
/// use google_cloud_auth::credentials::Builder;
/// use google_cloud_auth::signer::Signer;
///
/// # fn build_signer() -> anyhow::Result<()> {
/// let signer = Builder::default().build_signer()?;
/// # Ok(())
/// # }
/// ```
///
/// ## Using a Service Account Key File
///
/// This is useful when you have a specific service account key file (JSON) and want to use it directly.
/// Service account based signers work by local signing and do not make network requests, which can be
/// useful in environments where network access is restricted and performance is critical.
///
/// <div class="warning">
///     <strong>Caution:</strong> Service account keys are a security risk if not managed correctly.
///     See <a href="https://docs.cloud.google.com/iam/docs/best-practices-for-managing-service-account-keys">
///     Best practices for managing service account keys</a> for more information.
/// </div>
///
/// ```
/// use google_cloud_auth::credentials::service_account::Builder;
/// use google_cloud_auth::signer::Signer;
///
/// # async fn build_signer() -> anyhow::Result<()> {
/// let service_account_key = serde_json::json!({ /* add details here */ });
///
/// let signer = Builder::new(service_account_key).build_signer()?;
/// # Ok(())
/// # }
/// ```
///
/// [Application Default Credentials]: https://docs.cloud.google.com/docs/authentication/application-default-credentials
/// [signed urls]: https://docs.cloud.google.com/storage/docs/access-control/signed-urls
/// [V4 signing process]: https://docs.cloud.google.com/storage/docs/access-control/signed-urls
#[derive(Debug)]
pub struct SignedUrlBuilder {
    scope: SigningScope,
    method: http::Method,
    expiration: std::time::Duration,
    headers: BTreeMap<String, String>,
    query_parameters: BTreeMap<String, String>,
    endpoint: Option<String>,
    universe_domain: Option<String>,
    client_email: Option<String>,
    timestamp: Timestamp,
    url_style: UrlStyle,
}

#[derive(Debug)]
enum SigningScope {
    Bucket(String),
    Object(String, String),
}

impl SigningScope {
    fn raw_bucket(&self) -> &str {
        match self {
            SigningScope::Bucket(bucket) => bucket,
            SigningScope::Object(bucket, _) => bucket,
        }
    }

    fn bucket_host(bucket_id: &str, host: &str, url_style: UrlStyle) -> String {
        match url_style {
            UrlStyle::PathStyle => host.to_string(),
            UrlStyle::BucketBoundHostname => host.to_string(),
            UrlStyle::VirtualHostedStyle => format!("{bucket_id}.{host}"),
        }
    }

    fn bucket_endpoint(bucket_id: &str, scheme: &str, host: &str, url_style: UrlStyle) -> String {
        let bucket_host = Self::bucket_host(bucket_id, host, url_style);
        format!("{scheme}://{bucket_host}")
    }

    fn canonical_uri(&self, bucket_id: &str, url_style: UrlStyle) -> String {
        match self {
            SigningScope::Object(_, object) => {
                let encoded_object = utf8_percent_encode(object, &PATH_ENCODE_SET);
                match url_style {
                    UrlStyle::PathStyle => {
                        format!("/{bucket_id}/{encoded_object}")
                    }
                    UrlStyle::BucketBoundHostname => {
                        format!("/{encoded_object}")
                    }
                    UrlStyle::VirtualHostedStyle => {
                        format!("/{encoded_object}")
                    }
                }
            }
            SigningScope::Bucket(_) => match url_style {
                UrlStyle::PathStyle => {
                    format!("/{bucket_id}")
                }
                UrlStyle::BucketBoundHostname | UrlStyle::VirtualHostedStyle => {
                    // The bucket is in the host name and the path is empty. Clients
                    // send `/` as the request path, and the signature must match.
                    "/".to_string()
                }
            },
        }
    }

    fn canonical_url(
        &self,
        bucket_id: &str,
        scheme: &str,
        host: &str,
        url_style: UrlStyle,
    ) -> String {
        let bucket_endpoint = Self::bucket_endpoint(bucket_id, scheme, host, url_style);
        let uri = self.canonical_uri(bucket_id, url_style);
        format!("{bucket_endpoint}{uri}")
    }
}

/// Expected prefix for bucket resource names (`projects/_/buckets/{bucket_id}`).
const BUCKET_NAME_PREFIX: &str = "projects/_/buckets/";

/// Validates that `bucket` has the `projects/_/buckets/{bucket_id}` format
/// with a URL-safe bucket ID and returns the stripped `bucket_id`.
///
/// This validates URL safety (non-empty, not `.` or `..`, and only ASCII
/// alphanumeric, `-`, `_`, or `.` bytes), leaving service-side
/// [GCS bucket naming] rules—such as length limits, IP-address restrictions,
/// and `goog`/`google` prefix restrictions—to the service.
///
/// For [`UrlStyle::VirtualHostedStyle`], the bucket ID must also be ASCII
/// lowercase and must not contain `..` or leading/trailing `.` so the
/// `{bucket_id}.{host}` DNS label remains well-formed and canonical.
///
/// [GCS bucket naming]: https://cloud.google.com/storage/docs/buckets#naming
pub(crate) fn validate_bucket_name(
    bucket: &str,
    url_style: UrlStyle,
) -> Result<&str, SigningError> {
    let bucket_id = bucket.strip_prefix(BUCKET_NAME_PREFIX).ok_or_else(|| {
        SigningError::invalid_parameter(
            "bucket",
            format!("malformed bucket name, it must start with `{BUCKET_NAME_PREFIX}`: {bucket}"),
        )
    })?;
    // Reject empty IDs and bare `.` or `..` to prevent empty or dot-segment URL paths.
    if bucket_id.is_empty() || matches!(bucket_id, "." | "..") {
        return Err(SigningError::invalid_parameter(
            "bucket",
            format!(
                "malformed bucket name, bucket ID must be non-empty and must not be `.` or `..`: \
                 {bucket}"
            ),
        ));
    }
    if !bucket_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(SigningError::invalid_parameter(
            "bucket",
            format!(
                "malformed bucket name, bucket ID may only contain ASCII alphanumeric \
                 characters, `-`, `_`, or `.`: {bucket}"
            ),
        ));
    }
    // In virtual-hosted URLs the bucket ID becomes a DNS label (`{bucket_id}.{host}`):
    // require ASCII lowercase so URL host lowercasing matches the signed canonical host,
    // and reject leading/trailing `.` or `..` to prevent empty DNS labels.
    if matches!(url_style, UrlStyle::VirtualHostedStyle) {
        if bucket_id.bytes().any(|b| b.is_ascii_uppercase()) {
            return Err(SigningError::invalid_parameter(
                "bucket",
                format!(
                    "malformed bucket name, bucket ID must be lowercase for virtual-hosted \
                     style URLs: {bucket}"
                ),
            ));
        }
        if bucket_id.starts_with('.') || bucket_id.ends_with('.') || bucket_id.contains("..") {
            return Err(SigningError::invalid_parameter(
                "bucket",
                format!(
                    "malformed bucket name, bucket ID must not start or end with `.` or \
                     contain `..` for virtual-hosted style URLs: {bucket}"
                ),
            ));
        }
    }
    Ok(bucket_id)
}

// Used to check conformance test expectations.
struct SigningComponents {
    #[cfg(test)]
    canonical_request: String,
    #[cfg(test)]
    string_to_sign: String,
    signed_url: String,
}

impl SignedUrlBuilder {
    fn new(scope: SigningScope) -> Self {
        Self {
            scope,
            method: http::Method::GET,
            expiration: std::time::Duration::from_secs(7 * 24 * 60 * 60), // 7 days
            headers: BTreeMap::new(),
            query_parameters: BTreeMap::new(),
            endpoint: None,
            universe_domain: None,
            client_email: None,
            timestamp: Timestamp::now(),
            url_style: UrlStyle::PathStyle,
        }
    }

    /// Creates a new `SignedUrlBuilder` for a specific object.
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    ///```
    pub fn for_object<B, O>(bucket: B, object: O) -> Self
    where
        B: Into<String>,
        O: Into<String>,
    {
        Self::new(SigningScope::Object(bucket.into(), object.into()))
    }

    /// Creates a new `SignedUrlBuilder` for a specific bucket.
    ///
    /// # Parameters
    /// * `bucket` - the bucket name. In `projects/_/buckets/{bucket_id}` format.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_bucket("projects/_/buckets/my-bucket")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn for_bucket<B>(bucket: B) -> Self
    where
        B: Into<String>,
    {
        Self::new(SigningScope::Bucket(bucket.into()))
    }

    /// Sets the HTTP method for the signed URL. The default is [GET][crate::http::Method::GET].
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// use google_cloud_storage::http;
    ///
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_method(http::Method::PUT)
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_method(mut self, method: http::Method) -> Self {
        self.method = method;
        self
    }

    /// Sets the expiration time for the signed URL. The default is 7 days.
    ///
    /// The maximum expiration time for V4 signed URLs is 7 days.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// use std::time::Duration;
    /// # use google_cloud_auth::signer::Signer;
    ///
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_expiration(Duration::from_secs(3600))
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_expiration(mut self, expiration: std::time::Duration) -> Self {
        self.expiration = expiration;
        self
    }

    /// Sets the URL style for the signed URL. The default is `UrlStyle::PathStyle`.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// use google_cloud_storage::signed_url::UrlStyle;
    /// # use google_cloud_auth::signer::Signer;
    ///
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_url_style(UrlStyle::VirtualHostedStyle)
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_url_style(mut self, url_style: UrlStyle) -> Self {
        self.url_style = url_style;
        self
    }

    /// Adds a header to the signed URL.
    ///
    /// Subsequent calls to this method with the same key will override the previous value.
    ///
    /// Note: These headers must be present in the request when using the signed URL.
    ///
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_header("content-type", "text/plain")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_header<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.headers.insert(key.into().to_lowercase(), value.into());
        self
    }

    /// Adds a query parameter to the signed URL.
    ///
    /// Subsequent calls to this method with the same key will override the previous value.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_query_param("generation", "1234567890")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_query_param<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.query_parameters.insert(key.into(), value.into());
        self
    }

    /// Sets the endpoint for the signed URL.
    ///
    /// Overrides the endpoint derived from the signer or
    /// [`with_universe_domain`][Self::with_universe_domain], which is useful when
    /// using a custom domain or testing with Cloud Storage emulators. If not set,
    /// the endpoint is derived from the universe domain as
    /// `https://storage.<universe_domain>`.
    ///
    /// If [`with_universe_domain`][Self::with_universe_domain] is not set,
    /// [`sign_with`][Self::sign_with] uses this endpoint without querying
    /// [`Signer::universe_domain`]. If both are set, universe domain validation
    /// still runs before signing.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_endpoint("https://private.googleapis.com")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_endpoint<S: Into<String>>(mut self, endpoint: S) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// Configures the expected universe domain.
    ///
    /// The universe domain is the default service domain for a given cloud
    /// universe. If neither this nor [`with_endpoint`][Self::with_endpoint] is set,
    /// [`sign_with`][Self::sign_with] uses the signer's universe domain from
    /// [`Signer::universe_domain`], defaulting to `"googleapis.com"` if the signer
    /// is not associated with a universe domain.
    ///
    /// When set and the signer is associated with a universe domain,
    /// [`sign_with`][Self::sign_with] returns a [`SigningError`] if the two
    /// domains do not match. When the signer is not associated with a universe
    /// domain, this value is used as the target universe domain unless
    /// [`with_endpoint`][Self::with_endpoint] is set. The
    /// `GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable is ignored.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_universe_domain("googleapis.com")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_universe_domain<V: Into<String>>(mut self, v: V) -> Self {
        self.universe_domain = Some(v.into());
        self
    }

    /// Sets the client email for the signed URL.
    ///
    /// If not set, the email will be fetched from the signer.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::SignedUrlBuilder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let url = SignedUrlBuilder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .with_client_email("my-service-account@my-project.iam.gserviceaccount.com")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub fn with_client_email<S: Into<String>>(mut self, client_email: S) -> Self {
        self.client_email = Some(client_email.into());
        self
    }

    async fn resolve_endpoint_url(
        &self,
        signer: &Signer,
    ) -> Result<ResolvedEndpoint, SigningError> {
        resolve_endpoint(
            self.endpoint.as_deref(),
            self.universe_domain.as_deref(),
            signer,
        )
        .await
    }

    fn canonicalize_header_value(value: &str) -> String {
        let clean_value = value.replace("\t", " ").trim().to_string();
        clean_value.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    /// Generates the signed URL using the provided signer.
    /// Returns the signed URL, the string to sign, and the canonical request.
    /// Used to check conformance test expectations.
    async fn sign_internal(
        self,
        signer: &Signer,
    ) -> std::result::Result<SigningComponents, SigningError> {
        // Validate the bucket name and resolve the endpoint before signing.
        let bucket_id = validate_bucket_name(self.scope.raw_bucket(), self.url_style)?;
        let endpoint = self.resolve_endpoint_url(signer).await?;

        let now = self.timestamp;
        let request_timestamp = now.strftime("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = now.strftime("%Y%m%d");
        let credential_scope = format!("{datestamp}/auto/storage/goog4_request");
        let client_email = if let Some(email) = self.client_email.clone() {
            email
        } else {
            signer.client_email().await.map_err(SigningError::signing)?
        };
        let credential = format!("{client_email}/{credential_scope}");

        let canonical_url = endpoint.canonical_url(bucket_id, &self.scope, self.url_style);
        let canonical_host = endpoint.canonical_host(bucket_id, self.url_style);

        let mut headers = self.headers;
        headers.insert("host".to_string(), canonical_host);

        let header_keys = headers.keys().cloned().collect::<Vec<_>>();
        let signed_headers = header_keys.join(";");

        let mut query_parameters = self.query_parameters;
        query_parameters.insert(
            "X-Goog-Algorithm".to_string(),
            "GOOG4-RSA-SHA256".to_string(),
        );
        query_parameters.insert("X-Goog-Credential".to_string(), credential);
        query_parameters.insert("X-Goog-Date".to_string(), request_timestamp.clone());
        query_parameters.insert(
            "X-Goog-Expires".to_string(),
            self.expiration.as_secs().to_string(),
        );
        query_parameters.insert("X-Goog-SignedHeaders".to_string(), signed_headers.clone());

        let canonical_query = {
            let mut canonical_query = url::form_urlencoded::Serializer::new("".to_string());
            for (k, v) in &query_parameters {
                canonical_query.append_pair(k, v);
            }

            canonical_query
                .finish()
                .replace("%7E", "~") // rollback to ~
                .replace("+", "%20") // missing %20 in +
        };

        let canonical_headers = headers.iter().fold("".to_string(), |acc, (k, v)| {
            let header_value = Self::canonicalize_header_value(v);
            format!("{acc}{}:{}\n", k, header_value)
        });

        // If the user provides a value for X-Goog-Content-SHA256, we must use
        // that value in the request string. If not, we use UNSIGNED-PAYLOAD.
        let signature = headers
            .get("x-goog-content-sha256")
            .cloned()
            .unwrap_or_else(|| "UNSIGNED-PAYLOAD".to_string());

        let canonical_uri = self.scope.canonical_uri(bucket_id, self.url_style);
        let canonical_request = [
            self.method.to_string(),
            canonical_uri.clone(),
            canonical_query.clone(),
            canonical_headers,
            signed_headers,
            signature,
        ]
        .join("\n");

        let canonical_request_hash = Sha256::digest(canonical_request.as_bytes());
        let canonical_request_hash = base16ct::lower::encode_string(&canonical_request_hash);

        let string_to_sign = [
            "GOOG4-RSA-SHA256".to_string(),
            request_timestamp,
            credential_scope,
            canonical_request_hash,
        ]
        .join("\n");

        let signature = signer
            .sign(string_to_sign.as_str())
            .await
            .map_err(SigningError::signing)?;

        let signature = base16ct::lower::encode_string(&signature);

        let signed_url = format!(
            "{}?{}&X-Goog-Signature={}",
            canonical_url, canonical_query, signature
        );

        Ok(SigningComponents {
            #[cfg(test)]
            canonical_request,
            #[cfg(test)]
            string_to_sign,
            signed_url,
        })
    }

    /// Generates the signed URL using the provided signer.
    ///
    /// # Returns
    ///
    /// A `Result` containing the signed URL as a `String` or a `SigningError`.
    ///
    /// # Errors
    ///
    /// Returns a [`SigningError`] if:
    /// * `bucket` does not follow the `projects/_/buckets/{bucket_id}` format or
    ///   contains a `bucket_id` incompatible with the configured [`UrlStyle`]
    ///   (for example, empty, `.` / `..`, unsupported characters, or uppercase /
    ///   empty DNS labels with [`UrlStyle::VirtualHostedStyle`]).
    /// * The configured or signer universe domain is empty, or they do not match
    ///   when both are specified.
    /// * The configured or derived endpoint is not a valid URL or is missing a host.
    /// * The `signer` fails to retrieve the universe domain, retrieve the client
    ///   email, or sign the URL.
    pub async fn sign_with(self, signer: &Signer) -> std::result::Result<String, SigningError> {
        let components = self.sign_internal(signer).await?;
        Ok(components.signed_url)
    }
}

const DEFAULT_UNIVERSE_DOMAIN: &str = "googleapis.com";

fn normalize_endpoint(endpoint: &str) -> String {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("https://{endpoint}")
    }
}

fn parse_endpoint_url(endpoint: &str) -> Result<ResolvedEndpoint, SigningError> {
    let url =
        url::Url::parse(endpoint).map_err(|e| SigningError::invalid_parameter("endpoint", e))?;
    let host = url.host_str().ok_or_else(|| {
        SigningError::invalid_parameter("endpoint", "Invalid endpoint, missing host.")
    })?;

    // Extract host and port exactly as they appear in the endpoint.
    // We do this because the url crate omits default ports (80/443),
    // but GCS requires them to be maintained if explicitly provided.
    let path = url.path();
    let scheme = format!("{}://", url.scheme());
    let host_with_port = endpoint.trim_start_matches(&scheme).trim_end_matches(path);

    Ok(ResolvedEndpoint {
        scheme: url.scheme().to_string(),
        host_with_port: host_with_port.to_string(),
        host: host.to_string(),
    })
}

async fn resolve_universe_domain(
    configured: Option<&str>,
    signer: &Signer,
) -> Result<String, SigningError> {
    if configured == Some("") {
        return Err(SigningError::invalid_parameter(
            "universe_domain",
            "universe domain cannot be empty",
        ));
    }

    let signer_universe = signer
        .universe_domain()
        .await
        .map_err(SigningError::signing)?;

    if let (Some(configured), Some(signer_domain)) = (configured, signer_universe.as_deref())
        && configured != signer_domain
    {
        return Err(SigningError::invalid_parameter(
            "universe_domain",
            format!(
                "configured universe domain `{configured}` does not match signer universe domain \
                 `{signer_domain}`"
            ),
        ));
    }

    let resolved = signer_universe
        .unwrap_or_else(|| configured.unwrap_or(DEFAULT_UNIVERSE_DOMAIN).to_string());
    if resolved.is_empty() {
        return Err(SigningError::invalid_parameter(
            "universe_domain",
            "universe domain cannot be empty",
        ));
    }

    Ok(resolved)
}

/// Resolves and parses the target endpoint from builder options and signer.
///
/// When `endpoint` is set, it is normalized and parsed before validating an
/// optional `universe_domain`. When `endpoint` is unset, the endpoint is
/// derived from the resolved universe domain as `https://storage.<domain>`.
pub(crate) async fn resolve_endpoint(
    endpoint: Option<&str>,
    universe_domain: Option<&str>,
    signer: &Signer,
) -> Result<ResolvedEndpoint, SigningError> {
    if let Some(endpoint) = endpoint {
        let normalized = normalize_endpoint(endpoint);
        let parsed = parse_endpoint_url(&normalized)?;
        if let Some(configured) = universe_domain {
            resolve_universe_domain(Some(configured), signer).await?;
        }
        return Ok(parsed);
    }

    let universe_domain = resolve_universe_domain(universe_domain, signer).await?;
    let derived = format!("https://storage.{universe_domain}");
    parse_endpoint_url(&derived)
}

/// The resolved endpoint for a signed URL or signed POST policy.
pub(crate) struct ResolvedEndpoint {
    pub(crate) scheme: String,
    host: String,
    pub(crate) host_with_port: String,
}

impl ResolvedEndpoint {
    fn canonical_url(&self, bucket_id: &str, scope: &SigningScope, url_style: UrlStyle) -> String {
        scope.canonical_url(bucket_id, &self.scheme, &self.host_with_port, url_style)
    }

    fn canonical_host(&self, bucket_id: &str, url_style: UrlStyle) -> String {
        SigningScope::bucket_host(bucket_id, &self.host, url_style)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use google_cloud_auth::credentials::service_account::Builder as ServiceAccount;
    use google_cloud_auth::signer::{Result as SignResult, Signer, SigningError, SigningProvider};
    use jiff::Timestamp;
    use pretty_assertions::assert_eq;
    use serde::Deserialize;
    use std::collections::HashMap;
    use tokio::time::Duration;

    type TestResult = anyhow::Result<()>;

    mockall::mock! {
        #[derive(Debug)]
        Signer {}

        impl SigningProvider for Signer {
            async fn client_email(&self) -> SignResult<String>;
            async fn sign(&self, content: &[u8]) -> SignResult<bytes::Bytes>;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub(crate) UniverseSigner {}

        impl SigningProvider for UniverseSigner {
            async fn client_email(&self) -> SignResult<String>;
            async fn sign(&self, content: &[u8]) -> SignResult<bytes::Bytes>;
            async fn universe_domain(&self) -> SignResult<Option<String>>;
        }
    }

    impl SignedUrlBuilder {
        /// Sets the timestamp for the signed URL. Only used in tests.
        fn with_timestamp(mut self, timestamp: Timestamp) -> Self {
            self.timestamp = timestamp;
            self
        }
    }

    #[tokio::test]
    async fn test_signed_url_builder() -> TestResult {
        let mut mock = MockSigner::new();
        mock.expect_client_email()
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .return_once(|_content| Ok(bytes::Bytes::from("test-signature")));

        let signer = Signer::from(mock);
        let _ = SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
            .with_method(http::Method::PUT)
            .with_expiration(Duration::from_secs(3600))
            .with_header("x-goog-meta-test", "value")
            .with_query_param("test", "value")
            .with_endpoint("https://storage.googleapis.com")
            .with_client_email("test@example.com")
            .with_url_style(UrlStyle::PathStyle)
            .sign_with(&signer)
            .await?;

        Ok(())
    }

    #[test_case::test_case(UrlStyle::VirtualHostedStyle; "virtual hosted style")]
    #[test_case::test_case(UrlStyle::BucketBoundHostname; "bucket bound hostname")]
    #[tokio::test]
    async fn test_signed_url_bucket_canonical_uri_is_slash(url_style: UrlStyle) -> TestResult {
        let mut mock = MockSigner::new();
        mock.expect_client_email()
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .return_once(|_content| Ok(bytes::Bytes::from("test-signature")));

        let signer = Signer::from(mock);
        let components = SignedUrlBuilder::for_bucket("projects/_/buckets/test-bucket")
            .with_url_style(url_style)
            .with_endpoint("https://storage.googleapis.com")
            .sign_internal(&signer)
            .await?;

        // The canonical URI is the request path. When the path is empty it is
        // a single forward slash, because that is what clients send.
        let canonical_uri = components.canonical_request.lines().nth(1);
        assert_eq!(
            canonical_uri,
            Some("/"),
            "canonical_request={}",
            components.canonical_request
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_error_signing() -> TestResult {
        let mut mock = MockSigner::new();
        mock.expect_client_email()
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .return_once(|_content| Err(SigningError::from_msg("test".to_string())));

        let signer = Signer::from(mock);
        let err = SignedUrlBuilder::for_object("projects/_/buckets/b", "o")
            .sign_with(&signer)
            .await
            .unwrap_err();

        assert!(err.is_signing());

        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_error_endpoint() -> TestResult {
        // `MockUniverseSigner::new()` has no expectations, so any call into the
        // signer fails the test.
        let signer = Signer::from(MockUniverseSigner::new());
        for universe_domain in [None, Some("my-universe.com")] {
            let mut builder = SignedUrlBuilder::for_object("projects/_/buckets/b", "o")
                .with_endpoint("invalid url");
            if let Some(domain) = universe_domain {
                builder = builder.with_universe_domain(domain);
            }
            let err = builder.sign_with(&signer).await.unwrap_err();

            assert!(err.is_invalid_parameter(), "err={err:?}");
            assert!(
                err.to_string().contains("invalid `endpoint` parameter"),
                "err={err:?}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_error_bucket() {
        // `MockUniverseSigner::new()` has no expectations, so any call into the
        // signer fails the test.
        let signer = Signer::from(MockUniverseSigner::new());
        for (bucket, style, want_err) in [
            ("invalid-bucket-name", UrlStyle::PathStyle, ERR_PREFIX),
            ("projects/_/buckets/", UrlStyle::PathStyle, ERR_EMPTY_OR_DOT),
            (
                "projects/_/buckets/my-bucket/extra",
                UrlStyle::PathStyle,
                ERR_CHARS,
            ),
            (
                "projects/_/buckets/My-Bucket",
                UrlStyle::VirtualHostedStyle,
                ERR_VH_LOWER,
            ),
        ] {
            for builder in [
                SignedUrlBuilder::for_bucket(bucket),
                SignedUrlBuilder::for_object(bucket, "o"),
            ] {
                let err = builder
                    .with_url_style(style)
                    .sign_with(&signer)
                    .await
                    .expect_err("malformed bucket name should error");
                assert!(
                    err.is_invalid_parameter(),
                    "bucket={bucket}, style={style:?}, err={err:?}"
                );
                assert!(
                    err.to_string().contains(want_err),
                    "bucket={bucket}, style={style:?}, want_err={want_err}, err={err:?}"
                );
            }
        }
    }

    #[test_case::test_case("projects/_/buckets/a", "a" ; "single char bucket id")]
    #[test_case::test_case("projects/_/buckets/my-bucket", "my-bucket" ; "standard bucket id")]
    #[test_case::test_case("projects/_/buckets/my.bucket_1", "my.bucket_1" ; "dotted and underscored bucket id")]
    #[test_case::test_case("projects/_/buckets/1bucket", "1bucket" ; "leading digit bucket id")]
    #[test_case::test_case("projects/_/buckets/-my-bucket", "-my-bucket" ; "bucket id with leading hyphen")]
    #[test_case::test_case("projects/_/buckets/my-bucket-", "my-bucket-" ; "bucket id with trailing hyphen")]
    #[test_case::test_case("projects/_/buckets/_my-bucket", "_my-bucket" ; "bucket id with leading underscore")]
    #[test_case::test_case("projects/_/buckets/my-bucket_", "my-bucket_" ; "bucket id with trailing underscore")]
    fn validate_bucket_name_accepts_valid_bucket_id(bucket: &str, want_id: &str) -> TestResult {
        for style in [
            UrlStyle::PathStyle,
            UrlStyle::BucketBoundHostname,
            UrlStyle::VirtualHostedStyle,
        ] {
            let got = validate_bucket_name(bucket, style)?;
            assert_eq!(got, want_id, "bucket={bucket}, style={style:?}");
        }
        Ok(())
    }

    #[test_case::test_case("projects/_/buckets/a..b", "a..b" ; "bucket id with consecutive dots")]
    #[test_case::test_case("projects/_/buckets/.my-bucket", ".my-bucket" ; "bucket id with leading dot")]
    #[test_case::test_case("projects/_/buckets/my-bucket.", "my-bucket." ; "bucket id with trailing dot")]
    #[test_case::test_case("projects/_/buckets/My-Bucket", "My-Bucket" ; "bucket id with uppercase")]
    fn validate_bucket_name_accepts_path_and_bucket_bound_styles(
        bucket: &str,
        want_id: &str,
    ) -> TestResult {
        for style in [UrlStyle::PathStyle, UrlStyle::BucketBoundHostname] {
            let got = validate_bucket_name(bucket, style)?;
            assert_eq!(got, want_id, "bucket={bucket}, style={style:?}");
        }
        Ok(())
    }

    const ERR_PREFIX: &str = "it must start with `projects/_/buckets/`";
    const ERR_EMPTY_OR_DOT: &str = "bucket ID must be non-empty and must not be `.` or `..`";
    const ERR_CHARS: &str =
        "bucket ID may only contain ASCII alphanumeric characters, `-`, `_`, or `.`";

    #[test_case::test_case("invalid-bucket-name", ERR_PREFIX ; "missing prefix")]
    #[test_case::test_case("projects/_/buckets/", ERR_EMPTY_OR_DOT ; "empty bucket id")]
    #[test_case::test_case("projects/_/buckets/.", ERR_EMPTY_OR_DOT ; "single dot bucket id")]
    #[test_case::test_case("projects/_/buckets/..", ERR_EMPTY_OR_DOT ; "double dot bucket id")]
    #[test_case::test_case("projects/_/buckets/my-bucket/extra", ERR_CHARS ; "bucket id with slash")]
    #[test_case::test_case("projects/_/buckets/my-bucket\\extra", ERR_CHARS ; "bucket id with backslash")]
    #[test_case::test_case("projects/_/buckets/my-bucket?k=v", ERR_CHARS ; "bucket id with query delimiter")]
    #[test_case::test_case("projects/_/buckets/my-bucket#frag", ERR_CHARS ; "bucket id with fragment delimiter")]
    #[test_case::test_case("projects/_/buckets/%2e%2e", ERR_CHARS ; "bucket id with percent encoding")]
    #[test_case::test_case("projects/_/buckets/a%20b", ERR_CHARS ; "bucket id with interior percent")]
    #[test_case::test_case("projects/_/buckets/my@bucket", ERR_CHARS ; "bucket id with at sign")]
    #[test_case::test_case("projects/_/buckets/my:bucket", ERR_CHARS ; "bucket id with colon")]
    #[test_case::test_case("projects/_/buckets/my bucket", ERR_CHARS ; "bucket id with space")]
    #[test_case::test_case("projects/_/buckets/my\nbucket", ERR_CHARS ; "bucket id with newline")]
    #[test_case::test_case("projects/_/buckets/test-\u{e9}", ERR_CHARS ; "bucket id with non-ascii")]
    #[test_case::test_case("projects/_/buckets/projects/_/buckets/b", ERR_CHARS ; "doubled prefix")]
    fn validate_bucket_name_rejects_malformed_bucket_id(bucket: &str, want_err: &str) {
        for style in [
            UrlStyle::PathStyle,
            UrlStyle::BucketBoundHostname,
            UrlStyle::VirtualHostedStyle,
        ] {
            let err = validate_bucket_name(bucket, style)
                .expect_err("malformed bucket name should error");
            assert!(
                err.is_invalid_parameter(),
                "bucket={bucket}, style={style:?}, err={err:?}"
            );
            assert!(
                err.to_string().contains(want_err),
                "bucket={bucket}, style={style:?}, want_err={want_err}, err={err:?}"
            );
        }
    }

    const ERR_VH_LOWER: &str = "bucket ID must be lowercase for virtual-hosted style URLs";
    const ERR_VH_DOTS: &str =
        "bucket ID must not start or end with `.` or contain `..` for virtual-hosted style URLs";

    #[test_case::test_case("projects/_/buckets/My-Bucket", ERR_VH_LOWER ; "leading uppercase")]
    #[test_case::test_case("projects/_/buckets/my-Bucket", ERR_VH_LOWER ; "interior uppercase")]
    #[test_case::test_case("projects/_/buckets/a..b", ERR_VH_DOTS ; "consecutive dots")]
    #[test_case::test_case("projects/_/buckets/.my-bucket", ERR_VH_DOTS ; "leading dot")]
    #[test_case::test_case("projects/_/buckets/my-bucket.", ERR_VH_DOTS ; "trailing dot")]
    fn validate_bucket_name_rejects_virtual_hosted_incompatible_bucket_id(
        bucket: &str,
        want_err: &str,
    ) {
        let err = validate_bucket_name(bucket, UrlStyle::VirtualHostedStyle)
            .expect_err("virtual-hosted style should reject incompatible bucket ID");
        assert!(err.is_invalid_parameter(), "bucket={bucket}, err={err:?}");
        assert!(
            err.to_string().contains(want_err),
            "bucket={bucket}, want_err={want_err}, err={err:?}"
        );
    }

    #[tokio::test]
    async fn sign_with_is_send() -> TestResult {
        fn assert_send<T: Send>(_t: &T) {}

        let mut mock = MockSigner::new();
        mock.expect_client_email()
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .return_once(|_content| Err(SigningError::from_msg("test".to_string())));

        let signer = Signer::from(mock);
        let fut = SignedUrlBuilder::for_object("projects/_/buckets/b", "o").sign_with(&signer);

        assert_send(&fut);

        Ok(())
    }

    #[test_case::test_case(
        Some("path/with/slashes/under_score/amper&sand/file.ext"),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/path/with/slashes/under_score/amper%26sand/file.ext"
    ; "escape object name")]
    #[test_case::test_case(
        Some("folder/test object.txt"),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/folder/test%20object.txt"
    ; "escape object name with spaces")]
    #[test_case::test_case(
        Some("test-object"),
        None,
        UrlStyle::VirtualHostedStyle,
        "https://test-bucket.storage.googleapis.com/test-object"
    ; "virtual hosted style")]
    #[test_case::test_case(
        Some("test-object"),
        Some("http://mydomain.tld"),
        UrlStyle::BucketBoundHostname,
        "http://mydomain.tld/test-object"
    ; "bucket bound style")]
    #[test_case::test_case(
        None,
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket"
    ; "list objects")]
    #[test_case::test_case(
        Some(r#"folder/"<>\^`{|}"#),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/folder/%22%3C%3E%5C%5E%60%7B%7C%7D"
    ; "escape special ascii")]
    #[test_case::test_case(
        Some(r"tenant-a/uploads\..\..\tenant-b/secret"),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/tenant-a/uploads%5C..%5C..%5Ctenant-b/secret"
    ; "escape backslash")]
    #[test_case::test_case(
        Some("folder/100%.txt"),
        None,
        UrlStyle::VirtualHostedStyle,
        "https://test-bucket.storage.googleapis.com/folder/100%25.txt"
    ; "escape percent")]
    #[test_case::test_case(
        Some("folder/AZaz09-._~"),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/folder/AZaz09-._~"
    ; "keep unreserved")]
    #[tokio::test]
    async fn test_signed_url_canonical_url(
        object: Option<&str>,
        endpoint: Option<&str>,
        url_style: UrlStyle,
        expected_url: &str,
    ) -> TestResult {
        // Arrange
        let signer = Signer::from(MockSigner::new());
        let builder = if let Some(object) = object {
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", object)
        } else {
            SignedUrlBuilder::for_bucket("projects/_/buckets/test-bucket")
        };
        let builder = builder.with_url_style(url_style);
        let builder = endpoint.iter().fold(builder, |builder, endpoint| {
            builder.with_endpoint(*endpoint)
        });

        let endpoint = builder.resolve_endpoint_url(&signer).await?;
        // Act
        let bucket_id = validate_bucket_name(builder.scope.raw_bucket(), builder.url_style)?;
        let url = endpoint.canonical_url(bucket_id, &builder.scope, builder.url_style);
        // Assert
        assert_eq!(url, expected_url);

        Ok(())
    }

    /// Parsing the signed URL must not change its path, i.e.
    /// `url::Url` must not rewrite `\`, collapse dot segments, or re-encode
    /// characters in the signed path.
    #[test_case::test_case(r#"folder/"<>\^`{|}"#; "special ascii")]
    #[test_case::test_case(r"tenant-a/uploads\..\..\tenant-b/secret"; "backslash dot segments")]
    #[test_case::test_case("tenant-a/uploads/.%2e/%2e%2e/tenant-b/secret"; "percent encoded dot segments")]
    #[tokio::test]
    async fn signed_url_path_survives_url_parsing(object: &str) -> TestResult {
        // Arrange
        let signer = Signer::from(MockSigner::new());
        let builder = SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", object);
        let bucket_id = validate_bucket_name(builder.scope.raw_bucket(), builder.url_style)?;
        let endpoint = builder.resolve_endpoint_url(&signer).await?;
        // Act
        let canonical_url = endpoint.canonical_url(bucket_id, &builder.scope, builder.url_style);
        let canonical_uri = builder.scope.canonical_uri(bucket_id, builder.url_style);
        // Assert
        let parsed = url::Url::parse(&canonical_url)?;
        assert_eq!(parsed.path(), canonical_uri);
        Ok(())
    }

    #[test_case::test_case(
        Some("my-universe.com"),
        None,
        UrlStyle::PathStyle,
        "https://storage.my-universe.com/test-bucket/test-object",
        "host:storage.my-universe.com\n"
    ; "signer custom universe path style")]
    #[test_case::test_case(
        Some("my-universe.com"),
        None,
        UrlStyle::VirtualHostedStyle,
        "https://test-bucket.storage.my-universe.com/test-object",
        "host:test-bucket.storage.my-universe.com\n"
    ; "signer custom universe virtual hosted style")]
    #[test_case::test_case(
        Some("my-universe.com"),
        Some("my-universe.com"),
        UrlStyle::PathStyle,
        "https://storage.my-universe.com/test-bucket/test-object",
        "host:storage.my-universe.com\n"
    ; "matching builder and signer universe")]
    #[test_case::test_case(
        Some("googleapis.com"),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/test-object",
        "host:storage.googleapis.com\n"
    ; "signer default universe")]
    #[test_case::test_case(
        None,
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/test-object",
        "host:storage.googleapis.com\n"
    ; "custom signer without universe defaults to googleapis")]
    #[test_case::test_case(
        None,
        Some("my-universe.com"),
        UrlStyle::PathStyle,
        "https://storage.my-universe.com/test-bucket/test-object",
        "host:storage.my-universe.com\n"
    ; "custom signer without universe uses builder universe")]
    #[tokio::test]
    async fn test_signed_url_universe_domain_resolution(
        signer_universe: Option<&str>,
        builder_universe: Option<&str>,
        url_style: UrlStyle,
        expected_url_prefix: &str,
        expected_host_header: &str,
    ) -> TestResult {
        let mut mock = MockUniverseSigner::new();
        let signer_universe = signer_universe.map(str::to_string);
        mock.expect_universe_domain()
            .times(1)
            .return_once(move || Ok(signer_universe));
        mock.expect_client_email()
            .times(1)
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .times(1)
            .return_once(|_content| Ok(bytes::Bytes::from("test-signature")));

        let signer = Signer::from(mock);
        let mut builder =
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_url_style(url_style);
        if let Some(domain) = builder_universe {
            builder = builder.with_universe_domain(domain);
        }

        let components = builder.sign_internal(&signer).await?;
        assert!(
            components
                .signed_url
                .starts_with(&format!("{expected_url_prefix}?")),
            "signed_url={}",
            components.signed_url
        );
        assert!(
            components.canonical_request.contains(expected_host_header),
            "canonical_request={}",
            components.canonical_request
        );
        Ok(())
    }

    #[test_case::test_case(
        "my-universe.com",
        "googleapis.com",
        None
    ; "custom signer vs default builder")]
    #[test_case::test_case(
        "googleapis.com",
        "my-universe.com",
        None
    ; "default signer vs custom builder")]
    #[test_case::test_case(
        "my-universe.com",
        "other-universe.com",
        None
    ; "two different custom universes")]
    #[test_case::test_case(
        "my-universe.com",
        "other-universe.com",
        Some("https://custom.example.com")
    ; "mismatch rejected even with custom endpoint")]
    #[tokio::test]
    async fn test_signed_url_universe_domain_mismatch(
        signer_universe: &str,
        builder_universe: &str,
        endpoint: Option<&str>,
    ) -> TestResult {
        let mut mock = MockUniverseSigner::new();
        let signer_universe_owned = signer_universe.to_string();
        mock.expect_universe_domain()
            .times(1)
            .return_once(move || Ok(Some(signer_universe_owned)));
        mock.expect_client_email().never();
        mock.expect_sign().never();

        let signer = Signer::from(mock);
        let mut builder =
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_universe_domain(builder_universe);
        if let Some(endpoint) = endpoint {
            builder = builder.with_endpoint(endpoint);
        }

        let err = builder.sign_with(&signer).await.unwrap_err();
        assert!(err.is_invalid_parameter(), "err={err:?}");
        let msg = err.to_string();
        assert!(msg.contains("universe_domain"), "msg={msg}");
        assert!(
            msg.contains(&format!("configured universe domain `{builder_universe}`")),
            "msg={msg}"
        );
        assert!(
            msg.contains(&format!("signer universe domain `{signer_universe}`")),
            "msg={msg}"
        );
        Ok(())
    }

    #[test_case::test_case(None; "without endpoint")]
    #[test_case::test_case(Some("https://custom.example.com"); "with custom endpoint")]
    #[tokio::test]
    async fn test_signed_url_empty_configured_universe_domain(
        endpoint: Option<&str>,
    ) -> TestResult {
        // `MockUniverseSigner::new()` has no expectations, so any call into the
        // signer fails the test.
        let signer = Signer::from(MockUniverseSigner::new());
        let mut builder =
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_universe_domain("");
        if let Some(endpoint) = endpoint {
            builder = builder.with_endpoint(endpoint);
        }

        let err = builder.sign_with(&signer).await.unwrap_err();
        assert!(err.is_invalid_parameter(), "err={err:?}");
        let msg = err.to_string();
        assert!(msg.contains("universe_domain"), "msg={msg}");
        assert!(msg.contains("cannot be empty"), "msg={msg}");
        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_empty_signer_universe_domain() -> TestResult {
        let mut mock = MockUniverseSigner::new();
        mock.expect_universe_domain()
            .times(1)
            .return_once(|| Ok(Some(String::new())));
        mock.expect_client_email().never();
        mock.expect_sign().never();

        let signer = Signer::from(mock);
        let err = SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
            .sign_with(&signer)
            .await
            .unwrap_err();
        assert!(err.is_invalid_parameter(), "err={err:?}");
        let msg = err.to_string();
        assert!(msg.contains("universe_domain"), "msg={msg}");
        assert!(msg.contains("cannot be empty"), "msg={msg}");
        Ok(())
    }

    #[test_case::test_case(None, None; "no builder universe")]
    #[test_case::test_case(Some("my-universe.com"), None; "with builder universe")]
    #[test_case::test_case(
        Some("my-universe.com"),
        Some("https://custom.example.com")
    ; "with builder universe and custom endpoint")]
    #[tokio::test]
    async fn test_signed_url_universe_domain_signer_error(
        builder_universe: Option<&str>,
        endpoint: Option<&str>,
    ) -> TestResult {
        let mut mock = MockUniverseSigner::new();
        mock.expect_universe_domain()
            .times(1)
            .return_once(|| Err(SigningError::from_msg("mds unavailable")));
        mock.expect_client_email().never();
        mock.expect_sign().never();

        let signer = Signer::from(mock);
        let mut builder =
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object");
        if let Some(domain) = builder_universe {
            builder = builder.with_universe_domain(domain);
        }
        if let Some(endpoint) = endpoint {
            builder = builder.with_endpoint(endpoint);
        }

        let err = builder.sign_with(&signer).await.unwrap_err();
        assert!(err.is_signing(), "err={err:?}");
        assert!(
            std::error::Error::source(&err)
                .and_then(|e| e.downcast_ref::<SigningError>())
                .is_some(),
            "err={err:?}"
        );
        assert!(err.to_string().contains("mds unavailable"), "err={err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_signed_url_endpoint_overrides_signer_universe_domain() -> TestResult {
        let mut mock = MockUniverseSigner::new();
        mock.expect_universe_domain().never();
        mock.expect_client_email()
            .times(1)
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .times(1)
            .return_once(|_content| Ok(bytes::Bytes::from("test-signature")));

        let signer = Signer::from(mock);
        let signed_url =
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_endpoint("https://custom.example.com")
                .sign_with(&signer)
                .await?;
        assert!(
            signed_url.starts_with("https://custom.example.com/test-bucket/test-object?"),
            "signed_url={signed_url}"
        );
        Ok(())
    }

    #[test_case::test_case(Some("my-universe.com"); "matching signer universe")]
    #[test_case::test_case(None; "signer without universe")]
    #[tokio::test]
    async fn test_signed_url_endpoint_with_valid_universe_domain(
        signer_universe: Option<&str>,
    ) -> TestResult {
        let mut mock = MockUniverseSigner::new();
        let signer_universe = signer_universe.map(str::to_string);
        mock.expect_universe_domain()
            .times(1)
            .return_once(move || Ok(signer_universe));
        mock.expect_client_email()
            .times(1)
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .times(1)
            .return_once(|_content| Ok(bytes::Bytes::from("test-signature")));

        let signer = Signer::from(mock);
        let signed_url =
            SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_universe_domain("my-universe.com")
                .with_endpoint("https://custom.example.com")
                .sign_with(&signer)
                .await?;
        assert!(
            signed_url.starts_with("https://custom.example.com/test-bucket/test-object?"),
            "signed_url={signed_url}"
        );
        Ok(())
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct SignedUrlTestSuite {
        signing_v4_tests: Vec<SignedUrlTest>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct SignedUrlTest {
        description: String,
        bucket: String,
        object: Option<String>,
        method: String,
        expiration: u64,
        timestamp: String,
        expected_url: String,
        headers: Option<HashMap<String, String>>,
        query_parameters: Option<HashMap<String, String>>,
        scheme: Option<String>,
        url_style: Option<String>,
        bucket_bound_hostname: Option<String>,
        expected_canonical_request: String,
        expected_string_to_sign: String,
        hostname: Option<String>,
        client_endpoint: Option<String>,
        emulator_hostname: Option<String>,
        universe_domain: Option<String>,
    }

    pub(crate) fn conformance_signer(
        service_account_key: &serde_json::Value,
        default_signer: &Signer,
        universe_domain: Option<&str>,
    ) -> Signer {
        match universe_domain {
            Some(domain) => ServiceAccount::new(service_account_key.clone())
                .with_universe_domain(domain)
                .build_signer()
                .expect("failed to build signer"),
            None => default_signer.clone(),
        }
    }

    #[tokio::test]
    async fn signed_url_conformance() -> anyhow::Result<()> {
        let service_account_key: serde_json::Value = serde_json::from_slice(include_bytes!(
            "conformance/test_service_account.not-a-test.json"
        ))?;

        let default_signer = ServiceAccount::new(service_account_key.clone())
            .build_signer()
            .expect("failed to build signer");

        let suite: SignedUrlTestSuite =
            serde_json::from_slice(include_bytes!("conformance/v4_signatures.json"))?;

        let mut failed_tests = Vec::new();
        let mut skipped_tests = Vec::new();
        let mut passed_tests = Vec::new();
        let total_tests = suite.signing_v4_tests.len();
        for test in suite.signing_v4_tests {
            let timestamp: Timestamp = test.timestamp.parse().expect("invalid timestamp");
            let method = http::Method::from_bytes(test.method.as_bytes()).expect("invalid method");
            let scheme = test.scheme.unwrap_or("https".to_string());
            let url_style = match test.url_style {
                Some(url_style) => match url_style.as_str() {
                    "VIRTUAL_HOSTED_STYLE" => UrlStyle::VirtualHostedStyle,
                    "BUCKET_BOUND_HOSTNAME" => UrlStyle::BucketBoundHostname,
                    _ => UrlStyle::PathStyle,
                },
                None => UrlStyle::PathStyle,
            };

            let bucket = format!("projects/_/buckets/{}", test.bucket);
            let builder = match test.object {
                Some(object) => SignedUrlBuilder::for_object(bucket, object),
                None => SignedUrlBuilder::for_bucket(bucket),
            };

            if test.emulator_hostname.is_some() {
                skipped_tests.push(test.description);
                continue;
            }

            let signer = conformance_signer(
                &service_account_key,
                &default_signer,
                test.universe_domain.as_deref(),
            );

            let builder = builder
                .with_method(method)
                .with_url_style(url_style)
                .with_expiration(Duration::from_secs(test.expiration))
                .with_timestamp(timestamp);

            let builder = test
                .universe_domain
                .iter()
                .fold(builder, |builder, universe_domain| {
                    builder.with_universe_domain(universe_domain)
                });
            let builder = test
                .client_endpoint
                .iter()
                .fold(builder, |builder, client_endpoint| {
                    builder.with_endpoint(client_endpoint)
                });
            let builder = test
                .bucket_bound_hostname
                .iter()
                .fold(builder, |builder, hostname| {
                    builder.with_endpoint(format!("{}://{}", scheme, hostname))
                });
            let builder = test.hostname.iter().fold(builder, |builder, hostname| {
                builder.with_endpoint(format!("{}://{}", scheme, hostname))
            });
            let builder = test.headers.iter().fold(builder, |builder, headers| {
                headers.iter().fold(builder, |builder, (k, v)| {
                    builder.with_header(k.clone(), v.clone())
                })
            });
            let builder = test
                .query_parameters
                .iter()
                .fold(builder, |builder, query_params| {
                    query_params.iter().fold(builder, |builder, (k, v)| {
                        builder.with_query_param(k.clone(), v.clone())
                    })
                });

            let components = builder.sign_internal(&signer).await;
            let components = match components {
                Ok(components) => components,
                Err(e) => {
                    println!("❌ Failed test: {}", test.description);
                    println!("Error: {}", e);
                    failed_tests.push(test.description);
                    continue;
                }
            };

            let canonical_request = components.canonical_request;
            let string_to_sign = components.string_to_sign;
            let signed_url = components.signed_url;

            if canonical_request != test.expected_canonical_request
                || string_to_sign != test.expected_string_to_sign
                || signed_url != test.expected_url
            {
                println!("❌ Failed test: {}", test.description);
                let diff = pretty_assertions::StrComparison::new(
                    &canonical_request,
                    &test.expected_canonical_request,
                );
                println!("Canonical request diff: {}", diff);
                let diff = pretty_assertions::StrComparison::new(
                    &string_to_sign,
                    &test.expected_string_to_sign,
                );
                println!("String to sign diff: {}", diff);
                let diff = pretty_assertions::StrComparison::new(&signed_url, &test.expected_url);
                println!("Signed URL diff: {}", diff);
                failed_tests.push(test.description);
                continue;
            }
            passed_tests.push(test.description);
        }

        let failed = !failed_tests.is_empty();
        let total_passed = passed_tests.len();
        for test in passed_tests {
            println!("✅ Passed test: {}", test);
        }
        for test in skipped_tests {
            println!("🟡 Skipped test: {}", test);
        }
        for test in failed_tests {
            println!("❌ Failed test: {}", test);
        }
        println!("{}/{} tests passed", total_passed, total_tests);

        if failed {
            anyhow::bail!("Some tests failed")
        }
        Ok(())
    }
}
