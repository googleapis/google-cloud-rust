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

use crate::storage::signed_url::{resolve_endpoint, validate_bucket_name};
use crate::{error::SigningError, signed_url::UrlStyle};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use google_cloud_auth::signer::Signer;
use jiff::Timestamp;
use std::collections::BTreeMap;
use std::time::Duration;

/// Creates V4 [Signed Policy Document] (POST Object Forms).
///
/// This builder allows you to generate signed V4 POST policy documents for Google Cloud Storage.
/// A [Signed Policy Document] enables unauthenticated users to upload files to GCS using an HTML form
/// by providing a time-limited signature and enforcing conditions on the upload (like file size limits).
///
/// # Example: Generating a Signed POST Policy
///
/// ```
/// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
/// use std::time::Duration;
/// # use google_cloud_auth::signer::Signer;
/// # async fn run(signer: &Signer) -> anyhow::Result<()> {
/// let policy = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "uploads/my-object.txt")
///     .with_expiration(Duration::from_secs(3600)) // 1 hour
///     .with_content_length_range(1, 10 * 1024 * 1024) // 1 byte to 10 MiB limit
///     .with_starts_with("$key", "uploads/") // Enforce upload prefix
///     .with_field("Content-Type", "text/plain") // Enforce content type
///     .sign_with(signer)
///     .await?;
///
/// println!("Upload URL: {}", policy.url);
/// for (key, value) in &policy.fields {
///     println!("Form field -> {}: {}", key, value);
/// }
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
/// ```
/// use google_cloud_auth::credentials::service_account::Builder;
/// use google_cloud_auth::signer::Signer;
///
/// # async fn build_signer() -> anyhow::Result<()> {
/// let service_account_key = serde_json::json!({ /* add details here */ });
/// let signer = Builder::new(service_account_key).build_signer()?;
/// # Ok(())
/// # }
/// ```
///
/// [Application Default Credentials]: https://docs.cloud.google.com/docs/authentication/application-default-credentials
/// [Signed Policy Document]: https://docs.cloud.google.com/storage/docs/authentication/signatures#policy-document
#[derive(Debug, Clone)]
pub struct PostPolicyV4Builder {
    bucket: String,
    object: String,
    expiration: Duration,
    timestamp: Option<Timestamp>,
    url_style: UrlStyle,
    starts_with_conditions: Vec<(String, String)>,
    content_length_range: Option<(u64, u64)>,
    fields: BTreeMap<String, String>,
    client_email: Option<String>,
    universe_domain: Option<String>,
    endpoint: Option<String>,
}

/// The result of signing a V4 POST Policy Document.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct PostPolicyV4Result {
    /// The destination URL for the POST request.
    pub url: String,
    /// The form fields (hidden inputs) that must be included in the multipart POST request.
    pub fields: BTreeMap<String, String>,
}

/// Private internal structure for serializing the GCS policy JSON document.
#[derive(Debug, serde::Serialize)]
struct PostPolicyV4Document {
    conditions: Vec<serde_json::Value>,
    expiration: String,
}

impl PostPolicyV4Builder {
    /// Creates a new builder for the specified bucket and object.
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt");
    /// ```
    pub fn for_object<B, O>(bucket: B, object: O) -> Self
    where
        B: Into<String>,
        O: Into<String>,
    {
        Self {
            bucket: bucket.into(),
            object: object.into(),
            expiration: Duration::from_secs(604800), // Default to max: 7 days
            timestamp: None,
            url_style: UrlStyle::PathStyle,
            starts_with_conditions: Vec::new(),
            content_length_range: None,
            fields: BTreeMap::new(),
            client_email: None,
            universe_domain: None,
            endpoint: None,
        }
    }

    /// Sets the policy expiration duration. Maximum is 7 days (604,800 seconds).
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    /// use std::time::Duration;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_expiration(Duration::from_secs(3600));
    /// ```
    pub fn with_expiration(mut self, expiration: Duration) -> Self {
        self.expiration = expiration;
        self
    }

    /// Sets the URL formatting style.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    /// use google_cloud_storage::signed_url::UrlStyle;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_url_style(UrlStyle::VirtualHostedStyle);
    /// ```
    pub fn with_url_style(mut self, url_style: UrlStyle) -> Self {
        self.url_style = url_style;
        self
    }

    /// Sets the authorizer client email. If not set, it falls back to the signer's email.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_client_email("my-service-account@my-project.iam.gserviceaccount.com");
    /// ```
    pub fn with_client_email<S: Into<String>>(mut self, client_email: S) -> Self {
        self.client_email = Some(client_email.into());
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
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_universe_domain("googleapis.com");
    /// ```
    pub fn with_universe_domain<S: Into<String>>(mut self, universe_domain: S) -> Self {
        self.universe_domain = Some(universe_domain.into());
        self
    }

    /// Sets a custom endpoint.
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
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_endpoint("https://private.googleapis.com");
    /// ```
    pub fn with_endpoint<S: Into<String>>(mut self, endpoint: S) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// Adds a form field/exact condition match (e.g. "acl" = "public-read").
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_field("acl", "public-read")
    ///     .with_field("Content-Type", "text/plain");
    /// ```
    pub fn with_field<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.fields.insert(key.into(), value.into());
        self
    }

    /// Adds a starts-with condition constraint (e.g. "$key", "uploads/").
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_starts_with("$key", "uploads/");
    /// ```
    pub fn with_starts_with<F: Into<String>, P: Into<String>>(
        mut self,
        field: F,
        prefix: P,
    ) -> Self {
        let mut f: String = field.into();
        if !f.starts_with('$') {
            f.insert(0, '$');
        }
        self.starts_with_conditions.push((f, prefix.into()));
        self
    }

    /// Adds a content-length-range constraint (minimum and maximum file size in bytes).
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    ///
    /// let builder = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///     .with_content_length_range(1, 10 * 1024 * 1024); // 1 byte to 10 MiB
    /// ```
    pub fn with_content_length_range(mut self, min: u64, max: u64) -> Self {
        self.content_length_range = Some((min, max));
        self
    }

    async fn resolve_url(&self, bucket_id: &str, signer: &Signer) -> Result<String, SigningError> {
        let endpoint = resolve_endpoint(
            self.endpoint.as_deref(),
            self.universe_domain.as_deref(),
            signer,
        )
        .await?;

        let url = match self.url_style {
            UrlStyle::PathStyle => {
                format!(
                    "{}://{}/{}/",
                    endpoint.scheme, endpoint.host_with_port, bucket_id
                )
            }
            UrlStyle::VirtualHostedStyle => {
                format!(
                    "{}://{}.{}/",
                    endpoint.scheme, bucket_id, endpoint.host_with_port
                )
            }
            UrlStyle::BucketBoundHostname => {
                format!("{}://{}/", endpoint.scheme, endpoint.host_with_port)
            }
        };

        Ok(url)
    }

    /// Sign the policy document.
    ///
    /// # Errors
    ///
    /// Returns a [`SigningError`] if:
    /// * `bucket` does not follow the `projects/_/buckets/{bucket_id}` format or
    ///   contains a `bucket_id` incompatible with the configured [`UrlStyle`]
    ///   (for example, empty, `.` / `..`, unsupported characters, or uppercase /
    ///   empty DNS labels with [`UrlStyle::VirtualHostedStyle`]).
    /// * `expiration` exceeds 7 days (604,800 seconds) or overflows the
    ///   signing timestamp.
    /// * `content_length_range` has `min > max`.
    /// * The configured or signer universe domain is empty, or they do not match
    ///   when both are specified.
    /// * The configured or derived endpoint is not a valid URL or is missing a host.
    /// * Policy serialization fails, or the `signer` fails to retrieve the
    ///   universe domain, retrieve the client email, or sign the policy.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_storage::builder::storage::PostPolicyV4Builder;
    /// # use google_cloud_auth::signer::Signer;
    /// async fn run(signer: &Signer) -> anyhow::Result<()> {
    ///     let policy = PostPolicyV4Builder::for_object("projects/_/buckets/my-bucket", "my-object.txt")
    ///         .sign_with(signer)
    ///         .await?;
    /// # Ok(())
    /// }
    /// ```
    pub async fn sign_with(mut self, signer: &Signer) -> Result<PostPolicyV4Result, SigningError> {
        let bucket_id = validate_bucket_name(&self.bucket, self.url_style)?;

        if self.expiration > Duration::from_secs(604800) {
            return Err(SigningError::invalid_parameter(
                "expiration",
                "Expiration cannot exceed 7 days (604,800 seconds)",
            ));
        }

        if let Some((min, max)) = self.content_length_range
            && min > max
        {
            return Err(SigningError::invalid_parameter(
                "content_length_range",
                "min must be less than or equal to max",
            ));
        }

        // Resolve and validate endpoint and universe domain before signing.
        let url = self.resolve_url(bucket_id, signer).await?;

        let now = self.timestamp.unwrap_or_else(Timestamp::now);
        let request_timestamp = now.strftime("%Y%m%dT%H%M%SZ").to_string();

        let client_email = if let Some(email) = self.client_email.take() {
            email
        } else {
            signer.client_email().await.map_err(SigningError::signing)?
        };
        let credential = format!(
            "{client_email}/{}/auto/storage/goog4_request",
            now.strftime("%Y%m%d")
        );

        let mut conditions = Vec::new();

        // 1. Add custom headers/metadata (except x-ignore- fields and system fields)
        let system_keys = [
            "bucket",
            "key",
            "x-goog-date",
            "x-goog-credential",
            "x-goog-algorithm",
            "x-goog-signature",
            "policy",
        ];
        for (key, value) in &self.fields {
            if !key.starts_with("x-ignore-") && !system_keys.contains(&key.as_str()) {
                conditions.push(serde_json::json!({ key: value }));
            }
        }

        // 2. Add starts-with conditions
        for (field, prefix) in &self.starts_with_conditions {
            conditions.push(serde_json::json!(["starts-with", field, prefix]));
        }

        // 3. Add content-length-range condition
        if let Some((min, max)) = self.content_length_range {
            conditions.push(serde_json::json!(["content-length-range", min, max]));
        }

        // 4. Add required conditions
        conditions.push(serde_json::json!({ "bucket": bucket_id }));
        conditions.push(serde_json::json!({ "key": self.object }));
        conditions.push(serde_json::json!({ "x-goog-date": request_timestamp }));
        conditions.push(serde_json::json!({ "x-goog-credential": credential }));
        conditions.push(serde_json::json!({ "x-goog-algorithm": "GOOG4-RSA-SHA256" }));

        // Expiration
        let expiration_time = now
            .checked_add(self.expiration)
            .map_err(|e| SigningError::signing(format!("Invalid expiration duration: {e}")))?;
        let expiration_str = expiration_time.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();

        let doc = PostPolicyV4Document {
            conditions,
            expiration: expiration_str,
        };

        // Serialize to minified JSON string (retaining "conditions" first then "expiration")
        let serialized = serde_json::to_string(&doc)
            .map_err(|e| SigningError::signing(format!("JSON serialization failed: {e}")))?;

        let escaped_json = escape_non_ascii(&serialized);

        // Base64 encode
        let encoded_policy = BASE64_STANDARD.encode(escaped_json.as_bytes());

        // Sign the base64 string
        let signature_bytes = signer
            .sign(encoded_policy.as_bytes())
            .await
            .map_err(SigningError::signing)?;

        let signature_hex = base16ct::lower::encode_string(&signature_bytes);

        // Build output form fields
        let mut fields = BTreeMap::new();

        // Add user-supplied fields (including custom metadata or x-ignore- fields)
        for (key, value) in &self.fields {
            fields.insert(key.clone(), value.clone());
        }

        // Add required system fields
        fields.insert("key".to_string(), self.object.clone());
        fields.insert(
            "x-goog-algorithm".to_string(),
            "GOOG4-RSA-SHA256".to_string(),
        );
        fields.insert("x-goog-credential".to_string(), credential);
        fields.insert("x-goog-date".to_string(), request_timestamp);
        fields.insert("x-goog-signature".to_string(), signature_hex);
        fields.insert("policy".to_string(), encoded_policy);

        Ok(PostPolicyV4Result { url, fields })
    }
}

fn escape_non_ascii(s: &str) -> String {
    use std::fmt::Write;
    let mut escaped = String::with_capacity(s.len());
    let mut buf = [0; 2];
    for c in s.chars() {
        if c.is_ascii() {
            escaped.push(c);
        } else {
            for &mut unit in c.encode_utf16(&mut buf) {
                let _ = write!(escaped, "\\u{:04x}", unit);
            }
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signed_url::UrlStyle;
    use crate::storage::signed_url::tests::{MockUniverseSigner, conformance_signer};
    use google_cloud_auth::credentials::service_account::Builder as ServiceAccount;
    use google_cloud_auth::signer::SigningError as AuthSigningError;
    use serde::Deserialize;
    use std::collections::HashMap;

    type TestResult = anyhow::Result<()>;

    impl PostPolicyV4Builder {
        /// Sets the creation timestamp for the policy signature. Only used in tests.
        pub(crate) fn with_timestamp(mut self, timestamp: Timestamp) -> Self {
            self.timestamp = Some(timestamp);
            self
        }
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PostPolicyV4TestSuite {
        post_policy_v4_tests: Vec<PostPolicyV4Test>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PostPolicyV4Test {
        description: String,
        policy_input: PostPolicyV4TestInput,
        policy_output: PostPolicyV4TestOutput,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PostPolicyV4TestInput {
        scheme: String,
        bucket: String,
        object: String,
        expiration: u64,
        timestamp: String,
        url_style: Option<String>,
        bucket_bound_hostname: Option<String>,
        client_endpoint: Option<String>,
        universe_domain: Option<String>,
        fields: Option<HashMap<String, String>>,
        conditions: Option<PostPolicyV4TestConditions>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PostPolicyV4TestConditions {
        starts_with: Option<Vec<String>>,
        content_length_range: Option<Vec<u64>>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct PostPolicyV4TestOutput {
        url: String,
        fields: HashMap<String, String>,
        _expected_decoded_policy: String,
    }

    #[tokio::test]
    async fn post_policy_v4_conformance() -> anyhow::Result<()> {
        let service_account_key: serde_json::Value = serde_json::from_slice(include_bytes!(
            "conformance/test_service_account.not-a-test.json"
        ))?;

        let default_signer = ServiceAccount::new(service_account_key.clone())
            .build_signer()
            .expect("failed to build signer");

        let suite: PostPolicyV4TestSuite =
            serde_json::from_slice(include_bytes!("conformance/v4_signatures.json"))?;

        let mut failed_tests = Vec::new();
        let mut passed_tests = Vec::new();
        let total_tests = suite.post_policy_v4_tests.len();

        for test in suite.post_policy_v4_tests {
            let timestamp: Timestamp = test
                .policy_input
                .timestamp
                .parse()
                .expect("invalid timestamp");
            let scheme = test.policy_input.scheme.clone();

            let url_style = match test.policy_input.url_style.as_deref() {
                Some("VIRTUAL_HOSTED_STYLE") => UrlStyle::VirtualHostedStyle,
                Some("BUCKET_BOUND_HOSTNAME") => UrlStyle::BucketBoundHostname,
                _ => UrlStyle::PathStyle,
            };

            let signer = conformance_signer(
                &service_account_key,
                &default_signer,
                test.policy_input.universe_domain.as_deref(),
            );

            let mut builder = PostPolicyV4Builder::for_object(
                format!("projects/_/buckets/{}", test.policy_input.bucket),
                test.policy_input.object.clone(),
            )
            .with_url_style(url_style)
            .with_timestamp(timestamp)
            .with_expiration(Duration::from_secs(test.policy_input.expiration));

            if let Some(hostname) = &test.policy_input.bucket_bound_hostname {
                builder = builder.with_endpoint(format!("{}://{}", scheme, hostname));
            }

            if let Some(endpoint) = &test.policy_input.client_endpoint {
                builder = builder.with_endpoint(endpoint.clone());
            }

            if let Some(domain) = &test.policy_input.universe_domain {
                builder = builder.with_universe_domain(domain.clone());
            }

            if let Some(fields) = &test.policy_input.fields {
                for (k, v) in fields {
                    builder = builder.with_field(k.clone(), v.clone());
                }
            }

            if let Some(conds) = &test.policy_input.conditions {
                if let Some(starts_with) = &conds.starts_with
                    && starts_with.len() == 2
                {
                    builder =
                        builder.with_starts_with(starts_with[0].clone(), starts_with[1].clone());
                }
                if let Some(range) = &conds.content_length_range
                    && range.len() == 2
                {
                    builder = builder.with_content_length_range(range[0], range[1]);
                }
            }

            let result = builder.sign_with(&signer).await;
            let result = match result {
                Ok(res) => res,
                Err(e) => {
                    println!("❌ Failed test: {}", test.description);
                    println!("Error: {}", e);
                    failed_tests.push(test.description);
                    continue;
                }
            };

            let expected_fields = &test.policy_output.fields;
            let mut mismatch = false;

            // Verify URL
            if result.url != test.policy_output.url {
                println!("❌ Failed test: {}", test.description);
                let diff =
                    pretty_assertions::StrComparison::new(&result.url, &test.policy_output.url);
                println!("URL diff: {}", diff);
                mismatch = true;
            }

            // Verify Fields
            for (k, v) in expected_fields {
                let actual_val = result.fields.get(k);
                match actual_val {
                    Some(actual) if actual == v => {}
                    Some(actual) => {
                        println!("❌ Failed test: {} (field: {})", test.description, k);
                        let diff = pretty_assertions::StrComparison::new(actual, v);
                        println!("Field '{}' diff: {}", k, diff);
                        mismatch = true;
                    }
                    None => {
                        println!(
                            "❌ Failed test: {} (missing field: {})",
                            test.description, k
                        );
                        mismatch = true;
                    }
                }
            }

            // Verify No Extra Fields in actual
            for k in result.fields.keys() {
                if !expected_fields.contains_key(k) {
                    println!(
                        "❌ Failed test: {} (extra actual field: {})",
                        test.description, k
                    );
                    mismatch = true;
                }
            }

            if mismatch {
                failed_tests.push(test.description);
            } else {
                passed_tests.push(test.description);
            }
        }

        let failed = !failed_tests.is_empty();
        let total_passed = passed_tests.len();
        for test in passed_tests {
            println!("✅ Passed test: {}", test);
        }
        for test in failed_tests {
            println!("❌ Failed test: {}", test);
        }
        println!("{}/{} tests passed", total_passed, total_tests);

        if failed {
            anyhow::bail!("Some conformance tests failed")
        }
        Ok(())
    }

    #[tokio::test]
    async fn post_policy_v4_edge_cases() {
        let builder = PostPolicyV4Builder::for_object("projects/_/buckets/bucket", "object")
            .with_client_email("test@example.com")
            .with_universe_domain("custom.domain")
            .with_endpoint("https://custom.endpoint:8080")
            .with_starts_with("no_dollar_sign", "prefix");

        // Test if !f.starts_with('$')
        assert_eq!(
            builder.starts_with_conditions[0],
            ("$no_dollar_sign".to_string(), "prefix".to_string()),
        );

        // Test with_client_email, with_universe_domain, with_endpoint properties
        assert_eq!(builder.client_email.as_deref(), Some("test@example.com"));
        assert_eq!(builder.universe_domain.as_deref(), Some("custom.domain"));
        assert_eq!(
            builder.endpoint.as_deref(),
            Some("https://custom.endpoint:8080")
        );

        // `MockUniverseSigner::new()` has no expectations, so any call into the
        // signer fails the test.
        let signer = Signer::from(MockUniverseSigner::new());

        // Test endpoint validation runs before any signer call.
        for universe_domain in [None, Some("my-universe.com")] {
            let mut bad_endpoint_builder =
                PostPolicyV4Builder::for_object("projects/_/buckets/bucket", "object")
                    .with_endpoint("");
            if let Some(domain) = universe_domain {
                bad_endpoint_builder = bad_endpoint_builder.with_universe_domain(domain);
            }
            let err = bad_endpoint_builder.sign_with(&signer).await.unwrap_err();
            assert!(err.is_invalid_parameter(), "err={err:?}");
            assert!(
                err.to_string().contains("invalid `endpoint` parameter"),
                "err={err:?}"
            );
        }

        // Test malformed bucket name validation
        for bucket in [
            "bucket",
            "projects/_/buckets/",
            "projects/_/buckets/my-bucket/extra",
        ] {
            let err = PostPolicyV4Builder::for_object(bucket, "object")
                .sign_with(&signer)
                .await
                .expect_err("malformed bucket name should error");
            assert!(err.is_invalid_parameter(), "bucket={bucket}, err={err:?}");
            assert!(
                err.to_string().contains("malformed bucket name"),
                "bucket={bucket}, err={err:?}"
            );
        }

        let err = PostPolicyV4Builder::for_object("projects/_/buckets/My-Bucket", "object")
            .with_url_style(UrlStyle::VirtualHostedStyle)
            .sign_with(&signer)
            .await
            .expect_err("virtual-hosted style rejects uppercase bucket ID");
        assert!(err.is_invalid_parameter(), "err={err:?}");
        assert!(
            err.to_string()
                .contains("must be lowercase for virtual-hosted style URLs"),
            "err={err:?}"
        );

        // Test SigningError::invalid_parameter of expiration (> 7 days)
        let bad_expiration_builder =
            PostPolicyV4Builder::for_object("projects/_/buckets/bucket", "object")
                .with_expiration(Duration::from_secs(604801)); // > 7 days
        let err = bad_expiration_builder.sign_with(&signer).await.unwrap_err();
        assert!(err.is_invalid_parameter(), "err={err:?}");

        // Test SigningError::invalid_parameter of content_length_range (min > max)
        let bad_content_length_builder =
            PostPolicyV4Builder::for_object("projects/_/buckets/bucket", "object")
                .with_content_length_range(10, 5); // min > max
        let err = bad_content_length_builder
            .sign_with(&signer)
            .await
            .unwrap_err();
        assert!(err.is_invalid_parameter(), "err={err:?}");
    }

    #[tokio::test]
    async fn post_policy_v4_custom_fields() {
        let assert_not_contains = |conditions: &[serde_json::Value], item: serde_json::Value| {
            assert!(
                !conditions.contains(&item),
                "Expected conditions to NOT contain: {:?}",
                item
            );
        };

        let service_account_key = serde_json::from_slice(include_bytes!(
            "conformance/test_service_account.not-a-test.json",
        ))
        .unwrap();
        let signer = ServiceAccount::new(service_account_key)
            .build_signer()
            .expect("failed to build signer");

        // Test custom fields:
        // 1. Valid custom fields (e.g., x-goog-meta-*, acl) should be preserved.
        // 2. Conflicting system keys should be silently overwritten in output, but both sent to backend.
        let builder = PostPolicyV4Builder::for_object("projects/_/buckets/bucket", "object")
            .with_field("x-goog-meta-custom", "custom_value")
            .with_field("acl", "public-read")
            .with_field("key", "malicious_key")
            .with_field("x-goog-algorithm", "malicious_algo")
            .with_field("x-goog-credential", "malicious_credential")
            .with_field("x-goog-date", "malicious_date")
            .with_field("x-goog-signature", "malicious_signature")
            .with_field("policy", "malicious_policy")
            .with_field("x-ignore-test-field", "ignored_value");

        let result = builder.sign_with(&signer).await.unwrap();

        // 1. Output Fields Check: Valid custom fields should be preserved
        assert_eq!(
            result.fields.get("x-goog-meta-custom").unwrap(),
            "custom_value"
        );
        assert_eq!(result.fields.get("acl").unwrap(), "public-read");
        assert_eq!(
            result.fields.get("x-ignore-test-field").unwrap(),
            "ignored_value"
        );

        // 2. Output Fields Check: System keys silently overwrote the malicious ones
        assert_eq!(result.fields.get("key").unwrap(), "object");
        assert_eq!(
            result.fields.get("x-goog-algorithm").unwrap(),
            "GOOG4-RSA-SHA256"
        );
        assert_ne!(
            result.fields.get("x-goog-credential").unwrap(),
            "malicious_credential"
        );
        assert_ne!(result.fields.get("x-goog-date").unwrap(), "malicious_date");
        assert_ne!(
            result.fields.get("x-goog-signature").unwrap(),
            "malicious_signature"
        );
        assert_ne!(result.fields.get("policy").unwrap(), "malicious_policy");

        // 3. Conditions Input: Verify the conditions array inside the generated policy does NOT
        // contain the user's conflicting keys, only the system keys.
        let decoded_policy = BASE64_STANDARD
            .decode(result.fields.get("policy").unwrap())
            .unwrap();
        let policy_json: serde_json::Value = serde_json::from_slice(&decoded_policy).unwrap();
        let conditions = policy_json.get("conditions").unwrap().as_array().unwrap();

        // Check valid custom fields
        assert!(conditions.contains(&serde_json::json!({"x-goog-meta-custom": "custom_value"})));
        assert!(conditions.contains(&serde_json::json!({"acl": "public-read"})));
        // Check that x-ignore- field is NOT in conditions of the signed policy
        assert_not_contains(
            conditions,
            serde_json::json!({"x-ignore-test-field": "ignored_value"}),
        );

        // Check conflicting user keys vs system keys: system keys must override user keys in conditions
        assert_not_contains(conditions, serde_json::json!({"key": "malicious_key"}));
        assert_not_contains(
            conditions,
            serde_json::json!({"x-goog-algorithm": "malicious_algo"}),
        );
        assert_not_contains(
            conditions,
            serde_json::json!({"x-goog-credential": "malicious_credential"}),
        );
        assert_not_contains(
            conditions,
            serde_json::json!({"x-goog-date": "malicious_date"}),
        );
        assert_not_contains(
            conditions,
            serde_json::json!({"x-goog-signature": "malicious_signature"}),
        );
        assert_not_contains(
            conditions,
            serde_json::json!({"policy": "malicious_policy"}),
        );

        assert!(conditions.contains(&serde_json::json!({"key": "object"})));
    }

    #[test_case::test_case(
        Some("my-universe.com"),
        None,
        UrlStyle::PathStyle,
        "https://storage.my-universe.com/test-bucket/"
    ; "signer custom universe path style")]
    #[test_case::test_case(
        Some("my-universe.com"),
        None,
        UrlStyle::VirtualHostedStyle,
        "https://test-bucket.storage.my-universe.com/"
    ; "signer custom universe virtual hosted style")]
    #[test_case::test_case(
        Some("my-universe.com"),
        Some("my-universe.com"),
        UrlStyle::PathStyle,
        "https://storage.my-universe.com/test-bucket/"
    ; "matching builder and signer universe")]
    #[test_case::test_case(
        Some("googleapis.com"),
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/"
    ; "signer default universe")]
    #[test_case::test_case(
        None,
        None,
        UrlStyle::PathStyle,
        "https://storage.googleapis.com/test-bucket/"
    ; "custom signer without universe defaults to googleapis")]
    #[test_case::test_case(
        None,
        Some("my-universe.com"),
        UrlStyle::PathStyle,
        "https://storage.my-universe.com/test-bucket/"
    ; "custom signer without universe uses builder universe")]
    #[tokio::test]
    async fn post_policy_v4_universe_domain_resolution(
        signer_universe: Option<&str>,
        builder_universe: Option<&str>,
        url_style: UrlStyle,
        expected_url: &str,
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
            PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_url_style(url_style);
        if let Some(domain) = builder_universe {
            builder = builder.with_universe_domain(domain);
        }

        let result = builder.sign_with(&signer).await?;
        assert_eq!(result.url, expected_url);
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
    async fn post_policy_v4_universe_domain_mismatch(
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
            PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object")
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
    async fn post_policy_v4_empty_configured_universe_domain(endpoint: Option<&str>) -> TestResult {
        // `MockUniverseSigner::new()` has no expectations, so any call into the
        // signer fails the test.
        let signer = Signer::from(MockUniverseSigner::new());
        let mut builder =
            PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object")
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
    async fn post_policy_v4_empty_signer_universe_domain() -> TestResult {
        let mut mock = MockUniverseSigner::new();
        mock.expect_universe_domain()
            .times(1)
            .return_once(|| Ok(Some(String::new())));
        mock.expect_client_email().never();
        mock.expect_sign().never();

        let signer = Signer::from(mock);
        let err = PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object")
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
    async fn post_policy_v4_universe_domain_signer_error(
        builder_universe: Option<&str>,
        endpoint: Option<&str>,
    ) -> TestResult {
        let mut mock = MockUniverseSigner::new();
        mock.expect_universe_domain()
            .times(1)
            .return_once(|| Err(AuthSigningError::from_msg("mds unavailable")));
        mock.expect_client_email().never();
        mock.expect_sign().never();

        let signer = Signer::from(mock);
        let mut builder =
            PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object");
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
                .and_then(|e| e.downcast_ref::<AuthSigningError>())
                .is_some(),
            "err={err:?}"
        );
        assert!(err.to_string().contains("mds unavailable"), "err={err:?}");
        Ok(())
    }

    #[test_case::test_case(
        "https://custom.example.com",
        "https://custom.example.com/test-bucket/"
    ; "default port")]
    #[test_case::test_case(
        "https://custom.example.com:8080",
        "https://custom.example.com:8080/test-bucket/"
    ; "explicit port")]
    #[tokio::test]
    async fn post_policy_v4_endpoint_overrides_signer_universe_domain(
        endpoint: &str,
        expected_url: &str,
    ) -> TestResult {
        let mut mock = MockUniverseSigner::new();
        mock.expect_universe_domain().never();
        mock.expect_client_email()
            .times(1)
            .return_once(|| Ok("test@example.com".to_string()));
        mock.expect_sign()
            .times(1)
            .return_once(|_content| Ok(bytes::Bytes::from("test-signature")));

        let signer = Signer::from(mock);
        let result =
            PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_endpoint(endpoint)
                .sign_with(&signer)
                .await?;
        assert_eq!(result.url, expected_url);
        Ok(())
    }

    #[test_case::test_case(Some("my-universe.com"); "matching signer universe")]
    #[test_case::test_case(None; "signer without universe")]
    #[tokio::test]
    async fn post_policy_v4_endpoint_with_valid_universe_domain(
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
        let result =
            PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object")
                .with_universe_domain("my-universe.com")
                .with_endpoint("https://custom.example.com")
                .sign_with(&signer)
                .await?;
        assert_eq!(result.url, "https://custom.example.com/test-bucket/");
        Ok(())
    }

    #[test]
    fn sign_with_is_send() {
        fn assert_send<T: Send>(_t: &T) {}

        let signer = Signer::from(MockUniverseSigner::new());
        let fut = PostPolicyV4Builder::for_object("projects/_/buckets/b", "o").sign_with(&signer);

        assert_send(&fut);
    }
}
