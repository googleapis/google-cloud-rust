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

use crate::omni::InstanceType;
#[cfg(feature = "builtin-metrics")]
use crate::omni::is_plaintext_endpoint;
use gaxi::attempt_interceptor::AttemptInterceptor;
use gaxi::options::ClientConfig;
use google_cloud_gax::error::Error;
use http::HeaderMap;
#[cfg(feature = "_internal-metrics")]
use std::fmt;
use std::fmt::Debug;
use std::future::Future;
#[cfg(feature = "_internal-metrics")]
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "_internal-metrics")]
pub(crate) const INSTRUMENTATION_SCOPE: &str = "cloud.google.com/rust";

#[cfg(all(feature = "_internal-metrics", any(test, feature = "builtin-metrics")))]
pub(crate) const NATIVE_METRICS_PREFIX: &str = "spanner.googleapis.com/internal/client/";

#[cfg(feature = "_internal-metrics")]
pub(crate) const CLIENT_METRICS_PREFIX: &str = "spanner/client/";

#[cfg(feature = "_internal-metrics")]
use {
    crate::retry_delay::extract_status_code_from_error,
    google_cloud_gax::error::rpc::Code,
    google_cloud_gax::options::RequestOptions,
    http::header::{HeaderName, HeaderValue},
    opentelemetry::KeyValue,
    opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider},
    std::borrow::Cow,
    std::env,
    std::process,
    std::sync::LazyLock,
    std::time::Instant,
    uuid::Uuid,
};

#[cfg(feature = "builtin-metrics")]
use {
    crate::observability::exporter::GcpMonitoringExporter,
    gaxi::http::client_builder,
    gaxi::http::reqwest::{Response, StatusCode, Url},
    google_cloud_monitoring_v3::client::MetricService,
    http::header::CONTENT_ENCODING,
    opentelemetry_sdk::{
        Resource,
        error::OTelSdkError,
        metrics::{PeriodicReader, SdkMeterProvider},
    },
    tokio::sync::OnceCell,
};

#[cfg(feature = "builtin-metrics")]
pub(crate) const DEFAULT_EXPORT_INTERVAL: Duration = Duration::from_secs(60);

#[cfg(feature = "_internal-metrics")]
pub(crate) const BUCKET_BOUNDARIES: [f64; 50] = [
    0.0, 0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0,
    16.0, 17.0, 18.0, 19.0, 20.0, 25.0, 30.0, 40.0, 50.0, 65.0, 80.0, 100.0, 130.0, 160.0, 200.0,
    250.0, 300.0, 400.0, 500.0, 650.0, 800.0, 1000.0, 2000.0, 5000.0, 10000.0, 20000.0, 50000.0,
    100000.0, 200000.0, 400000.0, 800000.0, 1600000.0, 3200000.0,
];

#[cfg(feature = "builtin-metrics")]
const DEFAULT_CLIENT_LOCATION: &str = "global";
#[cfg(feature = "builtin-metrics")]
const DEFAULT_GCP_CHECK_TIMEOUT_MS: u64 = 5000;
#[cfg(feature = "builtin-metrics")]
const DEFAULT_GCP_CHECK_CONNECT_TIMEOUT_MS: u64 = 250;
#[cfg(feature = "builtin-metrics")]
const GCE_METADATA_HOST_ENV_VAR: &str = "GCE_METADATA_HOST";
#[cfg(feature = "builtin-metrics")]
const DEFAULT_METADATA_ROOT: &str = "http://metadata.google.internal";
#[cfg(feature = "builtin-metrics")]
const INSTANCE_ZONE_METADATA_PATH: &str = "/computeMetadata/v1/instance/zone";
#[cfg(feature = "builtin-metrics")]
const METADATA_FLAVOR_HEADER: &str = "metadata-flavor";
#[cfg(feature = "builtin-metrics")]
const METADATA_FLAVOR_VALUE: &str = "Google";
#[cfg(feature = "builtin-metrics")]
const MAX_MDS_RESPONSE_BYTES: usize = 4 * 1024;
#[cfg(feature = "builtin-metrics")]
const INITIAL_MDS_BUFFER_CAPACITY: usize = 128;
#[cfg(feature = "builtin-metrics")]
const MAX_REGION_NAME_LENGTH: usize = 63;
#[cfg(feature = "builtin-metrics")]
const DEFAULT_UNIVERSE_DOMAIN: &str = "googleapis.com";
#[cfg(feature = "builtin-metrics")]
const UNIVERSE_DOMAIN_ENV_VAR: &str = "GOOGLE_CLOUD_UNIVERSE_DOMAIN";
#[cfg(feature = "builtin-metrics")]
const SPANNER_SERVICE_NAME: &str = "spanner";
#[cfg(feature = "builtin-metrics")]
const HTTPS_DEFAULT_PORT: u16 = 443;

#[cfg(feature = "_internal-metrics")]
#[derive(Clone, Debug)]
pub(crate) struct SpannerMetrics {
    operation_latencies: Histogram<f64>,
    attempt_latencies: Histogram<f64>,
    gfe_latencies: Histogram<f64>,
    afe_latencies: Histogram<f64>,
    operation_count: Counter<u64>,
    attempt_count: Counter<u64>,
    gfe_connectivity_error_count: Counter<u64>,
    #[allow(dead_code)]
    afe_connectivity_error_count: Counter<u64>,
}

#[cfg(feature = "_internal-metrics")]
impl SpannerMetrics {
    #[cfg(any(test, feature = "builtin-metrics"))]
    pub(crate) fn new(meter: &Meter) -> Self {
        Self::new_with_prefix(meter, NATIVE_METRICS_PREFIX)
    }

    pub(crate) fn new_with_prefix(meter: &Meter, prefix: &str) -> Self {
        Self {
            operation_latencies: meter
                .f64_histogram(format!("{prefix}operation_latencies"))
                .with_unit("ms")
                .with_boundaries(BUCKET_BOUNDARIES.to_vec())
                .build(),
            attempt_latencies: meter
                .f64_histogram(format!("{prefix}attempt_latencies"))
                .with_unit("ms")
                .with_boundaries(BUCKET_BOUNDARIES.to_vec())
                .build(),
            gfe_latencies: meter
                .f64_histogram(format!("{prefix}gfe_latencies"))
                .with_unit("ms")
                .with_boundaries(BUCKET_BOUNDARIES.to_vec())
                .build(),
            afe_latencies: meter
                .f64_histogram(format!("{prefix}afe_latencies"))
                .with_unit("ms")
                .with_boundaries(BUCKET_BOUNDARIES.to_vec())
                .build(),
            operation_count: meter
                .u64_counter(format!("{prefix}operation_count"))
                .build(),
            attempt_count: meter.u64_counter(format!("{prefix}attempt_count")).build(),
            gfe_connectivity_error_count: meter
                .u64_counter(format!("{prefix}gfe_connectivity_error_count"))
                .build(),
            afe_connectivity_error_count: meter
                .u64_counter(format!("{prefix}afe_connectivity_error_count"))
                .build(),
        }
    }

    pub(crate) fn record_operation(&self, duration_ms: f64, attributes: &[KeyValue]) {
        self.operation_latencies.record(duration_ms, attributes);
        self.operation_count.add(1, attributes);
    }

    pub(crate) fn record_attempt(
        &self,
        duration_ms: f64,
        attributes: &[KeyValue],
        timings: &ServerTimings,
    ) {
        self.attempt_latencies.record(duration_ms, attributes);
        self.attempt_count.add(1, attributes);

        // DirectPath is not used; record GFE latency or connectivity error counter
        if let Some(gfe) = timings.gfe_latency {
            self.gfe_latencies.record(gfe, attributes);
        } else {
            self.gfe_connectivity_error_count.add(1, attributes);
        }
        if let Some(afe) = timings.afe_latency {
            self.afe_latencies.record(afe, attributes);
        }
    }
}

/// Parses `projects/{project}/instances/{instance}/databases/{database}` into its
/// `(project_id, instance_id, database_id)` components.
#[cfg(feature = "_internal-metrics")]
pub(crate) fn parse_database_name(database_name: &str) -> Option<(&str, &str, &str)> {
    let mut parts = database_name.split('/');
    if parts.next() != Some("projects") {
        return None;
    }
    let project = parts.next()?;
    if parts.next() != Some("instances") {
        return None;
    }
    let instance = parts.next()?;
    if parts.next() != Some("databases") {
        return None;
    }
    let database = parts.next()?;
    if parts.next().is_some() || project.is_empty() || instance.is_empty() || database.is_empty() {
        return None;
    }
    Some((project, instance, database))
}

/// Generates a unique identifier for the `client_uid` metric attribute in the format
/// `UUID@PID@hostname`.
#[cfg(feature = "_internal-metrics")]
pub(crate) fn generate_client_uid() -> String {
    let uuid = Uuid::new_v4().to_string();
    let pid = process::id();
    let hostname = env::var("HOSTNAME")
        .or_else(|_| env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "localhost".to_string());
    format!("{uuid}@{pid}@{hostname}")
}

/// Generates a 6-character zero-padded lowercase hexadecimal hash for the `client_hash`
/// resource label using the 10 most significant bits of an FNV-1a 64-bit hash of `client_uid`.
///
/// # Cardinality & Collision Invariant (DO NOT MODIFY)
///
/// - **Cardinality Bounding**: The 10-bit prefix (values in range `[000000, 0003ff]`, 1,024 buckets)
///   is intentionally specified to keep the cardinality of `spanner_instance_client` monitored resource
///   targets within Google Cloud Monitoring quota limits.
/// - **Zero Risk of `DuplicateTimeSeries` Collisions**: `client_hash` is exclusively a label on the
///   `spanner_instance_client` monitored resource, **not** on the metric. Every exported metric data point
///   includes the full, globally unique `client_uid` (UUIDv4) in its metric labels. In Cloud Monitoring,
///   a time series is uniquely identified by `(metric.type, metric.labels, resource.type, resource.labels)`.
///   Therefore, multiple client instances mapping to the same 10-bit `client_hash` bucket still produce
///   completely distinct time series and will never cause `DuplicateTimeSeries` write errors.
/// - **Do NOT widen this hash space**: Increasing the bit prefix length (e.g. to 24 bits) would cause
///   resource target cardinality explosion in Cloud Monitoring and break parity with the Cloud Spanner
///   built-in metrics specification.
#[cfg(feature = "builtin-metrics")]
pub(crate) fn generate_client_hash(client_uid: &str) -> String {
    if client_uid.is_empty() {
        return "000000".to_string();
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for &byte in client_uid.as_bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let shifted = hash >> 54;
    format!("{shifted:06x}")
}

/// Returns `true` if `label` is a valid lowercase GCP region label (1..=63 ASCII lowercase
/// letters, digits, or hyphens, starting with a lowercase letter and not ending with a hyphen).
#[cfg(feature = "builtin-metrics")]
fn is_valid_region_label(label: &str) -> bool {
    label.len() <= MAX_REGION_NAME_LENGTH
        && label.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// Returns `true` if `segment` is a valid lowercase GCP project ID (including domain-scoped IDs
/// such as `example.com:project-id`) or project number segment.
#[cfg(feature = "builtin-metrics")]
fn is_valid_project_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.' | b':')
        })
}

/// Strips a single-character zone suffix (e.g. `"-a"` or `"-1"`) from a multi-segment zone name.
#[cfg(feature = "builtin-metrics")]
fn strip_zone_suffix(name: &str) -> &str {
    let Some((prefix, suffix)) = name.rsplit_once('-') else {
        return name;
    };
    let is_single_alphanumeric = matches!(
        suffix.as_bytes(),
        [byte] if byte.is_ascii_lowercase() || byte.is_ascii_digit()
    );
    if is_single_alphanumeric && prefix.contains('-') {
        prefix
    } else {
        name
    }
}

/// Parses a region name from a zone or region path/string.
/// For example:
/// - `"projects/12345/zones/us-central1-a"` -> `Some("us-central1")`
/// - `"projects/12345/zones/us-central1-1"` -> `Some("us-central1")`
/// - `"projects/12345/regions/us-central1"` -> `Some("us-central1")`
/// - `"us-central1-a"` -> `Some("us-central1")`
/// - `"us-central1"` -> `Some("us-central1")`
#[cfg(feature = "builtin-metrics")]
pub(crate) fn parse_region_from_zone_or_region(zone_or_region: &str) -> Option<&str> {
    let trimmed = zone_or_region.trim_matches([' ', '\t', '\r', '\n']);
    let trimmed = trimmed.strip_suffix('/').unwrap_or(trimmed);

    let mut segments = trimmed.split('/');
    let region = match (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) {
        (Some(name), None, _, _, _) => strip_zone_suffix(name),
        (Some("projects"), Some(project), Some("zones"), Some(zone), None)
            if is_valid_project_segment(project) =>
        {
            strip_zone_suffix(zone)
        }
        (Some("projects"), Some(project), Some("regions"), Some(region), None)
            if is_valid_project_segment(project) =>
        {
            region
        }
        _ => return None,
    };

    is_valid_region_label(region).then_some(region)
}

#[cfg(feature = "builtin-metrics")]
static DETECTED_LOCATION: OnceCell<String> = OnceCell::const_new();

/// Detects the client's GCP location (e.g. `"us-central1"`), falling back to `"global"`.
///
/// The result is cached process-wide in an [`OnceCell`] so the MDS query runs
/// at most once across the lifetime of the application.
#[cfg(feature = "builtin-metrics")]
pub(crate) async fn detect_client_location(is_emulator: bool, is_plaintext: bool) -> String {
    if is_emulator || is_plaintext {
        return DEFAULT_CLIENT_LOCATION.to_string();
    }

    DETECTED_LOCATION
        .get_or_init(resolve_client_location)
        .await
        .clone()
}

/// Resolves the GCP location from environment variables or the Metadata Service.
#[cfg(feature = "builtin-metrics")]
pub(crate) async fn resolve_client_location() -> String {
    if let Ok(loc) = env::var("SPANNER_CLIENT_LOCATION")
        && !loc.trim().is_empty()
    {
        return loc.trim().to_string();
    }
    if let Ok(region) = env::var("GOOGLE_CLOUD_REGION")
        && !region.trim().is_empty()
    {
        return region.trim().to_string();
    }

    fetch_location_from_mds()
        .await
        .unwrap_or_else(|| DEFAULT_CLIENT_LOCATION.to_string())
}

/// Builds the Metadata Service instance zone URL from a configured host value.
///
/// Trims leading/trailing spaces and tabs, accepts an `http` or `https` origin (or bare
/// `host[:port]` authority with an optional single trailing slash), and rejects non-HTTP(S)
/// schemes, control characters, embedded credentials, empty ports, backslashes, or extra
/// path/query/fragment components.
#[cfg(feature = "builtin-metrics")]
fn build_metadata_zone_url(host: &str) -> Option<Url> {
    let trimmed = host.trim_matches([' ', '\t']);
    let (scheme, rest) = match trimmed.split_once("://") {
        Some((scheme, rest))
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            (scheme, rest)
        }
        Some(_) => return None,
        None => ("http", trimmed),
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    if authority.ends_with(':')
        || authority.bytes().any(|byte| {
            byte.is_ascii_control() || matches!(byte, b'/' | b'?' | b'#' | b'@' | b'\\')
        })
    {
        return None;
    }
    let mut url = Url::parse(&format!("{scheme}://{authority}")).ok()?;
    url.set_path(INSTANCE_ZONE_METADATA_PATH);
    Some(url)
}

/// Returns `true` when the response carries exactly one `Metadata-Flavor: Google` header.
#[cfg(feature = "builtin-metrics")]
fn has_google_metadata_flavor(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(METADATA_FLAVOR_HEADER).iter();
    values.next().map(HeaderValue::as_bytes) == Some(METADATA_FLAVOR_VALUE.as_bytes())
        && values.next().is_none()
}

/// Returns `true` when the response carries no `Content-Encoding` header or only `identity`.
#[cfg(feature = "builtin-metrics")]
fn has_uncompressed_content_encoding(headers: &HeaderMap) -> bool {
    headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity"))
}

/// Streams a response body into a UTF-8 `String`, rejecting payloads larger than `max_bytes`
/// without buffering unbounded data or truncating oversized responses.
#[cfg(feature = "builtin-metrics")]
async fn read_bounded_utf8_body(mut response: Response, max_bytes: usize) -> Option<String> {
    let content_length = response.content_length();
    if content_length.is_some_and(|length| length > max_bytes as u64) {
        return None;
    }

    let max_initial_capacity = max_bytes.min(INITIAL_MDS_BUFFER_CAPACITY);
    let initial_capacity = content_length.map_or(max_initial_capacity, |length| {
        (length as usize).min(max_initial_capacity)
    });
    let mut body = Vec::with_capacity(initial_capacity);

    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > max_bytes - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }

    String::from_utf8(body).ok()
}

#[cfg(feature = "builtin-metrics")]
async fn fetch_location_from_mds() -> Option<String> {
    let timeout_ms = env::var("SPANNER_CHECK_IS_RUNNING_ON_GCP_TIMEOUT")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(DEFAULT_GCP_CHECK_TIMEOUT_MS);
    let host_env = env::var(GCE_METADATA_HOST_ENV_VAR);
    let host = host_env.as_deref().unwrap_or(DEFAULT_METADATA_ROOT);
    fetch_location_from_mds_with_config(host, timeout_ms).await
}

#[cfg(feature = "builtin-metrics")]
async fn fetch_location_from_mds_with_config(host: &str, timeout_ms: u64) -> Option<String> {
    let timeout_duration = Duration::from_millis(timeout_ms);
    let connect_timeout_duration =
        Duration::from_millis(timeout_ms.min(DEFAULT_GCP_CHECK_CONNECT_TIMEOUT_MS));
    let url = build_metadata_zone_url(host)?;

    // Bypass environment proxies for link-local metadata traffic, disable automatic
    // decompression so feature-unified decompression codecs cannot inflate bounded responses,
    // and use `client_builder()` so HTTP redirects are disabled.
    let client = client_builder()
        .timeout(timeout_duration)
        .connect_timeout(connect_timeout_duration)
        .http1_only()
        .no_proxy()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .build()
        .ok()?;

    let response = client
        .get(url)
        .header(METADATA_FLAVOR_HEADER, METADATA_FLAVOR_VALUE)
        .send()
        .await
        .ok()?;

    if response.status() != StatusCode::OK
        || !has_google_metadata_flavor(response.headers())
        || !has_uncompressed_content_encoding(response.headers())
    {
        return None;
    }

    let text = read_bounded_utf8_body(response, MAX_MDS_RESPONSE_BYTES).await?;
    parse_region_from_zone_or_region(&text).map(str::to_string)
}

/// Returns the library client identification string (`"spanner-rust/<VERSION>"`).
#[cfg(feature = "_internal-metrics")]
pub(crate) fn client_name() -> &'static str {
    concat!("spanner-rust/", env!("CARGO_PKG_VERSION"))
}

#[cfg(feature = "_internal-metrics")]
#[derive(Debug)]
pub(crate) struct Observability {
    pub(crate) metrics: Vec<SpannerMetrics>,
    pub(crate) common_attributes: [KeyValue; 3],
    #[cfg(feature = "builtin-metrics")]
    pub(crate) meter_provider: Option<Arc<SdkMeterProvider>>,
    #[allow(dead_code)]
    pub(crate) caller_meter_provider: Option<SharedMeterProvider>,
}

#[cfg(feature = "_internal-metrics")]
impl Observability {
    pub(crate) fn disabled() -> Self {
        Self::disabled_with_caller_provider(None)
    }

    pub(crate) fn disabled_with_caller_provider(
        caller_meter_provider: Option<SharedMeterProvider>,
    ) -> Self {
        Self {
            metrics: Vec::new(),
            common_attributes: [
                KeyValue::new("client_uid", ""),
                KeyValue::new("client_name", ""),
                KeyValue::new("database", ""),
            ],
            #[cfg(feature = "builtin-metrics")]
            meter_provider: None,
            caller_meter_provider,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn disabled_arc() -> Arc<Self> {
        Arc::new(Self::disabled())
    }

    pub(crate) fn is_enabled(&self) -> bool {
        !self.metrics.is_empty()
    }

    fn should_enable_metrics(
        config: &ClientConfig,
        instance_type: InstanceType,
        is_emulator: bool,
        is_stub: bool,
        export_builtin_metrics_to_cloud_monitoring: Option<bool>,
        export_builtin_metrics_to_custom_provider: Option<bool>,
        has_custom_meter_provider: bool,
    ) -> (bool, bool) {
        #[cfg(feature = "builtin-metrics")]
        let enable_cloud_monitoring = Self::should_enable_cloud_monitoring(
            config,
            instance_type,
            is_emulator,
            is_stub,
            export_builtin_metrics_to_cloud_monitoring,
        );

        #[cfg(not(feature = "builtin-metrics"))]
        let enable_cloud_monitoring = {
            let _ = (config, is_stub, export_builtin_metrics_to_cloud_monitoring);
            false
        };

        // Resolve whether built-in request and latency metrics should be exported to the custom MeterProvider:
        // - If explicitly configured, honor the caller's preference.
        // - If unconfigured:
        //   - For Cloud Spanner on GCP: default to false to protect users from unexpected third-party
        //     ingestion costs (Datadog, Prometheus, etc.) or duplicate metrics ingestion, since built-in
        //     metrics are absorbed free of charge by Google Cloud Monitoring.
        //   - For Spanner Omni: default to true, as Cloud Monitoring is not active and the custom
        //     MeterProvider is the customer's sole metrics sink.
        let mut export_builtin_to_custom = match export_builtin_metrics_to_custom_provider {
            Some(export) => export,
            None => match instance_type {
                InstanceType::Cloud => false,
                InstanceType::Omni => true,
            },
        };

        // Note: SPANNER_DISABLE_BUILTIN_METRICS only disables Google Cloud Monitoring export.
        // It does not disable export to a customer's custom MeterProvider. Only the emulator
        // disables all built-in metrics export.
        if is_emulator {
            export_builtin_to_custom = false;
        }

        let enable_builtin_to_custom = export_builtin_to_custom && has_custom_meter_provider;
        (enable_cloud_monitoring, enable_builtin_to_custom)
    }

    /// Returns whether built-in metrics should be exported to Google Cloud Monitoring.
    ///
    /// Returns `true` only when [`Self::should_enable_cloud_monitoring_decision`] returns
    /// [`CloudMonitoringDecision::Enabled`]. When it returns
    /// [`CloudMonitoringDecision::DisabledWithWarning`], logs a warning explaining how to
    /// configure a matching universe domain or silence the warning before returning `false`.
    #[cfg(feature = "builtin-metrics")]
    fn should_enable_cloud_monitoring(
        config: &ClientConfig,
        instance_type: InstanceType,
        is_emulator: bool,
        is_stub: bool,
        export_builtin_metrics_to_cloud_monitoring: Option<bool>,
    ) -> bool {
        let disable_builtin_metrics_env = env::var("SPANNER_DISABLE_BUILTIN_METRICS").ok();
        let universe_domain_env = env::var(UNIVERSE_DOMAIN_ENV_VAR).ok();
        match Self::should_enable_cloud_monitoring_decision(
            config,
            instance_type,
            is_emulator,
            is_stub,
            export_builtin_metrics_to_cloud_monitoring,
            disable_builtin_metrics_env.as_deref(),
            universe_domain_env.as_deref(),
        ) {
            CloudMonitoringDecision::Enabled => true,
            CloudMonitoringDecision::Disabled => false,
            CloudMonitoringDecision::DisabledWithWarning => {
                tracing::warn!(
                    "Disabling built-in Cloud Monitoring metrics because a non-standard Spanner endpoint or universe domain is configured. Set `with_universe_domain` or `GOOGLE_CLOUD_UNIVERSE_DOMAIN` when targeting a custom universe's standard endpoint, or disable Cloud Monitoring export explicitly to silence this warning."
                );
                false
            }
        }
    }

    /// Evaluates whether Cloud Monitoring export is enabled, silently disabled, or disabled with
    /// a warning for a non-standard HTTPS endpoint or invalid universe domain.
    #[cfg(feature = "builtin-metrics")]
    pub(crate) fn should_enable_cloud_monitoring_decision(
        config: &ClientConfig,
        instance_type: InstanceType,
        is_emulator: bool,
        is_stub: bool,
        export_builtin_metrics_to_cloud_monitoring: Option<bool>,
        disable_builtin_metrics_env: Option<&str>,
        universe_domain_env: Option<&str>,
    ) -> CloudMonitoringDecision {
        let env_allowed = disable_builtin_metrics_env
            .and_then(crate::env::parse_bool_env)
            .map(|disabled| !disabled);
        let allowed = env_allowed
            .or(export_builtin_metrics_to_cloud_monitoring)
            .unwrap_or(true);

        if !allowed || instance_type == InstanceType::Omni || is_emulator || is_stub {
            return CloudMonitoringDecision::Disabled;
        }

        match classify_spanner_endpoint(config, universe_domain_env) {
            EndpointKind::StandardHttps => CloudMonitoringDecision::Enabled,
            EndpointKind::Plaintext => CloudMonitoringDecision::Disabled,
            EndpointKind::NonStandardHttps => CloudMonitoringDecision::DisabledWithWarning,
        }
    }

    /// Initializes Google Cloud Monitoring export for Spanner built-in metrics.
    ///
    /// # Lifecycle & Threading Invariant
    ///
    /// Each database client initializes its own [`Observability`] instance with a dedicated
    /// [`PeriodicReader`] and [`MetricService`] client. This design is intentional:
    /// - **Metric Label Correctness**: Metric points are tagged with the client's specific `database`
    ///   attribute, and the monitored resource is bound to the target `project_id` and `instance_id`.
    ///   Sharing an [`Observability`] instance across databases would corrupt the `database` metric label.
    /// - **Deterministic Resource Cleanup**: When a database client is dropped and its
    ///   [`Arc<Observability>`] reference count reaches zero, its [`Drop`] implementation automatically
    ///   shuts down the [`SdkMeterProvider`], cleanly terminating the background [`PeriodicReader`] OS
    ///   thread and closing gRPC connections. Caching instances across clients would keep threads
    ///   alive indefinitely, leading to resource leaks.
    /// - **Multi-Threaded Reuse**: Applications should create a single `DatabaseClient` per database
    ///   and clone it across tasks; cloning is cheap and shares the underlying [`Arc<Observability>`]
    ///   without spawning additional threads or gRPC connections.
    #[cfg(feature = "builtin-metrics")]
    async fn init_cloud_monitoring(
        config: &ClientConfig,
        project_id: &str,
        instance_id: &str,
        client_uid: &str,
        is_emulator: bool,
    ) -> Option<(SdkMeterProvider, SpannerMetrics)> {
        let is_plaintext = config
            .endpoint
            .as_deref()
            .is_some_and(is_plaintext_endpoint);

        // Create the Google Cloud Monitoring client using the same config
        let mut builder = MetricService::builder();
        if let Some(ref cred) = config.cred {
            builder = builder.with_credentials(cred.clone());
        }
        if let Some(ref universe_domain) = config.universe_domain {
            builder = builder.with_universe_domain(universe_domain.clone());
        }

        let monitoring_client = match builder.build().await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(
                    "Failed to initialize Google Cloud Monitoring client for Spanner metrics: {:?}",
                    error
                );
                return None;
            }
        };

        let exporter = GcpMonitoringExporter::new(monitoring_client, project_id);
        let client_hash = generate_client_hash(client_uid);
        let location = detect_client_location(is_emulator, is_plaintext).await;

        let resource = Resource::builder()
            .with_attributes([
                KeyValue::new("project_id", project_id.to_string()),
                KeyValue::new("instance_id", instance_id.to_string()),
                KeyValue::new("location", location),
                KeyValue::new("instance_config", "unknown"),
                KeyValue::new("client_hash", client_hash),
            ])
            .build();

        // Set up PeriodicReader with a 60-second export interval.
        let reader = PeriodicReader::builder(exporter)
            .with_interval(DEFAULT_EXPORT_INTERVAL)
            .build();

        let meter_provider = SdkMeterProvider::builder()
            .with_reader(reader)
            .with_resource(resource)
            .build();

        let meter = meter_provider.meter(INSTRUMENTATION_SCOPE);
        let gcm_metrics = SpannerMetrics::new(&meter);
        Some((meter_provider, gcm_metrics))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn init(
        config: &ClientConfig,
        instance_type: InstanceType,
        database_name: &str,
        is_emulator: bool,
        is_stub: bool,
        export_builtin_metrics_to_cloud_monitoring: Option<bool>,
        export_builtin_metrics_to_custom_provider: Option<bool>,
        custom_meter_provider: Option<SharedMeterProvider>,
    ) -> Self {
        let (enable_cloud_monitoring, enable_builtin_to_custom) = Self::should_enable_metrics(
            config,
            instance_type,
            is_emulator,
            is_stub,
            export_builtin_metrics_to_cloud_monitoring,
            export_builtin_metrics_to_custom_provider,
            custom_meter_provider.is_some(),
        );

        if !enable_cloud_monitoring && !enable_builtin_to_custom {
            return Self::disabled_with_caller_provider(custom_meter_provider);
        }

        let (project_id, instance_id, database_id) = match parse_database_name(database_name) {
            Some(parts) => parts,
            None => return Self::disabled_with_caller_provider(custom_meter_provider),
        };
        #[cfg(not(feature = "builtin-metrics"))]
        let _ = (project_id, instance_id);

        let client_uid = generate_client_uid();
        let client_name = client_name();

        let mut metrics = Vec::new();
        if let (true, Some(provider)) = (enable_builtin_to_custom, &custom_meter_provider) {
            let meter = provider.meter(INSTRUMENTATION_SCOPE);
            metrics.push(SpannerMetrics::new_with_prefix(
                &meter,
                CLIENT_METRICS_PREFIX,
            ));
        }

        #[cfg(feature = "builtin-metrics")]
        let meter_provider = if enable_cloud_monitoring {
            if let Some((provider, gcm_metrics)) = Self::init_cloud_monitoring(
                config,
                project_id,
                instance_id,
                &client_uid,
                is_emulator,
            )
            .await
            {
                metrics.push(gcm_metrics);
                Some(Arc::new(provider))
            } else {
                None
            }
        } else {
            None
        };

        let common_attributes = [
            KeyValue::new("client_uid", client_uid),
            KeyValue::new("client_name", client_name),
            KeyValue::new("database", database_id.to_string()),
        ];

        Self {
            metrics,
            common_attributes,
            #[cfg(feature = "builtin-metrics")]
            meter_provider,
            caller_meter_provider: custom_meter_provider,
        }
    }

    /// Traces a client operation and records operation metrics.
    pub(crate) async fn trace_operation<Fut, T>(
        &self,
        method: &'static str,
        fut: Fut,
    ) -> crate::Result<T>
    where
        Fut: Future<Output = crate::Result<T>>,
    {
        if !self.is_enabled() {
            return fut.await;
        }
        let start_time = Instant::now();
        let result = fut.await;
        let elapsed = start_time.elapsed();
        self.record_operation(method, elapsed, result.as_ref().err());
        result
    }

    pub(crate) fn record_operation(
        &self,
        method: &'static str,
        duration: Duration,
        error: Option<&Error>,
    ) {
        if self.metrics.is_empty() {
            return;
        }

        let status = error_to_status_str(error);
        let method_name = normalize_method_name(method);
        let attributes = [
            KeyValue::new("method", method_name),
            KeyValue::new("status", status),
            KeyValue::new("directpath_enabled", "false"),
            self.common_attributes[0].clone(),
            self.common_attributes[1].clone(),
            self.common_attributes[2].clone(),
        ];

        let duration_ms = duration.as_secs_f64() * 1000.0;
        for metrics in &self.metrics {
            metrics.record_operation(duration_ms, &attributes);
        }
    }

    /// Records metrics for a single RPC attempt, including attempt latency, attempt count,
    /// and server-timing metrics (GFE and AFE latency / connectivity errors) extracted from headers.
    pub(crate) fn record_attempt(
        &self,
        method: &str,
        duration: Duration,
        error: Option<&Error>,
        headers: Option<&HeaderMap>,
    ) {
        if self.metrics.is_empty() {
            return;
        }

        let timings = headers.map_or_else(ServerTimings::default, parse_server_timing_from_headers);
        let status = error_to_status_str(error);
        let method_name = normalize_method_name(method);
        let attributes = [
            KeyValue::new("method", method_name),
            KeyValue::new("status", status),
            KeyValue::new("directpath_enabled", "false"),
            KeyValue::new("directpath_used", "false"),
            self.common_attributes[0].clone(),
            self.common_attributes[1].clone(),
            self.common_attributes[2].clone(),
        ];

        let duration_ms = duration.as_secs_f64() * 1000.0;
        for metrics in &self.metrics {
            metrics.record_attempt(duration_ms, &attributes, &timings);
        }
    }

    pub(crate) fn shutdown(&self) {
        #[cfg(feature = "builtin-metrics")]
        if let Some(ref provider) = self.meter_provider
            && let Err(err) = provider.shutdown()
            && !matches!(err, OTelSdkError::AlreadyShutdown)
        {
            tracing::warn!(
                "Error shutting down OpenTelemetry SdkMeterProvider: {:?}",
                err
            );
        }
    }
}

#[cfg(feature = "_internal-metrics")]
impl Drop for Observability {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// A thread-safe, debuggable wrapper around a caller-supplied OpenTelemetry [`MeterProvider`].
///
/// The trait object `dyn MeterProvider + Send + Sync` does not implement [`std::fmt::Debug`].
/// Consequently, structs that store a custom meter provider (such as [`Spanner`](crate::client::Spanner)
/// and [`Observability`]) cannot derive or cleanly implement `Debug` without wrapping it.
///
/// `SharedMeterProvider` encapsulates `Arc<dyn MeterProvider + Send + Sync>` and:
/// - Provides a safe non-exhaustive [`Debug`](fmt::Debug) representation (`MeterProvider { .. }`).
/// - Implements [`Deref<Target = dyn MeterProvider + Send + Sync>`](std::ops::Deref) so callers
///   can invoke meter methods directly without manual unwrapping.
/// - Implements [`Clone`] and [`From<Arc<dyn MeterProvider + Send + Sync>>`].
#[cfg(feature = "_internal-metrics")]
pub(crate) struct SharedMeterProvider(pub(crate) Arc<dyn MeterProvider + Send + Sync>);

#[cfg(feature = "_internal-metrics")]
impl Clone for SharedMeterProvider {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

#[cfg(feature = "_internal-metrics")]
impl fmt::Debug for SharedMeterProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MeterProvider")
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "_internal-metrics")]
impl From<Arc<dyn MeterProvider + Send + Sync>> for SharedMeterProvider {
    fn from(provider: Arc<dyn MeterProvider + Send + Sync>) -> Self {
        Self(provider)
    }
}

#[cfg(feature = "_internal-metrics")]
impl Deref for SharedMeterProvider {
    type Target = dyn MeterProvider;

    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

#[cfg(feature = "_internal-metrics")]
pub(crate) const AFE_SERVER_TIMING_HEADER: &str = "x-goog-spanner-enable-afe-server-timing";

#[cfg(feature = "_internal-metrics")]
static AFE_SERVER_TIMING_ENABLED: LazyLock<bool> = LazyLock::new(|| {
    !env::var("SPANNER_DISABLE_AFE_SERVER_TIMING")
        .ok()
        .as_deref()
        .and_then(crate::env::parse_bool_env)
        .unwrap_or(false)
});

#[cfg(feature = "_internal-metrics")]
#[inline]
fn is_afe_server_timing_enabled() -> bool {
    *AFE_SERVER_TIMING_ENABLED
}

#[cfg(feature = "_internal-metrics")]
pub(crate) fn normalize_method_name(method: &str) -> Cow<'static, str> {
    let trimmed = method.trim_start_matches('/');
    let clean = if let Some(suffix) = trimmed.strip_prefix("google.spanner.v1.") {
        suffix
    } else if let Some(suffix) = trimmed.strip_prefix("Spanner.") {
        suffix
    } else {
        trimmed
    };

    match clean {
        "CreateSession" | "Spanner/CreateSession" => Cow::Borrowed("Spanner.CreateSession"),
        "BatchCreateSessions" | "Spanner/BatchCreateSessions" => {
            Cow::Borrowed("Spanner.BatchCreateSessions")
        }
        "GetSession" | "Spanner/GetSession" => Cow::Borrowed("Spanner.GetSession"),
        "ListSessions" | "Spanner/ListSessions" => Cow::Borrowed("Spanner.ListSessions"),
        "DeleteSession" | "Spanner/DeleteSession" => Cow::Borrowed("Spanner.DeleteSession"),
        "ExecuteSql" | "Spanner/ExecuteSql" => Cow::Borrowed("Spanner.ExecuteSql"),
        "ExecuteStreamingSql" | "Spanner/ExecuteStreamingSql" => {
            Cow::Borrowed("Spanner.ExecuteStreamingSql")
        }
        "ExecuteBatchDml" | "Spanner/ExecuteBatchDml" => Cow::Borrowed("Spanner.ExecuteBatchDml"),
        "Read" | "Spanner/Read" => Cow::Borrowed("Spanner.Read"),
        "StreamingRead" | "Spanner/StreamingRead" => Cow::Borrowed("Spanner.StreamingRead"),
        "BeginTransaction" | "Spanner/BeginTransaction" => {
            Cow::Borrowed("Spanner.BeginTransaction")
        }
        "Commit" | "Spanner/Commit" => Cow::Borrowed("Spanner.Commit"),
        "Rollback" | "Spanner/Rollback" => Cow::Borrowed("Spanner.Rollback"),
        "PartitionQuery" | "Spanner/PartitionQuery" => Cow::Borrowed("Spanner.PartitionQuery"),
        "PartitionRead" | "Spanner/PartitionRead" => Cow::Borrowed("Spanner.PartitionRead"),
        "BatchWrite" | "Spanner/BatchWrite" => Cow::Borrowed("Spanner.BatchWrite"),
        _ => {
            let suffix = clean.strip_prefix("Spanner/").unwrap_or(clean);
            Cow::Owned(format!("Spanner.{}", suffix.replace('/', ".")))
        }
    }
}

#[cfg(feature = "_internal-metrics")]
fn error_to_status_str(error: Option<&Error>) -> &'static str {
    let Some(error) = error else {
        return "OK";
    };
    extract_status_code_from_error(error)
        .as_ref()
        .map_or("UNKNOWN", Code::name)
}

#[cfg(feature = "_internal-metrics")]
pub(crate) fn parse_server_timing_from_headers(headers: &HeaderMap) -> ServerTimings {
    let mut timings = ServerTimings::default();
    for header_value in headers.get_all("server-timing") {
        let Ok(header_str) = header_value.to_str() else {
            continue;
        };
        let parsed = parse_server_timing(header_str);
        timings.gfe_latency = timings.gfe_latency.or(parsed.gfe_latency);
        timings.afe_latency = timings.afe_latency.or(parsed.afe_latency);
    }
    timings
}

#[derive(Debug, Default, Clone)]
#[cfg(feature = "_internal-metrics")]
pub(crate) struct SpannerMetricsInterceptor;

#[cfg(feature = "_internal-metrics")]
impl AttemptInterceptor for SpannerMetricsInterceptor {
    fn intercept(&self, headers: &mut HeaderMap, _attempt: u32) {
        if is_afe_server_timing_enabled() {
            headers.insert(
                HeaderName::from_static(AFE_SERVER_TIMING_HEADER),
                HeaderValue::from_static("true"),
            );
        }
    }

    fn on_attempt_complete(
        &self,
        method: &str,
        _attempt: u32,
        start_time: Instant,
        response_headers: Option<&HeaderMap>,
        error: Option<&Error>,
        options: &RequestOptions,
    ) {
        use google_cloud_gax::options::internal::RequestOptionsExt as _;
        if let Some(o11y) = options.get_extension::<Arc<Observability>>() {
            let duration = start_time.elapsed();
            o11y.record_attempt(method, duration, error, response_headers);
        }
    }
}

#[cfg(feature = "_internal-metrics")]
#[derive(Debug, Default, PartialEq)]
pub(crate) struct ServerTimings {
    pub(crate) gfe_latency: Option<f64>,
    pub(crate) afe_latency: Option<f64>,
}

#[cfg(feature = "_internal-metrics")]
pub(crate) fn parse_server_timing(header_val: &str) -> ServerTimings {
    let mut timings = ServerTimings::default();
    for part in header_val.split(',') {
        let mut subparts = part.split(';');
        let Some(name) = subparts.next().map(str::trim) else {
            continue;
        };
        let is_gfe = name.eq_ignore_ascii_case("gfet4t7");
        let is_afe = name.eq_ignore_ascii_case("afe");
        if !is_gfe && !is_afe {
            continue;
        }
        if let Some(duration) = subparts.find_map(parse_duration_param) {
            if is_gfe {
                timings.gfe_latency = timings.gfe_latency.or(Some(duration));
            }
            if is_afe {
                timings.afe_latency = timings.afe_latency.or(Some(duration));
            }
        }
    }
    timings
}

#[cfg(feature = "_internal-metrics")]
fn parse_duration_param(param: &str) -> Option<f64> {
    let (key, value) = param.split_once('=')?;
    if !key.trim().eq_ignore_ascii_case("dur") {
        return None;
    }
    value
        .trim()
        .trim_matches('"')
        .parse::<f64>()
        .ok()
        .filter(|duration| *duration >= 0.0 && duration.is_finite())
}

#[cfg(feature = "builtin-metrics")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloudMonitoringDecision {
    Enabled,
    Disabled,
    DisabledWithWarning,
}

#[cfg(feature = "builtin-metrics")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndpointKind {
    StandardHttps,
    Plaintext,
    NonStandardHttps,
}

/// Returns `true` if `label` is a valid DNS hostname label: non-empty ASCII letters, digits, or
/// hyphens, without a leading or trailing hyphen.
#[cfg(feature = "builtin-metrics")]
fn is_valid_dns_label(label: &str) -> bool {
    if label.is_empty() || label.starts_with('-') || label.ends_with('-') {
        return false;
    }
    label
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// Returns `true` if `domain` is a non-empty, dot-separated DNS hostname made up of valid ASCII
/// DNS labels (for example `"googleapis.com"`).
///
/// Rejects empty strings, whitespace, trailing dots, invalid hyphens, and URI delimiters such as
/// `@`, `/`, `?`, `#`, and `:`.
#[cfg(feature = "builtin-metrics")]
fn is_valid_universe_domain(domain: &str) -> bool {
    if domain.is_empty() {
        return false;
    }
    domain.split('.').all(is_valid_dns_label)
}

#[cfg(feature = "builtin-metrics")]
fn resolve_universe_domain<'a>(
    config: &'a ClientConfig,
    env_universe_domain: Option<&'a str>,
) -> Option<&'a str> {
    let universe_domain = env_universe_domain
        .or(config.universe_domain.as_deref())
        .unwrap_or(DEFAULT_UNIVERSE_DOMAIN);
    if !is_valid_universe_domain(universe_domain) {
        return None;
    }
    Some(universe_domain)
}

/// Classifies `config.endpoint` and the active universe domain to determine whether Cloud
/// Monitoring export is eligible.
///
/// - If `config.endpoint` is `None`, returns `EndpointKind::StandardHttps` when the active
///   universe domain is valid, or `EndpointKind::NonStandardHttps` otherwise.
/// - If `config.endpoint` is `Some(...)` and is plaintext (`is_plaintext_endpoint` or a non-`https`
///   URL scheme), returns `EndpointKind::Plaintext`.
/// - Otherwise, validates the active universe domain and checks that the parsed HTTPS URL matches
///   `https://spanner.<universe_domain>` (optional port `443`, optional `/` path, and no userinfo,
///   query string, or fragment), returning `EndpointKind::StandardHttps` if it matches or
///   `EndpointKind::NonStandardHttps` otherwise.
#[cfg(feature = "builtin-metrics")]
fn classify_spanner_endpoint(
    config: &ClientConfig,
    env_universe_domain: Option<&str>,
) -> EndpointKind {
    let Some(endpoint) = config.endpoint.as_deref() else {
        if resolve_universe_domain(config, env_universe_domain).is_none() {
            return EndpointKind::NonStandardHttps;
        }
        return EndpointKind::StandardHttps;
    };

    let trimmed = endpoint.trim();
    let Ok(url) = Url::parse(trimmed) else {
        if is_plaintext_endpoint(trimmed) {
            return EndpointKind::Plaintext;
        }
        return EndpointKind::NonStandardHttps;
    };
    if url.scheme() != "https" {
        return EndpointKind::Plaintext;
    }

    let Some(universe_domain) = resolve_universe_domain(config, env_universe_domain) else {
        return EndpointKind::NonStandardHttps;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return EndpointKind::NonStandardHttps;
    }
    if url.port_or_known_default() != Some(HTTPS_DEFAULT_PORT) {
        return EndpointKind::NonStandardHttps;
    }
    if !matches!(url.path(), "" | "/") || url.query().is_some() || url.fragment().is_some() {
        return EndpointKind::NonStandardHttps;
    }

    let expected_host = format!("{SPANNER_SERVICE_NAME}.{universe_domain}");
    if !url
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case(&expected_host))
    {
        return EndpointKind::NonStandardHttps;
    }

    EndpointKind::StandardHttps
}

#[cfg(not(feature = "_internal-metrics"))]
#[derive(Debug, Default)]
pub(crate) struct Observability;

#[cfg(not(feature = "_internal-metrics"))]
impl Observability {
    pub(crate) fn disabled() -> Self {
        Self
    }

    #[allow(dead_code)]
    pub(crate) fn disabled_arc() -> Arc<Self> {
        Arc::new(Self::disabled())
    }

    pub(crate) async fn init(
        _config: &ClientConfig,
        _instance_type: InstanceType,
        _database_name: &str,
        _is_emulator: bool,
        _is_stub: bool,
    ) -> Self {
        Self
    }

    #[inline(always)]
    pub(crate) async fn trace_operation<Fut, T>(
        &self,
        _method: &'static str,
        fut: Fut,
    ) -> crate::Result<T>
    where
        Fut: Future<Output = crate::Result<T>>,
    {
        fut.await
    }

    /// No-op stub implementation when the `metrics` feature is disabled.
    ///
    /// This allows interceptors to call `record_attempt` unconditionally without sprinkling
    /// `#[cfg(feature = "_internal-metrics")]` across call sites.
    #[inline(always)]
    pub(crate) fn record_attempt(
        &self,
        _method: &str,
        _duration: Duration,
        _error: Option<&Error>,
        _headers: Option<&HeaderMap>,
    ) {
    }

    /// No-op stub implementation when the `metrics` feature is disabled.
    ///
    /// This allows client operations to call `record_operation` unconditionally without sprinkling
    /// `#[cfg(feature = "_internal-metrics")]` across call sites.
    #[inline(always)]
    pub(crate) fn record_operation(
        &self,
        _method: &'static str,
        _duration: Duration,
        _error: Option<&Error>,
    ) {
    }

    #[allow(dead_code)]
    #[inline(always)]
    pub(crate) fn shutdown(&self) {}
}

#[cfg(not(feature = "_internal-metrics"))]
#[allow(dead_code)]
#[derive(Debug, Default, Clone)]
pub(crate) struct SpannerMetricsInterceptor;

#[cfg(not(feature = "_internal-metrics"))]
impl AttemptInterceptor for SpannerMetricsInterceptor {}

#[cfg(all(test, not(feature = "_internal-metrics")))]
mod disabled_tests {
    use super::*;

    #[tokio::test]
    async fn disabled_stubs_exercise() {
        let o11y = Observability::disabled();
        let _o11y_arc = Observability::disabled_arc();
        let initialized = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
        )
        .await;
        initialized.record_attempt("ExecuteSql", Duration::from_millis(10), None, None);
        initialized.record_operation("ExecuteSql", Duration::from_millis(10), None);
        let res = initialized
            .trace_operation("ExecuteSql", async { Ok::<_, crate::Error>(42) })
            .await
            .expect("trace_operation should succeed");
        assert_eq!(res, 42);
        o11y.shutdown();
    }
}

#[cfg(all(test, feature = "_internal-metrics"))]
mod tests {
    use super::*;
    use gaxi::grpc::tonic::Status as TonicStatus;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::options::internal::RequestOptionsExt as _;
    use http::HeaderValue;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
    use scoped_env::ScopedEnv;
    use serial_test::serial;
    use std::collections::HashMap;
    use std::fmt::Debug;
    #[cfg(feature = "builtin-metrics")]
    use {
        google_cloud_test_macros::tokio_test_no_panics,
        std::io::ErrorKind,
        std::sync::atomic::{AtomicUsize, Ordering},
        test_case::test_case,
        tokio::io::{AsyncReadExt, AsyncWriteExt},
        tokio::net::{TcpListener, TcpStream},
        tokio::sync::oneshot,
        tokio::task::JoinHandle,
        tokio::time::timeout,
    };

    impl Observability {
        pub(crate) fn for_test(metrics: SpannerMetrics) -> Self {
            Self {
                metrics: vec![metrics],
                common_attributes: [
                    KeyValue::new("client_uid", "test-uid"),
                    KeyValue::new("client_name", "test-name"),
                    KeyValue::new("database", "test-db"),
                ],
                #[cfg(feature = "builtin-metrics")]
                meter_provider: None,
                caller_meter_provider: None,
            }
        }
    }

    #[test]
    fn traits() {
        static_assertions::assert_impl_all!(Observability: Send, Sync, Debug);
        static_assertions::assert_impl_all!(SpannerMetrics: Send, Sync, Debug);
        static_assertions::assert_impl_all!(ServerTimings: Send, Sync, Debug, PartialEq, Default);
        static_assertions::assert_impl_all!(SpannerMetricsInterceptor: Send, Sync, Debug, Clone, Default);
    }

    #[test]
    fn normalize_method_names() {
        assert_eq!(
            normalize_method_name("/google.spanner.v1.Spanner/CreateSession"),
            "Spanner.CreateSession"
        );
        assert_eq!(
            normalize_method_name("google.spanner.v1.Spanner/BatchCreateSessions"),
            "Spanner.BatchCreateSessions"
        );
        assert_eq!(
            normalize_method_name("google.spanner.v1.Spanner/ExecuteBatchDml"),
            "Spanner.ExecuteBatchDml"
        );
        assert_eq!(
            normalize_method_name("Spanner.BeginTransaction"),
            "Spanner.BeginTransaction"
        );
        assert_eq!(normalize_method_name("Commit"), "Spanner.Commit");
        assert_eq!(normalize_method_name("Rollback"), "Spanner.Rollback");
        assert_eq!(
            normalize_method_name("PartitionQuery"),
            "Spanner.PartitionQuery"
        );
        assert_eq!(
            normalize_method_name("PartitionRead"),
            "Spanner.PartitionRead"
        );
        assert_eq!(normalize_method_name("BatchWrite"), "Spanner.BatchWrite");
        assert_eq!(
            normalize_method_name("ExecuteStreamingSql"),
            "Spanner.ExecuteStreamingSql"
        );
        assert_eq!(normalize_method_name("Read"), "Spanner.Read");
        assert_eq!(
            normalize_method_name("StreamingRead"),
            "Spanner.StreamingRead"
        );
        assert_eq!(
            normalize_method_name("DeleteSession"),
            "Spanner.DeleteSession"
        );
        assert_eq!(normalize_method_name("GetSession"), "Spanner.GetSession");
        assert_eq!(
            normalize_method_name("ListSessions"),
            "Spanner.ListSessions"
        );
        assert_eq!(
            normalize_method_name("CustomOperation"),
            "Spanner.CustomOperation"
        );
        assert_eq!(
            normalize_method_name("Spanner/CustomOp"),
            "Spanner.CustomOp"
        );
        assert_eq!(
            normalize_method_name("Spanner/Sub/Method"),
            "Spanner.Sub.Method"
        );
        assert_eq!(
            normalize_method_name("/google.spanner.v1.Spanner/CustomOp"),
            "Spanner.CustomOp"
        );
        assert_eq!(
            normalize_method_name("google.spanner.v1.Spanner/CustomOp"),
            "Spanner.CustomOp"
        );
        assert_eq!(
            normalize_method_name("Spanner.CustomOp"),
            "Spanner.CustomOp"
        );
        assert_eq!(
            normalize_method_name("Spanner.Sub/Method"),
            "Spanner.Sub.Method"
        );
        assert_eq!(
            normalize_method_name("google.spanner.v1.Spanner/Sub/Method"),
            "Spanner.Sub.Method"
        );
    }

    #[test]
    fn observability_disabled() {
        let o11y = Observability::disabled();
        assert!(!o11y.is_enabled());
        assert!(o11y.metrics.is_empty());
        let o11y_arc = Observability::disabled_arc();
        assert!(!o11y_arc.is_enabled());

        o11y.record_operation("ExecuteSql", Duration::from_millis(10), None);
        o11y.record_attempt("ExecuteSql", Duration::from_millis(10), None, None);
        o11y.shutdown();
    }

    #[test]
    fn spanner_metrics_interceptor_intercept_sets_header() {
        let interceptor = SpannerMetricsInterceptor;
        let mut headers = HeaderMap::new();
        interceptor.intercept(&mut headers, 1);
        assert_eq!(
            headers
                .get(AFE_SERVER_TIMING_HEADER)
                .map(|v| v.to_str().expect("valid ascii")),
            Some("true")
        );
    }

    #[test]
    fn error_to_status_str_conversions() {
        assert_eq!(error_to_status_str(None), "OK", "None error must map to OK");

        let test_cases = [
            (
                Error::service(Status::default().set_code(Code::PermissionDenied)),
                "PERMISSION_DENIED",
                "direct service PermissionDenied",
            ),
            (
                Error::service(Status::default().set_code(Code::NotFound)),
                "NOT_FOUND",
                "direct service NotFound",
            ),
            (
                Error::connect(TonicStatus::unavailable("transport connection refused")),
                "UNAVAILABLE",
                "nested TonicStatus in connect error",
            ),
            (
                Error::transport(
                    HeaderMap::new(),
                    TonicStatus::unavailable("transport stream reset"),
                ),
                "UNAVAILABLE",
                "nested TonicStatus in transport error",
            ),
            (
                Error::exhausted(Error::service(
                    Status::default().set_code(Code::ResourceExhausted),
                )),
                "RESOURCE_EXHAUSTED",
                "nested service error inside exhausted error",
            ),
            (
                Error::exhausted(Error::connect(TonicStatus::unavailable(
                    "transport stream reset after retries",
                ))),
                "UNAVAILABLE",
                "two-level nested TonicStatus inside exhausted connect error",
            ),
            (
                Error::timeout(TonicStatus::deadline_exceeded("deadline exceeded")),
                "DEADLINE_EXCEEDED",
                "nested TonicStatus in timeout error",
            ),
            (
                Error::timeout("simulated timeout"),
                "UNKNOWN",
                "timeout error without gRPC status code",
            ),
        ];

        for (error, expected_status, description) in test_cases {
            assert_eq!(
                error_to_status_str(Some(&error)),
                expected_status,
                "{description} must map to {expected_status}"
            );
        }
    }

    #[test]
    fn spanner_metrics_record_operation_and_attempt() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter(INSTRUMENTATION_SCOPE);
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_uid", ""),
                KeyValue::new("client_name", ""),
                KeyValue::new("database", ""),
            ],
            #[cfg(feature = "builtin-metrics")]
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };

        o11y.record_operation("ExecuteSql", Duration::from_millis(50), None);
        let mut headers = HeaderMap::new();
        headers.insert(
            "server-timing",
            HeaderValue::from_static("gfet4t7;dur=12.5,afe;dur=5.0"),
        );
        o11y.record_attempt(
            "ExecuteSql",
            Duration::from_millis(40),
            None,
            Some(&headers),
        );

        provider.force_flush().expect("force_flush failed");

        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics");
        assert!(
            !finished.is_empty(),
            "expected recorded metrics to be exported"
        );
    }

    #[test]
    fn observability_custom_metrics_records_to_custom_sink() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter(INSTRUMENTATION_SCOPE);
        let metrics = SpannerMetrics::new_with_prefix(&meter, CLIENT_METRICS_PREFIX);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_uid", "test-uid"),
                KeyValue::new("client_name", "test-name"),
                KeyValue::new("database", "test-db"),
            ],
            #[cfg(feature = "builtin-metrics")]
            meter_provider: None,
            caller_meter_provider: None,
        };

        assert!(
            o11y.is_enabled(),
            "observability should be enabled with custom sink"
        );
        assert_eq!(o11y.metrics.len(), 1, "expected 1 metrics sink");

        o11y.record_operation("ExecuteSql", Duration::from_millis(50), None);
        let mut headers = HeaderMap::new();
        headers.insert(
            "server-timing",
            HeaderValue::from_static("gfet4t7;dur=12.5,afe;dur=5.0"),
        );
        o11y.record_attempt(
            "ExecuteSql",
            Duration::from_millis(40),
            None,
            Some(&headers),
        );

        provider.force_flush().expect("force_flush failed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics failed");
        let metric_names: Vec<_> = finished
            .iter()
            .flat_map(|resource_metrics| resource_metrics.scope_metrics())
            .flat_map(|scope_metrics| scope_metrics.metrics())
            .map(|metric| metric.name())
            .collect();
        assert!(
            metric_names.contains(&"spanner/client/operation_latencies"),
            "expected custom operation_latencies metric"
        );
        assert!(
            metric_names.contains(&"spanner/client/attempt_latencies"),
            "expected custom attempt_latencies metric"
        );
    }

    #[tokio::test]
    async fn trace_operation_success() {
        let o11y = Observability::disabled();
        let result = o11y
            .trace_operation("ExecuteSql", async { Ok::<i32, crate::Error>(42) })
            .await;
        assert_eq!(result.expect("trace_operation result"), 42);
    }

    #[test]
    fn parse_database_name_valid() {
        let parsed = parse_database_name("projects/proj-123/instances/inst-456/databases/db-789");
        assert_eq!(parsed, Some(("proj-123", "inst-456", "db-789")));
    }

    #[test]
    fn parse_database_name_invalid() {
        assert_eq!(parse_database_name("projects/proj/instances/inst"), None);
        assert_eq!(
            parse_database_name("projects/proj/instances/inst/databases"),
            None
        );
        assert_eq!(
            parse_database_name("projects/proj/instances/inst/databases/db/extra"),
            None
        );
        assert_eq!(
            parse_database_name("projects//instances/inst/databases/db"),
            None
        );
        assert_eq!(
            parse_database_name("projects/proj/instances//databases/db"),
            None
        );
        assert_eq!(
            parse_database_name("projects/proj/instances/inst/databases/"),
            None
        );
        assert_eq!(parse_database_name("invalid/string"), None);
    }

    #[cfg(feature = "builtin-metrics")]
    #[test]
    fn generate_client_hash_known_values() {
        assert_eq!(generate_client_hash(""), "000000");

        let hash1 = generate_client_hash("test-client-uid");
        assert_eq!(hash1.len(), 6);
        assert!(
            hash1
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
            "hash must be 6 lowercase hex characters, got {hash1}"
        );

        // Verify the 10-bit prefix limit (<= 0x3ff)
        let val = u32::from_str_radix(&hash1, 16).expect("valid hex");
        assert!(
            val <= 0x3ff,
            "hash value {hash1} must fit in 10 bits (<= 0x3ff)"
        );

        let hash2 = generate_client_hash("test-client-uid");
        assert_eq!(hash1, hash2, "client hash must be deterministic");
    }

    /// Spawns an in-memory mock Google Compute Engine (GCE) Instance Metadata Server.
    ///
    /// The Metadata Server (often abbreviated as MDS) is a link-local HTTP service
    /// (`http://169.254.169.254` or `http://metadata.google.internal`) available within Google Cloud
    /// compute environments (such as Compute Engine VMs, Google Kubernetes Engine Pods, and Cloud Run).
    /// Applications and client libraries query the Metadata Server to discover runtime metadata about
    /// the host environment—including the current GCP zone and region, project ID, and temporary OAuth2
    /// service account access tokens—without requiring local credential files.
    ///
    /// In Cloud Spanner built-in metrics, the client queries the Metadata Server zone endpoint
    /// (`/computeMetadata/v1/instance/zone`) upon startup to detect the client's geographic GCP region
    /// (e.g., `us-central1` or `europe-west3`) and populate the `location` label of the
    /// `spanner_instance_client` MonitoredResource.
    ///
    /// This test helper binds a local TCP listener on an ephemeral port, accepts incoming HTTP
    /// requests in a loop, and matches each request URL against the caller-supplied `routes`
    /// (defined as `(expected_path_substring, status_line, response_body)`). Any request path not
    /// matching one of the supplied routes receives a standard `404 Not Found` response.
    #[cfg(feature = "builtin-metrics")]
    async fn spawn_mock_metadata_server(
        routes: &[(&'static str, &'static str, &'static str)],
    ) -> (String, String) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let local_addr = listener.local_addr().expect("local_addr");
        let owned_routes: Vec<(&'static str, &'static str, &'static str)> = routes.to_vec();

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let routes_for_task = owned_routes.clone();
                tokio::spawn(async move {
                    let mut buffer = [0u8; 2048];
                    let Ok(bytes_read) = socket.read(&mut buffer).await else {
                        return;
                    };
                    let request_string = String::from_utf8_lossy(&buffer[..bytes_read]);

                    let mut matched_response = None;
                    for &(path, status_line, body) in &routes_for_task {
                        if request_string.contains(path) {
                            let flavor_header = if status_line.starts_with("200") {
                                "Metadata-Flavor: Google\r\n"
                            } else {
                                ""
                            };
                            matched_response = Some(format!(
                                "HTTP/1.1 {status_line}\r\n{flavor_header}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            ));
                            break;
                        }
                    }

                    let response = matched_response.unwrap_or_else(|| {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    });
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });

        (format!("http://{local_addr}"), local_addr.to_string())
    }

    #[cfg(feature = "builtin-metrics")]
    #[test]
    fn parse_region_from_zone_or_region_cases() {
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-central1-a"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-central1-a/"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/europe-west1-b"),
            Some("europe-west1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/asia-northeast3-c"),
            Some("asia-northeast3")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/regions/us-central1"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/regions/us-central1/"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("us-central1-f"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("us-central1"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("us-central1/"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-central1-a\n"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-central1-a\r\n"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-central1-1"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/my-project-1/zones/us-central1-a"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/example.com:my-project/zones/us-central1-a"),
            Some("us-central1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/regions/foo-bar-1"),
            Some("foo-bar-1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-1"),
            Some("us-1")
        );
        assert_eq!(
            parse_region_from_zone_or_region("projects/12345/zones/us-central1-ab"),
            Some("us-central1-ab")
        );
        assert_eq!(parse_region_from_zone_or_region("global"), Some("global"));
        assert_eq!(parse_region_from_zone_or_region(""), None);
        assert_eq!(parse_region_from_zone_or_region("   "), None);
        assert_eq!(parse_region_from_zone_or_region("/"), None);
        assert_eq!(parse_region_from_zone_or_region("///"), None);
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case("<html><body>Captive Portal</body></html>"; "html body")]
    #[test_case("<html><script>alert(1)</script>/us-central1-a"; "html prefix before slash")]
    #[test_case("projects/12345/zones/us-central1-a\nextra"; "multiline body")]
    #[test_case("projects/123 456/zones/us-central1-a"; "space in project")]
    #[test_case("projects/MyProject/zones/us-central1-a"; "uppercase in project")]
    #[test_case("projects/123\x00/zones/us-central1-a"; "control char in project")]
    #[test_case("projects/12345/zones/us-central1-!"; "non-alphanumeric zone suffix")]
    #[test_case("projects/12345/zones/-us-central1-a"; "leading hyphen")]
    #[test_case("projects/12345/zones/us-central1-"; "trailing hyphen")]
    #[test_case("projects/12345/other/us-central1-a"; "invalid resource kind")]
    #[test_case("projects/12345/zones/us-central1-a/extra"; "extra path segment")]
    #[test_case("OK"; "uppercase http text")]
    #[test_case("404"; "numeric status code")]
    fn parse_region_from_zone_or_region_rejects_malformed(input: &str) {
        assert_eq!(
            parse_region_from_zone_or_region(input),
            None,
            "malformed input {input:?} must be rejected"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[test]
    fn parse_region_from_zone_or_region_enforces_max_length() {
        let max_region = "a".repeat(MAX_REGION_NAME_LENGTH);
        assert_eq!(
            parse_region_from_zone_or_region(&max_region),
            Some(max_region.as_str())
        );

        let oversized_region = "a".repeat(MAX_REGION_NAME_LENGTH + 1);
        assert_eq!(parse_region_from_zone_or_region(&oversized_region), None);

        let max_zone_region = format!("a-{}", "b".repeat(MAX_REGION_NAME_LENGTH - 2));
        let max_zone = format!("{max_zone_region}-c");
        assert_eq!(
            parse_region_from_zone_or_region(&max_zone),
            Some(max_zone_region.as_str())
        );

        let oversized_zone = format!("a-{}-c", "b".repeat(MAX_REGION_NAME_LENGTH - 1));
        assert_eq!(parse_region_from_zone_or_region(&oversized_zone), None);
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case(
        "http://metadata.google.internal",
        Some("http://metadata.google.internal/computeMetadata/v1/instance/zone");
        "default root"
    )]
    #[test_case(
        "127.0.0.1:8080",
        Some("http://127.0.0.1:8080/computeMetadata/v1/instance/zone");
        "bare host and port"
    )]
    #[test_case(
        "  127.0.0.1:8080/  ",
        Some("http://127.0.0.1:8080/computeMetadata/v1/instance/zone");
        "trimmed host with trailing slash"
    )]
    #[test_case(
        "HTTP://127.0.0.1:8080/",
        Some("http://127.0.0.1:8080/computeMetadata/v1/instance/zone");
        "uppercase http scheme with trailing slash"
    )]
    #[test_case(
        "https://metadata.example:8443",
        Some("https://metadata.example:8443/computeMetadata/v1/instance/zone");
        "https host"
    )]
    #[test_case(
        "[::1]:8080",
        Some("http://[::1]:8080/computeMetadata/v1/instance/zone");
        "ipv6 host"
    )]
    #[test_case("", None; "empty")]
    #[test_case("file:///etc/passwd", None; "non-http scheme")]
    #[test_case("file:/etc/passwd", None; "schemeless path")]
    #[test_case("http://127.0.0.1:", None; "empty port")]
    #[test_case("http://user:pass@127.0.0.1:8080", None; "userinfo")]
    #[test_case("http:///127.0.0.1:8080", None; "triple slash")]
    #[test_case("http://127.0.0.1:8080/extra", None; "extra path")]
    #[test_case("http://127.0.0.1:8080?q=1", None; "query")]
    #[test_case("http://127.0.0.1:8080#f", None; "fragment")]
    #[test_case("127.0.0.1:8080\\foo", None; "backslash")]
    #[test_case("http://127.0.0.1\r\n:8080", None; "control char")]
    fn build_metadata_zone_url_cases(host: &str, expected: Option<&str>) {
        let actual = build_metadata_zone_url(host);
        assert_eq!(actual.as_ref().map(Url::as_str), expected);
    }

    #[cfg(feature = "builtin-metrics")]
    const TEST_MDS_TIMEOUT_MS: u64 = 5_000;
    /// Intentionally exceeds [`TEST_MDS_SAFETY_TIMEOUT`] so a hanging client fails the server
    /// disconnect assertion rather than silently timing out and returning `None`.
    #[cfg(feature = "builtin-metrics")]
    const TEST_MDS_LONG_TIMEOUT_MS: u64 = 60_000;
    #[cfg(feature = "builtin-metrics")]
    const TEST_MDS_SAFETY_TIMEOUT: Duration = Duration::from_secs(10);

    #[cfg(feature = "builtin-metrics")]
    async fn spawn_single_response_server<Fut>(
        handler: impl FnOnce(TcpStream, String) -> Fut + Send + 'static,
    ) -> (String, JoinHandle<()>)
    where
        Fut: Future<Output = ()> + Send,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener");
        let local_address = listener.local_addr().expect("local_addr");

        let handle = tokio::spawn(async move {
            let (mut socket, _) = timeout(TEST_MDS_SAFETY_TIMEOUT, listener.accept())
                .await
                .expect("timed out waiting for MDS client connection")
                .expect("accept MDS client connection");
            let mut request_bytes = Vec::with_capacity(512);
            let mut read_chunk = [0u8; 512];
            timeout(TEST_MDS_SAFETY_TIMEOUT, async {
                loop {
                    let bytes_read = socket
                        .read(&mut read_chunk)
                        .await
                        .expect("read MDS client request");
                    assert!(bytes_read > 0, "MDS client closed before sending headers");
                    request_bytes.extend_from_slice(&read_chunk[..bytes_read]);
                    if request_bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                    assert!(
                        request_bytes.len() <= 8192,
                        "MDS client request headers exceeded 8 KiB"
                    );
                }
            })
            .await
            .expect("timed out reading MDS client request headers");

            let request = String::from_utf8_lossy(&request_bytes).into_owned();
            assert!(
                request.starts_with("GET /computeMetadata/v1/instance/zone HTTP/1.1\r\n"),
                "unexpected MDS request line:\n{request}"
            );
            handler(socket, request).await;
        });

        (format!("http://{local_address}"), handle)
    }

    #[cfg(feature = "builtin-metrics")]
    async fn assert_client_disconnected(socket: &mut TcpStream) {
        let mut sink = [0u8; 16];
        let read_result = timeout(TEST_MDS_SAFETY_TIMEOUT, socket.read(&mut sink))
            .await
            .expect("timed out waiting for MDS client to close connection");
        match read_result {
            Ok(0) => {}
            Ok(bytes_read) => {
                panic!("expected client disconnect, got {bytes_read} unexpected bytes")
            }
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::ConnectionReset | ErrorKind::BrokenPipe | ErrorKind::UnexpectedEof
                ) => {}
            Err(error) => panic!("unexpected error waiting for client disconnect: {error}"),
        }
    }

    #[cfg(feature = "builtin-metrics")]
    fn padded_zone_body(prefix: &str, total_size: usize) -> Vec<u8> {
        let mut body = Vec::with_capacity(total_size);
        body.extend_from_slice(prefix.as_bytes());
        body.resize(total_size, b' ');
        body
    }

    #[cfg(feature = "builtin-metrics")]
    fn http_response_bytes(status_line: &str, extra_headers: &[u8], body: &[u8]) -> Vec<u8> {
        let mut response = format!("HTTP/1.1 {status_line}\r\n").into_bytes();
        response.extend_from_slice(extra_headers);
        response.extend_from_slice(
            format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        );
        response.extend_from_slice(body);
        response
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    #[serial]
    async fn resolve_client_location_env_overrides() {
        // Explicit SPANNER_CLIENT_LOCATION override
        {
            let _env = ScopedEnv::set("SPANNER_CLIENT_LOCATION", "europe-west4");
            assert_eq!(resolve_client_location().await, "europe-west4");
        }

        // GOOGLE_CLOUD_REGION override
        {
            let _env = ScopedEnv::set("GOOGLE_CLOUD_REGION", "us-east1");
            assert_eq!(resolve_client_location().await, "us-east1");
        }

        // SPANNER_CLIENT_LOCATION takes precedence over GOOGLE_CLOUD_REGION
        {
            let _env_loc = ScopedEnv::set("SPANNER_CLIENT_LOCATION", "europe-west4");
            let _env_reg = ScopedEnv::set("GOOGLE_CLOUD_REGION", "us-east1");
            assert_eq!(
                resolve_client_location().await,
                "europe-west4",
                "SPANNER_CLIENT_LOCATION must take precedence over GOOGLE_CLOUD_REGION"
            );
        }

        // Whitespace-only values must be ignored and fall back to MDS / global
        {
            let _env_loc = ScopedEnv::set("SPANNER_CLIENT_LOCATION", "   ");
            let _env_reg = ScopedEnv::set("GOOGLE_CLOUD_REGION", "   ");
            let _env_host = ScopedEnv::set("GCE_METADATA_HOST", "http://invalid-host:1");
            let _env_timeout = ScopedEnv::set("SPANNER_CHECK_IS_RUNNING_ON_GCP_TIMEOUT", "50");
            assert_eq!(resolve_client_location().await, "global");
        }
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    #[serial]
    async fn resolve_client_location_with_mock_metadata_server() {
        let (url, _addr) = spawn_mock_metadata_server(&[
            (
                INSTANCE_ZONE_METADATA_PATH,
                "200 OK",
                "projects/123/zones/us-west1-b",
            ),
            (
                "/computeMetadata/v1/universe/universe_domain",
                "200 OK",
                "googleapis.com",
            ),
        ])
        .await;

        let _env_host = ScopedEnv::set("GCE_METADATA_HOST", &url);
        let _env_timeout = ScopedEnv::set("SPANNER_CHECK_IS_RUNNING_ON_GCP_TIMEOUT", "1000");
        let _env_loc = ScopedEnv::remove("SPANNER_CLIENT_LOCATION");
        let _env_reg = ScopedEnv::remove("GOOGLE_CLOUD_REGION");

        let location = resolve_client_location().await;
        assert_eq!(location, "us-west1");
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    #[serial]
    async fn resolve_client_location_with_mock_metadata_server_without_scheme_and_invalid_timeout()
    {
        let (_url, addr) = spawn_mock_metadata_server(&[
            (
                INSTANCE_ZONE_METADATA_PATH,
                "200 OK",
                "projects/456/zones/europe-west3-c",
            ),
            (
                "/computeMetadata/v1/universe/universe_domain",
                "200 OK",
                "googleapis.com",
            ),
        ])
        .await;

        // Test GCE_METADATA_HOST without "http://" prefix (e.g. "127.0.0.1:12345")
        let _env_host = ScopedEnv::set("GCE_METADATA_HOST", &addr);
        // Test invalid timeout string falling back to default timeout
        let _env_timeout =
            ScopedEnv::set("SPANNER_CHECK_IS_RUNNING_ON_GCP_TIMEOUT", "not-a-number");
        let _env_loc = ScopedEnv::remove("SPANNER_CLIENT_LOCATION");
        let _env_reg = ScopedEnv::remove("GOOGLE_CLOUD_REGION");

        let location = resolve_client_location().await;
        assert_eq!(location, "europe-west3");
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    #[serial]
    async fn resolve_client_location_with_mock_metadata_server_error_status() {
        let (url, _addr) = spawn_mock_metadata_server(&[
            (
                INSTANCE_ZONE_METADATA_PATH,
                "500 Internal Server Error",
                "Internal Server Error",
            ),
            (
                "/computeMetadata/v1/universe/universe_domain",
                "200 OK",
                "googleapis.com",
            ),
        ])
        .await;

        let _env_host = ScopedEnv::set("GCE_METADATA_HOST", &url);
        let _env_timeout = ScopedEnv::set("SPANNER_CHECK_IS_RUNNING_ON_GCP_TIMEOUT", "1000");
        let _env_loc = ScopedEnv::remove("SPANNER_CLIENT_LOCATION");
        let _env_reg = ScopedEnv::remove("GOOGLE_CLOUD_REGION");

        let location = resolve_client_location().await;
        assert_eq!(
            location, "global",
            "HTTP 500 error from metadata server must fall back to 'global'"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    #[serial]
    async fn resolve_client_location_unreachable_metadata_server_fallback() {
        // Test connection failure / unreachable host falling back to global
        let _env_host = ScopedEnv::set("GCE_METADATA_HOST", "http://127.0.0.1:1");
        let _env_timeout = ScopedEnv::set("SPANNER_CHECK_IS_RUNNING_ON_GCP_TIMEOUT", "50");
        let _env_loc = ScopedEnv::remove("SPANNER_CLIENT_LOCATION");
        let _env_reg = ScopedEnv::remove("GOOGLE_CLOUD_REGION");

        let location = resolve_client_location().await;
        assert_eq!(
            location, "global",
            "unreachable metadata server host must fall back to 'global'"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_rejects_invalid_host() {
        assert_eq!(
            fetch_location_from_mds_with_config("file:///etc/passwd", TEST_MDS_TIMEOUT_MS).await,
            None
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case(MAX_MDS_RESPONSE_BYTES, Some("us-central1"); "exact max")]
    #[test_case(MAX_MDS_RESPONSE_BYTES + 1, None; "one byte over max without body")]
    #[test_case(100 * 1024 * 1024, None; "100 MiB without body")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_content_length_limit(
        declared_length: usize,
        expected_location: Option<&str>,
    ) {
        let send_body = expected_location.is_some();
        let timeout_ms = if send_body {
            TEST_MDS_TIMEOUT_MS
        } else {
            TEST_MDS_LONG_TIMEOUT_MS
        };
        let (url, server_handle) =
            spawn_single_response_server(move |mut socket, _request| async move {
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {declared_length}\r\nConnection: close\r\n\r\n"
                );
                socket
                    .write_all(headers.as_bytes())
                    .await
                    .expect("write Content-Length headers");
                if send_body {
                    let body = padded_zone_body("projects/123/zones/us-central1-a", declared_length);
                    socket
                        .write_all(&body)
                        .await
                        .expect("write exact-boundary body");
                } else {
                    // Do not send body bytes; the client must reject from Content-Length and close.
                    assert_client_disconnected(&mut socket).await;
                }
            })
            .await;

        assert_eq!(
            fetch_location_from_mds_with_config(&url, timeout_ms)
                .await
                .as_deref(),
            expected_location
        );
        server_handle.await.expect("mock server task should finish");
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_stops_reading_at_declared_content_length() {
        let (url, server_handle) =
            spawn_single_response_server(|mut socket, _request| async move {
                let response = http_response_bytes(
                    "200 OK",
                    b"Metadata-Flavor: Google\r\n",
                    b"projects/123/zones/us-central1-a",
                );
                socket
                    .write_all(&response)
                    .await
                    .expect("write declared response");
                // Immediately follow with 64 KiB of trailing bytes past declared Content-Length.
                let trailing = vec![b'x'; 64 * 1024];
                if socket.write_all(&trailing).await.is_ok() {
                    assert_client_disconnected(&mut socket).await;
                }
            })
            .await;

        assert_eq!(
            fetch_location_from_mds_with_config(&url, TEST_MDS_TIMEOUT_MS).await,
            Some("us-central1".to_string())
        );
        server_handle.await.expect("mock server task should finish");
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case(MAX_MDS_RESPONSE_BYTES, Some("us-east4"); "exact max")]
    #[test_case(MAX_MDS_RESPONSE_BYTES + 1, None; "one byte over max without terminator")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_chunked_limit(
        body_size: usize,
        expected_location: Option<&str>,
    ) {
        let body = padded_zone_body("projects/123/zones/us-east4-b", body_size);
        let expect_full_write = expected_location.is_some();
        let timeout_ms = if expect_full_write {
            TEST_MDS_TIMEOUT_MS
        } else {
            TEST_MDS_LONG_TIMEOUT_MS
        };

        let (url, server_handle) =
            spawn_single_response_server(move |mut socket, _request| async move {
                let headers = concat!(
                    "HTTP/1.1 200 OK\r\n",
                    "Metadata-Flavor: Google\r\n",
                    "Transfer-Encoding: chunked\r\n",
                    "Connection: close\r\n\r\n"
                );
                socket
                    .write_all(headers.as_bytes())
                    .await
                    .expect("write chunked headers");
                let mut bytes_sent = 0usize;
                for chunk in body.chunks(1024) {
                    let frame_header = format!("{:x}\r\n", chunk.len());
                    let write_failed = socket.write_all(frame_header.as_bytes()).await.is_err()
                        || socket.write_all(chunk).await.is_err()
                        || socket.write_all(b"\r\n").await.is_err();
                    if write_failed {
                        assert!(
                            !expect_full_write && bytes_sent >= MAX_MDS_RESPONSE_BYTES,
                            "client disconnected prematurely after {bytes_sent} bytes"
                        );
                        return;
                    }
                    bytes_sent += chunk.len();
                }
                if expect_full_write {
                    socket
                        .write_all(b"0\r\n\r\n")
                        .await
                        .expect("write chunked terminator");
                } else {
                    // Do not send `0\r\n\r\n`; the client must abort and close immediately.
                    assert_client_disconnected(&mut socket).await;
                }
            })
            .await;

        assert_eq!(
            fetch_location_from_mds_with_config(&url, timeout_ms)
                .await
                .as_deref(),
            expected_location
        );
        server_handle.await.expect("mock server task should finish");
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case(MAX_MDS_RESPONSE_BYTES, Some("us-central1"); "exact max")]
    #[test_case(MAX_MDS_RESPONSE_BYTES + 1, None; "one byte over max")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_close_delimited_boundary(
        body_size: usize,
        expected_location: Option<&str>,
    ) {
        let expect_full_write = body_size <= MAX_MDS_RESPONSE_BYTES;
        let timeout_ms = if expect_full_write {
            TEST_MDS_TIMEOUT_MS
        } else {
            TEST_MDS_LONG_TIMEOUT_MS
        };
        let body = padded_zone_body("projects/123/zones/us-central1-a", body_size);
        let (url, server_handle) =
            spawn_single_response_server(move |mut socket, _request| async move {
                let headers = concat!(
                    "HTTP/1.1 200 OK\r\n",
                    "Metadata-Flavor: Google\r\n",
                    "Connection: close\r\n\r\n"
                );
                socket
                    .write_all(headers.as_bytes())
                    .await
                    .expect("write close-delimited headers");
                let write_result = socket.write_all(&body).await;
                if expect_full_write {
                    write_result.expect("write close-delimited body");
                } else if write_result.is_ok() {
                    // Keep the socket open; the client must abort and close immediately once
                    // more than MAX_MDS_RESPONSE_BYTES arrive without waiting for server EOF.
                    assert_client_disconnected(&mut socket).await;
                }
            })
            .await;

        assert_eq!(
            fetch_location_from_mds_with_config(&url, timeout_ms)
                .await
                .as_deref(),
            expected_location
        );
        server_handle.await.expect("mock server task should finish");
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case("NOT HTTP\r\n\r\n"; "malformed non-http response")]
    #[test_case(
        concat!(
            "HTTP/1.1 200 OK\r\n",
            "Metadata-Flavor: Google\r\n",
            "Content-Length: 100\r\n",
            "Connection: close\r\n\r\n",
            "projects/123/zones/us-central1-a"
        );
        "truncated content length"
    )]
    #[test_case(
        concat!(
            "HTTP/1.1 200 OK\r\n",
            "Metadata-Flavor: Google\r\n",
            "Transfer-Encoding: chunked\r\n",
            "Connection: close\r\n\r\n",
            "20\r\nprojects/123/zones/us-central1-a\r\n"
        );
        "truncated chunked stream"
    )]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_rejects_malformed_or_truncated_responses(
        response: &'static str,
    ) {
        let (url, server_handle) =
            spawn_single_response_server(move |mut socket, _request| async move {
                socket
                    .write_all(response.as_bytes())
                    .await
                    .expect("write malformed or truncated response");
            })
            .await;

        assert_eq!(
            fetch_location_from_mds_with_config(&url, TEST_MDS_TIMEOUT_MS).await,
            None
        );
        server_handle.await.expect("mock server task should finish");
    }

    /// Raw gzip stream (magic header `0x1f 0x8b`) for `"projects/123/zones/us-central1-a"`.
    #[cfg(feature = "builtin-metrics")]
    const GZIP_ZONE_BODY: &[u8] = &[
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x2b, 0x28, 0xca, 0xcf, 0x4a,
        0x4d, 0x2e, 0x29, 0xd6, 0x37, 0x34, 0x32, 0xd6, 0xaf, 0xca, 0xcf, 0x4b, 0x2d, 0xd6, 0x2f,
        0x2d, 0xd6, 0x4d, 0x4e, 0xcd, 0x2b, 0x29, 0x4a, 0xcc, 0x31, 0xd4, 0x4d, 0x04, 0x00, 0x24,
        0x41, 0x8a, 0x9b, 0x20, 0x00, 0x00, 0x00,
    ];

    #[cfg(feature = "builtin-metrics")]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\n",
        b"projects/123/zones/us-central1-a",
        Some("us-central1");
        "valid response"
    )]
    #[test_case(
        "200 OK",
        "metadata-flavor: Google\r\n",
        b"projects/123/zones/us-central1-1",
        Some("us-central1");
        "lowercase header name and numeric zone suffix"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\nContent-Encoding: IDENTITY\r\n",
        b"projects/123/zones/us-central1-a",
        Some("us-central1");
        "identity content encoding"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\nContent-Encoding: gzip\r\n",
        b"projects/123/zones/us-central1-a",
        None;
        "compressed content encoding"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\nContent-Encoding: gzip\r\n",
        GZIP_ZONE_BODY,
        None;
        "gzipped zone body is not decompressed"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\n",
        b"projects/\xff\xfe/zones/us-central1-a",
        None;
        "invalid utf8 body with valid suffix"
    )]
    #[test_case("200 OK", "", b"projects/123/zones/us-central1-a", None; "missing metadata flavor")]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: google\r\n",
        b"projects/123/zones/us-central1-a",
        None;
        "wrong metadata flavor value case"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\nMetadata-Flavor: Other\r\n",
        b"projects/123/zones/us-central1-a",
        None;
        "duplicate conflicting metadata flavor"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\nMetadata-Flavor: Google\r\n",
        b"projects/123/zones/us-central1-a",
        None;
        "duplicate identical metadata flavor"
    )]
    #[test_case(
        "201 Created",
        "Metadata-Flavor: Google\r\n",
        b"projects/123/zones/us-central1-a",
        None;
        "non-200 2xx status"
    )]
    #[test_case(
        "200 OK",
        "Metadata-Flavor: Google\r\n",
        b"<html><body>Captive Portal</body></html>",
        None;
        "html body"
    )]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_validates_response(
        status_line: &'static str,
        extra_headers: &'static str,
        body: &'static [u8],
        expected_location: Option<&str>,
    ) {
        let (url, server_handle) =
            spawn_single_response_server(move |mut socket, _request| async move {
                let response = http_response_bytes(status_line, extra_headers.as_bytes(), body);
                socket
                    .write_all(&response)
                    .await
                    .expect("write status/header response");
            })
            .await;

        assert_eq!(
            fetch_location_from_mds_with_config(&url, TEST_MDS_TIMEOUT_MS)
                .await
                .as_deref(),
            expected_location,
            "case status={status_line:?}, headers={extra_headers:?}"
        );
        server_handle.await.expect("mock server task should finish");
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_sends_required_headers() {
        let (request_sender, request_receiver) = oneshot::channel();
        let (url, server_handle) =
            spawn_single_response_server(move |mut socket, request| async move {
                request_sender
                    .send(request)
                    .expect("forward captured MDS request");
                let response = http_response_bytes(
                    "200 OK",
                    b"Metadata-Flavor: Google\r\n",
                    b"projects/123/zones/asia-east1-a",
                );
                socket.write_all(&response).await.expect("write response");
            })
            .await;

        let location = fetch_location_from_mds_with_config(&url, TEST_MDS_TIMEOUT_MS).await;
        assert_eq!(location.as_deref(), Some("asia-east1"));

        let captured_request = request_receiver
            .await
            .expect("mock MDS should capture incoming request");
        let headers: Vec<(&str, &str)> = captured_request
            .split("\r\n")
            .skip(1)
            .take_while(|line| !line.is_empty())
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim(), value.trim()))
            .collect();
        let flavor_values: Vec<&str> = headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(METADATA_FLAVOR_HEADER))
            .map(|(_, value)| *value)
            .collect();
        assert_eq!(
            flavor_values,
            vec![METADATA_FLAVOR_VALUE],
            "MDS request must include exact Metadata-Flavor: Google, got:\n{captured_request}"
        );
        assert!(
            !headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("accept-encoding")),
            "MDS request must not advertise automatic decompression, got:\n{captured_request}"
        );

        server_handle.await.expect("mock server task should finish");
    }

    #[cfg(feature = "builtin-metrics")]
    #[test_case("301 Moved Permanently"; "moved permanently")]
    #[test_case("302 Found"; "found")]
    #[test_case("303 See Other"; "see other")]
    #[test_case("307 Temporary Redirect"; "temporary redirect")]
    #[test_case("308 Permanent Redirect"; "permanent redirect")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_does_not_follow_redirects(status_line: &'static str) {
        let target_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind redirect target listener");
        let target_address = target_listener
            .local_addr()
            .expect("redirect target local address");
        let target_hits = Arc::new(AtomicUsize::new(0));
        let target_hits_for_server = Arc::clone(&target_hits);

        let target_handle = tokio::spawn(async move {
            if let Ok((mut socket, _)) = target_listener.accept().await {
                target_hits_for_server.fetch_add(1, Ordering::Relaxed);
                let mut buffer = [0u8; 2048];
                let _ = socket.read(&mut buffer).await;
                let response = http_response_bytes(
                    "200 OK",
                    b"Metadata-Flavor: Google\r\n",
                    b"projects/123/zones/us-central1-a",
                );
                let _ = socket.write_all(&response).await;
            }
        });

        let redirect_headers = format!(
            "Location: http://{target_address}{INSTANCE_ZONE_METADATA_PATH}\r\nMetadata-Flavor: Google\r\n"
        );
        let (origin_url, origin_handle) =
            spawn_single_response_server(move |mut socket, _request| async move {
                let response = http_response_bytes(
                    status_line,
                    redirect_headers.as_bytes(),
                    b"projects/123/zones/us-central1-a",
                );
                socket
                    .write_all(&response)
                    .await
                    .expect("write redirect response");
            })
            .await;

        let location = fetch_location_from_mds_with_config(&origin_url, TEST_MDS_TIMEOUT_MS).await;
        origin_handle
            .await
            .expect("origin mock server task should finish");
        target_handle.abort();
        let _ = target_handle.await;

        assert_eq!(
            location, None,
            "MDS redirect ({status_line}) must not be followed"
        );
        assert_eq!(
            target_hits.load(Ordering::Relaxed),
            0,
            "redirect target server must not be contacted on {status_line}"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn fetch_location_from_mds_does_not_follow_same_origin_redirect() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind redirect listener");
        let local_address = listener.local_addr().expect("redirect local address");
        let request_count = Arc::new(AtomicUsize::new(0));
        let request_count_for_server = Arc::clone(&request_count);

        let server_handle = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let request_number = request_count_for_server.fetch_add(1, Ordering::Relaxed) + 1;
                let mut buffer = [0u8; 2048];
                let _ = socket.read(&mut buffer).await;
                let response = if request_number == 1 {
                    http_response_bytes(
                        "302 Found",
                        b"Location: /redirected\r\nMetadata-Flavor: Google\r\n",
                        b"projects/123/zones/us-central1-a",
                    )
                } else {
                    http_response_bytes(
                        "200 OK",
                        b"Metadata-Flavor: Google\r\n",
                        b"projects/123/zones/us-central1-a",
                    )
                };
                let _ = socket.write_all(&response).await;
            }
        });

        let origin_url = format!("http://{local_address}");
        let location = fetch_location_from_mds_with_config(&origin_url, TEST_MDS_TIMEOUT_MS).await;
        server_handle.abort();
        let _ = server_handle.await;

        assert_eq!(
            location, None,
            "same-origin MDS redirect must not be followed"
        );
        assert_eq!(
            request_count.load(Ordering::Relaxed),
            1,
            "same-origin redirect target must not be requested"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    #[serial]
    async fn detect_client_location_caching() {
        // Emulator bypasses MDS and caching
        assert_eq!(detect_client_location(true, false).await, "global");
        // Plaintext bypasses MDS and caching
        assert_eq!(detect_client_location(false, true).await, "global");

        // Executes OnceCell caching path
        let loc = detect_client_location(false, false).await;
        assert!(!loc.is_empty(), "detected location must not be empty");
    }

    #[test]
    fn generate_client_uid_format() {
        let uid1 = generate_client_uid();
        let parts: Vec<&str> = uid1.split('@').collect();
        assert_eq!(
            parts.len(),
            3,
            "expected UUID@PID@hostname format, got {uid1}"
        );
        assert_eq!(parts[0].len(), 36, "expected 36-char UUID prefix");

        let uid2 = generate_client_uid();
        assert_ne!(
            uid1, uid2,
            "each generated client_uid must have a unique UUID"
        );
    }

    #[test]
    fn client_name_format() {
        let name = client_name();
        assert!(
            name.starts_with("spanner-rust/"),
            "expected prefix 'spanner-rust/', got {name}"
        );
        assert!(name.len() > "spanner-rust/".len());
    }

    #[test]
    fn parse_server_timing_header_values() {
        assert_eq!(
            parse_server_timing("gfet4t7;dur=12.5"),
            ServerTimings {
                gfe_latency: Some(12.5),
                afe_latency: None,
            }
        );
        assert_eq!(
            parse_server_timing("gfet4t7;desc=\"test\";dur=12.5,afe;dur=5;desc=\"other\""),
            ServerTimings {
                gfe_latency: Some(12.5),
                afe_latency: Some(5.0),
            }
        );
        assert_eq!(
            parse_server_timing("afe;dur=8.2,gfet4t7;dur=10.0"),
            ServerTimings {
                gfe_latency: Some(10.0),
                afe_latency: Some(8.2),
            }
        );
        assert_eq!(
            parse_server_timing("other;dur=1.0"),
            ServerTimings {
                gfe_latency: None,
                afe_latency: None,
            }
        );
        assert_eq!(
            parse_server_timing("gfet4t7;dur=\"invalid\""),
            ServerTimings {
                gfe_latency: None,
                afe_latency: None,
            }
        );
        assert_eq!(
            parse_server_timing("gfet4t7;dur=-5.0"),
            ServerTimings {
                gfe_latency: None,
                afe_latency: None,
            }
        );
    }

    #[test]
    fn parse_server_timing_from_headers_multiple_headers() {
        let mut headers = HeaderMap::new();
        headers.append(
            "server-timing",
            HeaderValue::from_static("gfet4t7;dur=15.0"),
        );
        headers.append("server-timing", HeaderValue::from_static("afe;dur=7.5"));

        let timings = parse_server_timing_from_headers(&headers);
        assert_eq!(
            timings,
            ServerTimings {
                gfe_latency: Some(15.0),
                afe_latency: Some(7.5),
            }
        );
    }

    #[tokio::test]
    #[serial]
    async fn observability_init_disabled_env() {
        let _env = ScopedEnv::set("SPANNER_DISABLE_BUILTIN_METRICS", "true");
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            None,
            None,
        )
        .await;
        assert!(!o11y.is_enabled());
        assert!(o11y.metrics.is_empty());
    }

    #[tokio::test]
    async fn observability_init_plaintext_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("http://localhost:9010".to_string());
        let o11y = Observability::init(
            &config,
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            None,
            None,
        )
        .await;
        assert!(!o11y.is_enabled());
        assert!(o11y.metrics.is_empty());
    }

    #[tokio::test]
    async fn observability_init_emulator() {
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            true,
            false,
            None,
            None,
            None,
        )
        .await;
        assert!(!o11y.is_enabled());
        assert!(o11y.metrics.is_empty());
    }

    #[tokio::test]
    async fn observability_init_emulator_with_custom_provider_disabled() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            true,
            false,
            None,
            Some(true),
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            !o11y.is_enabled(),
            "Observability must be disabled when running against the emulator"
        );
        assert!(o11y.metrics.is_empty(), "metrics list should be empty");
    }

    #[tokio::test]
    async fn observability_init_omni() {
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Omni,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            None,
            None,
        )
        .await;
        assert!(
            !o11y.is_enabled(),
            "Observability should be disabled when plaintext/no-cred client is used"
        );
        assert!(o11y.metrics.is_empty(), "metrics list should be empty");
    }

    #[tokio::test]
    async fn observability_init_cloud_with_custom_provider_default_disabled() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let sdk_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> = Arc::new(sdk_provider.clone());

        // Default on Cloud Spanner: export_builtin_metrics_to_custom_provider is None (false)
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            None,
            Some(SharedMeterProvider::from(provider)),
        )
        .await;

        // Even though Cloud Monitoring may be initialized, the custom provider must not receive built-in metrics
        o11y.record_operation("ExecuteSql", Duration::from_millis(50), None);
        sdk_provider.force_flush().expect("force_flush failed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics failed");
        assert!(
            finished.is_empty(),
            "custom provider must not receive built-in metrics by default on Cloud Spanner"
        );
    }

    #[tokio::test]
    async fn observability_init_cloud_with_export_opt_in() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let sdk_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> = Arc::new(sdk_provider.clone());

        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            Some(true),
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            o11y.is_enabled(),
            "Observability should be enabled when explicitly opting in"
        );

        o11y.record_operation("ExecuteSql", Duration::from_millis(50), None);
        sdk_provider.force_flush().expect("force_flush failed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics failed");
        assert!(
            !finished.is_empty(),
            "custom provider must receive built-in metrics when explicitly opting in"
        );
    }

    #[tokio::test]
    async fn observability_init_omni_with_custom_provider_default_enabled() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        // Default on Spanner Omni: export_builtin_metrics_to_custom_provider is None (true)
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Omni,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            None,
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            o11y.is_enabled(),
            "Observability should be enabled for Omni with custom provider by default"
        );
        assert_eq!(o11y.metrics.len(), 1, "expected 1 metrics sink");
    }

    #[tokio::test]
    async fn observability_init_omni_with_export_opt_out() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        // Explicit opt-out on Spanner Omni
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Omni,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            Some(false),
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            !o11y.is_enabled(),
            "Observability should be disabled on Omni when explicitly opting out"
        );
        assert!(o11y.metrics.is_empty(), "metrics list should be empty");
    }

    #[tokio::test]
    #[serial]
    async fn observability_init_disabled_env_does_not_disable_custom_provider() {
        let _env = ScopedEnv::set("SPANNER_DISABLE_BUILTIN_METRICS", "true");
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let sdk_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> = Arc::new(sdk_provider.clone());

        // SPANNER_DISABLE_BUILTIN_METRICS is true, but custom provider export is opted in
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            None,
            Some(true),
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            o11y.is_enabled(),
            "custom provider export must remain enabled even when SPANNER_DISABLE_BUILTIN_METRICS=true"
        );
        assert_eq!(
            o11y.metrics.len(),
            1,
            "only custom provider sink should be active"
        );

        o11y.record_operation("ExecuteSql", Duration::from_millis(50), None);
        sdk_provider.force_flush().expect("force_flush failed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics failed");
        assert!(
            !finished.is_empty(),
            "custom provider must receive built-in metrics despite SPANNER_DISABLE_BUILTIN_METRICS=true"
        );
    }

    #[tokio::test]
    async fn observability_init_programmatic_disable_cloud_monitoring() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let sdk_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> = Arc::new(sdk_provider.clone());

        // Explicitly disable Cloud Monitoring export programmatically, but opt in to custom provider
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            Some(false),
            Some(true),
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            o11y.is_enabled(),
            "Observability should be enabled for custom provider"
        );
        assert_eq!(
            o11y.metrics.len(),
            1,
            "only custom provider sink should be active when Cloud Monitoring is programmatically disabled"
        );
    }

    #[test]
    fn retry_attempts_and_operation_recorded() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter(INSTRUMENTATION_SCOPE);
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Arc::new(Observability::for_test(metrics));
        let interceptor = SpannerMetricsInterceptor;

        let options = crate::RequestOptions::default().insert_extension(Arc::clone(&o11y));

        let start_time_1 = Instant::now();
        // Attempt 1 fails with UNAVAILABLE
        let status_unavail = Status::default().set_code(Code::Unavailable);
        let err_unavail = Error::service(status_unavail);
        interceptor.on_attempt_complete(
            "/google.spanner.v1.Spanner/ExecuteSql",
            1,
            start_time_1,
            None,
            Some(&err_unavail),
            &options,
        );

        let start_time_2 = Instant::now();
        // Attempt 2 succeeds with server-timing
        let mut res_headers = HeaderMap::new();
        res_headers.insert(
            "server-timing",
            HeaderValue::from_static("gfet4t7;dur=12.5,afe;dur=3.2"),
        );
        interceptor.on_attempt_complete(
            "/google.spanner.v1.Spanner/ExecuteSql",
            2,
            start_time_2,
            Some(&res_headers),
            None,
            &options,
        );

        // Record total operation completion
        o11y.record_operation(
            "google.spanner.v1.Spanner/ExecuteSql",
            Duration::from_millis(50),
            None,
        );

        provider.force_flush().expect("force_flush should succeed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics should succeed");

        let attempt_count_attrs = extract_all_attributes(
            &finished,
            "spanner.googleapis.com/internal/client/attempt_count",
        );
        assert_eq!(attempt_count_attrs.len(), 2, "should record 2 attempts");
        let statuses: Vec<&str> = attempt_count_attrs
            .iter()
            .map(|attribute_map| {
                attribute_map
                    .get("status")
                    .map(String::as_str)
                    .unwrap_or("")
            })
            .collect();
        assert!(
            statuses.contains(&"UNAVAILABLE"),
            "should contain UNAVAILABLE attempt"
        );
        assert!(statuses.contains(&"OK"), "should contain OK attempt");

        for attr in &attempt_count_attrs {
            assert_eq!(
                attr.get("method").map(String::as_str),
                Some("Spanner.ExecuteSql"),
                "method attribute should be normalized across attempts"
            );
        }

        let op_count_attrs = extract_all_attributes(
            &finished,
            "spanner.googleapis.com/internal/client/operation_count",
        );
        assert_eq!(op_count_attrs.len(), 1, "should record 1 operation");
        assert_eq!(
            op_count_attrs[0].get("method").map(String::as_str),
            Some("Spanner.ExecuteSql"),
            "operation method attribute should be normalized"
        );
        assert_eq!(
            op_count_attrs[0].get("status").map(String::as_str),
            Some("OK")
        );
    }

    #[test]
    fn transport_error_status_unknown() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter(INSTRUMENTATION_SCOPE);
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Arc::new(Observability::for_test(metrics));
        let interceptor = SpannerMetricsInterceptor;

        let options = crate::RequestOptions::default().insert_extension(o11y);
        let start_time = Instant::now();

        // Non-gRPC transport error (e.g. IO failure without gRPC Status)
        let transport_error = Error::timeout("simulated timeout");
        interceptor.on_attempt_complete(
            "/google.spanner.v1.Spanner/ExecuteSql",
            1,
            start_time,
            None,
            Some(&transport_error),
            &options,
        );

        provider.force_flush().expect("force_flush should succeed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics should succeed");

        let attempt_attrs = extract_all_attributes(
            &finished,
            "spanner.googleapis.com/internal/client/attempt_count",
        );
        assert_eq!(attempt_attrs.len(), 1);
        assert_eq!(
            attempt_attrs[0].get("status").map(String::as_str),
            Some("UNKNOWN"),
            "non-gRPC transport errors must record status = UNKNOWN"
        );
    }

    #[test]
    fn nested_grpc_error_status_extracted() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter(INSTRUMENTATION_SCOPE);
        let metrics = SpannerMetrics::new(&meter);
        let observability = Arc::new(Observability::for_test(metrics));
        let interceptor = SpannerMetricsInterceptor;

        let options = crate::RequestOptions::default().insert_extension(Arc::clone(&observability));
        let start_time = Instant::now();

        // Transport connect error containing nested TonicStatus Unavailable
        let connect_error = Error::connect(TonicStatus::unavailable("connection reset by peer"));
        interceptor.on_attempt_complete(
            "/google.spanner.v1.Spanner/ExecuteSql",
            1,
            start_time,
            None,
            Some(&connect_error),
            &options,
        );

        // Record total operation completion with exhausted error wrapping the connect error
        let exhausted_error = Error::exhausted(connect_error);
        observability.record_operation(
            "/google.spanner.v1.Spanner/ExecuteSql",
            Duration::from_millis(50),
            Some(&exhausted_error),
        );

        provider
            .force_flush()
            .expect("force_flush should succeed in test");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics should succeed in test");

        let attempt_attrs = extract_all_attributes(
            &finished,
            "spanner.googleapis.com/internal/client/attempt_count",
        );
        assert_eq!(attempt_attrs.len(), 1, "must record 1 attempt");
        assert_eq!(
            attempt_attrs[0].get("status").map(String::as_str),
            Some("UNAVAILABLE"),
            "nested TonicStatus in transport error must record attempt status = UNAVAILABLE"
        );

        let operation_attrs = extract_all_attributes(
            &finished,
            "spanner.googleapis.com/internal/client/operation_count",
        );
        assert_eq!(operation_attrs.len(), 1, "must record 1 operation");
        assert_eq!(
            operation_attrs[0].get("status").map(String::as_str),
            Some("UNAVAILABLE"),
            "nested TonicStatus in exhausted error must record operation status = UNAVAILABLE"
        );
    }

    #[test]
    fn missing_server_timing_increments_gfe_connectivity_error_counter() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter(INSTRUMENTATION_SCOPE);
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Arc::new(Observability::for_test(metrics));
        let interceptor = SpannerMetricsInterceptor;

        let options = crate::RequestOptions::default().insert_extension(o11y);
        let start_time = Instant::now();

        // Attempt completes with headers missing server-timing
        let empty_headers = HeaderMap::new();
        interceptor.on_attempt_complete(
            "/google.spanner.v1.Spanner/CreateSession",
            1,
            start_time,
            Some(&empty_headers),
            None,
            &options,
        );

        provider.force_flush().expect("force_flush should succeed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics should succeed");

        let metric_names: Vec<&str> = finished
            .iter()
            .flat_map(|rm| rm.scope_metrics())
            .flat_map(|sm| sm.metrics())
            .map(|m| m.name())
            .collect();

        assert!(
            metric_names
                .contains(&"spanner.googleapis.com/internal/client/gfe_connectivity_error_count"),
            "missing server-timing must increment gfe_connectivity_error_count"
        );
        assert!(
            !metric_names
                .contains(&"spanner.googleapis.com/internal/client/afe_connectivity_error_count"),
            "non-DirectPath requests must NOT increment afe_connectivity_error_count when AFE timing is absent"
        );
    }

    fn extract_all_attributes(
        finished: &[ResourceMetrics],
        metric_name: &str,
    ) -> Vec<HashMap<String, String>> {
        let mut result = Vec::new();
        for resource_metrics in finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == metric_name {
                        match metric.data() {
                            AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                                for data_point in sum.data_points() {
                                    result.push(
                                        data_point
                                            .attributes()
                                            .map(|key_value| {
                                                (
                                                    key_value.key.to_string(),
                                                    key_value.value.to_string(),
                                                )
                                            })
                                            .collect(),
                                    );
                                }
                            }
                            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                                for data_point in histogram.data_points() {
                                    result.push(
                                        data_point
                                            .attributes()
                                            .map(|key_value| {
                                                (
                                                    key_value.key.to_string(),
                                                    key_value.value.to_string(),
                                                )
                                            })
                                            .collect(),
                                    );
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        result
    }

    #[test]
    fn shared_meter_provider_traits() {
        use static_assertions::assert_impl_all;
        assert_impl_all!(SharedMeterProvider: Send, Sync, Clone, Debug);
        assert_impl_all!(Observability: Send, Sync, Debug);

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let sdk_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> = Arc::new(sdk_provider);
        let shared = SharedMeterProvider::from(provider);
        let formatted = format!("{shared:?}");
        assert!(
            formatted.contains("MeterProvider"),
            "debug representation should contain struct name"
        );
        let cloned = shared.clone();
        assert_eq!(format!("{cloned:?}"), formatted);
    }

    #[tokio::test]
    async fn observability_init_invalid_database_name() {
        let o11y = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "invalid-database-name",
            false,
            false,
            None,
            None,
            None,
        )
        .await;
        assert!(!o11y.is_enabled());
        assert!(o11y.metrics.is_empty());
    }

    #[cfg(feature = "builtin-metrics")]
    #[test]
    fn should_enable_cloud_monitoring_endpoint_cases() {
        struct Case {
            name: &'static str,
            endpoint: Option<&'static str>,
            config_universe_domain: Option<&'static str>,
            env_universe_domain: Option<&'static str>,
            disable_builtin_metrics_env: Option<&'static str>,
            instance_type: InstanceType,
            is_emulator: bool,
            is_stub: bool,
            explicit_cloud_monitoring: Option<bool>,
            expected: CloudMonitoringDecision,
        }

        let cases = [
            Case {
                name: "default endpoint and default universe",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "standard GDU endpoint",
                endpoint: Some("https://spanner.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "standard GDU endpoint with port 443 and trailing slash",
                endpoint: Some("https://SPANNER.GOOGLEAPIS.COM:443/"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "endpoint-only TPC endpoint disables cloud monitoring",
                endpoint: Some("https://spanner.s3nsapis.fr"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "endpoint-only TPC endpoint overrides explicit cloud monitoring opt-in",
                endpoint: Some("https://spanner.s3nsapis.fr"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "matching custom universe from builder enables cloud monitoring",
                endpoint: Some("https://spanner.tpc.example"),
                config_universe_domain: Some("tpc.example"),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "matching custom universe from env enables cloud monitoring",
                endpoint: Some("https://spanner.tpc.example:443"),
                config_universe_domain: None,
                env_universe_domain: Some("tpc.example"),
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "env universe domain overrides builder universe domain",
                endpoint: Some("https://spanner.builder.example"),
                config_universe_domain: Some("builder.example"),
                env_universe_domain: Some("env.example"),
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "empty env universe domain fails closed",
                endpoint: Some("https://spanner.googleapis.com"),
                config_universe_domain: Some("googleapis.com"),
                env_universe_domain: Some(""),
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "whitespace universe domain fails closed",
                endpoint: None,
                config_universe_domain: Some("invalid universe"),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "VPC-SC private endpoint disables cloud monitoring",
                endpoint: Some("https://private.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "VPC-SC restricted endpoint disables cloud monitoring",
                endpoint: Some("https://restricted.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "PSC endpoint disables cloud monitoring",
                endpoint: Some("https://spanner-psc.p.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "regional endpoint disables cloud monitoring",
                endpoint: Some("https://spanner.us-central1.rep.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "custom port disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com:8443"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "userinfo smuggled endpoint disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com@evil.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "trailing dot host disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com."),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "non-root path disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com/custom"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "query string disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com?foo=bar"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "fragment disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com#frag"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "password-only userinfo disables cloud monitoring",
                endpoint: Some("https://:pass@spanner.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "malformed https URL disables cloud monitoring",
                endpoint: Some("https://not a valid url"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "unparseable scheme-less endpoint disables cloud monitoring",
                endpoint: Some("localhost:9010"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "unparseable http endpoint disables cloud monitoring",
                endpoint: Some("http://not a valid url"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "plaintext endpoint disables cloud monitoring",
                endpoint: Some("http://localhost:9010"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "plaintext endpoint on port 443 disables cloud monitoring",
                endpoint: Some("http://spanner.googleapis.com:443"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "suffix spoofed host disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com.evil.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "bare universe domain disables cloud monitoring",
                endpoint: Some("https://googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "empty subdomain disables cloud monitoring",
                endpoint: Some("https://.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "locational endpoint disables cloud monitoring",
                endpoint: Some("https://us-central1-spanner.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "whitespace env universe domain fails closed",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: Some("   "),
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "empty config universe domain fails closed",
                endpoint: None,
                config_universe_domain: Some(""),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "universe domain with userinfo delimiter fails closed",
                endpoint: None,
                config_universe_domain: Some("tpc.example@evil.com"),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "universe domain with path delimiter fails closed",
                endpoint: None,
                config_universe_domain: Some("tpc.example/path"),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "universe domain with trailing dot fails closed",
                endpoint: None,
                config_universe_domain: Some("googleapis.com."),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "universe domain with invalid label hyphen fails closed",
                endpoint: None,
                config_universe_domain: Some("-bad.example"),
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::DisabledWithWarning,
            },
            Case {
                name: "stub client disables cloud monitoring",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: true,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "emulator disables cloud monitoring",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: true,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "omni disables cloud monitoring",
                endpoint: Some("https://spanner.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Omni,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "explicit opt-out silences non-standard endpoint warning",
                endpoint: Some("https://spanner.tpc.example"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: None,
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(false),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=true silences non-standard endpoint warning",
                endpoint: Some("https://spanner.tpc.example"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("true"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=1 disables GDU cloud monitoring",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("1"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=true overrides explicit opt-in on standard endpoint",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("true"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=1 overrides explicit opt-in on standard endpoint",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("1"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=false overrides explicit opt-out on standard endpoint",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("false"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(false),
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=false does not override emulator automatic disable",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("false"),
                instance_type: InstanceType::Cloud,
                is_emulator: true,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=false does not override omni automatic disable",
                endpoint: Some("https://spanner.googleapis.com"),
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("false"),
                instance_type: InstanceType::Omni,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: None,
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=0 overrides explicit opt-out on standard endpoint",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("0"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(false),
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=yes overrides explicit opt-in on standard endpoint",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("yes"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "SPANNER_DISABLE_BUILTIN_METRICS=no overrides explicit opt-out on standard endpoint",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("no"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(false),
                expected: CloudMonitoringDecision::Enabled,
            },
            Case {
                name: "unrecognized SPANNER_DISABLE_BUILTIN_METRICS falls back to explicit opt-out",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("enabled"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(false),
                expected: CloudMonitoringDecision::Disabled,
            },
            Case {
                name: "unrecognized SPANNER_DISABLE_BUILTIN_METRICS falls back to explicit opt-in",
                endpoint: None,
                config_universe_domain: None,
                env_universe_domain: None,
                disable_builtin_metrics_env: Some("enabled"),
                instance_type: InstanceType::Cloud,
                is_emulator: false,
                is_stub: false,
                explicit_cloud_monitoring: Some(true),
                expected: CloudMonitoringDecision::Enabled,
            },
        ];

        for case in cases {
            let mut config = ClientConfig::default();
            config.endpoint = case.endpoint.map(str::to_string);
            config.universe_domain = case.config_universe_domain.map(str::to_string);

            let decision = Observability::should_enable_cloud_monitoring_decision(
                &config,
                case.instance_type,
                case.is_emulator,
                case.is_stub,
                case.explicit_cloud_monitoring,
                case.disable_builtin_metrics_env,
                case.env_universe_domain,
            );
            assert_eq!(
                decision, case.expected,
                "case '{}' mismatch: config={config:?}",
                case.name
            );
        }
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    async fn observability_init_custom_universe_forwards_universe_domain_to_monitoring_client() {
        use google_cloud_auth::credentials::{
            CacheableResource, Credentials, CredentialsProvider, EntityTag,
        };
        use google_cloud_auth::errors::CredentialsError;
        use http::{Extensions as HttpExtensions, HeaderMap};
        use std::result::Result as StdResult;

        #[derive(Debug)]
        struct StaticUniverseCredentials(&'static str);

        impl CredentialsProvider for StaticUniverseCredentials {
            async fn headers(
                &self,
                _extensions: HttpExtensions,
            ) -> StdResult<CacheableResource<HeaderMap>, CredentialsError> {
                Ok(CacheableResource::New {
                    entity_tag: EntityTag::new(),
                    data: HeaderMap::new(),
                })
            }

            async fn universe_domain(&self) -> Option<String> {
                Some(self.0.to_string())
            }
        }

        let mut config = ClientConfig::default();
        config.endpoint = Some("https://spanner.tpc.example".to_string());
        config.universe_domain = Some("tpc.example".to_string());
        config.cred = Some(Credentials::from(StaticUniverseCredentials(
            "googleapis.com",
        )));

        // Because the endpoint and universe_domain match, Observability::init proceeds into
        // init_cloud_monitoring and forwards `universe_domain` + `cred` to MetricService::builder(),
        // which rejects the mismatched credential universe before reaching MDS or network calls.
        let observability = Observability::init(
            &config,
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            Some(true),
            None,
            None,
        )
        .await;
        assert!(!observability.is_enabled());
        assert!(observability.meter_provider.is_none());
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    async fn observability_init_custom_endpoint_disables_cloud_monitoring() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("https://spanner.tpc.example".to_string());

        let observability = Observability::init(
            &config,
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            Some(true),
            None,
            None,
        )
        .await;
        assert!(
            !observability.is_enabled(),
            "Cloud Monitoring must be disabled for endpoint-only custom endpoint"
        );
        assert!(observability.meter_provider.is_none());
        assert!(observability.metrics.is_empty());
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    async fn observability_init_custom_endpoint_preserves_custom_provider() {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let sdk_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> = Arc::new(sdk_provider.clone());

        let mut config = ClientConfig::default();
        config.endpoint = Some("https://spanner.tpc.example".to_string());

        let observability = Observability::init(
            &config,
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            false,
            Some(true),
            Some(true),
            Some(SharedMeterProvider::from(provider)),
        )
        .await;
        assert!(
            observability.is_enabled(),
            "custom MeterProvider must remain enabled even when Cloud Monitoring is auto-disabled"
        );
        assert!(
            observability.meter_provider.is_none(),
            "built-in Cloud Monitoring MeterProvider must not be initialized"
        );
        assert_eq!(
            observability.metrics.len(),
            1,
            "only custom provider sink should be active"
        );

        observability.record_operation("ExecuteSql", Duration::from_millis(50), None);
        sdk_provider.force_flush().expect("force_flush failed");
        let finished = exporter
            .get_finished_metrics()
            .expect("get_finished_metrics failed");
        assert!(
            !finished.is_empty(),
            "custom provider must still receive built-in metrics"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio::test]
    async fn observability_init_stub_disables_cloud_monitoring() {
        let observability = Observability::init(
            &ClientConfig::default(),
            InstanceType::Cloud,
            "projects/p/instances/i/databases/d",
            false,
            true,
            Some(true),
            None,
            None,
        )
        .await;
        assert!(
            !observability.is_enabled(),
            "Cloud Monitoring must be disabled for stub clients"
        );
        assert!(observability.meter_provider.is_none());
        assert!(observability.metrics.is_empty());
    }

    #[cfg(feature = "builtin-metrics")]
    #[test]
    fn observability_drop_current_thread_does_not_deadlock() {
        use crate::observability::exporter::GcpMonitoringExporter;
        use crate::observability::exporter::MockMetricService;
        use google_cloud_monitoring_v3::client::MetricService;
        use tokio::runtime::Builder;

        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime build failed");

        runtime.block_on(async {
            let mock_service = Arc::new(MockMetricService::default());
            let client = MetricService::from_stub::<MockMetricService>(Arc::clone(&mock_service));
            let exporter = GcpMonitoringExporter::new(client, "test-project");
            let reader = PeriodicReader::builder(exporter).build();
            let provider = SdkMeterProvider::builder().with_reader(reader).build();
            let meter = provider.meter(INSTRUMENTATION_SCOPE);
            let metrics = SpannerMetrics::new(&meter);

            let observability = Observability {
                metrics: vec![metrics],
                common_attributes: [
                    KeyValue::new("client_uid", "test-uid"),
                    KeyValue::new("client_name", "test-name"),
                    KeyValue::new("database", "test-db"),
                ],
                meter_provider: Some(Arc::new(provider)),
                caller_meter_provider: None,
            };

            observability.record_operation("ExecuteSql", Duration::from_millis(50), None);

            let start = Instant::now();
            drop(observability);
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_secs(2),
                "Observability drop hung for {elapsed:?}! Deadlock detected!"
            );
        });
    }
}
