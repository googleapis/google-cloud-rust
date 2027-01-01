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

use crate::ClientBuilderResult;
use crate::RequestOptions;
use crate::Result;
use crate::channel_pool::{
    ChannelLease, ChannelPool, ChannelPoolConfig, ChannelTarget, DynamicChannelPoolConfig,
    StaticChannelPoolConfig,
};
use crate::generated::gapic_dataplane::client::Spanner as GapicSpanner;
use crate::generated::gapic_dataplane::stub::Spanner as SpannerStub;
use crate::model::{
    BatchWriteRequest, BeginTransactionRequest, CommitRequest, CommitResponse,
    CreateSessionRequest, ExecuteBatchDmlRequest, ExecuteBatchDmlResponse, ExecuteSqlRequest,
    FetchCacheUpdateRequest, PartitionQueryRequest, PartitionReadRequest, PartitionResponse,
    ReadRequest, RollbackRequest, Session, Transaction,
};
use crate::observability::Observability;
#[cfg(feature = "_internal-metrics")]
use crate::observability::metrics::SpannerMetricsInterceptor;
use crate::omni::{InstanceType, TlsConfig, TlsError, is_plaintext_endpoint};
use crate::request_id::RequestIdCreator;
use crate::request_id_interceptor::{REQUEST_ID_HEADER, SpannerRequestIdInterceptor};
use crate::server_streaming::builder;
use gaxi::attempt_interceptor::AttemptInterceptor;
use gaxi::grpc::Client as GrpcClient;
use gaxi::options::{ClientConfig, Credentials};
use google_cloud_auth::credentials::anonymous;
use google_cloud_gax::client_builder::ClientBuilder as GaxClientBuilder;
use google_cloud_gax::client_builder::Error as BuilderError;
use google_cloud_gax::client_builder::internal::new_builder;
use google_cloud_gax::options::{
    RequestOptions as GaxRequestOptions, internal::RequestOptionsExt as _,
};
use google_cloud_spanner_admin_database_v1::builder::database_admin::ClientBuilder as DatabaseAdminBuilder;
use google_cloud_spanner_admin_instance_v1::builder::instance_admin::ClientBuilder as InstanceAdminBuilder;
use http::{
    HeaderMap,
    header::{Entry, HeaderName, HeaderValue},
};
use std::borrow::Cow;
use std::env;
use std::sync::Arc;
use tokio::task::JoinSet;
use url::Url;

pub use crate::database_client::DatabaseClient;
#[cfg(feature = "_internal-metrics")]
use crate::observability::SharedMeterProvider;
#[cfg(feature = "_internal-metrics")]
use google_cloud_gax::client_builder::Extensions;
pub use google_cloud_spanner_admin_database_v1::client::DatabaseAdmin;
pub use google_cloud_spanner_admin_instance_v1::client::InstanceAdmin;
#[cfg(feature = "unstable-metrics")]
use opentelemetry::metrics::MeterProvider;

/// A client for the [Spanner] API.
///
/// Use this client to interact with the Spanner service.
///
/// [Spanner]: https://docs.cloud.google.com/spanner/docs
#[derive(Clone, Debug)]
pub struct Spanner {
    inner: Arc<SpannerInner>,
}

#[derive(Debug)]
struct SpannerInner {
    channel_pool: ChannelPool,
    config: ClientConfig,
    is_emulator: bool,
    is_stub: bool,
    instance_type: InstanceType,
    request_id_creator: RequestIdCreator,
    #[cfg(feature = "builtin-metrics")]
    export_builtin_metrics_to_cloud_monitoring: Option<bool>,
    #[cfg(feature = "_internal-metrics")]
    export_builtin_metrics_to_custom_provider: Option<bool>,
    #[cfg(feature = "_internal-metrics")]
    meter_provider: Option<SharedMeterProvider>,
}

/// A factory for constructing `Spanner` clients.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Factory;

impl google_cloud_gax::client_builder::internal::ClientFactory for Factory {
    type Client = Spanner;
    type Credentials = Credentials;

    async fn build(self, mut config: ClientConfig) -> ClientBuilderResult<Self::Client> {
        let is_emulator = detect_and_configure_emulator(&mut config)?;

        let is_plaintext = config
            .endpoint
            .as_deref()
            .is_some_and(is_plaintext_endpoint);

        if let Some(tls_config) = config.extensions.get::<TlsConfig>() {
            tls_config.validate().map_err(BuilderError::transport)?;
            if is_plaintext && tls_config.has_custom_certificates() {
                return Err(BuilderError::transport(TlsError::PlaintextWithTls));
            }
            if let Some(tonic_tls) = tls_config.to_tonic_client_tls_config() {
                config.extensions.insert(tonic_tls);
            }
        }

        let instance_type = config
            .extensions
            .get::<InstanceType>()
            .copied()
            .unwrap_or_default();

        if (instance_type == InstanceType::Omni || is_plaintext) && config.cred.is_none() {
            config.cred = Some(anonymous::Builder::new().build());
        }

        let pool_config = resolve_pool_config(&mut config, is_emulator)?;
        let channel_pool = create_channel_pool(&config, pool_config).await?;

        #[cfg(feature = "builtin-metrics")]
        let export_builtin_metrics_to_cloud_monitoring = config
            .extensions
            .get::<ExportBuiltinMetricsToCloudMonitoring>()
            .map(|config| config.0);

        #[cfg(feature = "_internal-metrics")]
        let (export_builtin_metrics_to_custom_provider, meter_provider) =
            extract_metrics_config(&config.extensions);

        Ok(Spanner {
            inner: Arc::new(SpannerInner {
                channel_pool,
                config,
                is_emulator,
                is_stub: false,
                instance_type,
                request_id_creator: RequestIdCreator::new(),
                #[cfg(feature = "builtin-metrics")]
                export_builtin_metrics_to_cloud_monitoring,
                #[cfg(feature = "_internal-metrics")]
                export_builtin_metrics_to_custom_provider,
                #[cfg(feature = "_internal-metrics")]
                meter_provider,
            }),
        })
    }
}

/// Transport settings for individual connections in the Spanner channel pool.
#[derive(Clone, Debug, Default)]
pub struct GrpcChannelOptions(gaxi::grpc::ChannelOptions);

impl GrpcChannelOptions {
    /// Limits each TCP connection attempt. RPCs may wait for a channel across
    /// multiple connection attempts.
    pub fn with_connect_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.0.connect_timeout = Some(timeout);
        self
    }

    /// Limits how long each dispatched RPC waits for HTTP response headers.
    /// This local timeout sends no deadline to the server. It stops on receipt
    /// of the headers, even if the first message has yet to arrive.
    pub fn with_response_header_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.0.response_header_timeout = Some(timeout);
        self
    }

    /// Enables HTTP/2 keepalive pings at this interval. Choose an interval
    /// supported by the service's [keepalive policy](https://grpc.io/docs/guides/keepalive/).
    pub fn with_keep_alive_interval(mut self, interval: std::time::Duration) -> Self {
        self.0.keep_alive_interval = Some(interval);
        self
    }

    /// Closes the connection if a keepalive ping goes unacknowledged for this long.
    pub fn with_keep_alive_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.0.keep_alive_timeout = Some(timeout);
        self
    }

    /// Allows keepalive pings while the connection has no active RPCs.
    pub fn with_keep_alive_while_idle(mut self, enabled: bool) -> Self {
        self.0.keep_alive_while_idle = Some(enabled);
        self
    }
}

/// A builder for the Spanner client.
pub type ClientBuilder = google_cloud_gax::client_builder::ClientBuilder<Factory, Credentials>;

pub(crate) mod sealed {
    use super::ClientBuilder;

    /// A sealed trait to prevent external implementation of [`super::SpannerBuilderExt`].
    pub trait SpannerBuilderExt {}

    impl SpannerBuilderExt for ClientBuilder {}
}

/// Extension trait for [`ClientBuilder`] (also exported as `SpannerBuilder`) to configure Spanner-specific options.
///
/// This trait is sealed and cannot be implemented for types outside of this crate.
pub trait SpannerBuilderExt: sealed::SpannerBuilderExt {
    /// Configures the gRPC channel pool for the Spanner client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
    /// # use google_cloud_spanner::channel_pool::DynamicChannelPoolConfig;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Spanner::builder()
    ///     .with_channel_pool(DynamicChannelPoolConfig::new())
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Accepts any configuration convertible into [`ChannelPoolConfig`], such as
    /// [`StaticChannelPoolConfig`] or [`DynamicChannelPoolConfig`].
    ///
    /// By default, the client uses a dynamic channel pool ([`DynamicChannelPoolConfig`])
    /// starting with 4 channels and scaling up to 256 channels based on RPC concurrency and error feedback.
    /// When connecting to the Spanner emulator, the client defaults to a static pool with 1 channel.
    ///
    /// Note that the `SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL` and `SPANNER_NUM_CHANNELS`
    /// environment variables take higher precedence than this method.
    fn with_channel_pool(self, pool_config: impl Into<ChannelPoolConfig>) -> Self;

    /// Configures the transport for every connection in the Spanner channel pool,
    /// including channels added as the pool grows. Unset options use transport defaults.
    ///
    /// ```
    /// # use google_cloud_spanner::client::{GrpcChannelOptions, Spanner, SpannerBuilderExt};
    /// use std::time::Duration;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let options = GrpcChannelOptions::default()
    ///     .with_connect_timeout(Duration::from_secs(10))
    ///     .with_response_header_timeout(Duration::from_secs(30))
    ///     .with_keep_alive_interval(Duration::from_secs(120))
    ///     .with_keep_alive_timeout(Duration::from_secs(20));
    /// let client = Spanner::builder().with_grpc_channel_options(options).build().await?;
    /// # Ok(()) }
    /// ```
    fn with_grpc_channel_options(self, options: GrpcChannelOptions) -> Self;

    /// Sets the target [`InstanceType`] (`Cloud` vs `Omni`) for the Spanner client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
    /// # use google_cloud_spanner::omni::InstanceType;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Spanner::builder()
    ///     .with_instance_type(InstanceType::Omni)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    fn with_instance_type(self, instance_type: InstanceType) -> Self;

    /// Configures custom TLS or mutual TLS (mTLS) settings for Spanner Omni.
    ///
    /// # Example
    /// ```no_run
    /// # use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
    /// # use google_cloud_spanner::omni::TlsConfig;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let tls_config = TlsConfig::new()
    ///     .with_root_certificate_file("path/to/ca.pem")?;
    /// let client = Spanner::builder()
    ///     .with_omni_tls(tls_config)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Calling this method automatically configures the client instance type as `InstanceType::Omni`.
    fn with_omni_tls(self, tls_config: TlsConfig) -> Self;

    /// Configures a custom OpenTelemetry [`MeterProvider`] for recording Client metrics.
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use opentelemetry_sdk::metrics::SdkMeterProvider;
    /// # use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
    /// # async fn sample() -> anyhow::Result<()> {
    /// let provider = Arc::new(SdkMeterProvider::builder().build());
    /// let spanner = Spanner::builder()
    ///     .with_meter_provider(provider)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The caller owns the lifecycle of this provider; Spanner will not shut it down.
    ///
    /// # Client Metrics
    ///
    /// When configured, Client metrics (such as gRPC channel pool metrics) are recorded
    /// directly to this provider.
    ///
    /// # Built-in Metrics Export (Secondary)
    ///
    /// In addition to Client metrics, this provider can optionally receive Spanner
    /// built-in request and attempt latency metrics:
    ///
    /// - **Cloud Spanner**: Built-in metrics are exported directly to Google Cloud
    ///   Monitoring free of charge and are **not** duplicated to this provider by default
    ///   to protect users from unexpected third-party monitoring costs. To export built-in
    ///   metrics to this provider as well, call
    ///   [`with_export_builtin_metrics_to_custom_provider(true)`](Self::with_export_builtin_metrics_to_custom_provider).
    ///   Note that this opt-in is required on Cloud Spanner even when the `builtin-metrics`
    ///   Cargo feature is compiled out.
    ///
    /// - **Spanner Omni**: Because Cloud Monitoring is not active for Omni, built-in metrics
    ///   are exported to this provider by default.
    #[cfg(feature = "unstable-metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "unstable-metrics")))]
    fn with_meter_provider(self, provider: Arc<dyn MeterProvider + Send + Sync>) -> Self;

    /// Configures whether built-in request and attempt latency metrics should be
    /// exported to the custom [`MeterProvider`] configured via
    /// [`with_meter_provider`](Self::with_meter_provider).
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use opentelemetry_sdk::metrics::SdkMeterProvider;
    /// # use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
    /// # async fn sample() -> anyhow::Result<()> {
    /// let provider = Arc::new(SdkMeterProvider::builder().build());
    /// let client = Spanner::builder()
    ///     .with_meter_provider(provider)
    ///     .with_export_builtin_metrics_to_custom_provider(true)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Background & Cost Considerations
    ///
    /// Cloud Spanner collects curated client metrics (such as `operation_latencies`,
    /// `attempt_latencies`, and `attempt_count`).
    ///
    /// - **Cloud Spanner**: Built-in metrics are exported directly to Google Cloud
    ///   Monitoring (GCM) free of charge under the `spanner.googleapis.com/internal/client/`
    ///   namespace.
    ///   If these high-frequency histograms were automatically duplicated to a customer's
    ///   custom `MeterProvider` (which may export to Datadog, New Relic, Dynatrace, or
    ///   custom GCM ingestion pipelines), the customer could incur substantial unexpected
    ///   monitoring and ingestion costs.
    ///   Therefore, on Cloud Spanner, exporting built-in metrics to the custom `MeterProvider`
    ///   **defaults to `false`** (even when the `builtin-metrics` Cargo feature is compiled out).
    ///   Callers must explicitly opt in by calling
    ///   `with_export_builtin_metrics_to_custom_provider(true)` if they want built-in metrics
    ///   sent to their custom OpenTelemetry sink.
    ///
    /// - **Spanner Omni**: Spanner Omni instances run outside GCP where Cloud Monitoring is
    ///   not active. Omni customers providing a custom `MeterProvider` rely on it as their
    ///   primary metrics sink.
    ///   Therefore, on Spanner Omni, exporting built-in metrics to the custom `MeterProvider`
    ///   **defaults to `true`**.
    ///
    /// - **Emulator**: When connecting to the Spanner emulator, all built-in metrics collection
    ///   and export are disabled.
    #[cfg(feature = "unstable-metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "unstable-metrics")))]
    fn with_export_builtin_metrics_to_custom_provider(self, export: bool) -> Self;

    /// Configures whether built-in request and attempt latency metrics should be
    /// exported to Google Cloud Monitoring.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Spanner::builder()
    ///     .with_export_builtin_metrics_to_cloud_monitoring(false)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Default & Environment Overrides
    ///
    /// - **Cloud Spanner**: Defaults to `true`. Export to Google Cloud Monitoring can also
    ///   be controlled by setting the `SPANNER_DISABLE_BUILTIN_METRICS` environment variable
    ///   (e.g., `true`/`1` to disable, `false`/`0` to enable). When set,
    ///   `SPANNER_DISABLE_BUILTIN_METRICS` takes higher precedence than this method, except
    ///   where Cloud Monitoring export is automatically disabled below.
    ///
    /// - **Automatic Disabling**: Cloud Monitoring export is never enabled for Spanner Omni
    ///   instances, when connecting to the Spanner emulator, for clients created via
    ///   [`Spanner::from_stub`](crate::client::Spanner::from_stub), for plaintext (`http://`)
    ///   endpoints, or for non-standard HTTPS endpoints (such as custom/TPC endpoints without a
    ///   matching universe domain, VPC-SC, Private Service Connect, or regional endpoints).
    ///   When a non-standard HTTPS endpoint is configured without disabling Cloud Monitoring
    ///   export, a warning is logged and export is disabled.
    ///
    /// # Independence from Custom Provider Export
    ///
    /// Disabling Cloud Monitoring export does **not** affect built-in metrics exported to a
    /// custom `MeterProvider` configured via `with_meter_provider` and
    /// `with_export_builtin_metrics_to_custom_provider` (available when the `unstable-metrics`
    /// feature is enabled).
    #[cfg(feature = "builtin-metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "builtin-metrics")))]
    fn with_export_builtin_metrics_to_cloud_monitoring(self, export: bool) -> Self;
}

#[cfg(feature = "builtin-metrics")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExportBuiltinMetricsToCloudMonitoring(bool);

#[cfg(feature = "unstable-metrics")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExportBuiltinMetricsToCustomProvider(bool);

impl SpannerBuilderExt for ClientBuilder {
    fn with_channel_pool(self, pool_config: impl Into<ChannelPoolConfig>) -> Self {
        self.with_extension(pool_config.into())
    }

    fn with_grpc_channel_options(self, options: GrpcChannelOptions) -> Self {
        self.with_extension(options.0)
    }

    fn with_instance_type(self, instance_type: InstanceType) -> Self {
        self.with_extension(instance_type)
    }

    fn with_omni_tls(self, tls_config: TlsConfig) -> Self {
        self.with_extension(InstanceType::Omni)
            .with_extension(tls_config)
    }

    #[cfg(feature = "unstable-metrics")]
    fn with_meter_provider(self, provider: Arc<dyn MeterProvider + Send + Sync>) -> Self {
        self.with_extension(SharedMeterProvider::from(provider))
    }

    #[cfg(feature = "unstable-metrics")]
    fn with_export_builtin_metrics_to_custom_provider(self, export: bool) -> Self {
        self.with_extension(ExportBuiltinMetricsToCustomProvider(export))
    }

    #[cfg(feature = "builtin-metrics")]
    fn with_export_builtin_metrics_to_cloud_monitoring(self, export: bool) -> Self {
        self.with_extension(ExportBuiltinMetricsToCloudMonitoring(export))
    }
}

fn parse_emulator_host(raw: &str) -> ClientBuilderResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(BuilderError::transport(
            "SPANNER_EMULATOR_HOST cannot be empty",
        ));
    }

    let normalized = if let Some((scheme, rest)) = trimmed.split_once("://") {
        if !scheme.eq_ignore_ascii_case("http") {
            return Err(BuilderError::transport(format!(
                "SPANNER_EMULATOR_HOST must use http:// or no scheme, got scheme `{scheme}`"
            )));
        }
        if rest.starts_with('/') {
            return Err(BuilderError::transport(format!(
                "invalid SPANNER_EMULATOR_HOST `{raw}`: missing host"
            )));
        }
        format!("http://{}", rest.trim_end_matches('/'))
    } else {
        if trimmed.starts_with('/') {
            return Err(BuilderError::transport(format!(
                "invalid SPANNER_EMULATOR_HOST `{raw}`: missing host"
            )));
        }
        let host_port = trimmed.trim_end_matches('/');
        if host_port.is_empty() {
            return Err(BuilderError::transport(
                "SPANNER_EMULATOR_HOST cannot be empty",
            ));
        }
        format!("http://{host_port}")
    };

    if normalized.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(BuilderError::transport(format!(
            "invalid SPANNER_EMULATOR_HOST `{raw}`: contains whitespace"
        )));
    }

    let parsed = Url::parse(&normalized).map_err(|e| {
        BuilderError::transport(format!("invalid SPANNER_EMULATOR_HOST `{raw}`: {e}"))
    })?;
    if parsed.scheme() != "http"
        || !parsed.has_host()
        || parsed.host_str().is_none_or(str::is_empty)
        || parsed.path() != "/"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.port() == Some(0)
    {
        return Err(BuilderError::transport(format!(
            "invalid SPANNER_EMULATOR_HOST `{raw}`"
        )));
    }

    let uri: http::Uri = normalized.parse().map_err(|e| {
        BuilderError::transport(format!("invalid SPANNER_EMULATOR_HOST `{raw}`: {e}"))
    })?;
    if uri.authority().is_none() {
        return Err(BuilderError::transport(format!(
            "invalid SPANNER_EMULATOR_HOST `{raw}`: missing authority"
        )));
    }

    Ok(normalized)
}

fn normalize_admin_endpoint(endpoint: &str) -> Cow<'_, str> {
    let endpoint =
        endpoint.trim_matches(|character: char| character.is_whitespace() || character == '/');
    if endpoint.is_empty() {
        return Cow::Borrowed("");
    }
    if Url::parse(endpoint).is_ok_and(|url| url.has_host()) {
        return Cow::Borrowed(endpoint);
    }
    Cow::Owned(format!("http://{endpoint}"))
}

fn trim_configured_endpoint(config: &mut ClientConfig) {
    let Some(endpoint) = config.endpoint.as_mut() else {
        return;
    };
    let trimmed =
        endpoint.trim_matches(|character: char| character.is_whitespace() || character == '/');
    if trimmed.len() == endpoint.len() {
        return;
    }
    if endpoint.starts_with(trimmed) {
        endpoint.truncate(trimmed.len());
    } else {
        *endpoint = trimmed.to_string();
    }
}

fn detect_and_configure_emulator(config: &mut ClientConfig) -> ClientBuilderResult<bool> {
    detect_and_configure_emulator_with(config, env::var("SPANNER_EMULATOR_HOST"))
}

fn detect_and_configure_emulator_with(
    config: &mut ClientConfig,
    env_value: std::result::Result<String, env::VarError>,
) -> ClientBuilderResult<bool> {
    match env_value {
        Err(env::VarError::NotPresent) => {
            trim_configured_endpoint(config);
            Ok(false)
        }
        Err(env::VarError::NotUnicode(_)) => Err(BuilderError::transport(
            "SPANNER_EMULATOR_HOST contains invalid UTF-8",
        )),
        Ok(endpoint) => detect_and_configure_emulator_from_host(config, &endpoint),
    }
}

fn detect_and_configure_emulator_from_host(
    config: &mut ClientConfig,
    emulator_host: &str,
) -> ClientBuilderResult<bool> {
    let emulator_endpoint = parse_emulator_host(emulator_host)?;
    config.endpoint = Some(emulator_endpoint);
    // Unconditionally use anonymous credentials with no universe-domain affinity
    // so real tokens are never sent over plaintext HTTP and non-GDU environments work.
    config.cred = Some(anonymous::Builder::new().build());
    config.universe_domain = None;
    config.extensions.remove::<TlsConfig>();
    config
        .extensions
        .remove::<gaxi::grpc::tonic::transport::ClientTlsConfig>();
    Ok(true)
}

fn resolve_pool_config(
    config: &mut ClientConfig,
    is_emulator: bool,
) -> ClientBuilderResult<ChannelPoolConfig> {
    resolve_pool_config_with(
        config,
        is_emulator,
        || env::var("SPANNER_NUM_CHANNELS").ok(),
        || env::var("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL").ok(),
    )
}

fn extract_programmatic_pool_config(config: &mut ClientConfig) -> Option<ChannelPoolConfig> {
    if let Some(pool_config) = config.extensions.remove::<ChannelPoolConfig>() {
        return Some(Arc::unwrap_or_clone(pool_config));
    }
    if let Some(arc_config) = config.extensions.remove::<Arc<ChannelPoolConfig>>() {
        return Some(Arc::unwrap_or_clone(Arc::unwrap_or_clone(arc_config)));
    }
    if let Some(static_config) = config.extensions.remove::<StaticChannelPoolConfig>() {
        return Some(ChannelPoolConfig::Static(Arc::unwrap_or_clone(
            static_config,
        )));
    }
    if let Some(dynamic_config) = config.extensions.remove::<DynamicChannelPoolConfig>() {
        return Some(ChannelPoolConfig::Dynamic(Arc::unwrap_or_clone(
            dynamic_config,
        )));
    }
    None
}

fn resolve_pool_config_with(
    config: &mut ClientConfig,
    is_emulator: bool,
    num_channels_lookup: impl FnOnce() -> Option<String>,
    dynamic_pool_lookup: impl FnOnce() -> Option<String>,
) -> ClientBuilderResult<ChannelPoolConfig> {
    let programmatic = extract_programmatic_pool_config(config);

    let env_dynamic = dynamic_pool_lookup()
        .as_deref()
        .and_then(crate::env::parse_bool_env);

    let env_num_channels = match num_channels_lookup() {
        Some(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.parse::<usize>().map_err(BuilderError::transport)?)
            }
        }
        None => None,
    };

    let mut pool_config = match (env_dynamic, programmatic) {
        (Some(true), Some(ChannelPoolConfig::Dynamic(dynamic_config))) => {
            ChannelPoolConfig::Dynamic(dynamic_config)
        }
        (Some(true), _) => ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
        (Some(false), Some(ChannelPoolConfig::Static(static_config))) => {
            ChannelPoolConfig::Static(static_config)
        }
        (Some(false), _) => {
            if is_emulator {
                ChannelPoolConfig::Static(StaticChannelPoolConfig::new(1))
            } else {
                ChannelPoolConfig::Static(StaticChannelPoolConfig::default())
            }
        }
        (None, Some(programmatic_config)) => programmatic_config,
        (None, None) => {
            if is_emulator {
                ChannelPoolConfig::Static(StaticChannelPoolConfig::new(1))
            } else {
                ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default())
            }
        }
    };

    if let Some(channels) = env_num_channels {
        match &mut pool_config {
            ChannelPoolConfig::Static(static_config) => {
                static_config.num_channels = channels;
            }
            ChannelPoolConfig::Dynamic(dynamic_config) => {
                dynamic_config.initial_channels = channels;
                dynamic_config.min_channels = channels;
                if channels <= crate::channel_pool::MAX_SUPPORTED_CHANNELS
                    && dynamic_config.max_channels < channels
                {
                    dynamic_config.max_channels = channels;
                }
            }
        }
    }

    pool_config.validate().map_err(BuilderError::transport)?;
    Ok(pool_config)
}

async fn create_channel_pool(
    config: &ClientConfig,
    pool_config: ChannelPoolConfig,
) -> ClientBuilderResult<ChannelPool> {
    let num_initial = match &pool_config {
        ChannelPoolConfig::Static(static_config) => static_config.num_channels,
        ChannelPoolConfig::Dynamic(dynamic_config) => dynamic_config.initial_channels,
    };

    let mut join_set = JoinSet::new();
    for index in 0..num_initial {
        let config_clone = config.clone();
        join_set.spawn(async move { Channel::create(config_clone, index + 1).await });
    }

    let mut channels = Vec::with_capacity(num_initial);
    while let Some(join_result) = join_set.join_next().await {
        let channel_result = join_result.map_err(BuilderError::transport)?;
        channels.push(channel_result?);
    }
    channels.sort_by_key(|channel| channel.channel_id);

    let pool = match pool_config {
        ChannelPoolConfig::Static(static_config) => {
            ChannelPool::new_static(channels, static_config, config.clone())
        }
        ChannelPoolConfig::Dynamic(dynamic_config) => {
            ChannelPool::new_dynamic(channels, dynamic_config, config.clone())
        }
    };
    Ok(pool)
}

#[cfg(feature = "unstable-metrics")]
fn extract_metrics_config(extensions: &Extensions) -> (Option<bool>, Option<SharedMeterProvider>) {
    let export_builtin_metrics_to_custom_provider = extensions
        .get::<ExportBuiltinMetricsToCustomProvider>()
        .map(|config| config.0);
    let meter_provider = extensions
        .get::<SharedMeterProvider>()
        .cloned()
        .or_else(|| {
            extensions
                .get::<Arc<dyn MeterProvider + Send + Sync>>()
                .map(|provider| SharedMeterProvider::from(Arc::clone(provider)))
        });
    (export_builtin_metrics_to_custom_provider, meter_provider)
}

#[cfg(all(feature = "_internal-metrics", not(feature = "unstable-metrics")))]
fn extract_metrics_config(_extensions: &Extensions) -> (Option<bool>, Option<SharedMeterProvider>) {
    (None, None)
}

macro_rules! define_idempotent_rpc {
    ($method:ident, $request_type:ty, $response_type:ty, $canonical_name:expr) => {
        pub(crate) async fn $method(
            &self,
            request: $request_type,
            options: RequestOptions,
            channel: &Channel,
            o11y: &Arc<Observability>,
        ) -> Result<$response_type> {
            let options = self.attach_request_id(options, channel.channel_id);
            #[cfg(feature = "_internal-metrics")]
            let options = options.insert_extension(Arc::clone(o11y));
            o11y.trace_operation(
                $canonical_name,
                channel
                    .inner
                    .$method()
                    .with_request(request)
                    .with_options(apply_request_defaults(options))
                    .send(),
            )
            .await
        }
    };
}

fn apply_request_defaults(mut options: crate::RequestOptions) -> crate::RequestOptions {
    if options.idempotent().is_none() {
        options.set_idempotency(true);
    }
    if options.retry_policy().is_none() {
        options.set_retry_policy(crate::retry_policy::SpannerRetryPolicy::new());
    }
    options
}

/// Default capacity allocated for HTTP request headers across Cloud Spanner RPCs.
///
/// Accommodates `google-cloud-resource-prefix`, `x-goog-spanner-route-to-leader`,
/// `x-goog-spanner-request-id`, and potential caller-specified custom headers without
/// triggering internal hash table reallocations.
pub(crate) const DEFAULT_REQUEST_HEADERS_CAPACITY: usize = 4;

static ROUTE_TO_LEADER_HEADER: HeaderName =
    HeaderName::from_static("x-goog-spanner-route-to-leader");
static ROUTE_TO_LEADER_VALUE: HeaderValue = HeaderValue::from_static("true");

pub(crate) fn amend_request_options_for_lar(
    leader_aware_routing_enabled: bool,
    mut options: GaxRequestOptions,
) -> GaxRequestOptions {
    if !leader_aware_routing_enabled {
        return options;
    }

    if let Some(headers) = options.get_extension_mut::<HeaderMap>() {
        match headers.entry(&ROUTE_TO_LEADER_HEADER) {
            Entry::Vacant(entry) => {
                entry.insert(ROUTE_TO_LEADER_VALUE.clone());
            }
            Entry::Occupied(mut entry) => {
                if entry.get() != ROUTE_TO_LEADER_VALUE || entry.iter().nth(1).is_some() {
                    entry.insert(ROUTE_TO_LEADER_VALUE.clone());
                }
            }
        }
        return options;
    }

    let mut headers = HeaderMap::with_capacity(DEFAULT_REQUEST_HEADERS_CAPACITY);
    headers.insert(
        ROUTE_TO_LEADER_HEADER.clone(),
        ROUTE_TO_LEADER_VALUE.clone(),
    );
    options.insert_extension(headers)
}

fn map_emulator_admin_endpoint(endpoint: &str, is_emulator: bool) -> Cow<'_, str> {
    if !is_emulator {
        return Cow::Borrowed(
            endpoint.trim_matches(|character: char| character.is_whitespace() || character == '/'),
        );
    }
    let parsed = normalize_admin_endpoint(endpoint);
    if let Some(prefix) = parsed.strip_suffix(":9010") {
        return Cow::Owned(format!("{prefix}:9020"));
    }
    parsed
}

impl Spanner {
    /// Returns a builder for the `Spanner` client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let spanner = Spanner::builder().build().await?;
    ///
    /// let db_client = spanner
    ///     .database_client("projects/my-project/instances/my-instance/databases/my-db")
    ///     .build()
    ///     .await?;
    ///
    /// let tx = db_client.single_use().build();
    /// let mut rs = tx.execute_query("SELECT 1").await?;
    ///
    /// while let Some(row) = rs.next().await {
    ///     let row = row?;
    ///     let val: i64 = row.get(0)?;
    ///     assert_eq!(val, 1);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The returned builder is pre-configured with standard defaults. When the
    /// `SPANNER_EMULATOR_HOST` environment variable is set, the builder routes
    /// requests to the emulator, unconditionally configures anonymous credentials
    /// (bypassing universe-domain validation), and takes higher precedence than
    /// programmatic `with_endpoint()`, `with_credentials()`,
    /// `with_universe_domain()`, and `with_omni_tls()` settings. If
    /// `SPANNER_EMULATOR_HOST` is set to an empty, malformed, or non-`http://`
    /// value, `build()` returns an error.
    pub fn builder() -> ClientBuilder {
        new_builder(Factory)
    }

    /// Returns a builder for the [DatabaseAdmin] client.
    ///
    /// This builder is automatically pre-configured with the same endpoints, credentials,
    /// and routing configurations as this `Spanner` instance.
    /// If configured to use the Emulator (via `SPANNER_EMULATOR_HOST`), it maps the gRPC endpoint port
    /// (`9010`) to the REST admin port (`9020`) and configures anonymous credentials.
    pub fn database_admin_builder(&self) -> DatabaseAdminBuilder {
        self.configure_admin_builder(DatabaseAdmin::builder())
    }

    /// Returns a builder for the [InstanceAdmin] client.
    ///
    /// This builder is automatically pre-configured with the same endpoints, credentials,
    /// and routing configurations as this `Spanner` instance.
    /// If configured to use the Emulator (via `SPANNER_EMULATOR_HOST`), it maps the gRPC endpoint port
    /// (`9010`) to the REST admin port (`9020`) and configures anonymous credentials.
    pub fn instance_admin_builder(&self) -> InstanceAdminBuilder {
        self.configure_admin_builder(InstanceAdmin::builder())
    }

    fn configure_admin_builder<F, C>(
        &self,
        mut builder: GaxClientBuilder<F, C>,
    ) -> GaxClientBuilder<F, C>
    where
        C: Clone + From<Credentials>,
    {
        if let Some(ref endpoint) = self.inner.config.endpoint {
            let ep = map_emulator_admin_endpoint(endpoint, self.is_emulator());
            builder = builder.with_endpoint(ep);
        }
        if let Some(ref cred) = self.inner.config.cred {
            builder = builder.with_credentials(cred.clone());
        }
        if let Some(ref ud) = self.inner.config.universe_domain {
            builder = builder.with_universe_domain(ud.clone());
        }
        builder
    }

    /// Returns a new [DatabaseClientBuilder](crate::database_client::DatabaseClientBuilder) for
    /// interacting with a specific database.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # async fn sample() -> anyhow::Result<()> {
    ///     let spanner = Spanner::builder().build().await?;
    ///     let database_client = spanner
    ///         .database_client("projects/my-project/instances/my-instance/databases/my-db")
    ///         .build()
    ///         .await?;
    ///     # Ok(())
    /// # }
    /// ```
    ///
    /// The returned `DatabaseClient` is intended to be a long-lived object and should be reused
    /// for all operations on the database.
    pub fn database_client(
        &self,
        database: impl Into<String>,
    ) -> crate::builder::DatabaseClientBuilder {
        crate::builder::DatabaseClientBuilder::new(self.clone(), database.into())
    }

    /// Returns the number of currently active channels in the client's channel pool.
    #[cfg(test)]
    pub(crate) fn active_channel_count(&self) -> usize {
        self.inner.channel_pool.active_channel_count()
    }

    /// Creates a new client from the provided stub.
    ///
    /// The most common case for calling this function is in tests mocking the
    /// client's behavior. Server-streaming RPCs (such as streaming queries, reads,
    /// and batch writes) are dispatched to the corresponding streaming methods
    /// on the provided stub.
    pub fn from_stub<T>(stub: impl Into<Arc<T>>) -> Self
    where
        T: SpannerStub + 'static,
    {
        // This method is primarily for testing and uses stub-based dispatch for RPCs.
        // For production use, prefer `Spanner::builder().build()`.
        let channel = Channel {
            inner: GapicSpanner::from_stub(stub),
            grpc_client: None,
            channel_id: 1,
        };
        let channel_pool = ChannelPool::new_static(
            vec![channel],
            StaticChannelPoolConfig::new(1),
            ClientConfig::default(),
        );
        Self {
            inner: Arc::new(SpannerInner {
                channel_pool,
                config: ClientConfig::default(),
                is_emulator: false,
                is_stub: true,
                instance_type: InstanceType::Cloud,
                request_id_creator: RequestIdCreator::new(),
                #[cfg(feature = "builtin-metrics")]
                export_builtin_metrics_to_cloud_monitoring: None,
                #[cfg(feature = "_internal-metrics")]
                export_builtin_metrics_to_custom_provider: None,
                #[cfg(feature = "_internal-metrics")]
                meter_provider: None,
            }),
        }
    }

    pub(crate) fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    #[cfg(feature = "builtin-metrics")]
    pub(crate) fn export_builtin_metrics_to_cloud_monitoring(&self) -> Option<bool> {
        self.inner.export_builtin_metrics_to_cloud_monitoring
    }

    #[cfg(all(feature = "_internal-metrics", not(feature = "builtin-metrics")))]
    pub(crate) fn export_builtin_metrics_to_cloud_monitoring(&self) -> Option<bool> {
        None
    }

    #[cfg(feature = "_internal-metrics")]
    pub(crate) fn export_builtin_metrics_to_custom_provider(&self) -> Option<bool> {
        self.inner.export_builtin_metrics_to_custom_provider
    }

    #[cfg(feature = "_internal-metrics")]
    pub(crate) fn meter_provider(&self) -> Option<SharedMeterProvider> {
        self.inner.meter_provider.clone()
    }

    pub(crate) fn is_emulator(&self) -> bool {
        self.inner.is_emulator
    }

    pub(crate) fn is_stub(&self) -> bool {
        self.inner.is_stub
    }

    pub(crate) fn instance_type(&self) -> InstanceType {
        self.inner.instance_type
    }

    #[cfg(test)]
    pub(crate) fn channel_pool(&self) -> &ChannelPool {
        &self.inner.channel_pool
    }

    /// Returns the default primary channel from the pool.
    ///
    /// Used in production to seed Location-Aware Routing (LAR) with a default
    /// fallback server connection before dynamic node routing is resolved, as well
    /// as in test stubs to access the underlying gRPC client.
    pub(crate) fn default_channel(&self) -> Option<Channel> {
        self.inner.channel_pool.default_channel()
    }

    pub(crate) fn pick_channel(&self) -> ChannelLease {
        self.inner
            .channel_pool
            .pick_channel()
            .expect("channel pool must have active channels")
    }

    pub(crate) fn pick_channel_for_target(&self, target: &ChannelTarget<'_>) -> ChannelLease {
        self.inner
            .channel_pool
            .pick_channel_for_target(target)
            .expect("channel pool must have active channels")
    }

    /// Sets the multiplexed session name used for scale-up channel priming.
    pub(crate) fn set_prime_session(&self, session_name: String) {
        self.inner.channel_pool.set_prime_session(session_name);
    }

    pub(crate) fn attach_request_id(
        &self,
        mut options: RequestOptions,
        channel_id: usize,
    ) -> RequestOptions {
        if let Some(headers) = options.get_extension_mut::<HeaderMap>() {
            if let Entry::Vacant(entry) = headers.entry(&REQUEST_ID_HEADER) {
                entry.insert(self.inner.request_id_creator.next_header_value(channel_id));
            }
            return options;
        }

        let header_value = self.inner.request_id_creator.next_header_value(channel_id);
        let mut headers = HeaderMap::with_capacity(DEFAULT_REQUEST_HEADERS_CAPACITY);
        headers.insert(REQUEST_ID_HEADER.clone(), header_value);
        options.insert_extension(headers)
    }

    define_idempotent_rpc!(
        create_session,
        CreateSessionRequest,
        Session,
        "google.spanner.v1.Spanner/CreateSession"
    );
    define_idempotent_rpc!(
        execute_sql,
        ExecuteSqlRequest,
        crate::model::ResultSet,
        "google.spanner.v1.Spanner/ExecuteSql"
    );
    define_idempotent_rpc!(
        execute_batch_dml,
        ExecuteBatchDmlRequest,
        ExecuteBatchDmlResponse,
        "google.spanner.v1.Spanner/ExecuteBatchDml"
    );
    define_idempotent_rpc!(
        begin_transaction,
        BeginTransactionRequest,
        Transaction,
        "google.spanner.v1.Spanner/BeginTransaction"
    );
    define_idempotent_rpc!(
        commit,
        CommitRequest,
        CommitResponse,
        "google.spanner.v1.Spanner/Commit"
    );
    define_idempotent_rpc!(
        rollback,
        RollbackRequest,
        (),
        "google.spanner.v1.Spanner/Rollback"
    );
    define_idempotent_rpc!(
        partition_query,
        PartitionQueryRequest,
        PartitionResponse,
        "google.spanner.v1.Spanner/PartitionQuery"
    );
    define_idempotent_rpc!(
        partition_read,
        PartitionReadRequest,
        PartitionResponse,
        "google.spanner.v1.Spanner/PartitionRead"
    );

    /// Executes an SQL statement, returning a stream of results.
    ///
    /// This is a custom streaming implementation over the underlying Spanner transport
    /// or stub client, since streaming responses are not yet auto-generated here.
    pub(crate) fn execute_streaming_sql(
        &self,
        request: ExecuteSqlRequest,
        options: RequestOptions,
        channel: &Channel,
    ) -> builder::ExecuteStreamingSql {
        builder::ExecuteStreamingSql::new(channel)
            .with_request(request)
            .with_options(self.attach_request_id(options, channel.channel_id))
    }

    /// Reads rows from the database, returning a stream of results.
    ///
    /// This is a custom streaming implementation over the underlying Spanner transport
    /// or stub client, since streaming responses are not yet auto-generated here.
    pub(crate) fn streaming_read(
        &self,
        request: ReadRequest,
        options: RequestOptions,
        channel: &Channel,
    ) -> builder::StreamingRead {
        builder::StreamingRead::new(channel)
            .with_request(request)
            .with_options(self.attach_request_id(options, channel.channel_id))
    }

    pub(crate) fn batch_write(
        &self,
        request: BatchWriteRequest,
        options: RequestOptions,
        channel: &Channel,
    ) -> builder::BatchWrite {
        builder::BatchWrite::new(channel)
            .with_request(request)
            .with_options(self.attach_request_id(options, channel.channel_id))
    }

    pub(crate) fn fetch_cache_update(
        &self,
        request: FetchCacheUpdateRequest,
        options: RequestOptions,
        channel: &Channel,
    ) -> builder::FetchCacheUpdate {
        builder::FetchCacheUpdate::new(channel)
            .with_request(request)
            .with_options(self.attach_request_id(options, channel.channel_id))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Channel {
    pub(crate) inner: GapicSpanner,
    pub(crate) grpc_client: Option<Arc<GrpcClient>>,
    pub(crate) channel_id: usize,
}

impl Channel {
    pub(crate) async fn create(
        config: ClientConfig,
        channel_id: usize,
    ) -> crate::ClientBuilderResult<Self> {
        let tracing_enabled = gaxi::options::tracing_enabled(&config);
        let mut transport =
            crate::generated::gapic_dataplane::transport::Spanner::new(config).await?;
        let request_id_interceptor: Arc<dyn AttemptInterceptor> =
            Arc::new(SpannerRequestIdInterceptor);

        #[cfg(feature = "_internal-metrics")]
        let interceptor: Arc<dyn AttemptInterceptor> = Arc::new(vec![
            request_id_interceptor,
            Arc::new(SpannerMetricsInterceptor),
        ]);

        #[cfg(not(feature = "_internal-metrics"))]
        let interceptor: Arc<dyn AttemptInterceptor> = request_id_interceptor;

        transport.inner.set_attempt_interceptor(interceptor);
        let grpc_client = Arc::new(transport.inner.clone());

        let inner = if tracing_enabled {
            GapicSpanner::from_stub(crate::generated::gapic_dataplane::tracing::Spanner::new(
                transport,
            ))
        } else {
            GapicSpanner::from_stub(transport)
        };
        Ok(Self {
            inner,
            grpc_client: Some(grpc_client),
            channel_id,
        })
    }
}

#[cfg(test)]
impl Spanner {
    pub(crate) fn set_emulator_for_test(&mut self, is_emulator: bool) {
        Arc::get_mut(&mut self.inner)
            .expect("Spanner must not be shared when overriding emulator mode for test")
            .is_emulator = is_emulator;
    }
}

#[cfg(test)]
impl Channel {
    pub(crate) fn new_for_test<T>(stub: T) -> Self
    where
        T: crate::generated::gapic_dataplane::stub::Spanner + 'static,
    {
        Self {
            inner: GapicSpanner::from_stub(stub),
            grpc_client: None,
            channel_id: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel_pool::TransactionAffinity;
    use crate::model::CreateSessionRequest;
    use crate::read::ReadRequest;
    use crate::result_set::tests::adapt;
    use crate::statement::Statement;
    use gaxi::grpc::tonic::MetadataMap;
    use gaxi::grpc::tonic::{Code as GrpcCode, Response, Status};
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_gax::backoff_policy::BackoffPolicy;
    use google_cloud_gax::error::rpc::Code;
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_test_macros::tokio_test_no_panics;
    use serial_test::serial;
    use spanner_grpc_mock::google::rpc as mock_rpc;
    use spanner_grpc_mock::google::spanner::v1 as mock_v1;
    use spanner_grpc_mock::google::spanner::v1::CommitResponse;
    use spanner_grpc_mock::google::spanner::v1::ResultSet;
    use spanner_grpc_mock::google::spanner::v1::ResultSetStats;
    use spanner_grpc_mock::google::spanner::v1::Session;
    use spanner_grpc_mock::google::spanner::v1::result_set_stats::RowCount;
    use spanner_grpc_mock::{MockSpanner, start};
    use static_assertions::{assert_impl_all, assert_not_impl_any};
    use std::fmt::Debug;
    use std::mem::size_of;
    use std::panic::{RefUnwindSafe, UnwindSafe};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    #[test]
    fn spanner_is_pointer_sized() {
        assert_eq!(
            size_of::<Spanner>(),
            size_of::<usize>(),
            "Spanner should stay a single Arc pointer"
        );
    }

    mockall::mock! {
        #[derive(Debug)]
        BackoffPolicy {}
        impl BackoffPolicy for BackoffPolicy {
            fn on_failure(&self, state: &RetryState) -> Duration;
        }
    }

    #[test]
    fn auto_traits() {
        assert_impl_all!(Spanner: Debug, Clone, Send, Sync);
        assert_not_impl_any!(Spanner: RefUnwindSafe, UnwindSafe);
        assert_impl_all!(Factory: Debug, Clone, Copy, Default, PartialEq, Eq, Send, Sync);
        assert_impl_all!(ClientBuilder: Debug, Clone);
    }

    #[tokio_test_no_panics]
    #[serial]
    async fn channel_pool_default_size() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let expected_channels = if client.is_emulator() { 1 } else { 4 };
        assert_eq!(client.active_channel_count(), expected_channels);
    }

    #[test]
    fn test_map_emulator_admin_endpoint() {
        // 1. Test normal endpoint without emulator (should remain unchanged)
        assert_eq!(
            map_emulator_admin_endpoint("https://spanner.googleapis.com", false),
            "https://spanner.googleapis.com"
        );

        // 2. Test emulator endpoint mapping (9010 -> 9020)
        assert_eq!(
            map_emulator_admin_endpoint("http://localhost:9010", true),
            "http://localhost:9020"
        );

        // 3. Test emulator endpoint with trailing slash (should be trimmed and mapped)
        assert_eq!(
            map_emulator_admin_endpoint("http://127.0.0.1:9010/", true),
            "http://127.0.0.1:9020"
        );

        // 4. Test emulator endpoint without is_emulator active (should remain unchanged)
        assert_eq!(
            map_emulator_admin_endpoint("http://localhost:9010", false),
            "http://localhost:9010"
        );

        // 5. Test emulator endpoint with whitespace (should be trimmed and mapped)
        assert_eq!(
            map_emulator_admin_endpoint("  http://127.0.0.1:9010/  ", true),
            "http://127.0.0.1:9020"
        );
    }

    #[tokio_test_no_panics]
    async fn test_create_session() {
        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();
        mock.expect_create_session().once().returning(|_| {
            Ok(gaxi::grpc::tonic::Response::new(mock_v1::Session {
                name:
                    "projects/test-project/instances/test-instance/databases/test-db/sessions/123"
                        .to_string(),
                ..Default::default()
            }))
        });

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        // 3. Configure Client to use mock endpoint
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        // 4. Call CreateSession
        let mut req = CreateSessionRequest::new();
        req.database =
            "projects/test-project/instances/test-instance/databases/test-db".to_string();

        let session = client
            .pick_channel()
            .inner
            .create_session()
            .with_request(req)
            .send()
            .await
            .expect("Failed to call create_session");

        // 5. Verify Response
        assert_eq!(
            session.name,
            "projects/test-project/instances/test-instance/databases/test-db/sessions/123"
        );
    }

    #[tokio_test_no_panics]
    async fn test_create_session_retry() {
        use google_cloud_gax::options::RequestOptionsBuilder;
        use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt};

        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();
        mock.expect_create_session()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                Err(gaxi::grpc::tonic::Status::unavailable(
                    "server is unavailable",
                ))
            });
        mock.expect_create_session().once().in_sequence(&mut seq).returning(|_| {
            Ok(gaxi::grpc::tonic::Response::new(mock_v1::Session {
                name: "projects/test-project/instances/test-instance/databases/test-db/sessions/456".to_string(),
                ..Default::default()
            }))
        });

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        // 3. Configure Client to use mock endpoint
        // NOTE: Default retry policy is assigned automatically for GAPIC methods.
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        // 4. Call CreateSession with intentional retry configurations
        let mut req = CreateSessionRequest::new();
        req.database =
            "projects/test-project/instances/test-instance/databases/test-db".to_string();

        let session = client
            .pick_channel()
            .inner
            .create_session()
            .with_request(req)
            .with_idempotency(true)
            .with_retry_policy(Aip194Strict.with_attempt_limit(3))
            .send()
            .await
            .expect("Failed to call create_session");

        // 5. Verify Response
        assert_eq!(
            session.name,
            "projects/test-project/instances/test-instance/databases/test-db/sessions/456"
        );
    }

    #[tokio_test_no_panics]
    async fn test_create_session_transport_retry() {
        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();
        mock.expect_create_session()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                let mut status = Status::unavailable("connection reset");
                let mut headers = std::mem::take(status.metadata_mut()).into_headers();
                headers.insert("content-type", http::HeaderValue::from_static("text/html"));
                *status.metadata_mut() = MetadataMap::from_headers(headers);
                Err(status)
            });
        mock.expect_create_session()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                Ok(gaxi::grpc::tonic::Response::new(mock_v1::Session {
                    name: "projects/test-project/instances/test-instance/databases/test-db/sessions/789".to_string(),
                    ..Default::default()
                }))
            });

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        // 3. Configure Client to use mock endpoint
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        // 4. Call CreateSession
        let mut req = CreateSessionRequest::new();
        req.database =
            "projects/test-project/instances/test-instance/databases/test-db".to_string();

        let session = client
            .create_session(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call create_session after transport error retry");

        // 5. Verify Response
        assert_eq!(
            session.name,
            "projects/test-project/instances/test-instance/databases/test-db/sessions/789",
            "Expected session name to match the second successful response after transport retry"
        );
    }

    #[tokio_test_no_panics]
    async fn test_execute_sql() {
        use crate::model::ExecuteSqlRequest;

        let mut mock = MockSpanner::new();
        mock.expect_execute_sql().once().returning(|_| {
            Ok(gaxi::grpc::tonic::Response::new(mock_v1::ResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    row_type: Some(mock_v1::StructType { fields: vec![] }),
                    transaction: None,
                    undeclared_parameters: None,
                }),
                rows: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
            }))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = ExecuteSqlRequest::new();
        req.sql = "SELECT 1".to_string();

        let result_set = client
            .execute_sql(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call execute_sql");
        assert!(result_set.metadata.is_some());
    }

    #[tokio_test_no_panics]
    async fn test_execute_batch_dml() {
        use crate::model::ExecuteBatchDmlRequest;

        let mut mock = MockSpanner::new();
        mock.expect_execute_batch_dml().once().returning(|_| {
            Ok(gaxi::grpc::tonic::Response::new(
                mock_v1::ExecuteBatchDmlResponse {
                    result_sets: vec![],
                    status: Some(mock_rpc::Status {
                        code: 0,
                        message: "OK".to_string(),
                        details: vec![],
                    }),
                    precommit_token: None,
                },
            ))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = ExecuteBatchDmlRequest::new();
        req.session = "test_session".to_string();

        let response = client
            .execute_batch_dml(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call execute_batch_dml");
        assert!(response.status.is_some());
    }

    #[tokio_test_no_panics]
    async fn test_begin_transaction() {
        use crate::model::BeginTransactionRequest;

        let mut mock = MockSpanner::new();
        mock.expect_begin_transaction().once().returning(|_| {
            Ok(gaxi::grpc::tonic::Response::new(mock_v1::Transaction {
                id: vec![1, 2, 3],
                read_timestamp: None,
                precommit_token: None,
                ..Default::default()
            }))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = BeginTransactionRequest::new();
        req.session = "test_session".to_string();

        let tx = client
            .begin_transaction(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call begin_transaction");
        assert_eq!(tx.id, vec![1, 2, 3]);
    }

    #[tokio_test_no_panics]
    async fn test_commit() {
        use crate::model::CommitRequest;

        let mut mock = MockSpanner::new();
        mock.expect_commit().once().returning(|_| {
            Ok(gaxi::grpc::tonic::Response::new(mock_v1::CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 12345,
                    nanos: 0,
                }),
                commit_stats: None,
                multiplexed_session_retry: None,
                snapshot_timestamp: None,
                ..Default::default()
            }))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = CommitRequest::new();
        req.session = "test_session".to_string();

        let response = client
            .commit(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call commit");
        assert!(response.commit_timestamp.is_some());
    }

    #[tokio_test_no_panics]
    async fn test_rollback() {
        use crate::model::RollbackRequest;

        let mut mock = MockSpanner::new();
        mock.expect_rollback()
            .once()
            .returning(|_| Ok(gaxi::grpc::tonic::Response::new(())));

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = RollbackRequest::new();
        req.session = "test_session".to_string();

        client
            .rollback(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call rollback");
    }

    #[tokio_test_no_panics]
    async fn test_execute_streaming_sql() {
        use crate::model::ExecuteSqlRequest;

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().once().returning(|_| {
            let result_set = mock_v1::PartialResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    row_type: Some(mock_v1::StructType { fields: vec![] }),
                    transaction: None,
                    undeclared_parameters: None,
                }),
                values: vec![],
                chunked_value: false,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: false,
            };
            Ok(gaxi::grpc::tonic::Response::new(adapt([Ok(result_set)])))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = ExecuteSqlRequest::new();
        req.sql = "SELECT 1".to_string();

        let mut stream = client
            .execute_streaming_sql(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
            )
            .send()
            .await
            .expect("Failed to call execute_streaming_sql");

        let result = stream.next_message().await;
        assert!(result.is_some());
        assert!(result.unwrap().is_ok());
    }

    #[tokio_test_no_panics]
    async fn test_streaming_read() {
        use crate::model::ReadRequest;

        let mut mock = MockSpanner::new();
        mock.expect_streaming_read().once().returning(|_| {
            let result_set = mock_v1::PartialResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    row_type: Some(mock_v1::StructType { fields: vec![] }),
                    transaction: None,
                    undeclared_parameters: None,
                }),
                values: vec![],
                chunked_value: false,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: false,
            };
            Ok(gaxi::grpc::tonic::Response::from(adapt([Ok(result_set)])))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = ReadRequest::new();
        req.table = "test_table".to_string();
        req.columns = vec!["col1".to_string()];

        let mut stream = client
            .streaming_read(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
            )
            .send()
            .await
            .expect("Failed to call streaming_read");

        let result = stream.next_message().await;
        assert!(result.is_some());
        assert!(result.unwrap().is_ok());
    }

    #[tokio_test_no_panics]
    async fn test_batch_write() {
        use crate::model::BatchWriteRequest;

        let mut mock = MockSpanner::new();
        mock.expect_batch_write().once().returning(|_| {
            let response = mock_v1::BatchWriteResponse {
                indexes: vec![],
                status: None,
                commit_timestamp: None,
            };
            Ok(gaxi::grpc::tonic::Response::from(adapt([Ok(response)])))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = BatchWriteRequest::new();
        req.session = "test_session".to_string();

        let mut stream = client
            .batch_write(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
            )
            .send()
            .await
            .expect("Failed to call batch_write");

        let result = stream.next_message().await;
        assert!(result.is_some());
        assert!(result.unwrap().is_ok());
    }

    #[tokio_test_no_panics]
    async fn test_execute_streaming_sql_error() {
        use crate::model::ExecuteSqlRequest;

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().once().returning(|_| {
            let stream = adapt([Err(gaxi::grpc::tonic::Status::internal(
                "unexpected internal error",
            ))]);
            Ok(gaxi::grpc::tonic::Response::from(stream))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let mut req = ExecuteSqlRequest::new();
        req.sql = "SELECT 1".to_string();

        let mut stream = client
            .execute_streaming_sql(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
            )
            .send()
            .await
            .expect("Failed to call execute_streaming_sql");

        let result = stream.next_message().await;
        assert!(result.is_some());
        let err = result.unwrap().expect_err("expected error");
        assert_eq!(
            err.status().unwrap().code,
            google_cloud_gax::error::rpc::Code::Internal
        );
    }

    #[tokio_test_no_panics]
    async fn default_retry_respected() -> anyhow::Result<()> {
        use crate::model::CreateSessionRequest;

        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();
        mock.expect_create_session()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| Err(Status::unavailable("server is unavailable")));
        mock.expect_create_session().once().in_sequence(&mut seq).returning(|_| {
            Ok(Response::new(Session {
                name: "projects/test-project/instances/test-instance/databases/test-db/sessions/456".to_string(),
                ..Default::default()
            }))
        });

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock).await?;

        // 3. Configure Client
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        // 4. Call CreateSession using the hand-written wrapper
        let mut req = CreateSessionRequest::new();
        req.database =
            "projects/test-project/instances/test-instance/databases/test-db".to_string();

        let session = client
            .create_session(
                req,
                crate::RequestOptions::default(),
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await
            .expect("Failed to call create_session");

        // 5. Verify Response
        assert_eq!(
            session.name,
            "projects/test-project/instances/test-instance/databases/test-db/sessions/456"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn override_idempotency_to_false() -> anyhow::Result<()> {
        use crate::model::CreateSessionRequest;

        // 1. Setup Mock Server to fail with UNAVAILABLE
        let mut mock = MockSpanner::new();
        mock.expect_create_session()
            .once()
            .returning(|_| Err(Status::unavailable("server is unavailable")));

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock).await?;

        // 3. Configure Client
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        // 4. Call CreateSession with explicit idempotency = false
        let mut req = CreateSessionRequest::new();
        req.database =
            "projects/test-project/instances/test-instance/databases/test-db".to_string();

        let mut options = crate::RequestOptions::default();
        options.set_idempotency(false);

        let result = client
            .create_session(
                req,
                options,
                &client.pick_channel(),
                &Observability::disabled_arc(),
            )
            .await;

        // 5. Verify that it failed and did not retry
        assert!(result.is_err(), "Expected error, got {:?}", result);
        let err = result.unwrap_err();
        assert_eq!(err.status().map(|s| s.code), Some(Code::Unavailable));

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn timeout_respected() -> anyhow::Result<()> {
        use crate::batch_dml::BatchDml;
        use std::time::Duration;

        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
                ..Default::default()
            }))
        });

        mock.expect_begin_transaction().returning(|_| {
            Ok(Response::new(mock_v1::Transaction {
                id: vec![42],
                ..Default::default()
            }))
        });

        mock.expect_execute_streaming_sql().once().returning(|req| {
            let metadata = req.metadata();
            let timeout = metadata.get("grpc-timeout");
            assert!(
                timeout.is_some(),
                "grpc-timeout header should be present for query"
            );

            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let metadata = mock_v1::ResultSetMetadata {
                transaction: Some(mock_v1::Transaction {
                    id: vec![42],
                    ..Default::default()
                }),
                ..Default::default()
            };
            let prs = mock_v1::PartialResultSet {
                metadata: Some(metadata),
                ..Default::default()
            };
            tx.try_send(Ok(prs)).unwrap();
            Ok(Response::new(rx))
        });

        mock.expect_streaming_read().once().returning(|req| {
            let metadata = req.metadata();
            let timeout = metadata.get("grpc-timeout");
            assert!(
                timeout.is_some(),
                "grpc-timeout header should be present for read"
            );

            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let metadata = mock_v1::ResultSetMetadata {
                transaction: None,
                ..Default::default()
            };
            let prs = mock_v1::PartialResultSet {
                metadata: Some(metadata),
                ..Default::default()
            };
            tx.try_send(Ok(prs)).unwrap();
            Ok(Response::new(rx))
        });

        mock.expect_execute_sql().once().returning(|req| {
            let metadata = req.metadata();
            let timeout = metadata.get("grpc-timeout");
            assert!(
                timeout.is_some(),
                "grpc-timeout header should be present for single DML"
            );

            Ok(Response::new(mock_v1::ResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    transaction: Some(mock_v1::Transaction {
                        id: vec![42],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                stats: Some(mock_v1::ResultSetStats {
                    row_count: Some(mock_v1::result_set_stats::RowCount::RowCountExact(1)),
                    ..Default::default()
                }),
                ..Default::default()
            }))
        });

        mock.expect_execute_batch_dml().once().returning(|req| {
            let metadata = req.metadata();
            let timeout = metadata.get("grpc-timeout");
            assert!(
                timeout.is_some(),
                "grpc-timeout header should be present for batch dml"
            );

            Ok(Response::new(mock_v1::ExecuteBatchDmlResponse {
                result_sets: vec![mock_v1::ResultSet {
                    stats: Some(mock_v1::ResultSetStats {
                        row_count: Some(mock_v1::result_set_stats::RowCount::RowCountExact(1)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }))
        });

        mock.expect_commit().returning(|_| {
            Ok(Response::new(mock_v1::CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 1234,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock).await?;

        // 3. Configure Client
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db = client
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;
        let runner = db.read_write_transaction().build();

        // 4. Run transaction
        runner
            .run(async |tx| {
                // Query
                let stmt = Statement::builder("SELECT 1")
                    .with_attempt_timeout(Duration::from_secs(10))
                    .build();
                let _rs = tx.execute_query(stmt).await?;

                // Read
                let req = ReadRequest::builder("Table", vec!["Col"])
                    .with_keys(crate::key::KeySet::all())
                    .with_attempt_timeout(Duration::from_secs(5))
                    .build();
                let _ = tx.execute_read(req).await?;

                // Single DML
                let dml = Statement::builder("UPDATE t SET c = 1")
                    .with_attempt_timeout(Duration::from_secs(7))
                    .build();
                let _ = tx.execute_update(dml).await?;

                // Batch DML
                let batch = BatchDml::builder()
                    .add_statement("UPDATE t SET c = 2")
                    .with_attempt_timeout(Duration::from_secs(8))
                    .build();
                let _ = tx.execute_batch_update(batch).await?;

                Ok(())
            })
            .await?;

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn retry_policy_respected() -> anyhow::Result<()> {
        use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt};

        // Extend the default retry policy to also retry on ResourceExhausted.
        let retry_policy = Aip194Strict.continue_on_too_many_requests();

        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
                ..Default::default()
            }))
        });

        mock.expect_begin_transaction().returning(|_| {
            Ok(Response::new(mock_v1::Transaction {
                id: vec![42],
                ..Default::default()
            }))
        });

        // Mock ExecuteSql to first return RESOURCE_EXHAUSTED and then succeed.
        let mut seq = mockall::Sequence::new();

        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| Err(Status::new(GrpcCode::ResourceExhausted, "quota exceeded")));

        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut seq)
            .returning(|_| {
                Ok(Response::new(mock_v1::ResultSet {
                    metadata: Some(mock_v1::ResultSetMetadata {
                        transaction: Some(mock_v1::Transaction {
                            id: vec![42],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    stats: Some(mock_v1::ResultSetStats {
                        row_count: Some(mock_v1::result_set_stats::RowCount::RowCountExact(1)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }))
            });

        mock.expect_commit().returning(|_| {
            Ok(Response::new(mock_v1::CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 1234,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });

        // 2. Start mock server
        let (address, _server) = start("0.0.0.0:0", mock).await?;

        // 3. Configure Client
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db = client
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;
        let runner = db.read_write_transaction().build();

        // 4. Call execute_update with custom retry and backoff
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .once()
            .returning(|_| Duration::from_nanos(1));

        let stmt = Statement::builder("UPDATE t SET c = 1")
            .with_retry_policy(retry_policy)
            .with_backoff_policy(mock_backoff)
            .build();

        let result = runner
            .run(async |tx| {
                let count = tx.execute_update(stmt.clone()).await?;
                Ok(count)
            })
            .await?;

        // 5. Verify success after retry
        assert_eq!(result.result, 1);

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn default_retry_policy_unary_rpc() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let mut sequence = mockall::Sequence::new();

        // 1. Unrelated INTERNAL error fails immediately and is not retried.
        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                Err(Status::new(
                    GrpcCode::Internal,
                    "Corrupted database page encountered on disk",
                ))
            });

        // 2. Transient INTERNAL RST_STREAM error on first attempt is retried.
        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                Err(Status::new(
                    GrpcCode::Internal,
                    "stream terminated by RST_STREAM",
                ))
            });

        // 3. Retried ExecuteSql unary call succeeds via default SpannerRetryPolicy.
        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                Ok(Response::new(mock_v1::ResultSet {
                    metadata: Some(mock_v1::ResultSetMetadata {
                        transaction: Some(mock_v1::Transaction {
                            id: vec![42],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    stats: Some(mock_v1::ResultSetStats {
                        row_count: Some(mock_v1::result_set_stats::RowCount::RowCountExact(1)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }))
            });

        mock.expect_commit().once().returning(|_| {
            Ok(Response::new(mock_v1::CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 1234,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let database = client
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;

        // Case 1: Unrelated internal error fails immediately without retry.
        let runner_unrelated = database.read_write_transaction().build();
        let error = runner_unrelated
            .run(async |transaction| {
                let count = transaction.execute_update("UPDATE t SET c = 1").await?;
                Ok(count)
            })
            .await
            .expect_err("expected unary RPC to fail immediately on unrelated internal error");
        assert!(
            error.to_string().contains("Corrupted database page"),
            "error should preserve original message: {error}"
        );

        // Case 2: Transient RST_STREAM error is retried via default retry policy and succeeds.
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .once()
            .returning(|_| Duration::from_nanos(1));

        let statement = Statement::builder("UPDATE t SET c = 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let runner_retry = database.read_write_transaction().build();
        let result = runner_retry
            .run(async |transaction| {
                let count = transaction.execute_update(statement.clone()).await?;
                Ok(count)
            })
            .await?;

        assert_eq!(
            result.result, 1,
            "expected update count of 1 after retrying transient internal error"
        );

        Ok(())
    }

    fn parse_timeout(metadata: &MetadataMap) -> u64 {
        let timeout = metadata
            .get("grpc-timeout")
            .expect("grpc-timeout header should be present");
        let timeout_str = timeout
            .to_str()
            .expect("grpc-timeout should be a valid string");
        if timeout_str.ends_with('u') {
            timeout_str
                .trim_end_matches('u')
                .parse()
                .expect("valid u64")
        } else if timeout_str.ends_with('m') {
            timeout_str
                .trim_end_matches('m')
                .parse::<u64>()
                .expect("valid u64")
                * 1000
        } else if timeout_str.ends_with('n') {
            timeout_str
                .trim_end_matches('n')
                .parse::<u64>()
                .expect("valid u64")
                / 1000
        } else {
            panic!("Unknown timeout unit in {}", timeout_str);
        }
    }

    #[tokio_test_no_panics]
    async fn transaction_timeout_respected() -> anyhow::Result<()> {
        use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt};
        use spanner_grpc_mock::google::spanner::v1::Transaction;

        // 1. Setup Mock Server
        let mut mock = MockSpanner::new();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
                ..Default::default()
            }))
        });

        mock.expect_begin_transaction().returning(|_| {
            Ok(Response::new(Transaction {
                id: vec![1, 2, 3],
                ..Default::default()
            }))
        });

        mock.expect_commit().once().returning(|_| {
            Ok(Response::new(CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 12345,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });

        // Mock execute_sql to first fail and then succeed, checking timeout header on both
        let mut seq = mockall::Sequence::new();

        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut seq)
            .returning(|req| {
                let timeout_val = parse_timeout(req.metadata());
                assert!(
                    timeout_val <= 10_000_000,
                    "Expected timeout to be <= 10s, got {}",
                    timeout_val
                );
                Err(Status::new(GrpcCode::ResourceExhausted, "quota exceeded"))
            });

        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut seq)
            .returning(|req| {
                let timeout_val = parse_timeout(req.metadata());
                assert!(
                    timeout_val <= 10_000_000,
                    "Expected timeout to be <= 10s, got {}",
                    timeout_val
                );

                let res = ResultSet {
                    metadata: Some(spanner_grpc_mock::google::spanner::v1::ResultSetMetadata {
                        transaction: Some(Transaction {
                            id: vec![1, 2, 3],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    stats: Some(ResultSetStats {
                        row_count: Some(RowCount::RowCountExact(1)),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                Ok(Response::new(res))
            });

        // 2. Initialize Client
        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let db = client
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;

        // 3. Setup Transaction Runner with 10s timeout
        let runner = db
            .read_write_transaction()
            .with_transaction_timeout(Duration::from_secs(10))
            .build();

        // 4. Run transaction and expect success after retry
        let result = runner
            .run(async |tx| {
                let mut mock_backoff = MockBackoffPolicy::new();
                mock_backoff
                    .expect_on_failure()
                    .times(1)
                    .returning(|_| Duration::from_nanos(1));

                let retry_policy = Aip194Strict.continue_on_too_many_requests();

                let stmt = Statement::builder("SELECT 1")
                    .with_retry_policy(retry_policy)
                    .with_backoff_policy(mock_backoff)
                    .build();
                tx.execute_update(stmt).await?;
                Ok(())
            })
            .await;

        result.expect("Transaction should have succeeded");

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn transaction_timeout_ticks_down() -> anyhow::Result<()> {
        use spanner_grpc_mock::google::spanner::v1::Transaction;

        let mut mock = MockSpanner::new();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
                ..Default::default()
            }))
        });

        let mut seq = mockall::Sequence::new();

        let previous_timeout = Arc::new(AtomicU64::new(0));
        let prev_clone1 = previous_timeout.clone();
        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut seq)
            .returning(move |req| {
                let timeout_val = parse_timeout(req.metadata());
                assert!(
                    timeout_val <= 10_000_000,
                    "Expected timeout to be <= 10s, got {}",
                    timeout_val
                );
                prev_clone1.store(timeout_val, Ordering::SeqCst);
                Err(Status::new(GrpcCode::Aborted, "Aborted"))
            });

        // Second attempt: Checks that timeout is <= previous

        let prev_clone2 = previous_timeout.clone();
        mock.expect_execute_sql()
            .once()
            .in_sequence(&mut seq)
            .returning(move |req| {
                let timeout_val = parse_timeout(req.metadata());
                let prev = prev_clone2.load(Ordering::SeqCst);
                assert!(
                    timeout_val <= prev,
                    "Timeout should tick down between attempts or be equal, got {} and {}",
                    timeout_val,
                    prev
                );
                prev_clone2.store(timeout_val, Ordering::SeqCst); // store for next check

                let res = ResultSet {
                    metadata: Some(spanner_grpc_mock::google::spanner::v1::ResultSetMetadata {
                        transaction: Some(Transaction {
                            id: vec![2],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    stats: Some(ResultSetStats {
                        row_count: Some(RowCount::RowCountExact(1)),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                Ok(Response::new(res))
            });

        let prev_clone3 = previous_timeout.clone();
        mock.expect_commit().once().returning(move |req| {
            let timeout_val = parse_timeout(req.metadata());
            let prev = prev_clone3.load(Ordering::SeqCst);
            assert!(
                timeout_val < prev,
                "Timeout should be smaller for commit, got {} and {}",
                timeout_val,
                prev
            );

            Ok(Response::new(CommitResponse {
                commit_timestamp: Some(prost_types::Timestamp {
                    seconds: 12345,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let db = client
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;

        let runner = db
            .read_write_transaction()
            .with_transaction_timeout(Duration::from_secs(10))
            .build();

        let result = runner
            .run(async |tx| {
                let stmt = Statement::builder("SELECT 1").build();
                tx.execute_update(stmt).await?;
                Ok(())
            })
            .await;

        result.expect("Transaction should have succeeded");

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn attach_request_id_adds_header() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let channel = client.pick_channel();
        let options = crate::RequestOptions::default();
        let options = client.attach_request_id(options, channel.channel_id);
        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        let val = headers
            .get(&REQUEST_ID_HEADER)
            .expect("x-goog-spanner-request-id should be present")
            .to_str()
            .expect("should be valid ASCII");
        assert!(
            val.starts_with("1."),
            "Request ID should start with protocol version 1, got {val}"
        );
        assert!(
            val.ends_with(".1"),
            "Request ID should end with initial attempt .1, got {val}"
        );
    }

    #[tokio_test_no_panics]
    async fn attach_request_id_channel_id_in_range() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            client.active_channel_count(),
            4,
            "default pool size should be 4 channels"
        );

        let lease = client.pick_channel();
        let channel_id = lease.channel().channel_id;
        let options = crate::RequestOptions::default();
        let options = client.attach_request_id(options, channel_id);
        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        let val = headers
            .get(&REQUEST_ID_HEADER)
            .expect("x-goog-spanner-request-id should be present")
            .to_str()
            .expect("should be valid ASCII");

        let expected_segment = format!(".{channel_id}.");
        assert!(
            val.contains(&expected_segment),
            "Request ID should contain channel ID {channel_id}, got {val}"
        );
    }

    #[tokio_test_no_panics]
    async fn attach_request_id_idempotent_no_duplicate_headers() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let lease = client.pick_channel();
        let channel = lease.channel();
        let mut options = RequestOptions::default();
        options = client.attach_request_id(options, channel.channel_id);
        let first_headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present")
            .clone();
        let first_val = first_headers
            .get(&REQUEST_ID_HEADER)
            .expect("request id should be present")
            .clone();

        // Calling attach_request_id a second time must NOT change the value or add duplicate headers
        options = client.attach_request_id(options, channel.channel_id);
        let second_headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");

        assert_eq!(
            second_headers.get_all(&REQUEST_ID_HEADER).iter().count(),
            1,
            "REQUEST_ID_HEADER should only be present once"
        );
        assert_eq!(
            second_headers.get(&REQUEST_ID_HEADER),
            Some(&first_val),
            "Second call must preserve original Request ID"
        );
    }

    #[tokio_test_no_panics]
    async fn attach_request_id_appends_to_existing_headers() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let custom_header = HeaderName::from_static("x-custom-header");
        let custom_value = HeaderValue::from_static("custom-value");
        let mut initial_headers = HeaderMap::new();
        initial_headers.insert(custom_header.clone(), custom_value.clone());
        let options = RequestOptions::default().insert_extension(initial_headers);

        let channel = client.pick_channel();
        let options = client.attach_request_id(options, channel.channel_id);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        assert_eq!(
            headers.get(&custom_header),
            Some(&custom_value),
            "custom header must be preserved"
        );
        assert!(
            headers.contains_key(&REQUEST_ID_HEADER),
            "request ID header must be added alongside existing headers"
        );
    }

    #[tokio_test_no_panics]
    async fn attach_request_id_preserves_custom_request_id_without_generating_new_id() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let custom_request_id = HeaderValue::from_static("custom-request-id-value");
        let mut initial_headers = HeaderMap::new();
        initial_headers.insert(REQUEST_ID_HEADER.clone(), custom_request_id.clone());
        let options = RequestOptions::default().insert_extension(initial_headers);

        let channel = client.pick_channel();
        let options = client.attach_request_id(options, channel.channel_id);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        assert_eq!(
            headers.get(&REQUEST_ID_HEADER),
            Some(&custom_request_id),
            "custom request ID header must not be overwritten"
        );
        assert_eq!(
            headers.get_all(&REQUEST_ID_HEADER).iter().count(),
            1,
            "request ID header must remain singleton"
        );
    }

    #[test]
    fn amend_request_options_for_lar_idempotent_no_duplicate_headers() {
        let options = RequestOptions::default();
        let options = amend_request_options_for_lar(true, options);
        let options = amend_request_options_for_lar(true, options);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");

        assert_eq!(
            headers.get_all(&ROUTE_TO_LEADER_HEADER).iter().count(),
            1,
            "LAR header should only be present once even after multiple amend calls"
        );
        assert_eq!(
            headers.get(&ROUTE_TO_LEADER_HEADER),
            Some(&ROUTE_TO_LEADER_VALUE),
            "LAR header should match ROUTE_TO_LEADER_VALUE"
        );
    }

    #[test]
    fn amend_request_options_for_lar_appends_to_existing_headers() {
        let custom_header = HeaderName::from_static("x-custom-header");
        let custom_value = HeaderValue::from_static("custom-value");
        let mut initial_headers = HeaderMap::new();
        initial_headers.insert(custom_header.clone(), custom_value.clone());
        let options = RequestOptions::default().insert_extension(initial_headers);

        let options = amend_request_options_for_lar(true, options);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        assert_eq!(
            headers.get(&custom_header),
            Some(&custom_value),
            "custom header must be preserved"
        );
        assert_eq!(
            headers.get(&ROUTE_TO_LEADER_HEADER),
            Some(&ROUTE_TO_LEADER_VALUE),
            "route-to-leader header must be added alongside existing headers"
        );
    }

    #[test]
    fn amend_request_options_for_lar_disabled_does_not_add_headers() {
        let options = RequestOptions::default();
        let options = amend_request_options_for_lar(false, options);
        assert!(
            options.get_extension::<HeaderMap>().is_none(),
            "HeaderMap should not be added when LAR is disabled"
        );
    }

    #[test]
    fn amend_request_options_for_lar_disabled_preserves_existing_headers() {
        let custom_header = HeaderName::from_static("x-custom-header");
        let custom_value = HeaderValue::from_static("custom-value");
        let mut initial_headers = HeaderMap::new();
        initial_headers.insert(custom_header.clone(), custom_value.clone());
        initial_headers.insert(
            REQUEST_ID_HEADER.clone(),
            HeaderValue::from_static("1.a1b2c3.1.2.3.1"),
        );
        let options = RequestOptions::default().insert_extension(initial_headers);

        let options = amend_request_options_for_lar(false, options);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be preserved");
        assert_eq!(
            headers.get(&custom_header),
            Some(&custom_value),
            "custom header must be preserved"
        );
        assert_eq!(
            headers.get(&REQUEST_ID_HEADER),
            Some(&HeaderValue::from_static("1.a1b2c3.1.2.3.1")),
            "request ID header must be preserved"
        );
        assert!(
            headers.get(&ROUTE_TO_LEADER_HEADER).is_none(),
            "route-to-leader header must not be added when LAR is disabled"
        );
    }

    #[test]
    fn amend_request_options_for_lar_overwrites_conflicting_value() {
        let mut initial_headers = HeaderMap::new();
        initial_headers.insert(
            ROUTE_TO_LEADER_HEADER.clone(),
            HeaderValue::from_static("false"),
        );
        let options = RequestOptions::default().insert_extension(initial_headers);

        let options = amend_request_options_for_lar(true, options);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        assert_eq!(
            headers.get(&ROUTE_TO_LEADER_HEADER),
            Some(&ROUTE_TO_LEADER_VALUE),
            "conflicting route-to-leader value must be updated to true"
        );
        assert_eq!(
            headers.get_all(&ROUTE_TO_LEADER_HEADER).iter().count(),
            1,
            "route-to-leader header must appear exactly once"
        );
    }

    #[test]
    fn amend_request_options_for_lar_collapses_multi_valued_conflicting_headers() {
        let mut initial_headers = HeaderMap::new();
        initial_headers.append(
            ROUTE_TO_LEADER_HEADER.clone(),
            HeaderValue::from_static("true"),
        );
        initial_headers.append(
            ROUTE_TO_LEADER_HEADER.clone(),
            HeaderValue::from_static("false"),
        );
        let options = RequestOptions::default().insert_extension(initial_headers);

        let options = amend_request_options_for_lar(true, options);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");
        assert_eq!(
            headers.get(&ROUTE_TO_LEADER_HEADER),
            Some(&ROUTE_TO_LEADER_VALUE),
            "route-to-leader header must be true"
        );
        assert_eq!(
            headers.get_all(&ROUTE_TO_LEADER_HEADER).iter().count(),
            1,
            "multi-valued route-to-leader headers must be collapsed to a single entry"
        );
    }

    #[tokio_test_no_panics]
    async fn attach_headers_chained_composition_with_all_standard_headers() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let channel = client.pick_channel();
        let resource_prefix = HeaderValue::from_static("projects/p/instances/i/databases/d");

        // Chain resource-prefix, route-to-leader, and request-id in sequence.
        let mut options = RequestOptions::default();
        options = DatabaseClient::attach_resource_prefix_header(&resource_prefix, options);
        options = amend_request_options_for_lar(true, options);
        options = client.attach_request_id(options, channel.channel_id);

        let headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should be present");

        assert_eq!(
            headers.get("google-cloud-resource-prefix"),
            Some(&resource_prefix),
            "resource prefix header must be present"
        );
        assert_eq!(
            headers.get(&ROUTE_TO_LEADER_HEADER),
            Some(&ROUTE_TO_LEADER_VALUE),
            "route-to-leader header must be present"
        );
        assert!(
            headers.contains_key(&REQUEST_ID_HEADER),
            "request ID header must be present"
        );
        assert_eq!(
            headers.len(),
            3,
            "exactly 3 standard headers must be present"
        );

        // Subsequent calls must be fully idempotent with no duplicate headers.
        options = DatabaseClient::attach_resource_prefix_header(&resource_prefix, options);
        options = amend_request_options_for_lar(true, options);
        options = client.attach_request_id(options, channel.channel_id);

        let final_headers = options
            .get_extension::<HeaderMap>()
            .expect("HeaderMap should still be present");
        assert_eq!(
            final_headers.len(),
            3,
            "duplicate attachment must not introduce new entries"
        );
        assert_eq!(
            final_headers
                .get_all(&ROUTE_TO_LEADER_HEADER)
                .iter()
                .count(),
            1,
            "route-to-leader header must remain singleton"
        );
        assert_eq!(
            final_headers.get_all(&REQUEST_ID_HEADER).iter().count(),
            1,
            "request ID header must remain singleton"
        );
    }

    #[cfg(all(feature = "builtin-metrics", feature = "unstable-metrics"))]
    #[tokio_test_no_panics]
    async fn spanner_builder_with_meter_provider_cloud_spanner_default_does_not_export_builtin_metrics()
     {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_create_session().once().returning(|req| {
            let req = req.into_inner();
            let session = req.session.expect("session present in request");
            assert!(session.multiplexed, "session should be multiplexed");

            Ok(Response::new(Session {
                name:
                    "projects/test-project/instances/test-instance/databases/test-db/sessions/123"
                        .to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        let spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_meter_provider(Arc::clone(&provider))
            .build()
            .await
            .expect("Failed to build client");

        assert!(
            spanner.meter_provider().is_some(),
            "provider should be stored on spanner"
        );
        assert_eq!(
            spanner.export_builtin_metrics_to_custom_provider(),
            None,
            "export_builtin_metrics_to_custom_provider should default to None"
        );

        let db_client = spanner
            .database_client("projects/test-project/instances/test-instance/databases/test-db")
            .build()
            .await
            .expect("Failed to create DatabaseClient");

        assert!(
            !db_client.o11y().is_enabled(),
            "Observability should be disabled for built-in metrics on Cloud Spanner by default"
        );
        assert!(
            db_client.o11y().caller_meter_provider.is_some(),
            "caller_meter_provider should be preserved on the client"
        );
        assert_eq!(
            db_client.o11y().metrics.len(),
            0,
            "Cloud Spanner default does not duplicate built-in metrics to caller provider"
        );
    }

    #[cfg(all(feature = "builtin-metrics", feature = "unstable-metrics"))]
    #[tokio_test_no_panics]
    async fn spanner_builder_with_export_builtin_metrics_to_custom_provider() {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_create_session().once().returning(|req| {
            let req = req.into_inner();
            let session = req.session.expect("session present in request");
            assert!(session.multiplexed, "session should be multiplexed");

            Ok(Response::new(Session {
                name:
                    "projects/test-project/instances/test-instance/databases/test-db/sessions/123"
                        .to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        let spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_meter_provider(Arc::clone(&provider))
            .with_export_builtin_metrics_to_custom_provider(true)
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            spanner.export_builtin_metrics_to_custom_provider(),
            Some(true),
            "export flag should be Some(true)"
        );

        let db_client = spanner
            .database_client("projects/test-project/instances/test-instance/databases/test-db")
            .build()
            .await
            .expect("Failed to create DatabaseClient");

        assert!(
            db_client.o11y().is_enabled(),
            "Observability should be enabled when opting in to export built-in metrics"
        );
        assert_eq!(
            db_client.o11y().metrics.len(),
            1,
            "expected 1 metrics sink for the custom provider"
        );
    }

    #[cfg(all(feature = "builtin-metrics", feature = "unstable-metrics"))]
    #[tokio_test_no_panics]
    async fn spanner_builder_omni_with_meter_provider_defaults_to_export_builtin_metrics() {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_create_session().once().returning(|req| {
            let req = req.into_inner();
            let session = req.session.expect("session present in request");
            assert!(session.multiplexed, "session should be multiplexed");

            Ok(Response::new(Session {
                name:
                    "projects/test-project/instances/test-instance/databases/test-db/sessions/123"
                        .to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        let spanner = Spanner::builder()
            .with_endpoint(address)
            .with_instance_type(InstanceType::Omni)
            .with_meter_provider(Arc::clone(&provider))
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            spanner.export_builtin_metrics_to_custom_provider(),
            None,
            "export flag defaults to None"
        );

        let db_client = spanner
            .database_client("projects/test-project/instances/test-instance/databases/test-db")
            .build()
            .await
            .expect("Failed to create DatabaseClient");

        assert!(
            db_client.o11y().is_enabled(),
            "Observability should be enabled on Omni by default when provider is supplied"
        );
        assert_eq!(
            db_client.o11y().metrics.len(),
            1,
            "expected 1 metrics sink for Omni custom provider"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn spanner_builder_with_export_builtin_metrics_to_cloud_monitoring() {
        let spanner = Spanner::builder()
            .with_endpoint("http://127.0.0.1:1")
            .with_credentials(Anonymous::new().build())
            .with_export_builtin_metrics_to_cloud_monitoring(false)
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            spanner.export_builtin_metrics_to_cloud_monitoring(),
            Some(false),
            "export_builtin_metrics_to_cloud_monitoring should be Some(false)"
        );

        let spanner_enabled = Spanner::builder()
            .with_endpoint("http://127.0.0.1:1")
            .with_credentials(Anonymous::new().build())
            .with_export_builtin_metrics_to_cloud_monitoring(true)
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            spanner_enabled.export_builtin_metrics_to_cloud_monitoring(),
            Some(true),
            "export_builtin_metrics_to_cloud_monitoring should be Some(true)"
        );
    }

    #[cfg(all(feature = "builtin-metrics", feature = "unstable-metrics"))]
    #[tokio_test_no_panics]
    async fn spanner_builder_with_raw_meter_provider_extension() {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter).build();
        let provider: Arc<dyn MeterProvider + Send + Sync> =
            Arc::new(SdkMeterProvider::builder().with_reader(reader).build());

        let spanner = Spanner::builder()
            .with_endpoint("http://127.0.0.1:1")
            .with_credentials(Anonymous::new().build())
            .with_extension(Arc::clone(&provider))
            .build()
            .await
            .expect("Failed to build client");

        assert!(
            spanner.meter_provider().is_some(),
            "raw Arc<dyn MeterProvider> extension should be recognized"
        );
    }

    #[test]
    fn detect_and_configure_emulator_empty_host_fails() {
        let mut config = ClientConfig::default();
        let err = detect_and_configure_emulator_from_host(&mut config, "")
            .expect_err("empty emulator host must fail fast");
        assert!(err.is_transport(), "expected transport error, got {err:?}");
        assert!(config.endpoint.is_none(), "endpoint should remain None");
        assert!(config.cred.is_none(), "credentials should remain None");
    }

    #[tokio_test_no_panics]
    async fn detect_and_configure_emulator_default_endpoint_and_credentials() {
        let mut config = ClientConfig::default();
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("valid emulator host must succeed");
        assert!(is_emulator, "emulator host should be detected as emulator");
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "endpoint should be populated with emulator URL"
        );
        let cred = config
            .cred
            .as_ref()
            .expect("anonymous credentials should be automatically configured");
        assert_eq!(
            cred.try_universe_domain()
                .await
                .expect("try_universe_domain"),
            None,
            "emulator credentials must have no universe domain affinity"
        );
    }

    #[test]
    fn detect_and_configure_emulator_overrides_distinct_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("https://spanner.googleapis.com".to_string());
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("emulator host must succeed");
        assert!(
            is_emulator,
            "SPANNER_EMULATOR_HOST must win over explicit endpoint"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "emulator host must overwrite distinct explicit endpoint"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn detect_and_configure_emulator_matching_explicit_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("localhost:9010".to_string());
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("matching emulator host must succeed");
        assert!(
            is_emulator,
            "matching explicit endpoint should be marked as emulator"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "normalized emulator endpoint should be stored"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn detect_and_configure_emulator_whitespace_host() {
        let mut config = ClientConfig::default();
        let is_emulator =
            detect_and_configure_emulator_from_host(&mut config, "  localhost:9010  ")
                .expect("whitespace-padded emulator host must succeed");
        assert!(
            is_emulator,
            "whitespace-padded emulator host should be detected as emulator"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "endpoint should be trimmed and populated with emulator URL"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn detect_and_configure_emulator_whitespace_only_host_fails() {
        let mut config = ClientConfig::default();
        let err = detect_and_configure_emulator_from_host(&mut config, "   \t\r\n  ")
            .expect_err("whitespace-only emulator host must fail fast");
        assert!(err.is_transport(), "expected transport error, got {err:?}");
        assert!(config.endpoint.is_none(), "endpoint should remain None");
        assert!(config.cred.is_none(), "credentials should remain None");
    }

    #[test]
    fn detect_and_configure_emulator_whitespace_in_explicit_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("  localhost:9010  ".to_string());
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("emulator host must succeed");
        assert!(is_emulator, "emulator must be configured");
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "normalized emulator endpoint should be configured"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn detect_and_configure_emulator_whitespace_in_both_host_and_explicit_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("  http://localhost:9010  ".to_string());
        let is_emulator =
            detect_and_configure_emulator_from_host(&mut config, "  localhost:9010  ")
                .expect("emulator host must succeed");
        assert!(is_emulator, "emulator must be configured");
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "emulator endpoint should be normalized"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn detect_and_configure_emulator_overrides_distinct_endpoint_with_whitespace() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("  0.0.0.0:12345  ".to_string());
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("emulator host must succeed");
        assert!(
            is_emulator,
            "emulator host must win over explicit distinct endpoint"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "emulator endpoint must overwrite distinct explicit endpoint"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn parse_emulator_host_valid_cases() {
        let test_cases = [
            ("localhost:9010", "http://localhost:9010"),
            ("  localhost:9010  ", "http://localhost:9010"),
            ("spanner-emulator:9010", "http://spanner-emulator:9010"),
            ("  spanner-emulator:9010  ", "http://spanner-emulator:9010"),
            ("http://localhost:9010", "http://localhost:9010"),
            ("  HTTP://localhost:9010  ", "http://localhost:9010"),
            ("http_localhost:9010", "http://http_localhost:9010"),
            ("  http_localhost:9010  ", "http://http_localhost:9010"),
            ("localhost:9010/", "http://localhost:9010"),
            ("  localhost:9010/  ", "http://localhost:9010"),
            ("http://localhost:9010/", "http://localhost:9010"),
            ("  http://localhost:9010/  ", "http://localhost:9010"),
            ("[::1]:9010", "http://[::1]:9010"),
            ("http://[::1]:9010/", "http://[::1]:9010"),
        ];

        for (input, expected) in test_cases {
            let parsed = parse_emulator_host(input)
                .unwrap_or_else(|e| panic!("expected '{input}' to parse, got {e:?}"));
            assert_eq!(parsed, expected, "mismatch for endpoint input '{input}'");
        }
    }

    #[test]
    fn parse_emulator_host_invalid_cases() {
        let invalid_cases = [
            "",
            "   ",
            "/",
            "  ///  ",
            "https://localhost:9010",
            "https://localhost:9010/",
            "grpc://localhost:9010",
            "ftp://localhost:9010",
            "http://",
            "http:///",
            "http:///path",
            ":9010",
            "localhost:0",
            "localhost:99999",
            "data:text/plain",
            "mailto:user@example.com",
            "http://user:pass@localhost:9010",
            "http://localhost:9010/path",
            "http://localhost:9010/path/",
            "localhost:9010/path",
            "http://localhost:9010?q=1",
            "http://localhost:9010#frag",
            "bad host:9010",
        ];

        for input in invalid_cases {
            let err = parse_emulator_host(input)
                .expect_err(&format!("expected invalid emulator host '{input}' to fail"));
            assert!(
                err.is_transport(),
                "expected transport error for '{input}', got {err:?}"
            );
        }
    }

    #[test]
    fn trim_configured_endpoint_cases() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("  https://spanner.googleapis.com/  ".to_string());
        trim_configured_endpoint(&mut config);
        assert_eq!(
            config.endpoint.as_deref(),
            Some("https://spanner.googleapis.com"),
            "configured endpoint should be trimmed in place of whitespace and trailing slash"
        );

        let mut config_none = ClientConfig::default();
        trim_configured_endpoint(&mut config_none);
        assert!(
            config_none.endpoint.is_none(),
            "none endpoint should remain none"
        );
    }

    #[test]
    fn detect_and_configure_emulator_asymmetric_schemes() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("localhost:9010".to_string());
        let is_emulator =
            detect_and_configure_emulator_from_host(&mut config, "http://localhost:9010")
                .expect("emulator host must succeed");
        assert!(
            is_emulator,
            "raw endpoint should match emulator host with scheme"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "normalized emulator endpoint must be configured"
        );

        let mut config_with_slash_and_scheme = ClientConfig::default();
        config_with_slash_and_scheme.endpoint = Some("http://localhost:9010/".to_string());
        let is_emulator_with_scheme = detect_and_configure_emulator_from_host(
            &mut config_with_slash_and_scheme,
            "localhost:9010",
        )
        .expect("emulator host must succeed");
        assert!(
            is_emulator_with_scheme,
            "endpoint with trailing slash and scheme should match raw emulator host"
        );
        assert_eq!(
            config_with_slash_and_scheme.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "normalized emulator endpoint must be stored without trailing slash"
        );
    }

    #[test]
    fn detect_and_configure_emulator_trailing_slash_in_host() {
        let mut config = ClientConfig::default();
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010/")
            .expect("emulator host with trailing slash must succeed");
        assert!(
            is_emulator,
            "emulator host with trailing slash should be recognized"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "endpoint should be populated without trailing slash"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[test]
    fn detect_and_configure_emulator_slash_only_host_fails() {
        let slash_hosts = ["/", "///", "   /   ", "   ///   "];
        for slash_host in slash_hosts {
            let mut config = ClientConfig::default();
            let err = detect_and_configure_emulator_from_host(&mut config, slash_host)
                .expect_err(&format!("slash-only host '{slash_host}' must fail fast"));
            assert!(
                err.is_transport(),
                "expected transport error for '{slash_host}', got {err:?}"
            );
            assert!(
                config.endpoint.is_none(),
                "endpoint should remain None for slash-only host '{slash_host}'"
            );
            assert!(
                config.cred.is_none(),
                "credentials should remain None for slash-only host '{slash_host}'"
            );
        }
    }

    #[test]
    fn detect_and_configure_emulator_overrides_whitespace_only_explicit_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("   ".to_string());
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("emulator host must succeed");
        assert!(
            is_emulator,
            "emulator host must win over whitespace-only explicit endpoint"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "emulator endpoint must overwrite whitespace-only explicit endpoint"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[tokio_test_no_panics]
    async fn detect_and_configure_emulator_replaces_explicit_credentials() -> anyhow::Result<()> {
        use google_cloud_auth::credentials::{
            CacheableResource, Credentials, CredentialsProvider, EntityTag,
        };
        use google_cloud_auth::errors::CredentialsError;
        use http::{Extensions as HttpExtensions, HeaderMap, HeaderValue};
        use std::result::Result as StdResult;

        #[derive(Debug)]
        struct LeakTokenCredentials;

        impl CredentialsProvider for LeakTokenCredentials {
            async fn headers(
                &self,
                _extensions: HttpExtensions,
            ) -> StdResult<CacheableResource<HeaderMap>, CredentialsError> {
                let mut headers = HeaderMap::new();
                headers.insert(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_static("Bearer spanner-leak-token"),
                );
                Ok(CacheableResource::New {
                    entity_tag: EntityTag::new(),
                    data: headers,
                })
            }

            async fn try_universe_domain(&self) -> StdResult<Option<String>, CredentialsError> {
                Ok(Some("googleapis.com".to_string()))
            }
        }

        let mut config = ClientConfig::default();
        config.cred = Some(Credentials::from(LeakTokenCredentials));
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")?;
        assert!(is_emulator, "emulator should be detected");

        let cred = config.cred.as_ref().expect("credentials should be set");
        let CacheableResource::New {
            data: headers,
            entity_tag,
        } = cred.headers(HttpExtensions::new()).await?
        else {
            unreachable!("first headers call must return New");
        };
        assert!(
            headers.is_empty(),
            "explicit bearer token must be stripped on emulator: {headers:?}"
        );
        let mut ext = HttpExtensions::new();
        ext.insert(entity_tag);
        assert!(
            matches!(cred.headers(ext).await?, CacheableResource::NotModified),
            "cached emulator headers call with matching EntityTag must return NotModified"
        );
        assert_eq!(
            cred.try_universe_domain().await?,
            None,
            "emulator credentials must report no universe domain"
        );
        Ok(())
    }

    #[test]
    fn detect_and_configure_emulator_clears_universe_domain_and_tls() {
        let mut config = ClientConfig::default();
        config.universe_domain = Some("tpc.example".to_string());
        config.extensions.insert(TlsConfig::new());
        config
            .extensions
            .insert(gaxi::grpc::tonic::transport::ClientTlsConfig::new().with_enabled_roots());

        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("emulator host must succeed");
        assert!(is_emulator);
        assert!(config.universe_domain.is_none());
        assert!(config.extensions.get::<TlsConfig>().is_none());
        assert!(
            config
                .extensions
                .get::<gaxi::grpc::tonic::transport::ClientTlsConfig>()
                .is_none()
        );
    }

    #[test]
    fn detect_and_configure_emulator_with_env_var_states() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("  https://spanner.googleapis.com/  ".to_string());
        let is_emulator =
            detect_and_configure_emulator_with(&mut config, Err(env::VarError::NotPresent))
                .expect("NotPresent must succeed");
        assert!(!is_emulator);
        assert_eq!(
            config.endpoint.as_deref(),
            Some("https://spanner.googleapis.com"),
            "configured endpoint should be trimmed of whitespace and trailing slash"
        );

        let mut config_unicode = ClientConfig::default();
        let err = detect_and_configure_emulator_with(
            &mut config_unicode,
            Err(env::VarError::NotUnicode(std::ffi::OsString::from("bad"))),
        )
        .expect_err("NotUnicode must fail fast");
        assert!(err.is_transport(), "expected transport error, got {err:?}");
    }

    #[test]
    fn trim_configured_endpoint_already_trimmed() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("https://spanner.googleapis.com".to_string());
        trim_configured_endpoint(&mut config);
        assert_eq!(
            config.endpoint.as_deref(),
            Some("https://spanner.googleapis.com"),
            "already trimmed endpoint should remain unchanged"
        );
    }

    #[test]
    fn map_emulator_admin_endpoint_edge_cases() {
        assert_eq!(
            map_emulator_admin_endpoint("  https://spanner.googleapis.com/  ", false),
            "https://spanner.googleapis.com",
            "whitespace and trailing slash should be trimmed when is_emulator is false"
        );
        assert_eq!(
            map_emulator_admin_endpoint("  http://127.0.0.1:8080/  ", true),
            "http://127.0.0.1:8080",
            "non-9010 port should not be rewritten even with is_emulator true"
        );
        assert_eq!(
            map_emulator_admin_endpoint("", false),
            "",
            "empty string should remain empty"
        );
        assert_eq!(
            map_emulator_admin_endpoint("   ", false),
            "",
            "whitespace-only string should remain empty"
        );
        assert_eq!(
            map_emulator_admin_endpoint("", true),
            "",
            "empty string should remain empty when is_emulator is true"
        );
        assert_eq!(
            map_emulator_admin_endpoint("   ", true),
            "",
            "whitespace-only string should remain empty when is_emulator is true"
        );
        assert_eq!(
            map_emulator_admin_endpoint("http://[2001:db8::9010]:9010", true),
            "http://[2001:db8::9010]:9020",
            "ipv6 address containing 9010 in host should not have host portion rewritten"
        );
    }

    #[test]
    fn map_emulator_admin_endpoint_schemeless_input() {
        assert_eq!(
            map_emulator_admin_endpoint("localhost:9010", true),
            "http://localhost:9020",
            "schemeless emulator endpoint should be mapped to http:// URI for REST admin client"
        );
    }

    #[test]
    fn trim_configured_endpoint_whitespace_preceding_slash() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("http://localhost:9010 /".to_string());
        trim_configured_endpoint(&mut config);
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "trailing whitespace preceding slash should be trimmed"
        );
    }

    #[test]
    fn trim_configured_endpoint_trailing_only() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("https://spanner.googleapis.com/".to_string());
        trim_configured_endpoint(&mut config);
        assert_eq!(
            config.endpoint.as_deref(),
            Some("https://spanner.googleapis.com"),
            "trailing slash only should be trimmed in place"
        );

        let mut config_trailing_spaces = ClientConfig::default();
        config_trailing_spaces.endpoint = Some("https://spanner.googleapis.com   ".to_string());
        trim_configured_endpoint(&mut config_trailing_spaces);
        assert_eq!(
            config_trailing_spaces.endpoint.as_deref(),
            Some("https://spanner.googleapis.com"),
            "trailing spaces only should be trimmed in place"
        );
    }

    #[test]
    fn detect_and_configure_emulator_overrides_slash_only_configured_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("/".to_string());
        let is_emulator = detect_and_configure_emulator_from_host(&mut config, "localhost:9010")
            .expect("emulator host must succeed");
        assert!(
            is_emulator,
            "emulator host must win over slash-only configured endpoint"
        );
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:9010"),
            "emulator endpoint must overwrite slash-only explicit endpoint"
        );
        assert!(
            config.cred.is_some(),
            "anonymous credentials should be configured"
        );
    }

    #[tokio_test_no_panics]
    async fn builder_with_static_channel_pool_config() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig::new(2))
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            client.active_channel_count(),
            2,
            "Client should have exactly 2 channels configured"
        );
        assert!(
            client.channel_pool().default_channel().is_some(),
            "Client should have a default channel"
        );
        match client.channel_pool().config() {
            ChannelPoolConfig::Static(config) => {
                assert_eq!(
                    config.num_channels, 2,
                    "Configured static channel count should match"
                );
            }
            ChannelPoolConfig::Dynamic(_) => {
                panic!("Expected static pool config, got dynamic");
            }
        }
    }

    #[tokio_test_no_panics]
    async fn builder_with_dynamic_channel_pool_config() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let dynamic_config = DynamicChannelPoolConfig::new()
            .with_initial_channels(3)
            .with_min_channels(2)
            .with_max_channels(8);

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(dynamic_config)
            .build()
            .await
            .expect("Failed to build client");

        assert_eq!(
            client.active_channel_count(),
            3,
            "Client should have 3 initial channels configured"
        );
        match client.channel_pool().config() {
            ChannelPoolConfig::Dynamic(config) => {
                assert_eq!(config.initial_channels, 3, "Initial channels should match");
                assert_eq!(config.min_channels, 2, "Min channels should match");
                assert_eq!(config.max_channels, 8, "Max channels should match");
            }
            ChannelPoolConfig::Static(_) => {
                panic!("Expected dynamic pool config, got static");
            }
        }
    }

    #[tokio_test_no_panics]
    async fn builder_default_channel_pool() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client with default configuration");

        assert_eq!(
            client.active_channel_count(),
            4,
            "Client with default configuration should have 4 initial channels"
        );
        match client.channel_pool().config() {
            ChannelPoolConfig::Dynamic(config) => {
                assert_eq!(
                    config,
                    &DynamicChannelPoolConfig::default(),
                    "Default channel pool configuration must match DynamicChannelPoolConfig::default()"
                );
            }
            ChannelPoolConfig::Static(_) => {
                panic!("Expected dynamic pool config by default, got static");
            }
        }
    }

    #[tokio_test_no_panics]
    async fn builder_invalid_channel_pool_config_propagates_error() {
        // Case 1: Invalid static pool config
        let result = Spanner::builder()
            .with_endpoint("http://localhost:9010")
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig { num_channels: 0 })
            .build()
            .await;

        assert!(
            result.is_err(),
            "Builder must propagate error when static channel pool validation fails"
        );

        // Case 2: Invalid dynamic pool config
        let invalid_dynamic = DynamicChannelPoolConfig {
            initial_channels: 0,
            ..Default::default()
        };
        let result = Spanner::builder()
            .with_endpoint("http://localhost:9010")
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(invalid_dynamic)
            .build()
            .await;

        assert!(
            result.is_err(),
            "Builder must propagate error when dynamic channel pool validation fails"
        );

        // Case 3: Channel creation failure propagates error (e.g. invalid URI format)
        let result = Spanner::builder()
            .with_endpoint(":::invalid-uri")
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig { num_channels: 1 })
            .build()
            .await;

        assert!(
            result.is_err(),
            "Builder must propagate error when channel creation fails"
        );
    }

    #[tokio_test_no_panics]
    async fn from_stub_creates_single_channel_static_pool() {
        use crate::stub::Spanner as SpannerStub;

        #[derive(Debug)]
        struct DummyStub;
        impl SpannerStub for DummyStub {}

        let client = Spanner::from_stub(DummyStub);

        assert!(client.is_stub(), "Client from stub should mark is_stub");
        assert_eq!(
            client.active_channel_count(),
            1,
            "Client from stub should have exactly 1 channel"
        );
        assert!(
            client.channel_pool().default_channel().is_some(),
            "Client from stub should have a default channel"
        );
        match client.channel_pool().config() {
            ChannelPoolConfig::Static(config) => {
                assert_eq!(
                    config.num_channels, 1,
                    "From stub should configure exactly 1 static channel"
                );
            }
            ChannelPoolConfig::Dynamic(_) => {
                panic!("Expected static pool config from stub");
            }
        }
    }

    #[tokio_test_no_panics]
    async fn from_stub_supports_streaming_rpcs() -> anyhow::Result<()> {
        use crate::key::KeySet;
        use crate::model::BatchWriteRequest;
        use crate::model::BatchWriteResponse;
        use crate::model::CacheUpdate;
        use crate::model::CreateSessionRequest;
        use crate::model::ExecuteSqlRequest;
        use crate::model::FetchCacheUpdateRequest;
        use crate::model::PartialResultSet;
        use crate::model::ReadRequest as ModelReadRequest;
        use crate::model::ResultSetMetadata;
        use crate::model::Session as ModelSession;
        use crate::model::StructType;
        use crate::model::Type;
        use crate::model::TypeCode;
        use crate::model::struct_type::Field;
        use crate::mutation::Mutation;
        use crate::mutation::MutationGroup;
        use crate::read::ReadRequest as ClientReadRequest;
        use crate::statement::Statement;
        use crate::stub::Spanner as SpannerStub;
        use google_cloud_gax::response::Response as GaxResponse;
        use google_cloud_gax::streaming::ResponseStream;
        use std::future::{Future, ready};
        use tokio::sync::mpsc::channel;
        use wkt::Value;

        #[derive(Debug, Default)]
        struct MockFullStreamingStub;

        impl SpannerStub for MockFullStreamingStub {
            fn create_session(
                &self,
                request: CreateSessionRequest,
                _options: RequestOptions,
            ) -> impl Future<Output = Result<GaxResponse<ModelSession>>> + Send {
                let session = ModelSession::default()
                    .set_name(format!("{}/sessions/test-session-1", request.database));
                ready(Ok(GaxResponse::from(session)))
            }

            fn fetch_cache_update(
                &self,
                _request: FetchCacheUpdateRequest,
                _options: RequestOptions,
            ) -> impl Future<Output = Result<ResponseStream<CacheUpdate>>> + Send {
                let (sender, receiver) = channel(1);
                let _ = sender.try_send(Ok(CacheUpdate::default()));
                ready(Ok(receiver.into()))
            }

            fn execute_streaming_sql(
                &self,
                _request: ExecuteSqlRequest,
                _options: RequestOptions,
            ) -> impl Future<Output = Result<ResponseStream<PartialResultSet>>> + Send {
                let (sender, receiver) = channel(2);
                let partial_result_set = PartialResultSet::default()
                    .set_metadata(ResultSetMetadata::default().set_row_type(
                        StructType::default().set_fields(vec![
                            Field::default()
                                .set_name("col")
                                .set_type(Type::default().set_code(TypeCode::Int64)),
                        ]),
                    ))
                    .set_values(vec![Value::from("42")]);
                let _ = sender.try_send(Ok(partial_result_set));
                ready(Ok(receiver.into()))
            }

            fn streaming_read(
                &self,
                _request: ModelReadRequest,
                _options: RequestOptions,
            ) -> impl Future<Output = Result<ResponseStream<PartialResultSet>>> + Send {
                let (sender, receiver) = channel(2);
                let partial_result_set = PartialResultSet::default()
                    .set_metadata(ResultSetMetadata::default().set_row_type(
                        StructType::default().set_fields(vec![
                            Field::default()
                                .set_name("col")
                                .set_type(Type::default().set_code(TypeCode::String)),
                        ]),
                    ))
                    .set_values(vec![Value::from("hello")]);
                let _ = sender.try_send(Ok(partial_result_set));
                ready(Ok(receiver.into()))
            }

            fn batch_write(
                &self,
                _request: BatchWriteRequest,
                _options: RequestOptions,
            ) -> impl Future<Output = Result<ResponseStream<BatchWriteResponse>>> + Send
            {
                let (sender, receiver) = channel(2);
                let response = BatchWriteResponse::default().set_indexes(vec![0]);
                let _ = sender.try_send(Ok(response));
                ready(Ok(receiver.into()))
            }
        }

        let client = Spanner::from_stub(MockFullStreamingStub);
        let database_client = client
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;

        #[cfg(feature = "_internal-metrics")]
        assert!(
            !database_client.o11y().is_enabled(),
            "Stub client must disable built-in Cloud Monitoring metrics"
        );

        // 1. Query execution via single_use()
        let single_use_transaction = database_client.single_use().build();
        let mut result_set = single_use_transaction
            .execute_query(Statement::builder("SELECT 42 AS col").build())
            .await?;
        let row = result_set.next().await;
        assert!(row.is_some(), "expected at least one row from query");
        let row = row.expect("row present")?;
        let col_value: i64 = row.get("col")?;
        assert_eq!(col_value, 42, "expected col value 42");

        // 2. Streaming read via single_use()
        let single_use_read_transaction = database_client.single_use().build();
        let read_request = ClientReadRequest::builder("Table", vec!["col"])
            .with_keys(KeySet::all())
            .build();
        let mut read_set = single_use_read_transaction
            .execute_read(read_request)
            .await?;
        let read_row = read_set.next().await;
        assert!(read_row.is_some(), "expected at least one row from read");
        let read_row = read_row.expect("read row present")?;
        let read_value: String = read_row.get("col")?;
        assert_eq!(read_value, "hello", "expected col value hello");

        // 3. Batch write transaction
        let batch_transaction = database_client.batch_write_transaction().build();
        let mutation = Mutation::new_insert_builder("Table")
            .set("col")
            .to("v")
            .build();
        let mut batch_stream = batch_transaction
            .execute_streaming(vec![MutationGroup::new(vec![mutation])])
            .await?;
        let batch_response = batch_stream.next().await;
        assert!(batch_response.is_some(), "expected batch response");
        let _response = batch_response.expect("batch response present")?;

        // 4. Fetch cache update via stub client
        let channel_lease = client.pick_channel_for_target(&ChannelTarget::Any);
        let mut cache_update_stream = client
            .fetch_cache_update(
                FetchCacheUpdateRequest::default()
                    .set_database("projects/p/instances/i/databases/d"),
                RequestOptions::default(),
                channel_lease.channel(),
            )
            .send()
            .await?;
        let cache_update = cache_update_stream.next_message().await;
        assert!(cache_update.is_some(), "expected cache update response");
        let _cache_update = cache_update.expect("cache update present")?;

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn resolve_affinity_binds_to_same_channel() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig::new(4))
            .build()
            .await
            .expect("Failed to build client");

        let affinity = TransactionAffinity::new_read_write();
        let lease1 = client.pick_channel_for_target(&ChannelTarget::Affinity(&affinity));
        let channel_id_1 = lease1.channel_id;
        drop(lease1);

        let lease2 = client.pick_channel_for_target(&ChannelTarget::Affinity(&affinity));
        let channel_id_2 = lease2.channel_id;
        drop(lease2);

        assert_eq!(
            channel_id_1, channel_id_2,
            "pick_channel_for_target should return the same channel for the same affinity"
        );
    }

    #[test]
    fn resolve_pool_config() {
        // Case 1: Default when no env var and no override
        let mut config = ClientConfig::default();
        let pool_config = resolve_pool_config_with(&mut config, false, || None, || None)
            .expect("default pool config should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "default pool is dynamic"
        );

        // Case 2: Emulator defaults to 1 channel when SPANNER_NUM_CHANNELS is not set
        let mut config = ClientConfig::default();
        let pool_config = resolve_pool_config_with(&mut config, true, || None, || None)
            .expect("emulator pool config should resolve to default 1 channel");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 1 }),
            "emulator should default to 1 channel"
        );

        // Case 2b: SPANNER_NUM_CHANNELS overrides emulator default
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, true, || Some("8".to_string()), || None)
                .expect("emulator pool config with env var override should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 8 }),
            "SPANNER_NUM_CHANNELS should override emulator default"
        );

        // Case 3: SPANNER_NUM_CHANNELS valid integer with default dynamic pool
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("2".to_string()), || None)
                .expect("pool config with SPANNER_NUM_CHANNELS=2 should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(
                DynamicChannelPoolConfig::default()
                    .with_initial_channels(2)
                    .with_min_channels(2)
            ),
            "configured channels should configure dynamic pool when dynamic is default"
        );

        // Case 3b: SPANNER_NUM_CHANNELS valid integer with SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false
        let mut config = ClientConfig::default();
        let pool_config = resolve_pool_config_with(
            &mut config,
            false,
            || Some("2".to_string()),
            || Some("false".to_string()),
        )
        .expect("static pool with SPANNER_NUM_CHANNELS=2 should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 2 }),
            "configured channels should configure static pool when dynamic is disabled"
        );

        // Case 4: SPANNER_NUM_CHANNELS unparsable integer string
        let mut config = ClientConfig::default();
        let error = resolve_pool_config_with(
            &mut config,
            false,
            || Some("not_a_number".to_string()),
            || None,
        )
        .expect_err("should fail when SPANNER_NUM_CHANNELS is not a valid integer");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("InvalidDigit"),
            "error should indicate invalid digit: {debug_error}"
        );

        // Case 5: SPANNER_NUM_CHANNELS zero (validation failure with default dynamic pool)
        let mut config = ClientConfig::default();
        let error = resolve_pool_config_with(&mut config, false, || Some("0".to_string()), || None)
            .expect_err("should fail when SPANNER_NUM_CHANNELS is 0");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("min_channels must be at least 1"),
            "error should indicate min_channels must be at least 1: {debug_error}"
        );

        // Case 5b: SPANNER_NUM_CHANNELS zero with SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false
        let mut config = ClientConfig::default();
        let error = resolve_pool_config_with(
            &mut config,
            false,
            || Some("0".to_string()),
            || Some("false".to_string()),
        )
        .expect_err("should fail when SPANNER_NUM_CHANNELS is 0 with dynamic disabled");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("num_channels must be at least 1"),
            "error should indicate num_channels must be at least 1: {debug_error}"
        );

        // Case 6: SPANNER_NUM_CHANNELS overrides programmatic Static ChannelPoolConfig extension
        let mut config = ClientConfig::default();
        config
            .extensions
            .insert(ChannelPoolConfig::Static(StaticChannelPoolConfig {
                num_channels: 10,
            }));
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("2".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS override should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 2 }),
            "SPANNER_NUM_CHANNELS takes precedence over programmatic static extension"
        );

        // Case 7: SPANNER_NUM_CHANNELS overrides programmatic extension even on emulator
        let mut config = ClientConfig::default();
        config
            .extensions
            .insert(ChannelPoolConfig::Static(StaticChannelPoolConfig {
                num_channels: 8,
            }));
        let pool_config =
            resolve_pool_config_with(&mut config, true, || Some("2".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS override should resolve even on emulator");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 2 }),
            "SPANNER_NUM_CHANNELS takes precedence over programmatic extension on emulator"
        );

        // Case 7b: Programmatic extension takes precedence over emulator 1-channel default when env vars are unset
        let mut config = ClientConfig::default();
        config
            .extensions
            .insert(ChannelPoolConfig::Static(StaticChannelPoolConfig {
                num_channels: 8,
            }));
        let pool_config = resolve_pool_config_with(&mut config, true, || None, || None)
            .expect("programmatic extension should resolve on emulator when env vars unset");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 8 }),
            "programmatic extension takes precedence over emulator default when env vars are unset"
        );

        // Case 8: SPANNER_NUM_CHANNELS empty or whitespace string falls back to default
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("   ".to_string()), || None)
                .expect("whitespace SPANNER_NUM_CHANNELS should resolve to default");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "whitespace SPANNER_NUM_CHANNELS should default to dynamic pool"
        );

        // Case 8b: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL empty or whitespace string falls back to default (!is_emulator)
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("   ".to_string()))
                .expect("whitespace SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL should resolve to default");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "whitespace SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL should default to dynamic pool"
        );

        // Case 8c: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true explicitly overrides emulator static default
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, true, || None, || Some("true".to_string()))
                .expect("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true on emulator should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true must enable dynamic pool even on emulator"
        );

        // Case 9: SPANNER_NUM_CHANNELS overrides programmatic Dynamic ChannelPoolConfig extension
        let mut config = ClientConfig::default();
        let dynamic_config = DynamicChannelPoolConfig::default();
        config
            .extensions
            .insert(ChannelPoolConfig::Dynamic(dynamic_config.clone()));
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("2".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS override should resolve for dynamic extension");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(
                dynamic_config.with_initial_channels(2).with_min_channels(2)
            ),
            "SPANNER_NUM_CHANNELS takes precedence over dynamic extension"
        );

        // Case 10: SPANNER_NUM_CHANNELS overrides StaticChannelPoolConfig struct extension
        let mut config = ClientConfig::default();
        config
            .extensions
            .insert(StaticChannelPoolConfig { num_channels: 6 });
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("2".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS override should resolve for static struct");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 2 }),
            "SPANNER_NUM_CHANNELS takes precedence over static struct extension"
        );

        // Case 11: SPANNER_NUM_CHANNELS overrides DynamicChannelPoolConfig struct extension
        let mut config = ClientConfig::default();
        let dynamic_config = DynamicChannelPoolConfig::default();
        config.extensions.insert(dynamic_config.clone());
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("2".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS override should resolve for dynamic struct");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(
                dynamic_config.with_initial_channels(2).with_min_channels(2)
            ),
            "SPANNER_NUM_CHANNELS takes precedence over dynamic struct extension"
        );

        // Case 12: SPANNER_NUM_CHANNELS overrides Arc<ChannelPoolConfig> extension
        let mut config = ClientConfig::default();
        config.extensions.insert(Arc::new(ChannelPoolConfig::Static(
            StaticChannelPoolConfig { num_channels: 7 },
        )));
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("2".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS override should resolve for Arc<ChannelPoolConfig>");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig { num_channels: 2 }),
            "SPANNER_NUM_CHANNELS takes precedence over Arc<ChannelPoolConfig> extension"
        );

        // Case 13: Invalid StaticChannelPoolConfig in extensions fails validation
        let mut config = ClientConfig::default();
        config
            .extensions
            .insert(StaticChannelPoolConfig { num_channels: 0 });
        let error = resolve_pool_config_with(&mut config, false, || None, || None)
            .expect_err("should fail when StaticChannelPoolConfig in extensions is invalid");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("num_channels must be at least 1"),
            "error should indicate invalid channels: {debug_error}"
        );

        // Case 14: Invalid DynamicChannelPoolConfig in extensions fails validation
        let mut config = ClientConfig::default();
        let invalid_dynamic = DynamicChannelPoolConfig {
            initial_channels: 0,
            ..Default::default()
        };
        config.extensions.insert(invalid_dynamic);
        let error = resolve_pool_config_with(&mut config, false, || None, || None)
            .expect_err("should fail when DynamicChannelPoolConfig in extensions is invalid");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("initial_channels must be between min_channels and max_channels"),
            "error should indicate invalid initial_channels: {debug_error}"
        );

        // Case 15: Invalid Arc<ChannelPoolConfig> in extensions fails validation
        let mut config = ClientConfig::default();
        config.extensions.insert(Arc::new(ChannelPoolConfig::Static(
            StaticChannelPoolConfig { num_channels: 0 },
        )));
        let error = resolve_pool_config_with(&mut config, false, || None, || None)
            .expect_err("should fail when Arc<ChannelPoolConfig> in extensions is invalid");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("num_channels must be at least 1"),
            "error should indicate invalid channels: {debug_error}"
        );

        // Case 16: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true resolves to default dynamic pool
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("true".to_string()))
                .expect("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true should produce default dynamic pool"
        );

        // Case 17: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL accepts truthy values ("1", "yes", "on", "t")
        for truthy in ["1", "yes", "on", "t", "TRUE", "Yes "] {
            let mut config = ClientConfig::default();
            let pool_config =
                resolve_pool_config_with(&mut config, false, || None, || Some(truthy.to_string()))
                    .expect("truthy value should resolve");
            assert_eq!(
                pool_config,
                ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
                "'{truthy}' must enable dynamic channel pool"
            );
        }

        // Case 18: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false falls back to default static pool
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("false".to_string()))
                .expect("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig::default()),
            "SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false should fall back to static pool"
        );

        // Case 19: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true overrides programmatic static configuration
        let mut config = ClientConfig::default();
        config.extensions.insert(StaticChannelPoolConfig::new(2));
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("true".to_string()))
                .expect("env override should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true takes precedence over programmatic static config"
        );

        // Case 20: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false overrides programmatic dynamic configuration
        let mut config = ClientConfig::default();
        let custom_dynamic = DynamicChannelPoolConfig::new().with_min_channels(2);
        config.extensions.insert(custom_dynamic);
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("false".to_string()))
                .expect("env override should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig::default()),
            "SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false takes precedence over programmatic dynamic config"
        );

        // Case 21: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true with SPANNER_NUM_CHANNELS=8
        let mut config = ClientConfig::default();
        let pool_config = resolve_pool_config_with(
            &mut config,
            false,
            || Some("8".to_string()),
            || Some("true".to_string()),
        )
        .expect("dynamic pool with custom channels should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(
                DynamicChannelPoolConfig::default()
                    .with_initial_channels(8)
                    .with_min_channels(8)
            ),
            "SPANNER_NUM_CHANNELS sets initial and min channels when dynamic pool is enabled"
        );

        // Case 22: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true with SPANNER_NUM_CHANNELS > max_channels (e.g. 300) fails validation
        let mut config = ClientConfig::default();
        let error = resolve_pool_config_with(
            &mut config,
            false,
            || Some("300".to_string()),
            || Some("true".to_string()),
        )
        .expect_err("should fail when SPANNER_NUM_CHANNELS exceeds maximum supported limit");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("max_channels cannot exceed maximum supported limit")
                || debug_error.contains("min_channels"),
            "error should indicate max_channels limit exceeded: {debug_error}"
        );

        // Case 23: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true with invalid SPANNER_NUM_CHANNELS format
        let mut config = ClientConfig::default();
        let error = resolve_pool_config_with(
            &mut config,
            false,
            || Some("invalid_number".to_string()),
            || Some("true".to_string()),
        )
        .expect_err("should fail when SPANNER_NUM_CHANNELS is not a valid integer");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("InvalidDigit"),
            "error should indicate invalid integer format: {debug_error}"
        );

        // Case 24: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true with whitespace SPANNER_NUM_CHANNELS
        let mut config = ClientConfig::default();
        let pool_config = resolve_pool_config_with(
            &mut config,
            false,
            || Some("   ".to_string()),
            || Some("true".to_string()),
        )
        .expect("whitespace SPANNER_NUM_CHANNELS should be ignored");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
            "whitespace SPANNER_NUM_CHANNELS must fall back to default dynamic pool"
        );

        // Case 25: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true with SPANNER_NUM_CHANNELS=0 fails validation
        let mut config = ClientConfig::default();
        let error = resolve_pool_config_with(
            &mut config,
            false,
            || Some("0".to_string()),
            || Some("true".to_string()),
        )
        .expect_err("should fail when dynamic channels configured as 0");
        let debug_error = format!("{error:?}");
        assert!(
            debug_error.contains("min_channels must be at least 1"),
            "error should indicate invalid channels for dynamic pool: {debug_error}"
        );

        // Case 26: SPANNER_NUM_CHANNELS raises max_channels on programmatic dynamic config when within MAX_SUPPORTED_CHANNELS
        let mut config = ClientConfig::default();
        let custom_dynamic = DynamicChannelPoolConfig::new()
            .with_initial_channels(2)
            .with_min_channels(2)
            .with_max_channels(4);
        config.extensions.insert(custom_dynamic);
        let pool_config =
            resolve_pool_config_with(&mut config, false, || Some("8".to_string()), || None)
                .expect("SPANNER_NUM_CHANNELS=8 should adjust dynamic max_channels");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(
                DynamicChannelPoolConfig::new()
                    .with_initial_channels(8)
                    .with_min_channels(8)
                    .with_max_channels(8)
            ),
            "SPANNER_NUM_CHANNELS=8 must raise dynamic max_channels when programmatic max_channels was lower"
        );

        // Case 27: Invalid SPANNER_NUM_CHANNELS fails fast even when programmatic config is present
        let mut config = ClientConfig::default();
        config.extensions.insert(StaticChannelPoolConfig::new(2));
        let error = resolve_pool_config_with(
            &mut config,
            false,
            || Some("not_a_number".to_string()),
            || None,
        )
        .expect_err("invalid SPANNER_NUM_CHANNELS must fail fast despite programmatic config");
        assert!(
            format!("{error:?}").contains("InvalidDigit"),
            "error should indicate invalid integer: {error:?}"
        );

        // Case 28: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=true preserves programmatic dynamic tuning
        let mut config = ClientConfig::default();
        let custom_dynamic = DynamicChannelPoolConfig::new()
            .with_initial_channels(3)
            .with_min_channels(3)
            .with_max_channels(10);
        config.extensions.insert(custom_dynamic.clone());
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("true".to_string()))
                .expect("matching dynamic env + programmatic dynamic config should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Dynamic(custom_dynamic),
            "programmatic dynamic config tuning should be preserved when env selects dynamic"
        );

        // Case 29: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL accepts explicit falsy values ("0", "no", "off", "f", "FALSE", "No ")
        for falsy in ["0", "no", "off", "f", "FALSE", "No "] {
            let mut config = ClientConfig::default();
            config
                .extensions
                .insert(DynamicChannelPoolConfig::new().with_min_channels(2));
            let pool_config =
                resolve_pool_config_with(&mut config, false, || None, || Some(falsy.to_string()))
                    .expect("explicit falsy value should resolve");
            assert_eq!(
                pool_config,
                ChannelPoolConfig::Static(StaticChannelPoolConfig::default()),
                "'{falsy}' must override programmatic dynamic pool with static pool"
            );
        }

        // Case 30: Unrecognized SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL values are ignored
        for unrecognized in ["enabled", "maybe", "not_a_bool"] {
            let mut config = ClientConfig::default();
            let custom_dynamic = DynamicChannelPoolConfig::new()
                .with_min_channels(2)
                .with_max_channels(10);
            config.extensions.insert(custom_dynamic.clone());
            let pool_config = resolve_pool_config_with(
                &mut config,
                false,
                || None,
                || Some(unrecognized.to_string()),
            )
            .expect("unrecognized value should fall back to programmatic dynamic config");
            assert_eq!(
                pool_config,
                ChannelPoolConfig::Dynamic(custom_dynamic),
                "unrecognized '{unrecognized}' must preserve programmatic dynamic pool"
            );

            let mut config = ClientConfig::default();
            config.extensions.insert(StaticChannelPoolConfig::new(2));
            let pool_config = resolve_pool_config_with(
                &mut config,
                false,
                || None,
                || Some(unrecognized.to_string()),
            )
            .expect("unrecognized value should fall back to programmatic static config");
            assert_eq!(
                pool_config,
                ChannelPoolConfig::Static(StaticChannelPoolConfig::new(2)),
                "unrecognized '{unrecognized}' must preserve programmatic static pool"
            );

            let mut config = ClientConfig::default();
            let pool_config = resolve_pool_config_with(
                &mut config,
                false,
                || None,
                || Some(unrecognized.to_string()),
            )
            .expect("unrecognized value should fall back to default dynamic pool");
            assert_eq!(
                pool_config,
                ChannelPoolConfig::Dynamic(DynamicChannelPoolConfig::default()),
                "unrecognized '{unrecognized}' must preserve default dynamic pool"
            );
        }

        // Case 31: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false preserves programmatic static config
        let mut config = ClientConfig::default();
        config.extensions.insert(StaticChannelPoolConfig::new(6));
        let pool_config =
            resolve_pool_config_with(&mut config, false, || None, || Some("false".to_string()))
                .expect("matching static env + programmatic static config should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig::new(6)),
            "programmatic static channel count must be preserved when env selects static"
        );

        // Case 32: SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false on emulator defaults to 1-channel static pool
        let mut config = ClientConfig::default();
        let pool_config =
            resolve_pool_config_with(&mut config, true, || None, || Some("false".to_string()))
                .expect("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false on emulator should resolve");
        assert_eq!(
            pool_config,
            ChannelPoolConfig::Static(StaticChannelPoolConfig::new(1)),
            "SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL=false on emulator must keep 1-channel static pool"
        );
    }

    #[tokio_test_no_panics]
    async fn client_builder_with_extension_configures_channel_pool() {
        let mock = MockSpanner::new();
        let (address, _server) = start("0.0.0.0:0", mock)
            .await
            .expect("Failed to start mock server");

        // Case A: using with_extension directly with ChannelPoolConfig
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_extension(ChannelPoolConfig::Static(StaticChannelPoolConfig {
                num_channels: 3,
            }))
            .build()
            .await
            .expect("build client with with_extension override");

        assert_eq!(
            spanner.active_channel_count(),
            3,
            "Channel pool must have 3 channels from with_extension override"
        );

        // Case B: using with_channel_pool helper
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig { num_channels: 2 })
            .build()
            .await
            .expect("build client with with_channel_pool override");

        assert_eq!(
            spanner.active_channel_count(),
            2,
            "Channel pool must have 2 channels from with_channel_pool override"
        );

        // Case C: using with_extension with StaticChannelPoolConfig directly
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_extension(StaticChannelPoolConfig { num_channels: 3 })
            .build()
            .await
            .expect("build client with StaticChannelPoolConfig extension");

        assert_eq!(
            spanner.active_channel_count(),
            3,
            "Channel pool must have 3 channels from StaticChannelPoolConfig extension"
        );

        // Case D: using with_extension with DynamicChannelPoolConfig directly
        let dynamic_config = DynamicChannelPoolConfig::new()
            .with_initial_channels(2)
            .with_min_channels(2)
            .with_max_channels(4);
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_extension(dynamic_config)
            .build()
            .await
            .expect("build client with DynamicChannelPoolConfig extension");

        assert_eq!(
            spanner.active_channel_count(),
            2,
            "Channel pool must have 2 channels from DynamicChannelPoolConfig extension"
        );

        // Case E: using with_extension with Arc<ChannelPoolConfig>
        let spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_extension(Arc::new(ChannelPoolConfig::Static(
                StaticChannelPoolConfig { num_channels: 3 },
            )))
            .build()
            .await
            .expect("build client with Arc<ChannelPoolConfig> extension");

        assert_eq!(
            spanner.active_channel_count(),
            3,
            "Channel pool must have 3 channels from Arc<ChannelPoolConfig> extension"
        );
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn builder_endpoint_trimming_and_cloud_monitoring_eligibility() -> anyhow::Result<()> {
        use crate::observability::metrics::{CloudMonitoringDecision, Observability};

        let standard_client = Spanner::builder()
            .with_endpoint("https://spanner.googleapis.com///")
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        assert_eq!(
            standard_client.config().endpoint.as_deref(),
            Some("https://spanner.googleapis.com")
        );
        let decision = Observability::should_enable_cloud_monitoring_decision(
            standard_client.config(),
            standard_client.instance_type(),
            standard_client.is_emulator(),
            standard_client.is_stub(),
            standard_client.export_builtin_metrics_to_cloud_monitoring(),
            None,
            None,
        );
        assert_eq!(
            decision,
            CloudMonitoringDecision::Enabled,
            "trimmed standard endpoint should remain eligible for Cloud Monitoring"
        );

        let tpc_client = Spanner::builder()
            .with_endpoint("https://spanner.tpc.example///")
            .with_credentials(Anonymous::new().build())
            .with_export_builtin_metrics_to_cloud_monitoring(true)
            .build()
            .await?;
        assert_eq!(
            tpc_client.config().endpoint.as_deref(),
            Some("https://spanner.tpc.example")
        );
        let observability = Observability::init(
            tpc_client.config(),
            tpc_client.instance_type(),
            "projects/p/instances/i/databases/d",
            tpc_client.is_emulator(),
            tpc_client.is_stub(),
            tpc_client.export_builtin_metrics_to_cloud_monitoring(),
            tpc_client.export_builtin_metrics_to_custom_provider(),
            tpc_client.meter_provider(),
        )
        .await;
        assert!(
            !observability.is_enabled(),
            "endpoint-only TPC client must disable Cloud Monitoring even when opted in"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn builder_custom_universe_with_mismatched_credentials_fails_closed() {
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

        let credentials = Credentials::from(StaticUniverseCredentials("googleapis.com"));

        let error = Spanner::builder()
            .with_endpoint("https://spanner.tpc.example")
            .with_universe_domain("tpc.example")
            .with_credentials(credentials)
            .build()
            .await
            .expect_err("mismatched universe credentials must fail in Spanner::builder()");

        assert!(
            error.is_universe_domain_mismatch(),
            "expected universe domain mismatch error, got {error:?}"
        );
    }
}
