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

use super::endpoint::{ResolvedEndpoint, resolve_endpoint};
use super::from_status::to_gax_error;
use super::grpc_helpers;
use super::transport_policies::TransportPolicies;
use crate::grpc::tonic::{Extensions, Response as TonicResponse, Result as TonicResult};
use crate::options::{ClientConfig, InstrumentationClientInfo};
use google_cloud_auth::credentials::Credentials;
use google_cloud_gax::Result as GaxResult;
use google_cloud_gax::client_builder::{Error as BuilderError, Result as ClientBuilderResult};
use google_cloud_gax::error::Error;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::polling_backoff_policy::PollingBackoffPolicy;
use google_cloud_gax::polling_error_policy::PollingErrorPolicy;
use grpc::client::{CallOptions, Channel, RequestHeaders};
use grpc::credentials::rustls::client::{ClientTlsConfig, RustlsChannelCredentials};
use grpc::credentials::{ChannelCredentials, LocalChannelCredentials};
use http::HeaderMap;
use metadata::from_header_map;
use std::sync::Arc;
use std::time::Duration;

pub mod bidi;
mod metadata;
mod receive;
mod send;
#[cfg(test)]
pub(crate) mod testing;
mod unary;

pub use bidi::GrpcRustStreaming;

/// A gRPC client backed by the [grpc-rust][grpc] crate.
#[derive(Clone)]
pub struct GrpcRustClient {
    inner: Arc<GrpcRustClientInner>,
}

struct GrpcRustClientInner {
    credentials: Credentials,
    transport_metric: crate::observability::TransportMetric,
    tracing_attributes: Option<super::TracingAttributes>,
    endpoint: ResolvedEndpoint,
    invoker: Channel,
    transport_policies: TransportPolicies,
    extensions: crate::options::Extensions,
}

impl GrpcRustClient {
    pub async fn new(config: ClientConfig, default_endpoint: &str) -> ClientBuilderResult<Self> {
        Self::build(config, default_endpoint, None).await
    }

    pub async fn new_with_instrumentation(
        config: ClientConfig,
        default_endpoint: &str,
        instrumentation: &'static InstrumentationClientInfo,
    ) -> ClientBuilderResult<Self> {
        Self::build(config, default_endpoint, Some(instrumentation)).await
    }

    pub async fn execute<Request, Response>(
        &self,
        extensions: Extensions,
        path: http::uri::PathAndQuery,
        request: Request,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> GaxResult<TonicResponse<Response>>
    where
        Request: prost::Message + Clone,
        Response: prost::Message + Default,
    {
        Self::note_ignored_extensions(&extensions);
        let headers = grpc_helpers::make_grpc_rust_headers(
            &self.inner.extensions,
            api_client_header,
            request_params,
            &options,
        )?;
        self.retry_loop::<Request, Response>(path, request, options, headers)
            .await
    }

    async fn retry_loop<Request, Response>(
        &self,
        path: http::uri::PathAndQuery,
        request: Request,
        options: RequestOptions,
        headers: HeaderMap,
    ) -> GaxResult<TonicResponse<Response>>
    where
        Request: prost::Message + Clone,
        Response: prost::Message + Default,
    {
        let this = self.clone();
        grpc_helpers::run_retry_loop(
            &self.inner.transport_policies,
            options,
            async move |options, prior_attempt_count, remaining_time| {
                this.request_attempt::<Request, Response>(
                    path.clone(),
                    request.clone(),
                    options,
                    remaining_time,
                    headers.clone(),
                    prior_attempt_count,
                )
                .await
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn request_attempt<Request, Response>(
        &self,
        path: http::uri::PathAndQuery,
        request: Request,
        options: &RequestOptions,
        remaining_time: Option<Duration>,
        headers: HeaderMap,
        prior_attempt_count: i64,
    ) -> GaxResult<TonicResponse<Response>>
    where
        Request: prost::Message,
        Response: prost::Message + Default,
    {
        let span = grpc_helpers::unary_make_request_span(
            self.inner.tracing_attributes.as_ref(),
            &path,
            prior_attempt_count,
        );

        let mut headers = grpc_helpers::add_auth_headers(headers, &self.inner.credentials).await?;

        crate::observability::propagation::inject_context(&span, &mut headers);

        let mut call_options = CallOptions::default();
        let timeout = crate::options::resolve_effective_timeout(
            options,
            self.inner.transport_policies.attempt_timeout(),
            remaining_time,
        );
        if let Some(timeout) = timeout {
            call_options.set_deadline(std::time::Instant::now() + timeout);
        }

        let metadata = from_header_map(headers)?;
        let request_headers = RequestHeaders::new()
            .with_method_name(path.as_str())
            .with_metadata(metadata);

        let invoker = &self.inner.invoker;

        grpc_helpers::record_grpc_request(&path);

        let pending = async move {
            // NOTE(#5991): This is needed because currently grpc-rust ignores the `CallOptions` deadline.
            if let Some(timeout) = timeout {
                match tokio::time::timeout(
                    timeout,
                    unary::invoke_unary(invoker, request_headers, request, call_options),
                )
                .await
                {
                    Ok(res) => res.map_err(to_gax_error),
                    Err(_) => Err(Error::timeout(tonic::Status::deadline_exceeded(
                        "grpc-rust call timeout",
                    ))),
                }
            } else {
                unary::invoke_unary(invoker, request_headers, request, call_options)
                    .await
                    .map_err(to_gax_error)
            }
        };

        grpc_helpers::unary_wrap_and_record_request(
            self.inner.transport_metric.clone(),
            span,
            prior_attempt_count,
            pending,
        )
        .await
    }

    pub async fn bidi_stream<Request, Response>(
        &self,
        extensions: Extensions,
        path: http::uri::PathAndQuery,
        request: impl tokio_stream::Stream<Item = Request> + Send + 'static,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> GaxResult<TonicResponse<GrpcRustStreaming<Response>>>
    where
        Request: prost::Message + 'static,
        Response: prost::Message + Default + Send + 'static,
    {
        self.bidi_stream_with_status(
            extensions,
            path,
            request,
            options,
            api_client_header,
            request_params,
        )
        .await?
        .map_err(to_gax_error)
    }

    pub async fn bidi_stream_with_status<Request, Response>(
        &self,
        extensions: Extensions,
        path: http::uri::PathAndQuery,
        request: impl tokio_stream::Stream<Item = Request> + Send + 'static,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> GaxResult<TonicResult<TonicResponse<GrpcRustStreaming<Response>>>>
    where
        Request: prost::Message + 'static,
        Response: prost::Message + Default + Send + 'static,
    {
        Self::note_ignored_extensions(&extensions);
        let headers = grpc_helpers::streaming_grpc_rust_headers(
            &self.inner.extensions,
            &self.inner.credentials,
            api_client_header,
            request_params,
            &options,
        )
        .await?;
        let metadata = from_header_map(headers)?;
        let request_headers = RequestHeaders::new()
            .with_method_name(path.as_str())
            .with_metadata(metadata);

        grpc_helpers::record_grpc_request(&path);
        let result = bidi::invoke_bidi(&self.inner.invoker, request_headers, request).await;
        grpc_helpers::record_grpc_result(&result);
        Ok(result)
    }

    pub fn get_polling_error_policy(
        &self,
        options: &RequestOptions,
    ) -> Arc<dyn PollingErrorPolicy> {
        self.inner
            .transport_policies
            .get_polling_error_policy(options)
    }

    pub fn get_polling_backoff_policy(
        &self,
        options: &RequestOptions,
    ) -> Arc<dyn PollingBackoffPolicy> {
        self.inner
            .transport_policies
            .get_polling_backoff_policy(options)
    }

    async fn build(
        config: ClientConfig,
        default_endpoint: &str,
        instrumentation: Option<&'static InstrumentationClientInfo>,
    ) -> ClientBuilderResult<Self> {
        Self::check_unsupported_config(&config)?;

        let credentials = grpc_helpers::make_credentials(&config)?;
        let tracing_enabled = crate::options::tracing_enabled(&config);
        let universe_domain =
            crate::universe_domain::resolve(config.universe_domain.as_deref(), &credentials)
                .await?;
        let endpoint = resolve_endpoint(
            config.endpoint.as_deref(),
            default_endpoint,
            &universe_domain,
        )?;
        let tracing_attributes =
            tracing_enabled.then(|| endpoint.tracing_attributes(instrumentation));
        // An endpoint override changes where the client connects, while
        // requests keep the authority from `origin`.
        let (dns_target, authority) = channel_target_and_authority(&endpoint);
        let channel_credentials = make_channel_credentials(&endpoint)?;

        // NOTE: The existing Tonic-based `Client` uses
        // `Channel::balance_channel()` and inserts
        // max(1, grpc_subchannel_count) copies of the endpoint. This creates
        // independently connected subchannels behind Tonic's load balancer.
        // While grpc-rust internally supports a `round_robin` policy, it is not
        // exposed for use.
        //
        // For now, ignore `grpc_subchannel_count` and use grpc-rust's default
        // `pick_first`. If measurements show that this isn't sufficient, we
        // can consider implementing a connection pool.
        let invoker = Channel::builder(dns_target, channel_credentials)
            .authority(authority)
            .build();

        Ok(Self {
            inner: Arc::new(GrpcRustClientInner {
                credentials,
                transport_metric: crate::observability::TransportMetric::new(instrumentation),
                tracing_attributes,
                endpoint,
                invoker,
                transport_policies: TransportPolicies::from_config(&config),
                extensions: config.extensions,
            }),
        })
    }

    /// Checks `config` for settings that grpc-rust does not support.
    fn check_unsupported_config(config: &ClientConfig) -> ClientBuilderResult<()> {
        // These are present in `ClientConfig` but are not supported by
        // grpc-rust.
        debug_assert!(
            config.grpc_request_buffer_capacity.is_none(),
            "grpc_request_buffer_capacity is not supported by grpc-rust"
        );
        debug_assert!(
            config.grpc_max_header_list_size.is_none(),
            "grpc_max_header_list_size is not supported by grpc-rust"
        );
        // Ignoring a custom TLS config would silently drop its root
        // certificates or client identity, so fail fast instead.
        if config
            .extensions
            .get::<tonic::transport::ClientTlsConfig>()
            .is_some()
        {
            return Err(BuilderError::transport(
                "custom ClientTlsConfig is not supported by the grpc-rust transport",
            ));
        }
        Ok(())
    }

    fn note_ignored_extensions(extensions: &Extensions) {
        if !extensions.is_empty() {
            tracing::debug!(
                extension_count = extensions.len(),
                "grpc-rust request extensions are not propagated"
            );
        }
    }
}

impl std::fmt::Debug for GrpcRustClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcRustClient")
            .field("transport_metric", &self.inner.transport_metric)
            .field("endpoint", &self.inner.endpoint)
            .field("tracing_attributes", &self.inner.tracing_attributes)
            .finish()
    }
}

/// Returns the grpc-rust DNS target and request authority for `endpoint`.
fn channel_target_and_authority(endpoint: &ResolvedEndpoint) -> (String, &str) {
    let dns_target = resolve_dns_target(&endpoint.host, endpoint.port);
    let authority = endpoint
        .origin
        .authority()
        .expect("host::origin always returns a URI with an authority")
        .as_str();
    (dns_target, authority)
}

/// Resolves a host and port into a DNS target.
fn resolve_dns_target(host: &str, port: Option<u16>) -> String {
    match port {
        Some(port) => format!("dns:///{host}:{port}"),
        None => format!("dns:///{host}"),
    }
}

fn make_channel_credentials(
    endpoint: &ResolvedEndpoint,
) -> ClientBuilderResult<Arc<dyn ChannelCredentials>> {
    if endpoint.use_tls {
        Ok(make_tls_credentials()?)
    } else {
        Ok(LocalChannelCredentials::new_arc())
    }
}

// NOTE: Tonic first uses an installed process-default CryptoProvider;
// otherwise, it selects the provider enabled through its Cargo features. In
// contrast, grpc-rust's RustlsChannelCredentials::new requires a
// process-wide rustls CryptoProvider to be installed.
//
// For now, we install aws-lc-rs if the _default-rustls-provider feature
// is enabled; otherwise, we raise an error if the user hasn't installed
// a process-wide one.
fn make_tls_credentials() -> ClientBuilderResult<Arc<RustlsChannelCredentials>> {
    #[cfg(feature = "_default-rustls-provider")]
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    RustlsChannelCredentials::new(ClientTlsConfig::new())
        .map(Arc::new)
        .map_err(|source| {
            BuilderError::transport(format!(
                "failed to create grpc-rust TLS credentials: {source}"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use pretty_assertions::assert_eq;
    use test_case::test_case;

    static TEST_INFO: InstrumentationClientInfo = InstrumentationClientInfo {
        service_name: "test-service",
        client_version: "1.0.0",
        client_artifact: "test-artifact",
        default_host: "example.com",
    };

    #[test_case(None, "dns:///storage.googleapis.com:443", "storage.googleapis.com"; "default endpoint")]
    #[test_case(Some("https://private.googleapis.com"), "dns:///private.googleapis.com:443", "storage.googleapis.com"; "private endpoint")]
    #[test_case(Some("http://[::1]:8080"), "dns:///[::1]:8080", "[::1]:8080"; "IPv6 emulator")]
    fn channel_target_and_authority_cases(
        endpoint: Option<&str>,
        want_target: &str,
        want_authority: &str,
    ) -> anyhow::Result<()> {
        // Arrange
        let resolved = resolve_endpoint(
            endpoint,
            "https://storage.googleapis.com",
            crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN,
        )?;

        // Act
        let (dns_target, authority) = channel_target_and_authority(&resolved);

        // Assert
        assert_eq!(dns_target, want_target);
        assert_eq!(authority, want_authority);
        Ok(())
    }

    #[test_case("storage.googleapis.com", Some(443), "dns:///storage.googleapis.com:443"; "domain")]
    #[test_case("127.0.0.1", Some(8080), "dns:///127.0.0.1:8080"; "IPv4")]
    #[test_case("[::1]", Some(8080), "dns:///[::1]:8080"; "bracketed IPv6")]
    #[test_case("example.com", None, "dns:///example.com"; "domain without port")]
    fn resolve_dns_target_cases(host: &str, port: Option<u16>, want: &str) {
        // Act
        let got = resolve_dns_target(host, port);

        // Assert
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn new_does_not_construct_tracing_attributes_when_tracing_is_disabled()
    -> anyhow::Result<()> {
        // Arrange
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.tracing = false;

        // Act
        let client = GrpcRustClient::new(config, "http://example.com:8080").await?;

        // Assert
        assert!(client.inner.tracing_attributes.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn new_constructs_tracing_attributes_without_instrumentation() -> anyhow::Result<()> {
        // Arrange
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.tracing = true;

        // Act
        let client = GrpcRustClient::new(config, "http://example.com:8080").await?;

        // Assert
        let attributes = client
            .inner
            .tracing_attributes
            .as_ref()
            .expect("tracing should be configured");
        assert_eq!(attributes.server_address, "example.com");
        assert_eq!(attributes.server_port, Some(8080));
        assert_eq!(attributes.url_domain, "example.com");
        assert_eq!(attributes.instrumentation, None);
        Ok(())
    }

    #[tokio::test]
    async fn new_with_instrumentation_constructs_tracing_attributes_with_instrumentation()
    -> anyhow::Result<()> {
        // Arrange
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.tracing = true;

        // Act
        let client =
            GrpcRustClient::new_with_instrumentation(config, "http://example.com:8080", &TEST_INFO)
                .await?;

        // Assert
        let attributes = client
            .inner
            .tracing_attributes
            .as_ref()
            .expect("tracing should be configured");
        assert_eq!(attributes.server_address, "example.com");
        assert_eq!(attributes.server_port, Some(8080));
        assert_eq!(attributes.url_domain, "example.com");
        assert_eq!(attributes.instrumentation, Some(&TEST_INFO));
        Ok(())
    }

    #[tokio::test]
    async fn new_rejects_custom_tonic_tls_config() {
        // Arrange
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config
            .extensions
            .insert(tonic::transport::ClientTlsConfig::new());

        // Act
        let err = GrpcRustClient::new(config, "https://example.com")
            .await
            .expect_err("a custom ClientTlsConfig should be rejected");

        // Assert
        assert!(err.is_transport(), "{err:?}");
        assert!(format!("{err:?}").contains("ClientTlsConfig"), "{err:?}");
    }

    #[tokio::test]
    async fn getting_polling_policies_forwards_to_transport_policies() -> anyhow::Result<()> {
        // Arrange
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        let client = GrpcRustClient::new(config, "http://example.com:8080").await?;
        let options = RequestOptions::default();

        // Assert
        assert!(Arc::ptr_eq(
            &client.get_polling_error_policy(&options),
            &client
                .inner
                .transport_policies
                .get_polling_error_policy(&options)
        ));
        assert!(Arc::ptr_eq(
            &client.get_polling_backoff_policy(&options),
            &client
                .inner
                .transport_policies
                .get_polling_backoff_policy(&options)
        ));

        Ok(())
    }

    #[test_case("https://example.com", "tls"; "tls endpoint")]
    #[test_case("http://localhost:8080", "local"; "non-tls endpoint")]
    fn make_channel_credentials_selects_protocol(
        endpoint: &str,
        want_protocol: &str,
    ) -> anyhow::Result<()> {
        // Arrange
        let resolved = resolve_endpoint(
            Some(endpoint),
            "https://example.com",
            crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN,
        )?;

        // Act
        let creds = make_channel_credentials(&resolved)?;

        // Assert
        assert_eq!(creds.info().security_protocol(), want_protocol);
        Ok(())
    }
}
