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

//! Implements the common features of all gRPC-based client.

pub mod from_status;
mod grpc_helpers;
#[cfg(google_cloud_unstable_grpc_rust)]
mod grpc_rust;
pub mod status;
pub(crate) mod streaming;
pub mod tonic;
mod transport_policies;
#[cfg(google_cloud_unstable_grpc_rust)]
pub use grpc_rust::{GrpcRustClient, GrpcRustStreaming};

use crate::attempt_interceptor::AttemptInterceptor;
use crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN;
use ::tonic::client::Grpc;
use ::tonic::metadata::MetadataMap;
use ::tonic::transport::Channel;
use ::tonic::{Request as TonicRequest, Response as TonicResponse};
use from_status::to_gax_error;
use futures::TryFutureExt;
use google_cloud_auth::credentials::Credentials;
use google_cloud_gax::Result;
use google_cloud_gax::client_builder::Error as BuilderError;
use google_cloud_gax::client_builder::Result as ClientBuilderResult;
use google_cloud_gax::error::Error;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::polling_backoff_policy::PollingBackoffPolicy;
use google_cloud_gax::polling_error_policy::PollingErrorPolicy;
use google_cloud_gax::response::{Parts, Response};
use google_cloud_gax::retry_loop_internal::retry_loop;
use grpc_helpers::{add_auth_headers, make_credentials, make_headers};
use http::HeaderMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tracing::Instrument as _;
use transport_policies::TransportPolicies;

// A tonic::transport::Channel always has a Buffer layer.
const DEFAULT_REQUEST_BUFFER_CAPACITY: usize = 1024;

pub type GrpcService = Channel;

/// The inner gRPC client type.
pub type InnerClient = Grpc<GrpcService>;

#[derive(Clone, Debug)]
pub struct TracingAttributes {
    pub server_address: String,
    pub server_port: Option<i64>,
    pub url_domain: String,
    pub instrumentation: Option<&'static crate::options::InstrumentationClientInfo>,
}

#[derive(Clone, Debug)]
pub struct Client {
    inner: InnerClient,
    metric: crate::observability::TransportMetric,
    tracing_attributes: Option<TracingAttributes>,
    credentials: Credentials,
    transport_policies: TransportPolicies,
    attempt_interceptor: Option<Arc<dyn AttemptInterceptor>>,
    extensions: crate::options::Extensions,
}

impl Client {
    /// Create a new client.
    pub async fn new(
        config: crate::options::ClientConfig,
        default_endpoint: &str,
    ) -> ClientBuilderResult<Self> {
        Self::build(config, default_endpoint, None).await
    }

    /// Create a new client with instrumentation info.
    pub async fn new_with_instrumentation(
        config: crate::options::ClientConfig,
        default_endpoint: &str,
        instrumentation: &'static crate::options::InstrumentationClientInfo,
    ) -> ClientBuilderResult<Self> {
        Self::build(config, default_endpoint, Some(instrumentation)).await
    }

    /// Returns a client with transport instrumentation disabled.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_gax_internal::grpc::Client;
    /// fn uninstrumented(client: &Client) -> Client {
    ///     client.clone().without_instrumentation()
    /// }
    /// ```
    ///
    /// Clears tracing attributes and disables transport metric recording while
    /// preserving the underlying gRPC channel, credentials, policies,
    /// extensions, and any configured `AttemptInterceptor`. Requests made
    /// through the returned client do not emit transport spans, logs, or
    /// metrics and do not mutate any active `RequestRecorder` in the current
    /// task.
    ///
    /// Outbound requests still propagate ambient `traceparent` headers,
    /// `execute_bidi_streaming` still inherits [`tracing::Span::current()`]
    /// onto its spawned task, hooks on a preserved `AttemptInterceptor` still
    /// run and may emit their own telemetry, and spans or events emitted by
    /// underlying dependencies still flow to the active subscriber. Wrap
    /// requests with
    /// [with_isolated_telemetry_context][crate::observability::with_isolated_telemetry_context]
    /// to detach inline caller contexts and prevent `execute_bidi_streaming`
    /// from inheriting the caller's span; work inside the spawned bidi task
    /// still runs under the global subscriber.
    pub fn without_instrumentation(mut self) -> Self {
        self.tracing_attributes = None;
        self.metric = crate::observability::TransportMetric::new(None);
        self
    }

    async fn build(
        config: crate::options::ClientConfig,
        default_endpoint: &str,
        instrumentation: Option<&'static crate::options::InstrumentationClientInfo>,
    ) -> ClientBuilderResult<Self> {
        let credentials = make_credentials(&config)?;
        let tracing_enabled = crate::options::tracing_enabled(&config);
        let universe_domain =
            crate::universe_domain::resolve(config.universe_domain.as_deref(), &credentials)
                .await?;

        let (inner, tracing_attributes) = Self::make_inner(
            &config,
            default_endpoint,
            tracing_enabled,
            &universe_domain,
            instrumentation,
        )
        .await?;

        Ok(Self {
            inner,
            metric: crate::observability::TransportMetric::new(
                tracing_enabled.then_some(instrumentation).flatten(),
            ),
            tracing_attributes,
            credentials,
            transport_policies: TransportPolicies::from_config(&config),
            attempt_interceptor: None,
            extensions: config.extensions,
        })
    }

    /// Sets the attempt interceptor for the client.
    pub fn set_attempt_interceptor(&mut self, interceptor: Arc<dyn AttemptInterceptor>) {
        self.attempt_interceptor = Some(interceptor);
    }

    /// Sends a request.
    pub async fn execute<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: Request,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> Result<tonic::Response<Response>>
    where
        Request: prost::Message + Clone + 'static,
        Response: prost::Message + Default + 'static,
    {
        let headers = make_headers(
            &self.extensions,
            api_client_header,
            request_params,
            &options,
        )?;
        self.retry_loop::<Request, Response>(extensions, path, request, options, headers)
            .await
    }

    /// Opens a bidirectional stream.
    pub async fn bidi_stream<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: impl tokio_stream::Stream<Item = Request> + Send + 'static,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> Result<tonic::Response<tonic::Streaming<Response>>>
    where
        Request: prost::Message + 'static,
        Response: prost::Message + Default + 'static,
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

    /// Opens a bidirectional stream.
    ///
    /// Some services (notably Storage) need to examine the `tonic::Status` to
    /// extract data from the error details. Typically this data is encoded
    /// using protobuf messages unavailable in this library.
    pub async fn bidi_stream_with_status<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: impl tokio_stream::Stream<Item = Request> + Send + 'static,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> Result<tonic::Result<tonic::Response<tonic::Streaming<Response>>>>
    where
        Request: prost::Message + 'static,
        Response: prost::Message + Default + 'static,
    {
        use ::tonic::IntoStreamingRequest;
        let headers = make_headers(
            &self.extensions,
            api_client_header,
            request_params,
            &options,
        )?;
        let mut headers = add_auth_headers(headers, &self.credentials).await?;
        self.intercept(&mut headers, 1);
        crate::observability::propagation::inject_context(&tracing::Span::current(), &mut headers);
        let metadata = tonic::MetadataMap::from_headers(headers);
        let request = ::tonic::Request::from_parts(metadata, extensions, request);
        let codec = tonic_prost::ProstCodec::<Request, Response>::default();
        let mut inner = self.inner.clone();
        inner.ready().await.map_err(Error::io)?;
        if self.tracing_attributes.is_some()
            && let Some(recorder) = crate::observability::RequestRecorder::current()
        {
            recorder.on_grpc_request(&path);
        }
        let result = inner
            .streaming(request.into_streaming_request(), path, codec)
            .await;
        if self.tracing_attributes.is_some()
            && let Some(recorder) = crate::observability::RequestRecorder::current()
        {
            match &result {
                Ok(_) => recorder.on_grpc_response(),
                Err(e) => recorder.on_grpc_error(&to_gax_error(e.clone())),
            }
        }
        Ok(result)
    }

    /// Opens a bidirectional stream with automatic model <-> proto conversion and channel management.
    pub fn execute_bidi_streaming<DomainReq, DomainResp, ProstReq, ProstResp>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> (
        google_cloud_gax::streaming::RequestSender<DomainReq>,
        google_cloud_gax::streaming::ResponseStream<DomainResp>,
    )
    where
        DomainReq: crate::prost::ToProto<ProstReq, Output = ProstReq> + Send + 'static,
        DomainResp: Send + 'static,
        ProstReq: prost::Message + Send + 'static,
        ProstResp: prost::Message + Default + crate::prost::FromProto<DomainResp> + 'static,
    {
        let (req_tx, req_stream) = streaming::create_request_channel(&options);
        let resp_rx = self.spawn_bidi_stream::<ProstReq, ProstResp>(
            extensions,
            path,
            req_stream,
            options,
            api_client_header,
            request_params,
        );

        (
            streaming::create_request_sender(req_tx),
            streaming::create_response_stream(resp_rx),
        )
    }

    fn spawn_bidi_stream<ProstReq, ProstResp>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        req_stream: tokio_stream::wrappers::ReceiverStream<ProstReq>,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> tokio::sync::oneshot::Receiver<Result<tonic::Response<tonic::Streaming<ProstResp>>>>
    where
        ProstReq: prost::Message + Send + 'static,
        ProstResp: prost::Message + Default + 'static,
    {
        let (mut resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        let client = self.clone();
        let request_params = request_params.to_string();
        let span = tracing::Span::current();
        let recorder = self
            .tracing_attributes
            .is_some()
            .then(crate::observability::RequestRecorder::current)
            .flatten();
        tokio::spawn(
            async move {
                let stream_fut = async move {
                    tokio::select! {
                        result = client.bidi_stream::<ProstReq, ProstResp>(
                            extensions,
                            path,
                            req_stream,
                            options,
                            api_client_header,
                            &request_params,
                        ) => {
                            let _ = resp_tx.send(result);
                        }
                        _ = resp_tx.closed() => {
                            // ResponseStream was dropped before the stream was established;
                            // abort the connection attempt immediately.
                        }
                    }
                    Ok::<(), Error>(())
                };
                if let Some(recorder) = recorder {
                    let _ = recorder.scope(stream_fut).await;
                } else {
                    let _ = stream_fut.await;
                }
            }
            .instrument(span),
        );
        resp_rx
    }

    /// Opens a server stream.
    pub async fn server_streaming<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: Request,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> Result<tonic::Response<tonic::Streaming<Response>>>
    where
        Request: prost::Message + Clone + 'static,
        Response: prost::Message + Default + 'static,
    {
        self.server_streaming_with_status(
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

    /// Opens a server stream with detailed status.
    #[allow(dead_code)]
    async fn server_streaming_with_status<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: Request,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> Result<tonic::Result<tonic::Response<tonic::Streaming<Response>>>>
    where
        Request: prost::Message + Clone + 'static,
        Response: prost::Message + Default + 'static,
    {
        use ::tonic::IntoRequest;
        let headers = make_headers(
            &self.extensions,
            api_client_header,
            request_params,
            &options,
        )?;
        let mut headers = add_auth_headers(headers, &self.credentials).await?;
        self.intercept(&mut headers, 1);
        crate::observability::propagation::inject_context(&tracing::Span::current(), &mut headers);
        let metadata = tonic::MetadataMap::from_headers(headers);
        let mut request = ::tonic::Request::from_parts(metadata, extensions, request);
        if let Some(timeout) = crate::options::resolve_effective_timeout(
            &options,
            self.transport_policies.attempt_timeout(),
            None,
        ) {
            request.set_timeout(timeout);
        }
        let codec = tonic_prost::ProstCodec::<Request, Response>::default();
        let mut inner = self.inner.clone();
        inner.ready().await.map_err(Error::io)?;
        if self.tracing_attributes.is_some()
            && let Some(recorder) = crate::observability::RequestRecorder::current()
        {
            recorder.on_grpc_request(&path);
        }
        let result = inner
            .server_streaming(request.into_request(), path, codec)
            .await;
        if self.tracing_attributes.is_some()
            && let Some(recorder) = crate::observability::RequestRecorder::current()
        {
            match &result {
                Ok(_) => recorder.on_grpc_response(),
                Err(e) => recorder.on_grpc_error(&to_gax_error(e.clone())),
            }
        }
        Ok(result)
    }

    /// Opens a server stream with automatic model <-> proto conversion and stream mapping.
    pub async fn execute_server_streaming<DomainReq, DomainResp, ProstReq, ProstResp>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: DomainReq,
        options: RequestOptions,
        api_client_header: &'static str,
        request_params: &str,
    ) -> Result<google_cloud_gax::streaming::ResponseStream<DomainResp>>
    where
        DomainReq: crate::prost::ToProto<ProstReq, Output = ProstReq>,
        DomainResp: Send + 'static,
        ProstReq: prost::Message + Clone + 'static,
        ProstResp: prost::Message + Default + crate::prost::FromProto<DomainResp> + 'static,
    {
        let req = request
            .to_proto()
            .map_err(google_cloud_gax::error::Error::ser)?;

        let result = self
            .server_streaming_with_status::<ProstReq, ProstResp>(
                extensions,
                path,
                req,
                options,
                api_client_header,
                request_params,
            )
            .await?
            .map_err(to_gax_error)?;

        let response_stream = google_cloud_gax::streaming::ResponseStream::from_stream(
            streaming::decode_response_stream(result.into_inner()),
        );

        Ok(response_stream)
    }

    /// Runs the retry loop.
    async fn retry_loop<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: Request,
        options: RequestOptions,
        headers: HeaderMap,
    ) -> Result<tonic::Response<Response>>
    where
        Request: prost::Message + 'static + Clone,
        Response: prost::Message + Default + 'static,
    {
        let idempotent = options.idempotent().unwrap_or(false);
        let retry_throttler = self.transport_policies.get_retry_throttler(&options);
        let retry_policy = self.transport_policies.get_retry_policy(&options);
        let backoff_policy = self.transport_policies.get_backoff_policy(&options);
        let this = self.clone();
        let mut prior_attempt_count: i64 = 0;
        let inner = async move |remaining_time: Option<Duration>| {
            let current_attempt = prior_attempt_count;
            prior_attempt_count += 1;
            this.clone()
                .request_attempt::<Request, Response>(
                    extensions.clone(),
                    path.clone(),
                    request.clone(),
                    &options,
                    remaining_time,
                    headers.clone(),
                    current_attempt,
                )
                .await
        };
        let sleep = async |d| tokio::time::sleep(d).await;
        retry_loop(
            inner,
            sleep,
            idempotent,
            retry_throttler,
            retry_policy,
            backoff_policy,
        )
        .await
    }

    /// Makes a single request attempt.
    #[allow(clippy::too_many_arguments)]
    async fn request_attempt<Request, Response>(
        &self,
        extensions: tonic::Extensions,
        path: http::uri::PathAndQuery,
        request: Request,
        options: &RequestOptions,
        remaining_time: Option<Duration>,
        headers: HeaderMap,
        prior_attempt_count: i64,
    ) -> Result<tonic::Response<Response>>
    where
        Request: prost::Message + 'static,
        Response: prost::Message + Default + 'static,
    {
        let span = grpc_helpers::unary_make_request_span(
            self.tracing_attributes.as_ref(),
            &path,
            prior_attempt_count,
        );

        #[allow(unused_mut)]
        let mut headers = add_auth_headers(headers, &self.credentials).await?;

        if !span.is_disabled() {
            crate::observability::propagation::inject_context(&span, &mut headers);
        } else {
            crate::observability::propagation::inject_context(
                &tracing::Span::current(),
                &mut headers,
            );
        }
        let attempt_number = prior_attempt_count as u32 + 1;
        let start_time = self.on_attempt_start(path.path(), attempt_number, &mut headers, options);

        let result = async {
            let metadata = MetadataMap::from_headers(headers);
            let mut request = TonicRequest::from_parts(metadata, extensions, request);

            if let Some(timeout) = crate::options::resolve_effective_timeout(
                options,
                self.transport_policies.attempt_timeout(),
                remaining_time,
            ) {
                request.set_timeout(timeout);
            }
            let codec = tonic_prost::ProstCodec::<Request, Response>::default();
            let mut inner = self.inner.clone();
            inner.ready().await.map_err(Error::io)?;

            if self.tracing_attributes.is_some()
                && let Some(recorder) = crate::observability::RequestRecorder::current()
            {
                recorder.on_grpc_request(&path);
            }

            let pending = inner
                .unary(request, path.clone(), codec)
                .map_err(to_gax_error);

            if self.tracing_attributes.is_some() {
                grpc_helpers::unary_wrap_and_record_request(
                    self.metric.clone(),
                    span,
                    prior_attempt_count,
                    pending,
                )
                .await
            } else {
                pending.await
            }
        }
        .await;

        self.on_attempt_complete(path.path(), attempt_number, start_time, result, options)
    }

    #[inline]
    fn intercept(&self, headers: &mut HeaderMap, attempt: u32) {
        if let Some(interceptor) = &self.attempt_interceptor {
            interceptor.intercept(headers, attempt);
        }
    }

    #[inline]
    fn on_attempt_start(
        &self,
        method: &str,
        attempt: u32,
        headers: &mut HeaderMap,
        options: &RequestOptions,
    ) -> Option<Instant> {
        self.attempt_interceptor
            .as_ref()
            .map(|interceptor| interceptor.on_attempt_start(method, attempt, headers, options))
    }

    #[inline]
    fn on_attempt_complete<Response>(
        &self,
        method: &str,
        attempt: u32,
        start_time: Option<Instant>,
        result: Result<TonicResponse<Response>>,
        options: &RequestOptions,
    ) -> Result<TonicResponse<Response>> {
        let (Some(interceptor), Some(start_time)) = (&self.attempt_interceptor, start_time) else {
            return result;
        };

        match result {
            Ok(response) => {
                let (metadata, message, extensions) = response.into_parts();
                let headers = metadata.into_headers();
                interceptor.on_attempt_complete(
                    method,
                    attempt,
                    start_time,
                    Some(&headers),
                    None,
                    options,
                );
                let metadata = MetadataMap::from_headers(headers);
                let response = TonicResponse::from_parts(metadata, message, extensions);
                Ok(response)
            }
            Err(error) => {
                interceptor.on_attempt_complete(
                    method,
                    attempt,
                    start_time,
                    error.http_headers(),
                    Some(&error),
                    options,
                );
                Err(error)
            }
        }
    }

    async fn make_inner(
        config: &crate::options::ClientConfig,
        default_endpoint: &str,
        tracing_enabled: bool,
        universe_domain: &str,
        instrumentation: Option<&'static crate::options::InstrumentationClientInfo>,
    ) -> ClientBuilderResult<(InnerClient, Option<TracingAttributes>)> {
        use ::tonic::transport::{Channel, channel::Change};
        let endpoint = Self::make_endpoint(
            config.endpoint.clone(),
            default_endpoint,
            universe_domain,
            config.grpc_max_header_list_size,
            config
                .extensions
                .get::<::tonic::transport::ClientTlsConfig>()
                .cloned(),
        )
        .await?;
        let (channel, tx) = Channel::balance_channel(
            config
                .grpc_request_buffer_capacity
                .unwrap_or(DEFAULT_REQUEST_BUFFER_CAPACITY),
        );
        let count = std::cmp::max(1, config.grpc_subchannel_count.unwrap_or_default());
        for i in 0..count {
            let _ = tx.send(Change::Insert(i, endpoint.clone())).await;
        }

        let default_uri = default_endpoint
            .parse::<::tonic::transport::Uri>()
            .map_err(BuilderError::transport)?;
        let default_host = default_uri.host().unwrap_or("").to_string();

        let uri = endpoint.uri();
        let host = uri.host().unwrap_or("").to_string();
        let port = uri.port_u16().or_else(|| match uri.scheme_str() {
            Some("https") => Some(443),
            Some("http") => Some(80),
            _ => None,
        });

        let attrs = TracingAttributes {
            server_address: host,
            server_port: port.map(|p| p as i64),
            url_domain: default_host.clone(),
            instrumentation,
        };

        let inner_client = InnerClient::new(channel).max_decoding_message_size(usize::MAX);
        if tracing_enabled {
            Ok((inner_client, Some(attrs)))
        } else {
            Ok((inner_client, None))
        }
    }

    async fn make_endpoint(
        endpoint: Option<String>,
        default_endpoint: &str,
        universe_domain: &str,
        grpc_max_header_list_size: Option<u32>,
        tls_config: Option<::tonic::transport::ClientTlsConfig>,
    ) -> ClientBuilderResult<::tonic::transport::Endpoint> {
        use ::tonic::transport::{ClientTlsConfig, Endpoint};

        let service_endpoint = default_endpoint.replace(DEFAULT_UNIVERSE_DOMAIN, universe_domain);
        let origin = crate::host::origin(endpoint.as_deref(), default_endpoint, universe_domain)
            .map_err(|e| e.client_builder())?;
        let target_endpoint = endpoint.unwrap_or(service_endpoint);
        let endpoint = Endpoint::from_shared(target_endpoint).map_err(BuilderError::transport)?;
        let endpoint = if endpoint
            .uri()
            .scheme()
            .is_some_and(|s| s == &http::uri::Scheme::HTTPS)
        {
            let tls_config =
                tls_config.unwrap_or_else(|| ClientTlsConfig::new().with_enabled_roots());
            endpoint
                .tls_config(tls_config)
                .map_err(BuilderError::transport)?
        } else if tls_config.is_some() {
            return Err(BuilderError::transport(
                "cannot configure TLS on non-HTTPS endpoint",
            ));
        } else {
            endpoint
        };
        let mut endpoint = endpoint.origin(origin).concurrency_limit(100);
        if let Some(limit) = grpc_max_header_list_size {
            endpoint = endpoint.http2_max_header_list_size(limit);
        }
        Ok(endpoint)
    }

    pub fn get_polling_error_policy(
        &self,
        options: &RequestOptions,
    ) -> Arc<dyn PollingErrorPolicy> {
        self.transport_policies.get_polling_error_policy(options)
    }

    pub fn get_polling_backoff_policy(
        &self,
        options: &RequestOptions,
    ) -> Arc<dyn PollingBackoffPolicy> {
        self.transport_policies.get_polling_backoff_policy(options)
    }
}

/// Convert a `tonic::Response` wrapping a prost message into a
/// `google_cloud_gax::response::Response` wrapping our equivalent message
pub fn to_gax_response<T, G>(response: tonic::Response<T>) -> Result<Response<G>>
where
    T: crate::prost::FromProto<G>,
{
    let (metadata, body, _extensions) = response.into_parts();
    Ok(Response::from_parts(
        Parts::new().set_headers(metadata.into_headers()),
        body.cnv().map_err(Error::deser)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::InstrumentationClientInfo;
    use ::tonic::transport::ClientTlsConfig;
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    static TEST_INFO: InstrumentationClientInfo = InstrumentationClientInfo {
        service_name: "test-service",
        client_version: "1.0.0",
        client_artifact: "test-artifact",
        default_host: "example.com",
    };

    async fn run_with_recorder<T, F>(f: F) -> (Result<T>, bool)
    where
        F: std::future::Future<Output = Result<T>>,
    {
        let recorder = crate::observability::RequestRecorder::new(TEST_INFO);
        let before = recorder.client_snapshot();
        let result = recorder.clone().scope(f).await;
        let unchanged = recorder.client_snapshot() == before;
        (result, unchanged)
    }

    #[tokio::test]
    #[test_case(None, DEFAULT_UNIVERSE_DOMAIN, "https://test.googleapis.com/"; "default GDU")]
    #[test_case(None, "my-custom-universe.com", "https://test.my-custom-universe.com/"; "default custom universe domain")]
    #[test_case(Some("https://test.googleapis.com/"), DEFAULT_UNIVERSE_DOMAIN, "https://test.googleapis.com/"; "GDU override")]
    #[test_case(Some("https://another-custom-universe.com/"), "my-custom-universe.com", "https://another-custom-universe.com/"; "custom endpoint override with universe domain")]
    #[test_case(Some("https://test.us-central1.rep.googleapis.com/"), "my-custom-universe.com", "https://test.us-central1.rep.googleapis.com/"; "regional endpoint with universe domain")]
    #[test_case(Some("http://www.my-custom-universe.com/"), "my-custom-universe.com", "http://www.my-custom-universe.com/"; "global custom universe")]
    #[test_case(Some("http://private.my-custom-universe.com/"), "my-custom-universe.com", "http://private.my-custom-universe.com/"; "VPC-SC private custom universe")]
    #[test_case(Some("http://restricted.my-custom-universe.com/"), "my-custom-universe.com", "http://restricted.my-custom-universe.com/"; "VPC-SC restricted custom universe")]
    #[test_case(Some("http://test-my-private-ep.p.my-custom-universe.com/"), "my-custom-universe.com", "http://test-my-private-ep.p.my-custom-universe.com/"; "PSC custom endpoint custom universe")]
    #[test_case(Some("https://us-central1-test.my-custom-universe.com/"), "my-custom-universe.com", "https://us-central1-test.my-custom-universe.com/"; "locational custom universe")]
    #[test_case(Some("https://us-central1-test.googleapis.com/"), "my-custom-universe.com", "https://us-central1-test.googleapis.com/"; "locational endpoint with universe domain")]
    #[test_case(Some("https://us-central1-test.googleapis.com/"), DEFAULT_UNIVERSE_DOMAIN, "https://us-central1-test.googleapis.com/"; "locational GDU")]
    #[test_case(Some("https://test.us-central1.rep.my-custom-universe.com/"), "my-custom-universe.com", "https://test.us-central1.rep.my-custom-universe.com/"; "regional custom universe")]
    #[test_case(Some("https://test.us-central1.rep.googleapis.com/"), DEFAULT_UNIVERSE_DOMAIN, "https://test.us-central1.rep.googleapis.com/"; "regional GDU")]

    async fn make_endpoint_with_universe_domain(
        endpoint_override: Option<&str>,
        universe_domain: &str,
        expected_uri: &str,
    ) -> TestResult {
        let default_endpoint = "https://test.googleapis.com";
        let endpoint = Client::make_endpoint(
            endpoint_override.map(String::from),
            default_endpoint,
            universe_domain,
            None,
            None,
        )
        .await?;

        assert_eq!(endpoint.uri().to_string(), expected_uri);

        Ok(())
    }

    #[tokio::test]
    async fn make_endpoint_with_universe_domain_mismatch() -> TestResult {
        let mut config = crate::options::ClientConfig::default();
        config.universe_domain = Some("my-custom-universe.com".to_string());
        config.cred = Some(
            google_cloud_auth::credentials::mds::Builder::default()
                .with_universe_domain("googleapis.com")
                .build()?,
        );

        let err = Client::new(config, "https://language.googleapis.com")
            .await
            .unwrap_err();

        assert!(err.is_universe_domain_mismatch(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn make_endpoint_with_anonymous_custom_universe_domain() -> TestResult {
        let mut config = crate::options::ClientConfig::default();
        config.universe_domain = Some("my-custom-universe.com".to_string());
        config.cred = Some(google_cloud_auth::credentials::anonymous::Builder::new().build());

        let _client = Client::new(config, "https://language.googleapis.com").await?;

        Ok(())
    }

    #[test_case(Some("true"), true, Some(false), false; "override false wins over env and config")]
    #[test_case(None, false, Some(true), true; "override true wins over unset env and config")]
    #[test_case(Some("false"), false, Some(true), true; "override true wins over false env")]
    #[test_case(None, true, None, true; "no override uses config")]
    #[test_case(Some("true"), false, None, true; "no override uses env")]
    #[test_case(None, false, None, false; "no override default")]
    #[serial_test::serial]
    #[tokio::test]
    async fn client_tracing_override(
        env: Option<&str>,
        tracing: bool,
        tracing_override: Option<bool>,
        want: bool,
    ) -> TestResult {
        let _env = match env {
            None => scoped_env::ScopedEnv::remove(crate::options::LOGGING_VAR),
            Some(v) => scoped_env::ScopedEnv::set(crate::options::LOGGING_VAR, v),
        };
        let mut config = crate::options::ClientConfig::default();
        config.cred = Some(google_cloud_auth::credentials::anonymous::Builder::new().build());
        config.tracing = tracing;
        if let Some(v) = tracing_override {
            config.extensions.insert(crate::options::TracingOverride(v));
        }
        let client = Client::new(config, "https://test.googleapis.com").await?;
        assert_eq!(client.tracing_attributes.is_some(), want, "{client:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_new_with_instrumentation() {
        let config = crate::options::ClientConfig::default();
        let _client = Client::new_with_instrumentation(config, "http://example.com", &TEST_INFO)
            .await
            .unwrap();
        // We can't easily assert the internal state without exposing more internals,
        // but this verifies the method exists and runs.
    }

    #[tokio::test]
    async fn client_without_instrumentation() -> TestResult {
        // Arrange.
        use crate::observability::{SignalProviders, TransportMetric};
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax::error::rpc::Code;
        use google_cloud_gax::retry_policy::NeverRetry;
        use grpc_server::google::test::v1::{EchoRequest, EchoResponse};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingInterceptor {
            count: Arc<AtomicUsize>,
            last_had_recorder: Arc<AtomicBool>,
        }

        impl AttemptInterceptor for CountingInterceptor {
            fn intercept(&self, _headers: &mut HeaderMap, _attempt: u32) {
                self.count.fetch_add(1, Ordering::Relaxed);
                self.last_had_recorder.store(
                    crate::observability::RequestRecorder::current().is_some(),
                    Ordering::Relaxed,
                );
            }
        }

        let (endpoint, _server) = grpc_server::start_echo_server().await?;
        let signals = SignalProviders::new();

        let mut config = crate::options::ClientConfig::default();
        config.tracing = true;
        config.cred = Some(Anonymous::new().build());
        config.grpc_subchannel_count = Some(1);
        config.retry_policy = Some(Arc::new(NeverRetry));
        config.extensions.insert(crate::api_header::XGoogApiClient {
            name: "storage",
            library_type: crate::api_header::GCCL,
            version: "1.0.0",
        });

        let mut instrumented =
            Client::new_with_instrumentation(config, &endpoint, &TEST_INFO).await?;
        assert!(
            instrumented.tracing_attributes.is_some(),
            "{instrumented:?}"
        );
        assert!(instrumented.metric.is_enabled(), "{instrumented:?}");
        instrumented.metric = TransportMetric::new_with_provider(
            &TEST_INFO,
            Arc::new(signals.metric_provider.clone()),
        );
        let intercept_count = Arc::new(AtomicUsize::new(0));
        let last_had_recorder = Arc::new(AtomicBool::new(false));
        instrumented.set_attempt_interceptor(Arc::new(CountingInterceptor {
            count: intercept_count.clone(),
            last_had_recorder: last_had_recorder.clone(),
        }));

        let uninstrumented = instrumented.clone().without_instrumentation();

        // Verify tracing attributes and transport metric are disabled while config stays intact.
        assert!(
            uninstrumented.tracing_attributes.is_none(),
            "{uninstrumented:?}"
        );
        assert!(!uninstrumented.metric.is_enabled(), "{uninstrumented:?}");
        assert!(uninstrumented.attempt_interceptor.is_some());
        assert!(
            uninstrumented
                .extensions
                .get::<crate::api_header::XGoogApiClient>()
                .is_some()
        );

        let make_extensions = |method: &'static str| {
            let mut e = tonic::Extensions::new();
            e.insert(tonic::GrpcMethod::new("google.test.v1.EchoService", method));
            e
        };
        let make_request = || EchoRequest {
            message: "hello".into(),
            ..Default::default()
        };

        // Phase 1: unary, bidi, and server streaming through the uninstrumented clone.
        let (uninstrumented_resp, unchanged) =
            run_with_recorder(uninstrumented.execute::<EchoRequest, EchoResponse>(
                make_extensions("Echo"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ))
            .await;
        let uninstrumented_body = uninstrumented_resp?.into_inner();
        assert_eq!(uninstrumented_body.message, "hello");
        assert!(
            uninstrumented_body
                .metadata
                .get("x-goog-api-client")
                .is_some_and(|v| v.contains("gccl/1.0.0")),
            "expected preserved extensions header: {:?}",
            uninstrumented_body.metadata
        );
        assert!(
            unchanged,
            "uninstrumented unary execute must not mutate active RequestRecorder"
        );

        // An empty EchoRequest returns InvalidArgument to test error log suppression.
        let (uninstrumented_err, unchanged) =
            run_with_recorder(uninstrumented.execute::<EchoRequest, EchoResponse>(
                make_extensions("Echo"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                EchoRequest::default(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ))
            .await;
        assert_eq!(
            uninstrumented_err
                .as_ref()
                .unwrap_err()
                .status()
                .map(|s| s.code),
            Some(Code::InvalidArgument),
            "{uninstrumented_err:?}"
        );
        assert!(
            unchanged,
            "uninstrumented failing unary execute must not mutate active RequestRecorder"
        );
        assert_eq!(intercept_count.load(Ordering::Relaxed), 2);

        // Bidi streaming (ok + error + spawned) must not mutate RequestRecorder.
        let (bidi_ok, unchanged) = run_with_recorder(
            uninstrumented.bidi_stream_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Chat"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat"),
                tokio_stream::iter(vec![make_request()]),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ),
        )
        .await;
        let mut bidi_stream = bidi_ok??.into_inner();
        assert_eq!(
            bidi_stream.message().await?.map(|r| r.message),
            Some("hello".into())
        );
        assert!(
            unchanged,
            "uninstrumented bidi_stream_with_status must not mutate active RequestRecorder"
        );

        let (bidi_err, unchanged) = run_with_recorder(
            uninstrumented.bidi_stream_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Chat"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat"),
                tokio_stream::iter(vec![make_request()]),
                RequestOptions::default(),
                "test-client/1.0",
                "resource=error",
            ),
        )
        .await;
        assert_eq!(
            bidi_err?.unwrap_err().code(),
            ::tonic::Code::Aborted,
            "expected initial Aborted status from Chat"
        );
        assert!(
            unchanged,
            "uninstrumented failing bidi_stream_with_status must not mutate active RequestRecorder"
        );

        let (spawned_ok, unchanged) = run_with_recorder(async {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(make_request()).await.expect("send request");
            drop(tx);
            let resp_rx = uninstrumented.spawn_bidi_stream::<EchoRequest, EchoResponse>(
                make_extensions("Chat"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat"),
                tokio_stream::wrappers::ReceiverStream::new(rx),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            );
            resp_rx.await.expect("spawned bidi result")
        })
        .await;
        let mut spawned_stream = spawned_ok?.into_inner();
        assert_eq!(
            spawned_stream.message().await?.map(|r| r.message),
            Some("hello".into())
        );
        assert!(
            !last_had_recorder.load(Ordering::Relaxed),
            "uninstrumented spawn_bidi_stream must not capture RequestRecorder onto spawned task"
        );
        assert!(
            unchanged,
            "uninstrumented spawn_bidi_stream must not mutate active RequestRecorder"
        );

        // Server streaming (ok + error) must not mutate RequestRecorder.
        let (server_ok, unchanged) = run_with_recorder(
            uninstrumented.server_streaming_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Expand"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Expand"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ),
        )
        .await;
        let mut server_stream = server_ok??.into_inner();
        assert_eq!(
            server_stream.message().await?.map(|r| r.message),
            Some("hello".into())
        );
        assert!(
            unchanged,
            "uninstrumented server_streaming_with_status must not mutate active RequestRecorder"
        );

        let (server_err, unchanged) = run_with_recorder(
            uninstrumented.server_streaming_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Expand"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Expand"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "resource=error",
            ),
        )
        .await;
        assert_eq!(
            server_err?.unwrap_err().code(),
            ::tonic::Code::Aborted,
            "expected initial Aborted status from Expand"
        );
        assert!(
            unchanged,
            "uninstrumented failing server_streaming_with_status must not mutate RequestRecorder"
        );

        // Assert: zero gax-internal spans, metrics, and error logs from uninstrumented.
        signals.force_flush()?;
        let spans = signals.trace_exporter.get_finished_spans()?;
        let gax_spans: Vec<_> = spans
            .iter()
            .filter(|s| {
                s.name.as_ref() == "google.test.v1.EchoService/Echo"
                    || s.name.as_ref() == "grpc.request"
                    || s.attributes.iter().any(|kv| {
                        kv.key.as_str() == "target"
                            && kv.value.as_str().starts_with("google_cloud_gax_internal")
                    })
            })
            .collect();
        assert!(
            gax_spans.is_empty(),
            "expected no gax-internal spans from uninstrumented client: {gax_spans:?}"
        );
        let logs = signals.logs_exporter.get_emitted_logs()?;
        let gax_logs: Vec<_> = logs
            .iter()
            .filter(|r| {
                r.record.target().is_some_and(|t| {
                    t == "experimental.transport.request"
                        || t.starts_with("google_cloud_gax_internal")
                })
            })
            .collect();
        assert!(
            gax_logs.is_empty(),
            "expected no gax-internal logs from uninstrumented client: {gax_logs:?}"
        );
        let metrics = signals.metric_exporter.get_finished_metrics()?;
        assert!(
            !SignalProviders::has_attempt_metric(&metrics),
            "expected no transport metrics from uninstrumented client: {metrics:?}"
        );

        // Phase 2 (falsifiability): original instrumented client updates recorder and emits all
        // signals across unary and streaming paths.
        let (instrumented_resp, unchanged) =
            run_with_recorder(instrumented.execute::<EchoRequest, EchoResponse>(
                make_extensions("Echo"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ))
            .await;
        assert_eq!(instrumented_resp?.into_inner().message, "hello");
        assert!(
            !unchanged,
            "instrumented unary execute should update active RequestRecorder"
        );

        let (instrumented_err, unchanged) =
            run_with_recorder(instrumented.execute::<EchoRequest, EchoResponse>(
                make_extensions("Echo"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                EchoRequest::default(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ))
            .await;
        assert_eq!(
            instrumented_err
                .as_ref()
                .unwrap_err()
                .status()
                .map(|s| s.code),
            Some(Code::InvalidArgument),
            "{instrumented_err:?}"
        );
        assert!(
            !unchanged,
            "instrumented failing unary execute should update active RequestRecorder"
        );

        let (bidi_ok, unchanged) = run_with_recorder(
            instrumented.bidi_stream_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Chat"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat"),
                tokio_stream::iter(vec![make_request()]),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ),
        )
        .await;
        let _ = bidi_ok??;
        assert!(
            !unchanged,
            "instrumented bidi_stream_with_status should update RequestRecorder"
        );

        let (bidi_err, unchanged) = run_with_recorder(
            instrumented.bidi_stream_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Chat"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat"),
                tokio_stream::iter(vec![make_request()]),
                RequestOptions::default(),
                "test-client/1.0",
                "resource=error",
            ),
        )
        .await;
        assert_eq!(bidi_err?.unwrap_err().code(), ::tonic::Code::Aborted);
        assert!(
            !unchanged,
            "instrumented failing bidi_stream_with_status should update RequestRecorder"
        );

        let (spawned_ok, unchanged) = run_with_recorder(async {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(make_request()).await.expect("send request");
            drop(tx);
            let resp_rx = instrumented.spawn_bidi_stream::<EchoRequest, EchoResponse>(
                make_extensions("Chat"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat"),
                tokio_stream::wrappers::ReceiverStream::new(rx),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            );
            resp_rx.await.expect("spawned bidi result")
        })
        .await;
        let mut spawned_stream = spawned_ok?.into_inner();
        assert_eq!(
            spawned_stream.message().await?.map(|r| r.message),
            Some("hello".into())
        );
        assert!(
            last_had_recorder.load(Ordering::Relaxed),
            "instrumented spawn_bidi_stream should capture RequestRecorder onto spawned task"
        );
        assert!(
            !unchanged,
            "instrumented spawn_bidi_stream should update active RequestRecorder"
        );

        let (server_ok, unchanged) = run_with_recorder(
            instrumented.server_streaming_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Expand"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Expand"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ),
        )
        .await;
        let _ = server_ok??;
        assert!(
            !unchanged,
            "instrumented server_streaming_with_status should update RequestRecorder"
        );

        let (server_err, unchanged) = run_with_recorder(
            instrumented.server_streaming_with_status::<EchoRequest, EchoResponse>(
                make_extensions("Expand"),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Expand"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "resource=error",
            ),
        )
        .await;
        assert_eq!(server_err?.unwrap_err().code(), ::tonic::Code::Aborted);
        assert!(
            !unchanged,
            "instrumented failing server_streaming_with_status should update RequestRecorder"
        );

        signals.force_flush()?;

        let spans = signals.trace_exporter.get_finished_spans()?;
        assert!(
            spans
                .iter()
                .any(|s| s.name.as_ref() == "google.test.v1.EchoService/Echo"),
            "expected gRPC span from original instrumented client: {spans:?}"
        );
        let logs = signals.logs_exporter.get_emitted_logs()?;
        assert!(
            logs.iter().any(|r| {
                r.record
                    .target()
                    .is_some_and(|t| t == "experimental.transport.request")
            }),
            "expected transport error log from original instrumented client: {logs:?}"
        );
        assert!(
            logs.iter().any(|r| {
                r.record
                    .target()
                    .is_some_and(|t| t == "google_cloud_gax_internal::observability::errors")
            }),
            "expected span error log from original instrumented client: {logs:?}"
        );
        let metrics = signals.metric_exporter.get_finished_metrics()?;
        assert!(
            SignalProviders::has_attempt_metric(&metrics),
            "expected transport metric from original instrumented client: {metrics:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn client_untraced_with_instrumentation_suppresses_telemetry() -> TestResult {
        use crate::observability::SignalProviders;
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax::error::rpc::Code;
        use google_cloud_gax::retry_policy::NeverRetry;
        use grpc_server::google::test::v1::{EchoRequest, EchoResponse};

        let (endpoint, _server) = grpc_server::start_echo_server().await?;
        let signals = SignalProviders::new();

        let mut config = crate::options::ClientConfig::default();
        config.tracing = false;
        config
            .extensions
            .insert(crate::options::TracingOverride(false));
        config.cred = Some(Anonymous::new().build());
        config.grpc_subchannel_count = Some(1);
        config.retry_policy = Some(Arc::new(NeverRetry));

        let client = Client::new_with_instrumentation(config, &endpoint, &TEST_INFO).await?;
        assert!(client.tracing_attributes.is_none(), "{client:?}");
        assert!(!client.metric.is_enabled(), "{client:?}");

        let make_extensions = || {
            let mut e = tonic::Extensions::new();
            e.insert(tonic::GrpcMethod::new("google.test.v1.EchoService", "Echo"));
            e
        };

        let (resp, unchanged) = run_with_recorder(client.execute::<EchoRequest, EchoResponse>(
            make_extensions(),
            http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
            EchoRequest {
                message: "hello".into(),
                ..Default::default()
            },
            RequestOptions::default(),
            "test-client/1.0",
            "",
        ))
        .await;
        assert_eq!(resp?.into_inner().message, "hello");
        assert!(
            unchanged,
            "untraced client must not mutate active RequestRecorder"
        );

        let (err, unchanged) = run_with_recorder(client.execute::<EchoRequest, EchoResponse>(
            make_extensions(),
            http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
            EchoRequest::default(),
            RequestOptions::default(),
            "test-client/1.0",
            "",
        ))
        .await;
        assert_eq!(
            err.as_ref().unwrap_err().status().map(|s| s.code),
            Some(Code::InvalidArgument),
            "{err:?}"
        );
        assert!(
            unchanged,
            "untraced failing client must not mutate active RequestRecorder"
        );

        signals.force_flush()?;
        let spans = signals.trace_exporter.get_finished_spans()?;
        let gax_spans: Vec<_> = spans
            .iter()
            .filter(|s| {
                s.name.as_ref() == "google.test.v1.EchoService/Echo"
                    || s.name.as_ref() == "grpc.request"
                    || s.attributes.iter().any(|kv| {
                        kv.key.as_str() == "target"
                            && kv.value.as_str().starts_with("google_cloud_gax_internal")
                    })
            })
            .collect();
        assert!(
            gax_spans.is_empty(),
            "expected no gax-internal spans when tracing is disabled: {gax_spans:?}"
        );
        let logs = signals.logs_exporter.get_emitted_logs()?;
        let gax_logs: Vec<_> = logs
            .iter()
            .filter(|r| {
                r.record.target().is_some_and(|t| {
                    t == "experimental.transport.request"
                        || t.starts_with("google_cloud_gax_internal")
                })
            })
            .collect();
        assert!(
            gax_logs.is_empty(),
            "expected no gax-internal logs when tracing is disabled: {gax_logs:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn client_untraced_propagates_traceparent_without_context_activation() -> TestResult {
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax::retry_policy::NeverRetry;
        use grpc_server::google::test::v1::{EchoRequest, EchoResponse};
        use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
        use opentelemetry_sdk::trace::SdkTracerProvider;
        use tracing_subscriber::Registry;
        use tracing_subscriber::layer::SubscriberExt;

        crate::observability::propagation::tests::ensure_otel_callsites_registered();
        let trace_provider = SdkTracerProvider::builder().build();
        let _guard = tracing::subscriber::set_default(
            Registry::default().with(
                tracing_opentelemetry::layer()
                    .with_tracer(trace_provider.tracer("test-no-context-activation"))
                    .with_context_activation(false),
            ),
        );

        let (endpoint, _server) = grpc_server::start_echo_server().await?;
        let mut config = crate::options::ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.grpc_subchannel_count = Some(1);
        config.retry_policy = Some(Arc::new(NeverRetry));
        config
            .extensions
            .insert(crate::options::TracingOverride(false));

        let client = Client::new(config, &endpoint)
            .await?
            .without_instrumentation();

        let caller_span = tracing::info_span!("caller_without_context_activation");
        let resp = async {
            assert!(
                !opentelemetry::Context::current().has_active_span(),
                "expected no thread-local OTel context when context activation is disabled"
            );
            let mut extensions = tonic::Extensions::new();
            extensions.insert(tonic::GrpcMethod::new("google.test.v1.EchoService", "Echo"));
            client
                .execute::<EchoRequest, EchoResponse>(
                    extensions,
                    http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                    EchoRequest {
                        message: "hello".into(),
                        ..Default::default()
                    },
                    RequestOptions::default(),
                    "test-client/1.0",
                    "",
                )
                .await
        }
        .instrument(caller_span)
        .await?;

        let meta = resp.into_inner().metadata;
        assert!(
            meta.contains_key("traceparent"),
            "expected traceparent from current span without context activation: {meta:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn client_filtered_attempt_span_propagates_traceparent_without_context_activation()
    -> TestResult {
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax::retry_policy::NeverRetry;
        use grpc_server::google::test::v1::{EchoRequest, EchoResponse};
        use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
        use opentelemetry_sdk::trace::SdkTracerProvider;
        use tracing_subscriber::Registry;
        use tracing_subscriber::filter::filter_fn;
        use tracing_subscriber::layer::SubscriberExt;

        crate::observability::propagation::tests::ensure_otel_callsites_registered();
        let trace_provider = SdkTracerProvider::builder().build();
        let _guard = tracing::subscriber::set_default(
            Registry::default()
                .with(
                    tracing_opentelemetry::layer()
                        .with_tracer(trace_provider.tracer("test-filtered-attempt-span"))
                        .with_context_activation(false),
                )
                .with(filter_fn(|m| m.name() != "grpc.request")),
        );

        let (endpoint, _server) = grpc_server::start_echo_server().await?;
        let mut config = crate::options::ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.grpc_subchannel_count = Some(1);
        config.retry_policy = Some(Arc::new(NeverRetry));
        config
            .extensions
            .insert(crate::options::TracingOverride(true));

        let client = Client::new_with_instrumentation(config, &endpoint, &TEST_INFO).await?;
        assert!(client.tracing_attributes.is_some(), "{client:?}");

        let caller_span = tracing::info_span!("caller_with_filtered_grpc_attempt");
        let (resp, expected_traceparent) = async {
            assert!(
                !opentelemetry::Context::current().has_active_span(),
                "expected no thread-local OTel context when context activation is disabled"
            );
            assert!(
                tracing::info_span!("grpc.request").is_disabled(),
                "expected grpc.request span to be filtered out by subscriber"
            );
            let mut expected_headers = HeaderMap::new();
            crate::observability::propagation::inject_context(
                &tracing::Span::current(),
                &mut expected_headers,
            );
            let expected_traceparent = expected_headers
                .get("traceparent")
                .expect("expected caller span to produce traceparent")
                .to_str()
                .expect("valid traceparent header")
                .to_string();

            let mut extensions = tonic::Extensions::new();
            extensions.insert(tonic::GrpcMethod::new("google.test.v1.EchoService", "Echo"));
            let resp = client
                .execute::<EchoRequest, EchoResponse>(
                    extensions,
                    http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                    EchoRequest {
                        message: "hello".into(),
                        ..Default::default()
                    },
                    RequestOptions::default(),
                    "test-client/1.0",
                    "",
                )
                .await?;
            Ok::<_, google_cloud_gax::error::Error>((resp, expected_traceparent))
        }
        .instrument(caller_span)
        .await?;

        let meta = resp.into_inner().metadata;
        assert_eq!(
            meta.get("traceparent").map(String::as_str),
            Some(expected_traceparent.as_str()),
            "expected caller traceparent when grpc.request span is filtered: {meta:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn make_endpoint_with_custom_tls_config() -> TestResult {
        let custom_tls = ClientTlsConfig::new().domain_name("custom.domain");
        let endpoint = Client::make_endpoint(
            Some("https://custom.endpoint.com:15000".to_string()),
            "https://default.endpoint.com",
            DEFAULT_UNIVERSE_DOMAIN,
            None,
            Some(custom_tls),
        )
        .await?;
        assert_eq!(
            endpoint.uri().to_string(),
            "https://custom.endpoint.com:15000/"
        );
        Ok(())
    }

    #[tokio::test]
    async fn make_endpoint_plaintext_with_tls_config_fails() {
        let custom_tls = ClientTlsConfig::new().domain_name("custom.domain");
        let result = Client::make_endpoint(
            Some("http://localhost:15000".to_string()),
            "https://default.endpoint.com",
            DEFAULT_UNIVERSE_DOMAIN,
            None,
            Some(custom_tls),
        )
        .await;
        assert!(
            result.is_err(),
            "expected error when combining plaintext endpoint with TLS configuration"
        );
    }

    #[tokio::test]
    async fn make_endpoint_plaintext_without_tls_config_succeeds() -> TestResult {
        let endpoint = Client::make_endpoint(
            Some("http://localhost:15000".to_string()),
            "https://default.endpoint.com",
            DEFAULT_UNIVERSE_DOMAIN,
            None,
            None,
        )
        .await?;
        assert_eq!(endpoint.uri().to_string(), "http://localhost:15000/");
        Ok(())
    }

    #[tokio::test]
    async fn client_new_with_custom_tls_extension() -> TestResult {
        let mut config = crate::options::ClientConfig::default();
        let custom_tls = ClientTlsConfig::new().domain_name("custom.domain");
        config.extensions.insert(custom_tls);
        config.cred = Some(google_cloud_auth::credentials::anonymous::Builder::new().build());

        let client = Client::new(config, "https://language.googleapis.com").await;
        assert!(
            client.is_ok(),
            "expected Client::new to succeed with custom TLS extension: {client:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn client_new_with_tls_extension_and_plaintext_endpoint_fails() {
        let mut config = crate::options::ClientConfig::default();
        let custom_tls = ClientTlsConfig::new().domain_name("custom.domain");
        config.extensions.insert(custom_tls);
        config.cred = Some(google_cloud_auth::credentials::anonymous::Builder::new().build());

        let err = Client::new(config, "http://localhost:15000")
            .await
            .unwrap_err();
        assert!(
            err.is_transport(),
            "expected transport error when building client with plaintext endpoint and TLS extension: {err:?}"
        );
    }
}
