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

//! Observability-related components for HTTP and gRPC clients.
//!
//! This module and its sub-modules contain types and functions for emitting
//! tracing spans and metrics.

pub(crate) mod propagation;

pub(crate) mod attributes;

#[cfg(feature = "_internal-common")]
pub mod errors;

#[cfg(feature = "_internal-http-client")]
pub(crate) mod http_tracing;

#[cfg(feature = "_internal-http-client")]
pub(crate) use http_tracing::{ResultExt as HttpResultExt, create_http_attempt_span};

#[cfg(feature = "_internal-grpc-client")]
pub(crate) mod grpc_tracing;

#[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
mod client_signals;

#[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
pub use client_signals::{
    ClientRequestAttributes, DurationMetric, RequestRecorder, TransportMetric, WithClientLogging,
    WithClientMetric, WithClientSpan, WithTransportLogging, WithTransportMetric, WithTransportSpan,
};

#[cfg(all(
    test,
    any(feature = "_internal-http-client", feature = "_internal-grpc-client")
))]
pub(crate) use client_signals::SignalProviders;

#[doc(hidden)]
pub use attributes::{GCP_CLIENT_REPO_GOOGLEAPIS, SCHEMA_URL_VALUE};

use std::future::Future;

/// A no-op `tracing::Subscriber` registered once with `tracing-core`.
///
/// Unlike `tracing::Dispatch::none()`, registering a real `Dispatch` ensures
/// `tracing-core` leaves its single-dispatcher `Rebuilder::JustOne` fast path
/// whenever a user subscriber is installed. Otherwise, any callsite hit for
/// the first time while an isolated future is polled would cache
/// `Interest::never()` process-wide and drop future events for the user's
/// real subscriber. Implementing `max_level_hint()` as `OFF` prevents raising
/// the process-wide global max level (`LevelFilter::current()`).
struct NoopSubscriber;

impl tracing::Subscriber for NoopSubscriber {
    #[inline]
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::never()
    }

    #[inline]
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }

    #[inline]
    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::OFF)
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(0xDEAD)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn noop_dispatch() -> tracing::Dispatch {
    static DISPATCH: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    DISPATCH
        .get_or_init(|| tracing::Dispatch::new(NoopSubscriber))
        .clone()
}

/// Runs `fut` isolated from the caller's telemetry and request contexts.
///
/// # Example
/// ```
/// # use google_cloud_gax_internal::observability::with_isolated_telemetry_context;
/// # async fn sample() {
/// let value = with_isolated_telemetry_context(async { 42 }).await;
/// assert_eq!(value, 42);
/// # }
/// ```
///
/// Internal background operations, such as metadata lookups, should not parent
/// spans under a caller's active `tracing` span, propagate a caller's
/// OpenTelemetry `traceparent` header, or update a caller's active
/// `RequestRecorder` when awaited inline.
///
/// While `fut` is polled, this wrapper installs a no-op `tracing` subscriber
/// so [`tracing::Span::current()`] is empty and tracing spans or events inside
/// `fut` are discarded. It also attaches an empty [`opentelemetry::Context`]
/// so context propagation injects no trace headers, and clears any task-local
/// `RequestRecorder`. The caller's contexts are restored whenever `fut` yields
/// or completes.
///
/// Tasks spawned from `fut`, destructors run if the returned future is dropped
/// before completion, and OpenTelemetry metrics recorded directly inside `fut`
/// are not isolated. Call `without_instrumentation` on cloned transport clients
/// to disable transport metrics as well.
pub fn with_isolated_telemetry_context<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    use opentelemetry::trace::FutureExt as _;
    use tracing::instrument::WithSubscriber as _;

    let fut = fut
        .with_context(opentelemetry::Context::new())
        .with_subscriber(noop_dispatch());

    #[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
    let fut = RequestRecorder::clear_scope(fut);

    fut
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderMap;
    use opentelemetry::Context;
    use opentelemetry::trace::{
        FutureExt as _, SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
        TracerProvider,
    };
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};
    use tracing::Instrument;
    use tracing_subscriber::layer::SubscriberExt;

    #[test]
    fn with_isolated_telemetry_context_is_send() {
        propagation::tests::ensure_otel_callsites_registered();
        fn assert_send<T: Send>(_: &T) {}
        fn check_generic<F: Future + Send>(fut: F) {
            let isolated = with_isolated_telemetry_context(fut);
            assert_send(&isolated);
        }

        // Act & Assert.
        check_generic(async { 42 });
    }

    #[tokio::test]
    async fn with_isolated_telemetry_context_detaches_tracing_and_otel() -> anyhow::Result<()> {
        // Arrange.
        propagation::tests::ensure_otel_callsites_registered();
        let trace_exporter = InMemorySpanExporter::default();
        let trace_provider = SdkTracerProvider::builder()
            .with_span_processor(SimpleSpanProcessor::new(trace_exporter.clone()))
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("test-isolated")),
        );
        let _guard = tracing::subscriber::set_default(subscriber);

        let trace_id = TraceId::from_hex("000000000000000000000000000000aa")?;
        let span_id = SpanId::from_hex("00000000000000bb")?;
        let span_context = SpanContext::new(
            trace_id,
            span_id,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let otel_context = Context::new().with_remote_span_context(span_context);
        let outer_span = tracing::info_span!("outer_caller_span");

        // Act.
        let result = async {
            // Confirm caller contexts are active before isolation.
            assert!(!tracing::Span::current().is_none());
            assert!(Context::current().has_active_span());
            let mut caller_headers = HeaderMap::new();
            propagation::inject_context(&tracing::Span::current(), &mut caller_headers);
            assert!(
                caller_headers.contains_key("traceparent"),
                "expected caller context to inject traceparent: {caller_headers:?}"
            );

            let mut isolated = std::pin::pin!(with_isolated_telemetry_context(async {
                assert!(tracing::Span::current().is_none());
                assert!(!Context::current().has_active_span());
                let inner_span = tracing::info_span!("inner_isolated_span");
                assert!(inner_span.is_disabled());

                let mut before_yield_headers = HeaderMap::new();
                propagation::inject_context(&tracing::Span::current(), &mut before_yield_headers);
                assert!(
                    !before_yield_headers.contains_key("traceparent"),
                    "unexpected traceparent before yield: {before_yield_headers:?}"
                );

                // Yield once to verify caller contexts restore between polls and
                // isolation persists when resumed.
                tokio::task::yield_now().await;

                assert!(tracing::Span::current().is_none());
                assert!(!Context::current().has_active_span());
                let mut after_yield_headers = HeaderMap::new();
                propagation::inject_context(&tracing::Span::current(), &mut after_yield_headers);
                assert!(
                    !after_yield_headers.contains_key("traceparent"),
                    "unexpected traceparent after yield: {after_yield_headers:?}"
                );

                42_u32
            }));

            // First poll yields; caller contexts must already be restored while suspended.
            assert!(futures::poll!(isolated.as_mut()).is_pending());
            assert!(!tracing::Span::current().is_none());
            assert!(Context::current().has_active_span());
            let mut suspended_headers = HeaderMap::new();
            propagation::inject_context(&tracing::Span::current(), &mut suspended_headers);
            assert!(
                suspended_headers.contains_key("traceparent"),
                "expected caller context restored on yield: {suspended_headers:?}"
            );

            let out = isolated.await;

            // Confirm caller contexts are restored after isolation.
            assert!(!tracing::Span::current().is_none());
            assert!(Context::current().has_active_span());
            out
        }
        .instrument(outer_span)
        .with_context(otel_context)
        .await;

        // Assert.
        assert_eq!(result, 42);
        drop(_guard);
        trace_provider.force_flush()?;
        let spans = trace_exporter.get_finished_spans()?;
        assert!(
            spans
                .iter()
                .all(|s| s.name.as_ref() != "inner_isolated_span"),
            "isolated span should not be exported: {spans:?}"
        );
        assert!(
            spans.iter().any(|s| s.name.as_ref() == "outer_caller_span"),
            "expected outer span to be exported: {spans:?}"
        );

        Ok(())
    }

    #[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
    #[tokio::test]
    async fn with_isolated_telemetry_context_detaches_request_recorder() -> anyhow::Result<()> {
        // Arrange.
        propagation::tests::ensure_otel_callsites_registered();
        const TEST_INFO: crate::options::InstrumentationClientInfo =
            crate::options::InstrumentationClientInfo {
                service_name: "test-service",
                client_version: "1.2.3",
                client_artifact: "test-artifact",
                default_host: "example.com",
            };
        let recorder = RequestRecorder::new(TEST_INFO);

        // Act & Assert.
        let result: google_cloud_gax::Result<()> = recorder
            .scope(async {
                assert!(RequestRecorder::current().is_some());
                let mut isolated = std::pin::pin!(with_isolated_telemetry_context(async {
                    assert!(RequestRecorder::current().is_none());
                    tokio::task::yield_now().await;
                    assert!(RequestRecorder::current().is_none());
                }));
                assert!(futures::poll!(isolated.as_mut()).is_pending());
                assert!(RequestRecorder::current().is_some());
                isolated.await;
                assert!(RequestRecorder::current().is_some());
                Ok(())
            })
            .await;
        result?;
        Ok(())
    }

    #[cfg(feature = "_internal-http-client")]
    #[tokio::test]
    async fn with_isolated_telemetry_context_prevents_http_traceparent_injection()
    -> anyhow::Result<()> {
        // Arrange.
        use crate::attempt_info::AttemptInfo;
        use crate::http::ReqwestClient;
        use crate::options::ClientConfig;
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax::options::RequestOptions;
        use http::Method;
        use httptest::{Expectation, Server, matchers::*, responders::*};

        propagation::tests::ensure_otel_callsites_registered();
        let trace_provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("test-http")));
        let _guard = tracing::subscriber::set_default(subscriber);

        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/isolated"),
                not(request::headers(contains(key("traceparent")))),
            ])
            .times(1)
            .respond_with(status_code(200).body("{}")),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/propagated"),
                request::headers(contains(key("traceparent"))),
            ])
            .times(1)
            .respond_with(status_code(200).body("{}")),
        );

        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.tracing = true;
        let client = ReqwestClient::new(config, &server.url_str("/"))
            .await?
            .without_instrumentation();

        let trace_id = TraceId::from_hex("000000000000000000000000000000cc")?;
        let span_id = SpanId::from_hex("00000000000000dd")?;
        let span_context = SpanContext::new(
            trace_id,
            span_id,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let otel_context = Context::new().with_remote_span_context(span_context);
        let outer_span = tracing::info_span!("outer_http_caller_span");

        // Act & Assert.
        async {
            // Isolated request must not inject traceparent despite active
            // outer span and OTel context.
            let isolated_resp = with_isolated_telemetry_context(
                client
                    .http_builder(Method::GET, "isolated")
                    .send(RequestOptions::default(), AttemptInfo::new(0)),
            )
            .await?;
            assert_eq!(isolated_resp.status(), reqwest::StatusCode::OK);

            // Control request without isolation confirms traceparent is otherwise injected.
            let propagated_resp = client
                .http_builder(Method::GET, "propagated")
                .send(RequestOptions::default(), AttemptInfo::new(0))
                .await?;
            assert_eq!(propagated_resp.status(), reqwest::StatusCode::OK);
            Ok::<(), anyhow::Error>(())
        }
        .instrument(outer_span)
        .with_context(otel_context)
        .await?;

        Ok(())
    }

    #[cfg(feature = "_internal-grpc-client")]
    #[tokio::test]
    async fn with_isolated_telemetry_context_prevents_grpc_traceparent_injection()
    -> anyhow::Result<()> {
        // Arrange.
        use crate::grpc::Client;
        use crate::options::ClientConfig;
        use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
        use google_cloud_gax::options::RequestOptions;
        use google_cloud_gax::retry_policy::NeverRetry;
        use grpc_server::google::test::v1::{EchoRequest, EchoResponse};
        use std::sync::Arc;

        propagation::tests::ensure_otel_callsites_registered();
        let trace_provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("test-grpc")));
        let _guard = tracing::subscriber::set_default(subscriber);

        let (endpoint, _server) = grpc_server::start_echo_server().await?;

        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.tracing = true;
        config.grpc_subchannel_count = Some(1);
        config.retry_policy = Some(Arc::new(NeverRetry));
        let client = Client::new(config, &endpoint)
            .await?
            .without_instrumentation();

        let trace_id = TraceId::from_hex("000000000000000000000000000000ee")?;
        let span_id = SpanId::from_hex("00000000000000ff")?;
        let span_context = SpanContext::new(
            trace_id,
            span_id,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let otel_context = Context::new().with_remote_span_context(span_context);
        let outer_span = tracing::info_span!("outer_grpc_caller_span");

        let make_extensions = || {
            let mut e = tonic::Extensions::new();
            e.insert(tonic::GrpcMethod::new("google.test.v1.EchoService", "Echo"));
            e
        };
        let make_request = || EchoRequest {
            message: "hello".into(),
            ..Default::default()
        };

        // Act & Assert.
        async {
            // Isolated gRPC request must not inject traceparent despite active contexts.
            let isolated_resp = with_isolated_telemetry_context(client.execute::<_, EchoResponse>(
                make_extensions(),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                make_request(),
                RequestOptions::default(),
                "test-client/1.0",
                "",
            ))
            .await?;
            let isolated_meta = isolated_resp.into_inner().metadata;
            assert!(
                !isolated_meta.contains_key("traceparent"),
                "unexpected traceparent in isolated gRPC metadata: {isolated_meta:?}"
            );

            // Control request without isolation confirms traceparent is otherwise injected.
            let propagated_resp = client
                .execute::<_, EchoResponse>(
                    make_extensions(),
                    http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                    make_request(),
                    RequestOptions::default(),
                    "test-client/1.0",
                    "",
                )
                .await?;
            let propagated_meta = propagated_resp.into_inner().metadata;
            assert!(
                propagated_meta.contains_key("traceparent"),
                "expected traceparent in control gRPC metadata: {propagated_meta:?}"
            );
            Ok::<(), anyhow::Error>(())
        }
        .instrument(outer_span)
        .with_context(otel_context)
        .await?;

        Ok(())
    }
}
