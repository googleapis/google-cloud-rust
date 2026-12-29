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

//! Telemetry and request context isolation for background operations.

#[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
use super::RequestRecorder;
use pin_project::pin_project;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A no-op `tracing::Subscriber` registered once with `tracing-core`.
///
/// Unlike `tracing::Dispatch::none()`, registering a real `Dispatch` ensures
/// `tracing-core` leaves its single-dispatcher `Rebuilder::JustOne` fast path
/// whenever a user subscriber is installed. Otherwise, any callsite hit for
/// the first time while an isolated future is polled would cache
/// `Interest::never()` process-wide and drop future events for the user's
/// real subscriber. Once registered while a user subscriber is active,
/// `tracing-core` combines `Interest::always()` with `Interest::never()` into
/// `Interest::sometimes()` process-wide so each callsite checks the active
/// thread-local dispatcher dynamically. Implementing `max_level_hint()` as
/// `OFF` prevents raising the process-wide global max level
/// (`LevelFilter::current()`).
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

/// Polls `inner` under `NoopSubscriber` only when a non-no-op subscriber is active.
///
/// Avoiding `tracing::dispatcher::set_default` when the current default is
/// already `NoSubscriber` (no subscriber installed in the process) keeps
/// `tracing-core`'s `has_been_set()` flag `false` and preserves `tracing`'s
/// no-subscriber fast path and `log` fallback. Skipping it when `NoopSubscriber`
/// is already installed avoids redundant guards on nested isolation.
#[pin_project]
struct IsolatedTracing<F> {
    #[pin]
    inner: F,
}

impl<F: Future> Future for IsolatedTracing<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        // Check outside `set_default` and never call `noop_dispatch()` inside
        // `get_default` to avoid re-entrancy on `CURRENT_STATE`.
        let needs_noop = tracing::dispatcher::get_default(|d| {
            !d.is::<tracing::subscriber::NoSubscriber>() && !d.is::<NoopSubscriber>()
        });
        if needs_noop {
            let dispatch = noop_dispatch();
            let _guard = tracing::dispatcher::set_default(&dispatch);
            this.inner.poll(cx)
        } else {
            this.inner.poll(cx)
        }
    }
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
/// whenever a real subscriber is active so [`tracing::Span::current()`] is
/// empty and new tracing spans or events inside `fut` are discarded. It also
/// attaches an empty [`opentelemetry::Context`] with telemetry suppression
/// enabled ([`opentelemetry::Context::with_telemetry_suppressed`]), so ambient
/// context propagation injects no trace headers and ambient direct
/// OpenTelemetry tracer and logger calls inside `fut` are suppressed. Finally,
/// it clears any task-local `RequestRecorder`. The caller's contexts are
/// restored whenever `fut` yields or completes.
///
/// Tasks spawned from `fut` are not isolated. Pre-existing [`tracing::Span`]
/// handles created before entering `fut` retain their creating
/// [`tracing::Dispatch`] and still emit if entered inside `fut`; under
/// `tracing-opentelemetry` with context activation enabled, entering such a
/// span can also re-attach an unsuppressed OpenTelemetry context within that
/// scope. Direct OpenTelemetry calls that pass an explicit unsuppressed parent
/// [`Context`][opentelemetry::Context] can likewise emit or propagate within
/// that call. If the returned future is dropped before completion, Tokio's
/// task-local wrapper keeps `RequestRecorder` cleared while dropping `fut`
/// when possible, whereas `tracing` and OpenTelemetry context guards are not
/// active during drop. OpenTelemetry metrics recorded directly inside `fut`
/// are not suppressed by OpenTelemetry's [`Context`][opentelemetry::Context].
/// Transport metrics stop when `RequestRecorder::current()` is cleared unless
/// `fut` opens its own recorder scope (for example, a client tracing stub);
/// call `without_instrumentation` on cloned transport clients to disable
/// transport metrics regardless.
pub fn with_isolated_telemetry_context<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    use opentelemetry::context::FutureExt as _;

    let fut = IsolatedTracing {
        inner: fut.with_context(opentelemetry::Context::new().with_telemetry_suppressed()),
    };

    #[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
    let fut = RequestRecorder::clear_scope(fut);

    fut
}

#[cfg(test)]
mod tests {
    use super::super::propagation;
    use super::*;
    use http::HeaderMap;
    use opentelemetry::Context;
    use opentelemetry::context::FutureExt as _;
    use opentelemetry::logs::{LogRecord as _, Logger as _, LoggerProvider as _};
    use opentelemetry::trace::{
        Span as _, SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
        Tracer as _, TracerProvider,
    };
    use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider, SimpleLogProcessor};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SimpleSpanProcessor};
    use tracing::Instrument;
    use tracing_subscriber::layer::SubscriberExt;

    fn remote_otel_context(trace_id: &str, span_id: &str) -> anyhow::Result<Context> {
        let span_context = SpanContext::new(
            TraceId::from_hex(trace_id)?,
            SpanId::from_hex(span_id)?,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        Ok(Context::new().with_remote_span_context(span_context))
    }

    #[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
    const TEST_INFO: crate::options::InstrumentationClientInfo =
        crate::options::InstrumentationClientInfo {
            service_name: "test-service",
            client_version: "1.2.3",
            client_artifact: "test-artifact",
            default_host: "example.com",
        };

    #[test]
    fn with_isolated_telemetry_context_is_send() {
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
        let logs_exporter = InMemoryLogExporter::default();
        let logs_provider = SdkLoggerProvider::builder()
            .with_log_processor(SimpleLogProcessor::new(logs_exporter.clone()))
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("test-isolated")),
        );
        let _guard = tracing::subscriber::set_default(subscriber);

        let direct_tracer = trace_provider.tracer("test-direct-tracer");
        let direct_logger = logs_provider.logger("test-direct-logger");

        let otel_context =
            remote_otel_context("000000000000000000000000000000aa", "00000000000000bb")?;
        let outer_span = tracing::info_span!("outer_caller_span");

        // Act.
        let result = async {
            // Capture exact pre-isolation caller traceparent before entering isolation.
            assert!(!tracing::Span::current().is_none());
            assert!(Context::current().has_active_span());
            assert!(!Context::is_current_telemetry_suppressed());
            let mut caller_headers = HeaderMap::new();
            propagation::inject_context(&tracing::Span::current(), &mut caller_headers);
            let before_traceparent = caller_headers
                .get("traceparent")
                .cloned()
                .expect("expected caller context to inject traceparent");

            let mut isolated = std::pin::pin!(with_isolated_telemetry_context(async {
                assert!(tracing::Span::current().is_none());
                assert!(!Context::current().has_active_span());
                assert!(Context::is_current_telemetry_suppressed());
                let inner_span = tracing::info_span!("inner_isolated_span");
                assert!(inner_span.is_disabled());

                // Direct OTel tracer and logger calls inside isolation must be suppressed.
                direct_tracer.start("inner_direct_otel_span").end();
                let mut inner_rec = direct_logger.create_log_record();
                inner_rec.set_event_name("inner_direct_otel_log");
                direct_logger.emit(inner_rec);

                // Nested isolation hits the `NoopSubscriber` fast path cleanly.
                let nested_val = with_isolated_telemetry_context(async {
                    assert!(tracing::Span::current().is_none());
                    assert!(Context::is_current_telemetry_suppressed());
                    7_u32
                })
                .await;
                assert_eq!(nested_val, 7);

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
                assert!(Context::is_current_telemetry_suppressed());
                let mut after_yield_headers = HeaderMap::new();
                propagation::inject_context(&tracing::Span::current(), &mut after_yield_headers);
                assert!(
                    !after_yield_headers.contains_key("traceparent"),
                    "unexpected traceparent after yield: {after_yield_headers:?}"
                );

                42_u32
            }));

            // First poll yields; exact caller contexts must be restored while suspended.
            assert!(futures::poll!(isolated.as_mut()).is_pending());
            assert!(!tracing::Span::current().is_none());
            assert!(Context::current().has_active_span());
            assert!(!Context::is_current_telemetry_suppressed());
            let mut suspended_headers = HeaderMap::new();
            propagation::inject_context(&tracing::Span::current(), &mut suspended_headers);
            assert_eq!(
                suspended_headers.get("traceparent"),
                Some(&before_traceparent),
                "expected exact caller traceparent restored on yield: {suspended_headers:?}"
            );

            let out = isolated.await;

            // Confirm exact caller contexts are restored after isolation completes.
            assert!(!tracing::Span::current().is_none());
            assert!(Context::current().has_active_span());
            assert!(!Context::is_current_telemetry_suppressed());
            let mut after_headers = HeaderMap::new();
            propagation::inject_context(&tracing::Span::current(), &mut after_headers);
            assert_eq!(
                after_headers.get("traceparent"),
                Some(&before_traceparent),
                "expected exact caller traceparent restored after await: {after_headers:?}"
            );

            // Falsifiability: direct OTel tracer and logger calls outside isolation export.
            direct_tracer.start("outer_direct_otel_span").end();
            let mut outer_rec = direct_logger.create_log_record();
            outer_rec.set_event_name("outer_direct_otel_log");
            direct_logger.emit(outer_rec);

            out
        }
        .instrument(outer_span)
        .with_context(otel_context)
        .await;

        // Assert.
        assert_eq!(result, 42);
        drop(_guard);
        trace_provider.force_flush()?;
        logs_provider.force_flush()?;
        let spans = trace_exporter.get_finished_spans()?;
        assert!(
            spans
                .iter()
                .all(|s| s.name.as_ref() != "inner_isolated_span"),
            "isolated tracing span should not be exported: {spans:?}"
        );
        assert!(
            spans
                .iter()
                .all(|s| s.name.as_ref() != "inner_direct_otel_span"),
            "isolated direct OTel span should not be exported: {spans:?}"
        );
        assert!(
            spans.iter().any(|s| s.name.as_ref() == "outer_caller_span"),
            "expected outer tracing span to be exported: {spans:?}"
        );
        assert!(
            spans
                .iter()
                .any(|s| s.name.as_ref() == "outer_direct_otel_span"),
            "expected outer direct OTel span to be exported: {spans:?}"
        );
        let logs = logs_exporter.get_emitted_logs()?;
        assert!(
            logs.iter()
                .all(|l| l.record.event_name() != Some("inner_direct_otel_log")),
            "isolated direct OTel log should not be exported: {logs:?}"
        );
        assert!(
            logs.iter()
                .any(|l| l.record.event_name() == Some("outer_direct_otel_log")),
            "expected outer direct OTel log to be exported: {logs:?}"
        );

        Ok(())
    }

    #[cfg(any(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
    #[tokio::test]
    async fn with_isolated_telemetry_context_detaches_request_recorder() -> anyhow::Result<()> {
        // Arrange.
        propagation::tests::ensure_otel_callsites_registered();
        let recorder = RequestRecorder::new(TEST_INFO);
        let before = recorder.client_snapshot();

        // Act & Assert.
        let result: google_cloud_gax::Result<()> = recorder
            .clone()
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
        assert_eq!(recorder.client_snapshot(), before);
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
                request::method_path("GET", "/isolated-traced"),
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
        let traced_client = ReqwestClient::new(config, &server.url_str("/"))
            .await?
            .with_instrumentation(&TEST_INFO);
        let client = traced_client.clone().without_instrumentation();

        let otel_context =
            remote_otel_context("000000000000000000000000000000cc", "00000000000000dd")?;
        let outer_span = tracing::info_span!("outer_http_caller_span");
        let recorder = RequestRecorder::new(TEST_INFO);
        let before = recorder.client_snapshot();

        // Act & Assert.
        let res: google_cloud_gax::Result<()> = recorder
            .clone()
            .scope(
                async {
                    // Isolated uninstrumented request must not inject traceparent.
                    let isolated_resp = with_isolated_telemetry_context(
                        client
                            .http_builder(Method::GET, "isolated")
                            .send(RequestOptions::default(), AttemptInfo::new(0)),
                    )
                    .await?;
                    assert_eq!(isolated_resp.status(), reqwest::StatusCode::OK);

                    // Isolated traced request must neither inject traceparent nor mutate
                    // the caller's active RequestRecorder.
                    let isolated_traced_resp = with_isolated_telemetry_context(
                        traced_client
                            .http_builder(Method::GET, "isolated-traced")
                            .send(RequestOptions::default(), AttemptInfo::new(0)),
                    )
                    .await?;
                    assert_eq!(isolated_traced_resp.status(), reqwest::StatusCode::OK);
                    assert_eq!(recorder.client_snapshot(), before);

                    // Control request without isolation confirms traceparent is otherwise injected.
                    let propagated_resp = client
                        .http_builder(Method::GET, "propagated")
                        .send(RequestOptions::default(), AttemptInfo::new(0))
                        .await?;
                    assert_eq!(propagated_resp.status(), reqwest::StatusCode::OK);
                    Ok(())
                }
                .instrument(outer_span)
                .with_context(otel_context),
            )
            .await;
        res?;
        assert_eq!(recorder.client_snapshot(), before);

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
        let traced_client = Client::new_with_instrumentation(config, &endpoint, &TEST_INFO).await?;
        let client = traced_client.clone().without_instrumentation();

        let otel_context =
            remote_otel_context("000000000000000000000000000000ee", "00000000000000ff")?;
        let outer_span = tracing::info_span!("outer_grpc_caller_span");
        let recorder = RequestRecorder::new(TEST_INFO);
        let before = recorder.client_snapshot();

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
        let res: google_cloud_gax::Result<()> = recorder
            .clone()
            .scope(
                async {
                    // Isolated uninstrumented request must not inject traceparent.
                    let isolated_resp =
                        with_isolated_telemetry_context(client.execute::<_, EchoResponse>(
                            make_extensions(),
                            http::uri::PathAndQuery::from_static(
                                "/google.test.v1.EchoService/Echo",
                            ),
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

                    // Isolated traced request must neither inject traceparent nor mutate
                    // the caller's active RequestRecorder.
                    let isolated_traced_resp =
                        with_isolated_telemetry_context(traced_client.execute::<_, EchoResponse>(
                            make_extensions(),
                            http::uri::PathAndQuery::from_static(
                                "/google.test.v1.EchoService/Echo",
                            ),
                            make_request(),
                            RequestOptions::default(),
                            "test-client/1.0",
                            "",
                        ))
                        .await?;
                    let isolated_traced_meta = isolated_traced_resp.into_inner().metadata;
                    assert!(
                        !isolated_traced_meta.contains_key("traceparent"),
                        "unexpected traceparent on isolated traced gRPC: {isolated_traced_meta:?}"
                    );
                    assert_eq!(recorder.client_snapshot(), before);

                    // Control request without isolation confirms traceparent is otherwise injected.
                    let propagated_resp = client
                        .execute::<_, EchoResponse>(
                            make_extensions(),
                            http::uri::PathAndQuery::from_static(
                                "/google.test.v1.EchoService/Echo",
                            ),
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
                    Ok(())
                }
                .instrument(outer_span)
                .with_context(otel_context),
            )
            .await;
        res?;
        assert_eq!(recorder.client_snapshot(), before);

        Ok(())
    }
}
