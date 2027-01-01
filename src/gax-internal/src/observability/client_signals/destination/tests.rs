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

use super::super::tests::TEST_INFO;
use super::*;
use crate::observability::attributes::keys::{
    ERROR_TYPE, OTEL_STATUS_CODE, RPC_RESPONSE_STATUS_CODE,
};
use crate::observability::{
    ClientRequestAttributes, DurationMetric, RequestRecorder, WithTransportSpan,
};
use google_cloud_gax::Result;
use google_cloud_test_utils::test_layer::{TestLayer, TestLayerGuard};
use std::future::{pending, ready};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tracing::{field, span};
use tracing_subscriber::{Layer, Registry, layer::Context, prelude::*};

const ID: &str = "//test.googleapis.com/projects/resolved";
const LOCATION: &str = "us-east1";
const LEGACY: &str = "//test.googleapis.com/projects/_";

fn resource() -> ResourceDestination {
    ResourceDestination::default()
        .set_id(ID)
        .set_location(LOCATION)
}

async fn request() -> Result<()> {
    RequestRecorder::current().unwrap().on_client_request(
        ClientRequestAttributes::default().set_resource_name(LEGACY.to_string()),
    );
    Ok(())
}

#[test]
fn destination_traits() {
    fn send_sync_debug<T: Send + Sync + fmt::Debug>() {}
    fn send_sync<T: Send + Sync>() {}
    fn future<T: Future + Send + Sync>(_: &T) {}
    fn snapshot<
        T: Clone + fmt::Debug + PartialEq + std::panic::UnwindSafe + std::panic::RefUnwindSafe,
    >(
        _: T,
    ) {
    }

    send_sync_debug::<ResourceDestination>();
    send_sync::<DestinationResolver>();
    send_sync_debug::<DestinationAttributes>();
    send_sync_debug::<DestinationBackfill>();
    send_sync_debug::<RequestRecorder>();
    snapshot(RequestRecorder::new(TEST_INFO).client_snapshot());
    let (span, _, pending) = crate::client_request_signals!(
        metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "test",
        destination: DestinationAttributes::Deferred(Arc::new(resource)), request()
    );
    future(&pending);
    future(&WithTransportSpan::new(span, ready(Ok(()))));
}

#[test]
fn snapshot_does_not_resolve() {
    // Arrange.
    let recorder = RequestRecorder::new(TEST_INFO);
    let resolver: DestinationResolver = Arc::new(|| panic!("unexpected lookup"));
    recorder.on_resource_destination(DestinationAttributes::Deferred(resolver.clone()));

    // Act.
    let snapshot = recorder.client_snapshot();
    recorder.on_resource_destination(DestinationAttributes::Deferred(resolver));

    // Assert.
    assert_eq!(snapshot, recorder.client_snapshot());
    assert!(format!("{snapshot:?}").contains("Deferred"));
    recorder.on_resource_destination(DestinationAttributes::Deferred(Arc::new(resource)));
    assert_ne!(snapshot, recorder.client_snapshot());
}

#[test]
fn known_snapshot_compares_by_value() {
    // Arrange. Reuse the recorder so all other snapshot fields stay the same.
    let recorder = RequestRecorder::new(TEST_INFO);
    recorder.on_resource_destination(DestinationAttributes::Known(resource()));
    let known = recorder.client_snapshot();

    // Act. Allocate an independent destination with the same values.
    recorder.on_resource_destination(DestinationAttributes::Known(resource()));

    // Assert.
    assert_eq!(known, recorder.client_snapshot());
    assert!(format!("{known:?}").contains(ID));
    recorder.on_resource_destination(DestinationAttributes::Known(
        resource().set_location("us-west1"),
    ));
    assert_ne!(known, recorder.client_snapshot());
    recorder.on_resource_destination(DestinationAttributes::Deferred(Arc::new(resource)));
    assert_ne!(known, recorder.client_snapshot());
}

#[test]
fn backfill_only_resolves_enabled_spans() {
    // Arrange. Construct a disabled span with metadata even without tracing's log feature.
    let layer = TestLayer::initialize();
    let span = crate::client_request_signals!(info: TEST_INFO, method: "test");
    let disabled = Span::new_disabled(span.metadata().unwrap());
    assert!(disabled.is_disabled() && !disabled.is_none());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let destination = DestinationAttributes::Deferred(Arc::new(move || {
        count.fetch_add(1, Ordering::Relaxed);
        resource()
    }));

    // Act. Neither kind of disabled span needs a guard.
    assert!(destination.backfill(&Span::none()).is_none());
    assert!(destination.backfill(&disabled).is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    // Assert. Only dropping the enabled guard triggers a lookup, not formatting it.
    let guard = destination.backfill(&span).unwrap();
    assert!(format!("{guard:?}").contains("DestinationBackfill"));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    drop(guard);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_destination(&layer, Some(ID), Some(LOCATION));
}

#[track_caller]
fn assert_destination(
    layer: &TestLayerGuard,
    id: Option<&'static str>,
    location: Option<&'static str>,
) {
    let spans = TestLayer::capture(layer);
    let span = spans.iter().find(|s| s.name == "client_request").unwrap();
    assert_eq!(
        span.attributes.get(GCP_RESOURCE_DESTINATION_ID).cloned(),
        id.map(Into::into)
    );
    assert_eq!(
        span.attributes
            .get(GCP_RESOURCE_DESTINATION_LOCATION)
            .cloned(),
        location.map(Into::into)
    );
}

#[test]
fn client_destination_at_creation() {
    for (destination, id, location) in [
        (
            Some(DestinationAttributes::Known(resource())),
            Some(ID),
            Some(LOCATION),
        ),
        (
            Some(DestinationAttributes::Deferred(Arc::new(resource))),
            None,
            None,
        ),
        (None, None, None),
    ] {
        // Arrange.
        let layer = TestLayer::initialize();
        let (span, guard, pending) = crate::client_request_signals!(
            metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "test",
            destination: destination, request()
        );

        // Assert. Capture before the first poll or drop.
        assert_destination(&layer, id, location);
        drop((span, guard, pending));
    }
}

#[tokio::test]
async fn client_destination_precedence() -> Result<()> {
    for (destination, id, location) in [
        (
            Some(DestinationAttributes::Known(resource())),
            Some(ID),
            Some(LOCATION),
        ),
        (
            Some(DestinationAttributes::Known(
                ResourceDestination::default().set_location(LOCATION),
            )),
            None,
            Some(LOCATION),
        ),
        (
            Some(DestinationAttributes::Deferred(Arc::new(resource))),
            Some(ID),
            Some(LOCATION),
        ),
        (
            Some(DestinationAttributes::Deferred(Arc::new(
                ResourceDestination::default,
            ))),
            None,
            None,
        ),
        (None, Some(LEGACY), None),
    ] {
        // Arrange.
        let layer = TestLayer::initialize();
        let (span, guard, pending) = crate::client_request_signals!(
            metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "test",
            destination: destination, request()
        );

        // Act.
        pending.await?;
        drop((span, guard));

        // Assert.
        assert_destination(&layer, id, location);
    }
    Ok(())
}

#[tokio::test]
async fn client_error_preserves_destination_precedence() {
    // Arrange. Neither a missing nor a deferred ID should use the legacy name.
    let location_only = ResourceDestination::default().set_location(LOCATION);
    for (destination, id) in [
        (DestinationAttributes::Known(location_only), None),
        (
            DestinationAttributes::Deferred(Arc::new(resource)),
            Some(ID),
        ),
    ] {
        let layer = TestLayer::initialize();
        let (span, guard, pending) = crate::client_request_signals!(
            metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "test",
            destination: destination, async {
                request().await?;
                Err::<(), _>(google_cloud_gax::error::Error::io("request failed"))
            }
        );

        // Act.
        let result = pending.await;
        drop((span, guard));

        // Assert.
        assert!(result.is_err());
        assert_destination(&layer, id, Some(LOCATION));
    }
}

// TestLayer retains only the latest values. Also check the exact sequence of writes and close.
#[derive(Clone, Default)]
struct Lifecycle(Arc<Mutex<Vec<String>>>);

impl Lifecycle {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

struct LifecycleVisitor<'a> {
    name: &'static str,
    events: &'a mut Vec<String>,
}

impl field::Visit for LifecycleVisitor<'_> {
    fn record_str(&mut self, field: &field::Field, value: &str) {
        match (self.name, field.name()) {
            (_, GCP_RESOURCE_DESTINATION_ID | GCP_RESOURCE_DESTINATION_LOCATION)
            | ("grpc.request", RPC_RESPONSE_STATUS_CODE) => self.events.push(field.name().into()),
            ("test_attempt", OTEL_STATUS_CODE | ERROR_TYPE) => {
                self.events.push(format!("{}={value}", field.name()));
            }
            _ => {}
        }
    }

    fn record_debug(&mut self, _: &field::Field, _: &dyn fmt::Debug) {}
}

impl Layer<Registry> for Lifecycle {
    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, Registry>) {
        values.record(&mut LifecycleVisitor {
            name: ctx.span(id).unwrap().name(),
            events: &mut self.0.lock().unwrap(),
        });
    }

    fn on_close(&self, id: span::Id, ctx: Context<'_, Registry>) {
        let event = match ctx.span(&id).unwrap().name() {
            "client_request" | "test_attempt" => "close",
            "grpc.request" => "grpc.close",
            _ => return,
        };
        self.0.lock().unwrap().push(event.into());
    }
}

#[tokio::test]
async fn client_destination_single_writer() -> Result<()> {
    // Arrange.
    TestLayer::ensure_max_level_trace();
    let events = Lifecycle::default();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(events.clone()));
    let metric = DurationMetric::new(&TEST_INFO);

    // Act. A warm destination must never be recorded again after creation.
    let (span, guard, pending) = crate::client_request_signals!(
        metric: metric.clone(), info: TEST_INFO, method: "test",
        destination: DestinationAttributes::Known(resource()), request()
    );
    assert!(guard.is_none());
    pending.await?;
    drop(span);
    assert_eq!(events.take(), ["close"]);

    // A reader keeps the cold span open after the request future completes.
    let (span, guard, pending) = crate::client_request_signals!(
        metric: metric, info: TEST_INFO, method: "test",
        destination: DestinationAttributes::Deferred(Arc::new(resource)), request()
    );
    let reader = guard.clone().unwrap();
    drop((guard, span));
    pending.await?;
    assert!(events.take().is_empty());
    drop(reader);

    // Assert.
    assert_eq!(
        events.take(),
        [
            GCP_RESOURCE_DESTINATION_ID,
            GCP_RESOURCE_DESTINATION_LOCATION,
            "close"
        ]
    );
    Ok(())
}

#[cfg(feature = "_internal-grpc-client")]
#[tokio::test]
async fn grpc_request_inherits_deferred_destination() -> anyhow::Result<()> {
    use super::super::tests::recorded_request_grpc_stub_success;

    // Arrange. Use the real unary client and the same resolver for both spans.
    let (endpoint, _server) = grpc_server::start_echo_server().await?;
    TestLayer::ensure_max_level_trace();
    let events = Lifecycle::default();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(events.clone()));
    let log = events.0.clone();
    let destination = DestinationAttributes::Deferred(Arc::new(move || {
        log.lock().unwrap().push("resolve".into());
        resource()
    }));

    // Act. Keep the client guard until after the transport attempt has ended.
    let (span, guard, pending) = crate::client_request_signals!(
        metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "Client::echo",
        destination: destination, recorded_request_grpc_stub_success(&endpoint)
    );
    pending.await?;
    drop(span);

    // Assert. Dropping the attempt guard at creation would resolve before the RPC status.
    assert_eq!(
        events.take(),
        [
            RPC_RESPONSE_STATUS_CODE,
            "resolve",
            GCP_RESOURCE_DESTINATION_ID,
            GCP_RESOURCE_DESTINATION_LOCATION,
            "grpc.close"
        ]
    );
    drop(guard);
    assert_eq!(
        events.take(),
        [
            "resolve",
            GCP_RESOURCE_DESTINATION_ID,
            GCP_RESOURCE_DESTINATION_LOCATION,
            "close"
        ]
    );
    Ok(())
}

#[cfg(all(feature = "_internal-http-client", feature = "_internal-grpc-client"))]
#[tokio::test]
async fn disabled_client_propagates_destination_to_enabled_attempts() -> anyhow::Result<()> {
    use super::super::tests::recorded_request_grpc_stub_success;
    use crate::observability::create_http_attempt_span;
    use google_cloud_gax::options::RequestOptions;
    use tracing::subscriber::{NoSubscriber, with_default};

    // Arrange. Disable tracing only during client span creation. Poll under TestLayer
    // so both transport spans are enabled and their final attributes are visible.
    let (endpoint, _server) = grpc_server::start_echo_server().await?;
    let http = reqwest::Request::new(http::Method::GET, "https://example.com/".parse()?);
    for destination in [
        DestinationAttributes::Known(resource()),
        DestinationAttributes::Deferred(Arc::new(resource)),
    ] {
        let layer = TestLayer::initialize();
        let inner = async {
            request().await?;
            let attempt = create_http_attempt_span(&http, &RequestOptions::default(), None, 0);
            drop(attempt);
            recorded_request_grpc_stub_success(&endpoint).await
        };
        let (span, guard, pending) = with_default(NoSubscriber::default(), || {
            crate::client_request_signals!(
                metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "Client::echo",
                destination: destination, inner
            )
        });

        // Act.
        assert!(span.is_disabled());
        assert!(guard.is_none());
        pending.await?;

        // Assert. A missing client guard must not suppress either attempt's destination.
        let spans = TestLayer::capture(&layer);
        for name in ["http_request", "grpc.request"] {
            let attempt = spans.iter().find(|s| s.name == name).unwrap();
            assert_eq!(attempt.attributes[GCP_RESOURCE_DESTINATION_ID], ID.into());
            assert_eq!(
                attempt.attributes[GCP_RESOURCE_DESTINATION_LOCATION],
                LOCATION.into()
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn transport_backfills_before_close() -> Result<()> {
    // Arrange.
    TestLayer::ensure_max_level_trace();
    let events = Lifecycle::default();
    let _subscriber = tracing::subscriber::set_default(Registry::default().with(events.clone()));
    let destination = DestinationAttributes::Deferred(Arc::new(resource));
    let recorder = RequestRecorder::new(TEST_INFO);
    recorder.on_client_request(ClientRequestAttributes::default().set_resource_name(LEGACY.into()));
    recorder.on_resource_destination(destination.clone());

    for completed in [false, true] {
        let span = tracing::info_span!(
            "test_attempt",
            { OTEL_STATUS_CODE } = field::Empty,
            { ERROR_TYPE } = field::Empty,
            { GCP_RESOURCE_DESTINATION_ID } = field::Empty,
            { GCP_RESOURCE_DESTINATION_LOCATION } = field::Empty,
        );
        let guard = destination.backfill(&span);
        let inner = async {
            if !completed {
                pending::<()>().await;
            }
            Ok(())
        };

        // Act. Drive both the successful poll and the cancellation path in scope.
        let attempt = WithTransportSpan::new(span, inner).with_backfill(guard);
        let mut future = Box::pin(recorder.clone().scope(attempt));
        if completed {
            future.await?;
        } else {
            assert!(futures::poll!(&mut future).is_pending());
            assert!(events.take().is_empty());
            drop(future);
        }

        // Assert. Recording the legacy name during poll would add a second ID write.
        let mut expected = Vec::new();
        if !completed {
            expected.extend(["otel.status_code=ERROR", "error.type=CLIENT_CANCELLED"]);
        }
        expected.extend([
            GCP_RESOURCE_DESTINATION_ID,
            GCP_RESOURCE_DESTINATION_LOCATION,
            "close",
        ]);
        assert_eq!(events.take(), expected, "completed={completed}");
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_client_retains_backfill() {
    // Arrange.
    let layer = TestLayer::initialize();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (span, guard, future) = crate::client_request_signals!(
        metric: DurationMetric::new(&TEST_INFO), info: TEST_INFO, method: "test",
        destination: DestinationAttributes::Deferred(Arc::new(move || {
            count.fetch_add(1, Ordering::Relaxed);
            resource()
        })), pending::<Result<()>>()
    );

    // Act. Only the future holds the guard when cancellation occurs.
    drop((span, guard));
    let mut future = Box::pin(future);
    assert!(futures::poll!(&mut future).is_pending());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    drop(future);

    // Assert.
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_destination(&layer, Some(ID), Some(LOCATION));
}
