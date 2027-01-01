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

// This integration test runs in its own binary without `TestLayer` so it can
// observe process-wide `tracing-core` dispatcher state directly:
// 1. Before any subscriber is installed, isolation must not set a default
//    dispatcher (`has_been_set()` remains `false`).
// 2. Once a single global subscriber is installed (`Rebuilder::JustOne`),
//    both previously warmed (`Interest::always()`) callsites and cold
//    callsites first hit inside isolation must be suppressed inside isolation
//    and remain active for the global subscriber afterward, without raising
//    `LevelFilter::current()`.
// Keep this as the only test in this binary so global `tracing` state is never
// polluted by parallel tests.
#[cfg(all(test, feature = "_internal-common"))]
mod tests {
    use google_cloud_gax_internal::observability::with_isolated_telemetry_context;
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing::level_filters::LevelFilter;
    use tracing::subscriber::Interest;
    use tracing::{Event, Level, Metadata, Subscriber, span};

    #[derive(Clone, Default)]
    struct RecordingSubscriber {
        events: Arc<Mutex<Vec<String>>>,
        spans: Arc<Mutex<Vec<String>>>,
    }

    struct TagVisitor(Option<String>);

    impl Visit for TagVisitor {
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "tag" {
                self.0 = Some(value.to_string());
            }
        }

        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "tag" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    impl Subscriber for RecordingSubscriber {
        fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
            if self.enabled(metadata) {
                Interest::always()
            } else {
                Interest::never()
            }
        }

        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            *metadata.level() <= Level::INFO
        }

        fn max_level_hint(&self) -> Option<LevelFilter> {
            Some(LevelFilter::INFO)
        }

        fn new_span(&self, attrs: &span::Attributes<'_>) -> span::Id {
            let mut visitor = TagVisitor(None);
            attrs.record(&mut visitor);
            if let Some(tag) = visitor.0 {
                self.spans.lock().unwrap().push(tag);
            }
            span::Id::from_u64(1)
        }

        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut visitor = TagVisitor(None);
            event.record(&mut visitor);
            if let Some(tag) = visitor.0 {
                self.events.lock().unwrap().push(tag);
            }
        }

        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
    }

    // Do not inline or duplicate these probe macros at call sites: `tracing`
    // caches callsite `Interest` per macro invocation, so each helper must be
    // invoked before/inside/after isolation to share a single callsite.
    fn emit_warm_probe_event(tag: &'static str) {
        tracing::info!(target: "isolated_interest_probe", tag);
    }

    fn warm_probe_span_enabled(tag: &'static str) -> bool {
        let span = tracing::info_span!(target: "isolated_interest_probe", "warm_probe_span", tag);
        !span.is_disabled()
    }

    fn emit_probe_event(tag: &'static str) {
        tracing::info!(target: "isolated_interest_probe", tag);
    }

    fn probe_span_enabled(tag: &'static str) -> bool {
        let span = tracing::info_span!(target: "isolated_interest_probe", "probe_span", tag);
        !span.is_disabled()
    }

    #[tokio::test]
    async fn isolation_preserves_callsite_interest_and_no_subscriber_fast_path() {
        // Phase 1: with no subscriber installed, isolation must not install a
        // dispatcher or flip `tracing::dispatcher::has_been_set()`.
        assert!(
            !tracing::dispatcher::has_been_set(),
            "expected no tracing dispatcher set at test startup"
        );
        let pre_val = with_isolated_telemetry_context(async { 7_u32 }).await;
        assert_eq!(pre_val, 7);
        assert!(
            !tracing::dispatcher::has_been_set(),
            "isolation with no active subscriber must not set a dispatcher"
        );

        // Phase 2: install a single global subscriber capped at INFO and warm
        // one pair of callsites so `tracing` caches `Interest::always()`.
        let subscriber = RecordingSubscriber::default();
        let events = subscriber.events.clone();
        let spans = subscriber.spans.clone();
        tracing::subscriber::set_global_default(subscriber)
            .expect("single global subscriber should install cleanly");
        assert_eq!(LevelFilter::current(), LevelFilter::INFO);

        emit_warm_probe_event("warm_before");
        assert!(
            warm_probe_span_enabled("warm_before_span"),
            "warm span callsite must be enabled before isolation"
        );
        assert_eq!(*events.lock().unwrap(), vec!["warm_before"]);
        assert_eq!(*spans.lock().unwrap(), vec!["warm_before_span"]);
        events.lock().unwrap().clear();
        spans.lock().unwrap().clear();

        // Phase 3: hit both the warmed callsites and fresh cold callsites
        // inside isolation.
        let (warm_inner_enabled, cold_inner_enabled) = with_isolated_telemetry_context(async {
            emit_warm_probe_event("warm_inside");
            let warm_enabled = warm_probe_span_enabled("warm_inside_span");
            emit_probe_event("inside_isolated");
            let cold_enabled = probe_span_enabled("inside_isolated_span");
            tracing::debug!(target: "isolated_interest_probe", tag = "inside_debug");
            (warm_enabled, cold_enabled)
        })
        .await;

        assert!(
            !warm_inner_enabled,
            "warm span inside isolation must be disabled"
        );
        assert!(
            !cold_inner_enabled,
            "cold span inside isolation must be disabled"
        );
        assert!(
            events.lock().unwrap().is_empty(),
            "events inside isolation must be discarded: {:?}",
            events.lock().unwrap()
        );
        assert!(
            spans.lock().unwrap().is_empty(),
            "spans inside isolation must be discarded: {:?}",
            spans.lock().unwrap()
        );
        assert_eq!(
            LevelFilter::current(),
            LevelFilter::INFO,
            "isolation must not raise the process-wide global max level"
        );

        // Phase 4: hit the exact same warmed and cold callsites outside isolation.
        emit_warm_probe_event("warm_after");
        let warm_outer_enabled = warm_probe_span_enabled("warm_after_span");
        emit_probe_event("outside_after_isolated");
        let cold_outer_enabled = probe_span_enabled("outside_after_isolated_span");
        tracing::debug!(target: "isolated_interest_probe", tag = "outside_debug");

        // Assert: both warmed and cold callsites remain active outside isolation.
        assert!(
            warm_outer_enabled,
            "warm span callsite must remain enabled outside isolation"
        );
        assert!(
            cold_outer_enabled,
            "cold span callsite must remain enabled outside isolation"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec!["warm_after", "outside_after_isolated"],
            "event callsites must not be poisoned by isolation"
        );
        assert_eq!(
            *spans.lock().unwrap(),
            vec!["warm_after_span", "outside_after_isolated_span"],
            "span callsites must not be poisoned by isolation"
        );
    }
}
