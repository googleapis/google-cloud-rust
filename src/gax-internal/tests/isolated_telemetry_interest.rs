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

// This integration test runs in its own binary without `TestLayer` so that a
// single global `tracing` subscriber is the only user subscriber in the
// process. That exercises `tracing-core`'s `Rebuilder::JustOne` fast path.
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

    fn emit_probe_event(tag: &'static str) {
        tracing::info!(target: "isolated_interest_probe", tag);
    }

    fn enter_probe_span(tag: &'static str) -> bool {
        let span = tracing::info_span!(target: "isolated_interest_probe", "probe_span", tag);
        !span.is_disabled()
    }

    #[tokio::test]
    async fn first_hit_inside_isolation_does_not_poison_single_global_subscriber() {
        // Arrange: install a single global subscriber capped at INFO.
        let subscriber = RecordingSubscriber::default();
        let events = subscriber.events.clone();
        let spans = subscriber.spans.clone();
        tracing::subscriber::set_global_default(subscriber)
            .expect("single global subscriber should install cleanly");
        assert_eq!(LevelFilter::current(), LevelFilter::INFO);

        // Act: hit both fresh callsites for the very first time inside isolation.
        let inner_span_enabled = with_isolated_telemetry_context(async {
            emit_probe_event("inside_isolated");
            let enabled = enter_probe_span("inside_isolated_span");
            tracing::debug!(target: "isolated_interest_probe", tag = "inside_debug");
            enabled
        })
        .await;

        assert!(
            !inner_span_enabled,
            "span inside isolation must be disabled"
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
            "isolation must not raise the process-wide static max level"
        );

        // Hit the exact same callsites outside isolation.
        emit_probe_event("outside_after_isolated");
        let outer_span_enabled = enter_probe_span("outside_after_isolated_span");
        tracing::debug!(target: "isolated_interest_probe", tag = "outside_debug");

        // Assert: outer callsites remain enabled for the global subscriber.
        assert!(
            outer_span_enabled,
            "span callsite must remain enabled outside isolation"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec!["outside_after_isolated"],
            "event callsite must not be poisoned by first hit inside isolation"
        );
        assert_eq!(
            *spans.lock().unwrap(),
            vec!["outside_after_isolated_span"],
            "span callsite must not be poisoned by first hit inside isolation"
        );
    }
}
