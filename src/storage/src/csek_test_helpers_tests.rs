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

use super::csek_test_helpers::{
    TEST_CSEK_KEY, assert_error_omits_key, assert_key_absent, assert_span_request_omits_key,
    assert_telemetry_omits_key, default_debug_targets, summarize_events, summarize_spans,
};
use base64::{
    Engine,
    prelude::{BASE64_STANDARD, BASE64_STANDARD_NO_PAD, BASE64_URL_SAFE, BASE64_URL_SAFE_NO_PAD},
};
use google_cloud_test_utils::test_layer::{AttributeValue, TestLayer, TestLayerGuard};
use tracing_subscriber::filter::LevelFilter;

#[test]
fn assert_key_absent_catches_all_key_encodings() {
    // Arrange
    let bytes_debug = format!("{:?}", bytes::Bytes::copy_from_slice(&TEST_CSEK_KEY));
    let cases = [
        ("compact decimal", format!("{TEST_CSEK_KEY:?}")),
        ("pretty decimal", format!("{TEST_CSEK_KEY:#?}")),
        ("escaped Bytes Debug", bytes_debug.clone()),
        ("double-escaped Bytes Debug", format!("{bytes_debug:?}")),
        (
            "lowercase hex",
            TEST_CSEK_KEY.iter().map(|b| format!("{b:02x}")).collect(),
        ),
        (
            "uppercase hex",
            TEST_CSEK_KEY.iter().map(|b| format!("{b:02X}")).collect(),
        ),
        (
            "spaced lowercase hex",
            TEST_CSEK_KEY.map(|b| format!("{b:02x}")).join(" "),
        ),
        (
            "spaced uppercase hex",
            TEST_CSEK_KEY.map(|b| format!("{b:02X}")).join(" "),
        ),
        ("standard Base64", BASE64_STANDARD.encode(TEST_CSEK_KEY)),
        (
            "unpadded standard Base64",
            BASE64_STANDARD_NO_PAD.encode(TEST_CSEK_KEY),
        ),
        ("URL-safe Base64", BASE64_URL_SAFE.encode(TEST_CSEK_KEY)),
        (
            "unpadded URL-safe Base64",
            BASE64_URL_SAFE_NO_PAD.encode(TEST_CSEK_KEY),
        ),
    ];

    // Act & Assert
    assert_key_absent("unrelated safe text");
    for (label, rendered) in cases {
        let panic = std::panic::catch_unwind(|| assert_key_absent(&rendered))
            .expect_err("assert_key_absent should panic");
        let msg = panic
            .downcast_ref::<String>()
            .expect("assert_key_absent should panic with a formatted String");
        assert!(msg.contains("key substring"), "{label}: {msg}");
    }
}

#[test]
fn telemetry_helpers_capture_filter_and_summarize() {
    // Arrange
    let filter = default_debug_targets().with_target("csek_dropped_target", LevelFilter::OFF);
    let guard = TestLayer::initialize_with_filter(filter);

    // Act
    let _dropped_target = tracing::error_span!(target: "csek_dropped_target", "dropped_target");
    let _dropped_transport = tracing::debug_span!(target: "hyper::client", "dropped_hyper");
    let _dropped_trace = tracing::trace_span!(target: "csek_kept_target", "dropped_trace");
    let span = tracing::debug_span!(
        target: "csek_kept_target",
        "kept_span",
        initial = "initial-value",
        later = tracing::field::Empty,
    );
    span.in_scope(|| {
        tracing::Span::current().record("later", "recorded-value");
        tracing::event!(
            target: "csek_event_target",
            tracing::Level::DEBUG,
            beta = "two",
            alpha = "one",
        );
    });
    let spans = TestLayer::capture(&guard);
    let events = TestLayer::capture_events(&guard);

    // Assert
    assert_eq!(
        summarize_spans(&spans),
        vec!["kept_span [csek_kept_target DEBUG]"]
    );
    assert_eq!(
        spans[0]
            .attributes
            .get("initial")
            .and_then(AttributeValue::as_str),
        Some("initial-value")
    );
    assert_eq!(
        spans[0]
            .attributes
            .get("later")
            .and_then(AttributeValue::as_str),
        Some("recorded-value")
    );
    assert_eq!(
        summarize_events(&events),
        vec!["[csek_event_target DEBUG] keys=[\"alpha\", \"beta\"]"]
    );
    assert_eq!(
        events[0]
            .attributes
            .get("alpha")
            .and_then(AttributeValue::as_str),
        Some("one")
    );
    assert_telemetry_omits_key(&spans, &events);
}

#[test]
fn assert_telemetry_omits_key_rejects_empty_and_matching_keys() {
    // Empty captures must fail rather than passing unchecked.
    let empty = std::panic::catch_unwind(|| assert_telemetry_omits_key(&[], &[]))
        .expect_err("empty capture should panic");
    let empty_msg = empty
        .downcast_ref::<&str>()
        .expect("empty capture should panic with a string literal");
    assert!(empty_msg.contains("at least one"), "{empty_msg}");

    let encoded = BASE64_STANDARD.encode(TEST_CSEK_KEY);

    // 1. Key recorded in a span field.
    assert_recorded_key_panics("span_with_key", "payload", || {
        let _span = tracing::debug_span!("span_with_key", payload = %encoded);
    });
    // 2. Key recorded in an event field.
    assert_recorded_key_panics("event_with_key", "detail", || {
        tracing::event!(target: "event_with_key", tracing::Level::DEBUG, detail = %encoded);
    });
    // 3. Key recorded as a raw byte slice (`Visit::record_bytes`).
    assert_recorded_key_panics("raw_bytes_span", "raw", || {
        let _span = tracing::debug_span!("raw_bytes_span", raw = &TEST_CSEK_KEY[..]);
    });
    // 4. Key recorded on span creation and then overwritten via `record`.
    assert_recorded_key_panics("overwritten_span", "value", || {
        let span = tracing::debug_span!("overwritten_span", value = %encoded);
        span.in_scope(|| {
            tracing::Span::current().record("value", "later-value");
        });
    });
}

#[track_caller]
fn assert_recorded_key_panics(source: &str, field: &str, emit: impl FnOnce()) {
    let guard = TestLayer::initialize_with_filter(default_debug_targets());
    emit();
    let spans = TestLayer::capture(&guard);
    let events = TestLayer::capture_events(&guard);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        assert_telemetry_omits_key(&spans, &events)
    }))
    .expect_err("assert_telemetry_omits_key should panic");
    let msg = panic
        .downcast_ref::<String>()
        .expect("assert_telemetry_omits_key should panic with a formatted String");
    assert!(msg.contains("key substring"), "{msg}");
    assert!(msg.contains(source), "{msg}");
    assert!(msg.contains(field), "{msg}");
}

#[test]
fn assert_error_omits_key_checks_display_and_debug() {
    struct DualFormatError {
        display: String,
        alt_display: String,
        debug: String,
        alt_debug: String,
    }
    impl std::fmt::Display for DualFormatError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(if f.alternate() {
                &self.alt_display
            } else {
                &self.display
            })
        }
    }
    impl std::fmt::Debug for DualFormatError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(if f.alternate() {
                &self.alt_debug
            } else {
                &self.debug
            })
        }
    }

    // Arrange
    let encoded = BASE64_STANDARD.encode(TEST_CSEK_KEY);
    let ok_err = || DualFormatError {
        display: "request failed".into(),
        alt_display: "request failed: inner cause".into(),
        debug: "DualFormatError { code: 404 }".into(),
        alt_debug: "DualFormatError {\n    code: 404,\n}".into(),
    };
    let cases = [
        (
            "Display",
            DualFormatError {
                display: format!("key={encoded}"),
                ..ok_err()
            },
        ),
        (
            "alternate Display",
            DualFormatError {
                alt_display: format!("request failed: key={encoded}"),
                ..ok_err()
            },
        ),
        (
            "Debug",
            DualFormatError {
                debug: format!("DualFormatError {{ key: \"{encoded}\" }}"),
                ..ok_err()
            },
        ),
        (
            "alternate Debug",
            DualFormatError {
                alt_debug: format!("DualFormatError {{\n    key: \"{encoded}\",\n}}"),
                ..ok_err()
            },
        ),
    ];

    // Act & Assert
    assert_error_omits_key(&ok_err());

    for (label, err) in cases {
        let panic = std::panic::catch_unwind(|| assert_error_omits_key(&err))
            .expect_err("assert_error_omits_key should panic");
        let msg = panic
            .downcast_ref::<String>()
            .expect("assert_error_omits_key should panic with a formatted String");
        assert!(msg.contains("key substring"), "{label}: {msg}");
    }
}

#[test]
fn assert_span_request_omits_key_validates_request_field() {
    #[track_caller]
    fn assert_request_panics(guard: &TestLayerGuard, expected: &[&str], emit: impl FnOnce()) {
        emit();
        let spans = TestLayer::capture(guard);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            assert_span_request_omits_key(&spans[0])
        }))
        .expect_err("assert_span_request_omits_key should panic");
        let msg = panic
            .downcast_ref::<String>()
            .expect("assert_span_request_omits_key should panic with a formatted String");
        for needle in expected {
            assert!(msg.contains(needle), "expected `{needle}` in: {msg}");
        }
    }

    let encoded = BASE64_STANDARD.encode(TEST_CSEK_KEY);
    let guard = TestLayer::initialize_with_filter(default_debug_targets());

    // 1. Valid request field with the censored placeholder passes.
    let _span = tracing::debug_span!(
        "valid_span",
        request = "Request { encryption_key_bytes: \"[censored]\" }"
    );
    let spans = TestLayer::capture(&guard);
    assert_span_request_omits_key(&spans[0]);

    // 2. Missing `request` field panics.
    assert_request_panics(
        &guard,
        &["missing string `request` field", "missing_request_span"],
        || {
            let _span = tracing::debug_span!("missing_request_span");
        },
    );

    // 3. Non-string `request` field panics.
    assert_request_panics(&guard, &["missing string `request` field"], || {
        let _span = tracing::debug_span!("non_string_request_span", request = 42_i64);
    });

    // 4. Key present in `request` panics even when the placeholder is present.
    let with_key =
        format!("Request {{ encryption_key_bytes: \"[censored]\", extra: \"{encoded}\" }}");
    assert_request_panics(&guard, &["key substring"], || {
        let _span = tracing::debug_span!("key_in_request_span", request = %with_key);
    });

    // 5. Missing placeholder panics.
    assert_request_panics(&guard, &["Request {}"], || {
        let _span = tracing::debug_span!("no_placeholder_span", request = "Request {}");
    });
}
