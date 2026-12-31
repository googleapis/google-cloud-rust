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

use base64::{
    Engine,
    prelude::{BASE64_STANDARD, BASE64_URL_SAFE},
};
use google_cloud_test_utils::test_layer::{AttributeValue, CapturedEvent, CapturedSpan};
use std::collections::BTreeSet;
use std::sync::LazyLock;
use tracing_subscriber::filter::{LevelFilter, Targets};

// Distinct bytes so every 12-character window in each encoding is unique.
pub(crate) const TEST_CSEK_KEY: [u8; 32] = [
    0x0b, 0x30, 0x55, 0x7a, 0x9f, 0xc4, 0xe9, 0x0e, 0x33, 0x58, 0x7d, 0xa2, 0xc7, 0xec, 0x11, 0x36,
    0x5b, 0x80, 0xa5, 0xca, 0xef, 0x14, 0x39, 0x5e, 0x83, 0xa8, 0xcd, 0xf2, 0x17, 0x3c, 0x61, 0x86,
];

const WINDOW_LEN: usize = 12;

fn push_ascii_windows(target: &mut BTreeSet<String>, encoded: &str) {
    assert!(encoded.is_ascii(), "expected ASCII encoding: {encoded}");
    for window in encoded.as_bytes().windows(WINDOW_LEN) {
        let sub = std::str::from_utf8(window).expect("ASCII window is valid UTF-8");
        target.insert(sub.to_string());
    }
}

static KEY_WINDOWS: LazyLock<Vec<String>> = LazyLock::new(|| {
    let bytes_debug = format!("{:?}", bytes::Bytes::copy_from_slice(&TEST_CSEK_KEY));
    let bytes_inner = bytes_debug
        .strip_prefix("b\"")
        .and_then(|s| s.strip_suffix('"'))
        .expect("Bytes Debug format is `b\"...\"`");
    // Catch `Bytes` Debug output that was escaped a second time, such as inside
    // a tracing field.
    let bytes_escaped = bytes_inner.replace('\\', "\\\\");
    let decimal = TEST_CSEK_KEY
        .iter()
        .map(u8::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let hex_lower: String = TEST_CSEK_KEY.iter().map(|b| format!("{b:02x}")).collect();
    let hex_upper: String = TEST_CSEK_KEY.iter().map(|b| format!("{b:02X}")).collect();
    // Catch spaced hex from `tracing_core`'s default `Visit::record_bytes`
    // formatting (`[0b 30 55 ...]`).
    let hex_spaced_lower = TEST_CSEK_KEY.map(|b| format!("{b:02x}")).join(" ");
    let hex_spaced_upper = TEST_CSEK_KEY.map(|b| format!("{b:02X}")).join(" ");
    // For a 32-byte key, unpadded Base64 is an exact 43-character prefix of the
    // 44-character padded form, so scanning the padded variants covers both.
    let base64_standard = BASE64_STANDARD.encode(TEST_CSEK_KEY);
    let base64_url_safe = BASE64_URL_SAFE.encode(TEST_CSEK_KEY);

    let mut windows = BTreeSet::new();
    for encoded in [
        bytes_inner,
        bytes_escaped.as_str(),
        decimal.as_str(),
        hex_lower.as_str(),
        hex_upper.as_str(),
        hex_spaced_lower.as_str(),
        hex_spaced_upper.as_str(),
        base64_standard.as_str(),
        base64_url_safe.as_str(),
    ] {
        push_ascii_windows(&mut windows, encoded);
    }
    windows.into_iter().collect()
});

fn find_key_substring(rendered: &str) -> Option<&'static str> {
    // Normalise whitespace so pretty-printed `{:#?}` byte arrays match at any
    // indentation depth.
    let collapsed = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
    KEY_WINDOWS
        .iter()
        .map(String::as_str)
        .find(|sub| collapsed.contains(sub))
}

/// Asserts that no 12-character window of any escaped `Bytes` `Debug`, decimal,
/// hex, or Base64 representation of `TEST_CSEK_KEY` appears in `rendered`.
#[track_caller]
pub(crate) fn assert_key_absent(rendered: &str) {
    if let Some(sub) = find_key_substring(rendered) {
        panic!("key substring `{sub}` found in output:\n{rendered}");
    }
}

/// Asserts that both `{:?}` and `{:#?}` omit `TEST_CSEK_KEY` and show
/// `encryption_key_bytes: "[censored]"`.
#[track_caller]
pub(crate) fn assert_debug_omits_key(v: &dyn std::fmt::Debug) {
    for output in [format!("{v:?}"), format!("{v:#?}")] {
        assert_key_absent(&output);
        assert!(
            output.contains("encryption_key_bytes: \"[censored]\""),
            "{output}"
        );
    }
}

/// Asserts that `{}`, `{:#}`, `{:?}`, and `{:#?}` omit `TEST_CSEK_KEY`.
#[track_caller]
pub(crate) fn assert_error_omits_key(err: &(impl std::fmt::Display + std::fmt::Debug + ?Sized)) {
    for output in [
        format!("{err}"),
        format!("{err:#}"),
        format!("{err:?}"),
        format!("{err:#?}"),
    ] {
        assert_key_absent(&output);
    }
}

/// Asserts that `span` records a string `request` field omitting `TEST_CSEK_KEY`
/// and showing `encryption_key_bytes: "[censored]"`.
#[track_caller]
pub(crate) fn assert_span_request_omits_key(span: &CapturedSpan) {
    let request = span
        .attributes
        .get("request")
        .and_then(AttributeValue::as_str)
        .unwrap_or_else(|| {
            panic!(
                "missing string `request` field on `{}`: {span:#?}",
                span.name
            )
        });
    assert_key_absent(request);
    assert!(
        request.contains("encryption_key_bytes: \"[censored]\""),
        "{request}"
    );
}

/// Builds a `Targets` filter capped at `DEBUG`. It excludes the listed
/// transport crates at all levels so their warnings and errors don't count
/// as SDK output.
pub(crate) fn default_debug_targets() -> Targets {
    Targets::new()
        .with_default(LevelFilter::DEBUG)
        .with_target("h2", LevelFilter::OFF)
        .with_target("hyper", LevelFilter::OFF)
        .with_target("hyper_util", LevelFilter::OFF)
        .with_target("tonic", LevelFilter::OFF)
        .with_target("tower", LevelFilter::OFF)
}

#[track_caller]
fn check_recorded_fields(kind: &str, source: &str, attrs: &[(String, AttributeValue)]) {
    for (field, val) in attrs {
        if let Some(rendered) = val.as_str()
            && let Some(sub) = find_key_substring(rendered)
        {
            panic!("key substring `{sub}` found in {kind} `{source}` field `{field}`:\n{rendered}");
        }
    }
}

/// Asserts that at least one span or event was captured and none of their
/// recorded field values contain `TEST_CSEK_KEY`.
#[track_caller]
pub(crate) fn assert_telemetry_omits_key(spans: &[CapturedSpan], events: &[CapturedEvent]) {
    assert!(
        !spans.is_empty() || !events.is_empty(),
        "expected at least one captured span or event"
    );
    for span in spans {
        check_recorded_fields("span", &span.name, &span.recorded_attributes);
    }
    for event in events {
        check_recorded_fields("event", event.target, &event.recorded_attributes);
    }
}

/// Formats captured span summaries for concise assertion failure messages.
pub(crate) fn summarize_spans(spans: &[CapturedSpan]) -> Vec<String> {
    spans
        .iter()
        .map(|s| format!("{} [{} {}]", s.name, s.target, s.level))
        .collect()
}

/// Formats captured event summaries for concise assertion failure messages.
pub(crate) fn summarize_events(events: &[CapturedEvent]) -> Vec<String> {
    events
        .iter()
        .map(|e| {
            let mut keys: Vec<&str> = e.attributes.keys().map(String::as_str).collect();
            keys.sort_unstable();
            format!("[{} {}] keys={keys:?}", e.target, e.level)
        })
        .collect()
}
