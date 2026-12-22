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

//! Resolves the observability settings for the [Storage][crate::client::Storage] client.
//!
//! The settings are resolved once, in `Storage::new()`. For each setting, the
//! precedence is:
//!
//! 1. The Storage-specific environment variable, for example
//!    `GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES`.
//! 2. `GOOGLE_CLOUD_RUST_LOGGING`, for tracing only.
//! 3. The value set in the client builder.
//! 4. The default value.

use std::sync::atomic::{AtomicBool, Ordering};

/// The environment variable to enable or disable tracing in the Storage client.
const STORAGE_ENABLE_TRACES_VAR: &str = "GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES";

/// The shared environment variable for enabling tracing across clients.
///
/// For [Storage][crate::client::Storage], exact `"true"` enables tracing and
/// exact `"false"` disables it.
const LOGGING_VAR: &str = "GOOGLE_CLOUD_RUST_LOGGING";

/// The `GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES` environment variable and its
/// warn-once latch.
static STORAGE_ENABLE_TRACES: KnownBoolEnvVar = KnownBoolEnvVar::new(STORAGE_ENABLE_TRACES_VAR);

/// The observability settings from the client builder.
///
/// `None` means the application did not call the corresponding builder method.
#[derive(Clone, Debug, Default)]
pub(crate) struct StorageO11yConfig {
    pub tracing: Option<bool>,
}

/// The observability settings after applying environment variables, builder
/// settings, and defaults.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ResolvedStorageO11y {
    pub tracing: bool,
}

impl StorageO11yConfig {
    /// Resolves the settings using the process environment.
    pub(crate) fn resolve(&self) -> ResolvedStorageO11y {
        self.resolve_with(|name| std::env::var(name).ok())
    }

    /// Resolves the settings using `get_env` to read environment variables.
    ///
    /// Tests use this function to avoid changing the process environment.
    pub(crate) fn resolve_with(
        &self,
        get_env: impl Copy + Fn(&str) -> Option<String>,
    ) -> ResolvedStorageO11y {
        let tracing = resolve_storage_flag_with(
            self.tracing,
            &STORAGE_ENABLE_TRACES,
            Some(LOGGING_VAR),
            false,
            get_env,
        );
        ResolvedStorageO11y { tracing }
    }
}

/// A boolean environment variable with a latch to log invalid values only once.
///
/// Each variable owns its latch. The latch uses a fixed amount of memory, no
/// matter how many invalid values the application sets.
struct KnownBoolEnvVar {
    name: &'static str,
    warned: AtomicBool,
}

impl KnownBoolEnvVar {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            warned: AtomicBool::new(false),
        }
    }
}

/// Parses a Storage-specific boolean environment variable.
///
/// The value is trimmed and compared ignoring ASCII case:
/// - `"true"` and `"1"` return `Some(true)`.
/// - `"false"` and `"0"` return `Some(false)`.
/// - A missing or empty value returns `None`.
/// - Any other value returns `None`. The first such value logs a warning.
fn parse_env_bool_with(
    var: &KnownBoolEnvVar,
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<bool> {
    let raw = get_env(var.name)?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else if trimmed.eq_ignore_ascii_case("true") || trimmed == "1" {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") || trimmed == "0" {
        Some(false)
    } else {
        if !var.warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                env_var = var.name,
                value = trimmed,
                "unrecognized boolean environment variable value, ignoring it"
            );
        }
        None
    }
}

/// Parses `GOOGLE_CLOUD_RUST_LOGGING` as a fallback for tracing.
///
/// Matches exact `"true"` (`Some(true)`) and `"false"` (`Some(false)`). Any
/// other value, including a missing, empty, padded, or differently cased value,
/// returns `None` without a warning.
fn parse_logging_fallback_with(
    var_name: &str,
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<bool> {
    match get_env(var_name)?.as_str() {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

/// Resolves a boolean setting.
///
/// The precedence is: `storage_var`, then `logging_fallback_var` (if any),
/// then `builder_choice`, then `default_val`.
fn resolve_storage_flag_with(
    builder_choice: Option<bool>,
    storage_var: &KnownBoolEnvVar,
    logging_fallback_var: Option<&str>,
    default_val: bool,
    get_env: impl Copy + Fn(&str) -> Option<String>,
) -> bool {
    parse_env_bool_with(storage_var, get_env)
        .or_else(|| logging_fallback_var.and_then(|v| parse_logging_fallback_with(v, get_env)))
        .or(builder_choice)
        .unwrap_or(default_val)
}

/// Returns a `get_env` function that reads from a fixed list of variables.
#[cfg(test)]
pub(super) fn env(
    traces: Option<&'static str>,
    logging: Option<&'static str>,
) -> impl Copy + Fn(&str) -> Option<String> {
    move |name: &str| match name {
        STORAGE_ENABLE_TRACES_VAR => traces.map(str::to_string),
        LOGGING_VAR => logging.map(str::to_string),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use google_cloud_test_utils::test_layer::TestLayer;
    use std::sync::{Arc, Mutex};
    use test_case::test_case;

    #[test_case(None, None; "unset")]
    #[test_case(Some(""), None; "empty")]
    #[test_case(Some("   "), None; "whitespace")]
    #[test_case(Some("true"), Some(true); "true lower")]
    #[test_case(Some("TRUE"), Some(true); "true upper")]
    #[test_case(Some(" True\t"), Some(true); "true trimmed mixed case")]
    #[test_case(Some("1"), Some(true); "one")]
    #[test_case(Some(" 1 "), Some(true); "one trimmed")]
    #[test_case(Some("false"), Some(false); "false lower")]
    #[test_case(Some("FALSE"), Some(false); "false upper")]
    #[test_case(Some("\nFalse "), Some(false); "false trimmed mixed case")]
    #[test_case(Some("0"), Some(false); "zero")]
    #[test_case(Some(" 0 "), Some(false); "zero trimmed")]
    #[test_case(Some("yes"), None; "yes is invalid")]
    #[test_case(Some("on"), None; "on is invalid")]
    #[test_case(Some("2"), None; "two is invalid")]
    #[test_case(Some("t"), None; "t is invalid")]
    fn parse_env_bool(value: Option<&'static str>, want: Option<bool>) {
        let var = KnownBoolEnvVar::new(STORAGE_ENABLE_TRACES_VAR);
        assert_eq!(parse_env_bool_with(&var, env(value, None)), want);
    }

    #[test_case(None, None; "unset")]
    #[test_case(Some(""), None; "empty")]
    #[test_case(Some("true"), Some(true); "true lower")]
    #[test_case(Some("TRUE"), None; "true upper is ignored")]
    #[test_case(Some(" true "), None; "true padded is ignored")]
    #[test_case(Some(" TRUE "), None; "true trimmed upper is ignored")]
    #[test_case(Some("false"), Some(false); "false lower")]
    #[test_case(Some("FALSE"), None; "false upper is ignored")]
    #[test_case(Some(" false "), None; "false padded is ignored")]
    #[test_case(Some(" False\n"), None; "false trimmed mixed case is ignored")]
    #[test_case(Some("1"), None; "one is ignored")]
    #[test_case(Some("0"), None; "zero is ignored")]
    #[test_case(Some("debug"), None; "other is ignored")]
    fn parse_logging_fallback(value: Option<&'static str>, want: Option<bool>) {
        assert_eq!(
            parse_logging_fallback_with(LOGGING_VAR, env(None, value)),
            want
        );
    }

    #[test]
    fn resolve_without_logging_fallback() {
        let var = KnownBoolEnvVar::new(STORAGE_ENABLE_TRACES_VAR);
        // Without a fallback variable, `GOOGLE_CLOUD_RUST_LOGGING` is ignored.
        let get_env = env(None, Some("true"));
        assert!(!resolve_storage_flag_with(None, &var, None, false, get_env));
        assert!(!resolve_storage_flag_with(
            Some(false),
            &var,
            None,
            true,
            get_env
        ));
        assert!(resolve_storage_flag_with(None, &var, None, true, get_env));
        let get_env = env(Some("true"), Some("false"));
        assert!(resolve_storage_flag_with(
            Some(false),
            &var,
            None,
            false,
            get_env
        ));
    }

    // The full precedence matrix:
    //   GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES > GOOGLE_CLOUD_RUST_LOGGING > builder > default.
    const TRACES_VALUES: [(Option<&str>, Option<bool>); 9] = [
        (None, None),
        (Some(""), None),
        (Some("true"), Some(true)),
        (Some(" TRUE "), Some(true)),
        (Some("1"), Some(true)),
        (Some("false"), Some(false)),
        (Some(" False "), Some(false)),
        (Some("0"), Some(false)),
        (Some("invalid"), None),
    ];
    const LOGGING_VALUES: [(Option<&str>, Option<bool>); 9] = [
        (None, None),
        (Some(""), None),
        (Some("true"), Some(true)),
        (Some("TRUE"), None),
        (Some(" true "), None),
        (Some("false"), Some(false)),
        (Some("FALSE"), None),
        (Some(" false "), None),
        (Some("invalid"), None),
    ];
    const BUILDER_VALUES: [Option<bool>; 3] = [None, Some(false), Some(true)];

    #[test]
    fn resolve_precedence_matrix() {
        for (traces, want_traces) in TRACES_VALUES {
            for (logging, want_logging) in LOGGING_VALUES {
                for builder in BUILDER_VALUES {
                    let config = StorageO11yConfig { tracing: builder };
                    let got = config.resolve_with(env(traces, logging));
                    let want = want_traces.or(want_logging).or(builder).unwrap_or(false);
                    assert_eq!(
                        got,
                        ResolvedStorageO11y { tracing: want },
                        "traces={traces:?}, logging={logging:?}, builder={builder:?}"
                    );
                }
            }
        }
    }

    #[test_case(None, None, None, false; "default is disabled")]
    #[test_case(None, None, Some(true), true; "builder enables")]
    #[test_case(None, None, Some(false), false; "builder disables")]
    #[test_case(None, Some("true"), None, true; "logging enables")]
    #[test_case(None, Some("true"), Some(false), true; "logging overrides builder false")]
    #[test_case(None, Some("false"), Some(true), false; "logging overrides builder true")]
    #[test_case(None, Some("TRUE"), Some(false), false; "uppercase logging true falls through")]
    #[test_case(None, Some(" true "), Some(false), false; "padded logging true falls through")]
    #[test_case(None, Some("FALSE"), Some(true), true; "uppercase logging false falls through")]
    #[test_case(None, Some(" false "), Some(true), true; "padded logging false falls through")]
    #[test_case(None, Some("invalid"), Some(true), true; "invalid logging falls through")]
    #[test_case(Some("true"), Some("false"), Some(false), true; "traces overrides logging false")]
    #[test_case(Some("false"), Some("true"), Some(true), false; "traces overrides logging true")]
    #[test_case(Some("0"), None, Some(true), false; "traces zero overrides builder")]
    #[test_case(Some("1"), None, Some(false), true; "traces one overrides builder")]
    #[test_case(Some(""), Some("true"), Some(false), true; "empty traces falls through")]
    #[test_case(
        Some("bad"), Some("false"), Some(true), false;
        "invalid traces falls through to logging"
    )]
    #[test_case(Some("bad"), None, Some(true), true; "invalid traces falls through to builder")]
    fn resolve_examples(
        traces: Option<&'static str>,
        logging: Option<&'static str>,
        builder: Option<bool>,
        want: bool,
    ) {
        let config = StorageO11yConfig { tracing: builder };
        let got = config.resolve_with(env(traces, logging));
        assert_eq!(got, ResolvedStorageO11y { tracing: want });
    }

    #[derive(Debug, Default, PartialEq)]
    struct WarnFields {
        env_var: Option<String>,
        value: Option<String>,
    }

    /// Captures `env_var` and `value` from `WARN` events emitted by this crate.
    struct WarnRecorder(Arc<Mutex<Vec<WarnFields>>>);

    impl tracing::field::Visit for WarnFields {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            match field.name() {
                "env_var" => self.env_var = Some(value.to_string()),
                "value" => self.value = Some(value.to_string()),
                _ => {}
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            match field.name() {
                "env_var" => self.env_var = Some(format!("{value:?}")),
                "value" => self.value = Some(format!("{value:?}")),
                _ => {}
            }
        }
    }

    impl tracing::Subscriber for WarnRecorder {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let metadata = event.metadata();
            if *metadata.level() == tracing::Level::WARN
                && metadata.target().starts_with("google_cloud_storage")
            {
                let mut fields = WarnFields::default();
                event.record(&mut fields);
                self.0.lock().expect("never poisoned").push(fields);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn invalid_value_warns_once() {
        TestLayer::ensure_max_level_trace();
        // Use a test-only latch, so the result does not depend on other tests.
        let var = KnownBoolEnvVar::new(STORAGE_ENABLE_TRACES_VAR);
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = WarnRecorder(events.clone());
        tracing::subscriber::with_default(subscriber, || {
            for value in [" Invalid ", "also-invalid", "Invalid", "yes"] {
                assert_eq!(parse_env_bool_with(&var, env(Some(value), None)), None);
            }
        });
        assert_eq!(
            *events.lock().expect("never poisoned"),
            vec![WarnFields {
                env_var: Some(STORAGE_ENABLE_TRACES_VAR.to_string()),
                value: Some("Invalid".to_string()),
            }]
        );
        assert!(var.warned.load(Ordering::SeqCst));
    }

    #[test]
    fn valid_values_do_not_warn() {
        TestLayer::ensure_max_level_trace();
        let var = KnownBoolEnvVar::new(STORAGE_ENABLE_TRACES_VAR);
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = WarnRecorder(events.clone());
        tracing::subscriber::with_default(subscriber, || {
            for value in [
                None,
                Some(""),
                Some("   "),
                Some("true"),
                Some("TRUE"),
                Some("1"),
                Some("false"),
                Some("0"),
            ] {
                let _ = parse_env_bool_with(&var, env(value, None));
            }
            // `GOOGLE_CLOUD_RUST_LOGGING` never warns, even on unrecognized values.
            for value in [Some("TRUE"), Some(" true "), Some("invalid")] {
                let _ = parse_logging_fallback_with(LOGGING_VAR, env(None, value));
            }
        });
        assert!(events.lock().expect("never poisoned").is_empty());
        assert!(!var.warned.load(Ordering::SeqCst));
    }

    #[test]
    fn known_vars() {
        assert_eq!(
            STORAGE_ENABLE_TRACES.name,
            "GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES"
        );
        assert_eq!(LOGGING_VAR, "GOOGLE_CLOUD_RUST_LOGGING");
    }
}
