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

pub use google_cloud_auth::credentials::Credentials;
pub use google_cloud_gax::client_builder::internal::Extensions;

// The client configuration for [crate::http::ReqwestClient] and [crate::grpc::Client].
pub type ClientConfig = google_cloud_gax::client_builder::internal::ClientConfig<Credentials>;

pub(crate) const LOGGING_VAR: &str = "GOOGLE_CLOUD_RUST_LOGGING";

/// Information about the client library used for instrumentation.
#[derive(Copy, Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct InstrumentationClientInfo {
    /// The short service name, e.g., "appengine", "run", "firestore".
    pub service_name: &'static str,
    /// The version of the client library.
    pub client_version: &'static str,
    /// The name of the client library artifact (e.g., crate name).
    pub client_artifact: &'static str,
    /// The default hostname of the service.
    pub default_host: &'static str,
}

/// Overrides whether tracing is enabled for a client.
///
/// Client libraries insert this value into `ClientConfig::extensions` after
/// they resolve all their tracing settings, such as environment variables,
/// builder options, and defaults. When present, [tracing_enabled] returns the
/// wrapped value. It ignores both `ClientConfig::tracing` and the
/// `GOOGLE_CLOUD_RUST_LOGGING` environment variable. The client library that
/// inserts this value is responsible for applying environment variable
/// precedence.
///
/// When absent, [tracing_enabled] keeps its default behavior.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TracingOverride(pub bool);

/// Returns true if tracing is enabled for a client.
///
/// A [TracingOverride] in `ClientConfig::extensions` takes precedence. If it
/// is absent, tracing is enabled when `ClientConfig::tracing` is `true` or
/// when the `GOOGLE_CLOUD_RUST_LOGGING` environment variable is `"true"`.
pub fn tracing_enabled(config: &ClientConfig) -> bool {
    if let Some(TracingOverride(enabled)) = config.extensions.get::<TracingOverride>() {
        return *enabled;
    }
    if config.tracing {
        return true;
    }
    std::env::var(LOGGING_VAR)
        .map(|v| v == "true")
        .unwrap_or(false)
}

/// Resolve the effective per-attempt timeout for a request, taking into
/// account a per-request attempt timeout and an optional client-level default.
pub(crate) fn resolve_effective_timeout(
    options: &google_cloud_gax::options::RequestOptions,
    client_attempt_timeout: Option<std::time::Duration>,
    remaining_time: Option<std::time::Duration>,
) -> Option<std::time::Duration> {
    let attempt = options
        .attempt_timeout()
        .as_ref()
        .copied()
        .or(client_attempt_timeout);
    match (attempt, remaining_time) {
        (None, None) => None,
        (None, Some(t)) => Some(t),
        (Some(t), None) => Some(t),
        (Some(a), Some(r)) => Some(std::cmp::min(a, r)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scoped_env::ScopedEnv;

    // This test must run serially because it manipulates the environment.
    #[test]
    #[serial_test::serial]
    fn config_tracing() {
        let _e = ScopedEnv::remove(LOGGING_VAR);
        let config = ClientConfig::default();
        assert!(!tracing_enabled(&config), "expected tracing to be disabled");
        let mut config = ClientConfig::default();
        config.tracing = true;
        let config = config;
        assert!(tracing_enabled(&config), "expected tracing to be enabled");

        let _e = ScopedEnv::set(LOGGING_VAR, "true");
        let config = ClientConfig::default();
        assert!(tracing_enabled(&config), "expected tracing to be enabled");

        let _e = ScopedEnv::set(LOGGING_VAR, "not-true");
        let config = ClientConfig::default();
        assert!(!tracing_enabled(&config), "expected tracing to be disabled");
    }

    fn config_with(tracing: bool, tracing_override: Option<bool>) -> ClientConfig {
        let mut config = ClientConfig::default();
        config.tracing = tracing;
        if let Some(v) = tracing_override {
            config.extensions.insert(TracingOverride(v));
        }
        config
    }

    // Each case is (env, config.tracing, override, expected). `None` for env
    // means the variable is unset. `None` for override means no
    // `TracingOverride` in the extensions.
    const PRECEDENCE_CASES: [(Option<&str>, bool, Option<bool>, bool); 30] = [
        // A `TracingOverride(false)` disables tracing in all cases.
        (None, false, Some(false), false),
        (None, true, Some(false), false),
        (Some("true"), false, Some(false), false),
        (Some("true"), true, Some(false), false),
        (Some("false"), false, Some(false), false),
        (Some("false"), true, Some(false), false),
        (Some("invalid"), false, Some(false), false),
        (Some("invalid"), true, Some(false), false),
        (Some(""), false, Some(false), false),
        (Some(""), true, Some(false), false),
        // A `TracingOverride(true)` enables tracing in all cases.
        (None, false, Some(true), true),
        (None, true, Some(true), true),
        (Some("true"), false, Some(true), true),
        (Some("true"), true, Some(true), true),
        (Some("false"), false, Some(true), true),
        (Some("false"), true, Some(true), true),
        (Some("invalid"), false, Some(true), true),
        (Some("invalid"), true, Some(true), true),
        (Some(""), false, Some(true), true),
        (Some(""), true, Some(true), true),
        // Without a `TracingOverride` the existing behavior is unchanged.
        (None, false, None, false),
        (None, true, None, true),
        (Some("true"), false, None, true),
        (Some("true"), true, None, true),
        (Some("false"), false, None, false),
        (Some("false"), true, None, true),
        (Some("invalid"), false, None, false),
        (Some("invalid"), true, None, true),
        (Some(""), false, None, false),
        (Some(""), true, None, true),
    ];

    // This test must run serially because it manipulates the environment.
    #[test]
    #[serial_test::serial]
    fn tracing_override_precedence() {
        for (env, tracing, tracing_override, want) in PRECEDENCE_CASES {
            let _e = match env {
                None => ScopedEnv::remove(LOGGING_VAR),
                Some(v) => ScopedEnv::set(LOGGING_VAR, v),
            };
            let config = config_with(tracing, tracing_override);
            assert_eq!(
                tracing_enabled(&config),
                want,
                "env={env:?}, config.tracing={tracing}, override={tracing_override:?}"
            );
        }
    }

    // This test must run serially because it manipulates the environment.
    #[test]
    #[serial_test::serial]
    fn tracing_override_survives_clone() {
        let _e = ScopedEnv::set(LOGGING_VAR, "true");
        let config = config_with(true, Some(false));
        let cloned = config.clone();
        assert!(!tracing_enabled(&cloned), "{cloned:?}");
    }

    // This test must run serially because it manipulates the environment.
    #[test]
    #[serial_test::serial]
    fn tracing_override_unrelated_extension() {
        let _e = ScopedEnv::remove(LOGGING_VAR);
        let mut config = config_with(false, None);
        config.extensions.insert(true);
        assert!(
            !tracing_enabled(&config),
            "a bare `bool` extension must not act as a `TracingOverride`"
        );
    }

    #[test]
    fn tracing_override_traits() {
        fn assert_traits<
            T: Clone + Copy + std::fmt::Debug + PartialEq + Eq + Send + Sync + 'static,
        >() {
        }
        assert_traits::<TracingOverride>();

        let o = TracingOverride(true);
        let copied = o;
        assert_eq!(o, copied);
        assert_ne!(o, TracingOverride(false));
        assert_eq!(format!("{o:?}"), "TracingOverride(true)");

        let mut config = config_with(false, Some(false));
        assert_eq!(
            config.extensions.get::<TracingOverride>(),
            Some(&TracingOverride(false))
        );
        config.extensions.insert(TracingOverride(true));
        assert_eq!(
            config.extensions.get::<TracingOverride>(),
            Some(&TracingOverride(true)),
            "the last inserted value wins"
        );
    }
}
