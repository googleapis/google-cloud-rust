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

use super::from_status::to_gax_error;
use super::transport_policies::TransportPolicies;
use crate::headers::{
    X_GOOG_API_CLIENT, X_GOOG_REQUEST_PARAMS, X_GOOG_USER_PROJECT, sanitize_custom_headers,
};
use crate::observability::attributes::{self, keys::*, otel_status_codes};
use crate::observability::{WithTransportLogging, WithTransportMetric, WithTransportSpan};
use crate::options::ClientConfig;
use google_cloud_auth::credentials::{
    Builder as CredentialsBuilder, CacheableResource, Credentials,
};
use google_cloud_gax::Result;
use google_cloud_gax::client_builder::{Error as BuilderError, Result as ClientBuilderResult};
use google_cloud_gax::error::Error;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::options::internal::RequestOptionsExt as _;
use google_cloud_gax::retry_loop_internal::retry_loop;
use http::HeaderMap;
use opentelemetry_semantic_conventions::{attribute as otel_attr, trace as otel_trace};
use std::future::Future;
use std::time::Duration;

/// Extends the supplied `headers` map with authentication headers from a
/// `Credentials` object. For entries with the same header name, the one in
/// `headers` takes precedence.
pub(crate) async fn add_auth_headers(
    headers: HeaderMap,
    credentials: &Credentials,
) -> Result<HeaderMap> {
    let h = credentials
        .headers(http::Extensions::new())
        .await
        .map_err(Error::authentication)?;

    let CacheableResource::New { mut data, .. } = h else {
        unreachable!("headers are not cached");
    };

    // Note that client headers override credential headers (e.g. for `x-goog-user-project`).
    data.extend(headers);
    Ok(data)
}

/// Returns a clone of `Credentials` if already present in `config`;
/// otherwise, returns a new default `Credentials` object.
pub(crate) fn make_credentials(config: &ClientConfig) -> ClientBuilderResult<Credentials> {
    if let Some(c) = config.cred.clone() {
        return Ok(c);
    }

    CredentialsBuilder::default()
        .build()
        .map_err(BuilderError::cred)
}

/// Constructs the headers required for Google Cloud API requests.
///
/// Custom headers can be provided through global `extensions` (client-level) as well as
/// per-call `options` ([`RequestOptions`]). Request-level custom headers override global-level
/// headers when key conflicts occur.
///
/// Returns an error if any of the header values fail to parse.
pub(crate) fn make_headers(
    extensions: &crate::options::Extensions,
    api_client_header: &'static str,
    request_params: &str,
    options: &RequestOptions,
) -> Result<HeaderMap> {
    make_headers_with(
        extensions,
        api_client_header,
        request_params,
        options,
        crate::api_header::XGoogApiClient::grpc_header_value,
    )
}

/// Builds gRPC request headers, formatting any [`XGoogApiClient`] extension for
/// the `grpc-rust` transport (`grpc/<version>-grpc-rust`).
///
/// [`XGoogApiClient`]: crate::api_header::XGoogApiClient
#[cfg(google_cloud_unstable_grpc_rust)]
pub(crate) fn make_grpc_rust_headers(
    extensions: &crate::options::Extensions,
    api_client_header: &'static str,
    request_params: &str,
    options: &RequestOptions,
) -> Result<HeaderMap> {
    make_headers_with(
        extensions,
        api_client_header,
        request_params,
        options,
        crate::api_header::XGoogApiClient::grpc_rust_header_value,
    )
}

fn make_headers_with(
    extensions: &crate::options::Extensions,
    api_client_header: &'static str,
    request_params: &str,
    options: &RequestOptions,
    format_api_client: fn(&crate::api_header::XGoogApiClient) -> String,
) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();

    if let Some(global_headers) = extensions.get::<HeaderMap>() {
        headers.extend(global_headers.clone());
    }

    if let Some(custom_headers) = options.get_extension::<HeaderMap>() {
        for k in custom_headers.keys() {
            headers.remove(k);
        }
        headers.extend(custom_headers.clone());
    }

    // Sanitize user custom headers by stripping away any keys conflicting with system headers.
    sanitize_custom_headers(&mut headers);

    if let Some(user_agent) = options.user_agent() {
        headers.insert(
            http::header::USER_AGENT,
            http::header::HeaderValue::from_str(user_agent).map_err(Error::ser)?,
        );
    }

    if let Some(quota_project) = options.quota_project() {
        headers.insert(
            X_GOOG_USER_PROJECT,
            http::header::HeaderValue::from_str(quota_project).map_err(Error::ser)?,
        );
    }

    headers.insert(
        X_GOOG_API_CLIENT,
        crate::api_header::resolve_header_value(extensions, api_client_header, format_api_client)?,
    );

    if !request_params.is_empty() {
        // When using routing info to populate the request parameters it is
        // possible that none of the path template matches. AIP-4222 says:
        //
        //     If none of the routing parameters matched their respective
        //     fields, the routing header **must not** be sent.
        //
        // It also specifies that multiple parameters must be sent as URL-encoded
        // key=value pairs separated by an ampersand, which means there should
        // only ever be a single X-Goog-Request-Params header.
        headers.insert(
            X_GOOG_REQUEST_PARAMS,
            http::header::HeaderValue::from_str(request_params).map_err(Error::ser)?,
        );
    }

    Ok(headers)
}

/// Builds the headers for a streaming RPC.
///
/// Adds authentication headers to the [`make_headers`] result and lets
/// `intercept` modify them. The current trace context is injected last, so
/// it wins over any trace headers that `intercept` sets.
pub(crate) async fn streaming_headers(
    extensions: &crate::options::Extensions,
    credentials: &Credentials,
    api_client_header: &'static str,
    request_params: &str,
    options: &RequestOptions,
    intercept: impl FnOnce(&mut HeaderMap),
) -> Result<HeaderMap> {
    let headers = make_headers(extensions, api_client_header, request_params, options)?;
    finish_streaming_headers(headers, credentials, intercept).await
}

/// Builds the headers for a `grpc-rust` streaming RPC.
///
/// Formats any [`XGoogApiClient`] extension as `grpc/<version>-grpc-rust`.
///
/// [`XGoogApiClient`]: crate::api_header::XGoogApiClient
#[cfg(google_cloud_unstable_grpc_rust)]
pub(crate) async fn streaming_grpc_rust_headers(
    extensions: &crate::options::Extensions,
    credentials: &Credentials,
    api_client_header: &'static str,
    request_params: &str,
    options: &RequestOptions,
) -> Result<HeaderMap> {
    let headers = make_grpc_rust_headers(extensions, api_client_header, request_params, options)?;
    finish_streaming_headers(headers, credentials, |_| {}).await
}

async fn finish_streaming_headers(
    headers: HeaderMap,
    credentials: &Credentials,
    intercept: impl FnOnce(&mut HeaderMap),
) -> Result<HeaderMap> {
    let mut headers = add_auth_headers(headers, credentials).await?;
    intercept(&mut headers);
    crate::observability::propagation::inject_context(&tracing::Span::current(), &mut headers);
    Ok(headers)
}

/// Tells the current [`RequestRecorder`], if any, that a gRPC request starts.
///
/// [`RequestRecorder`]: crate::observability::RequestRecorder
pub(crate) fn record_grpc_request(path: &http::uri::PathAndQuery) {
    if let Some(recorder) = crate::observability::RequestRecorder::current() {
        recorder.on_grpc_request(path);
    }
}

/// Tells the current [`RequestRecorder`], if any, how a gRPC request ended.
///
/// [`RequestRecorder`]: crate::observability::RequestRecorder
pub(crate) fn record_grpc_result<T>(result: &std::result::Result<T, tonic::Status>) {
    if let Some(recorder) = crate::observability::RequestRecorder::current() {
        match result {
            Ok(_) => recorder.on_grpc_response(),
            Err(status) => recorder.on_grpc_error(&to_gax_error(status.clone())),
        }
    }
}

/// Creates an OpenTelemetry tracing span for a unary gRPC request attempt.
///
/// If `attrs` is `Some`, returns an info-level span named `grpc.request`;
/// otherwise, returns an empty (disabled) span.
pub(crate) fn unary_make_request_span(
    attrs: Option<&super::TracingAttributes>,
    path: &http::uri::PathAndQuery,
    prior_attempt_count: i64,
) -> tracing::Span {
    let Some(attrs) = attrs else {
        return tracing::Span::none();
    };

    let rpc_method = path.path().trim_start_matches('/');

    // Extract client library telemetry metadata
    let (service, version, repo, artifact) = if let Some(info) = attrs.instrumentation {
        (
            Some(info.service_name),
            Some(info.client_version),
            Some("googleapis/google-cloud-rust"),
            Some(info.client_artifact),
        )
    } else {
        (None, None, None, None)
    };

    // Record the attempt count only for resend/retry attempts.
    let resend_count = if prior_attempt_count > 0 {
        Some(prior_attempt_count)
    } else {
        None
    };

    // Construct the span.
    tracing::info_span!(
        "grpc.request",
        { OTEL_NAME } = rpc_method,
        { RPC_SYSTEM_NAME } = attributes::RPC_SYSTEM_GRPC,
        { OTEL_KIND } = attributes::OTEL_KIND_CLIENT,
        { otel_trace::RPC_METHOD } = rpc_method,
        { otel_trace::SERVER_ADDRESS } = attrs.server_address,
        { otel_trace::SERVER_PORT } = attrs.server_port,
        { otel_attr::URL_DOMAIN } = attrs.url_domain,
        { RPC_RESPONSE_STATUS_CODE } = tracing::field::Empty,
        { OTEL_STATUS_CODE } = otel_status_codes::UNSET,
        { otel_trace::ERROR_TYPE } = tracing::field::Empty,
        { GCP_CLIENT_SERVICE } = service,
        { GCP_CLIENT_VERSION } = version,
        { GCP_CLIENT_REPO } = repo,
        { GCP_CLIENT_ARTIFACT } = artifact,
        { GCP_GRPC_RESEND_COUNT } = resend_count,
        { GCP_RESOURCE_DESTINATION_ID } = tracing::field::Empty,
    )
}

/// Wraps a unary gRPC request future with observability instrumentation.
///
/// * `metric` - The [`TransportMetric`] instance used to record transport-level duration metrics.
/// * `span` - The [`tracing::Span`] for the attempt, attached to the request execution context.
/// * `prior_attempt_count` - The zero-based count of prior request attempts.
/// * `pending` - The [`Future`] for the pending unary gRPC call execution.
pub(crate) async fn unary_wrap_and_record_request<Fut, Response>(
    metric: crate::observability::TransportMetric,
    span: tracing::Span,
    prior_attempt_count: i64,
    pending: Fut,
) -> Result<Response>
where
    Fut: Future<Output = Result<Response>>,
{
    let pending = WithTransportMetric::new(metric, pending, prior_attempt_count as u32);
    let pending = WithTransportLogging::new(pending);
    let pending = WithTransportSpan::new(span, pending);

    // Use the request recorder context if present.
    if let Some(recorder) = crate::observability::RequestRecorder::current() {
        recorder.scope(pending).await
    } else {
        pending.await
    }
}

/// Runs `attempt` in a retry loop configured from `policies` and `options`.
///
/// Each call to `attempt` receives `options`, the zero-based count of prior
/// attempts, and the time left before the retry policy expires, if it has a
/// time limit. Requests are treated as non-idempotent unless `options` says
/// otherwise.
///
/// Callers should pass an `async move` closure that owns what it captures. If
/// the closure borrows from the caller, rustc cannot prove that the caller's
/// future is `Send` (it reports E0477).
pub(crate) async fn run_retry_loop<T, F>(
    policies: &TransportPolicies,
    options: RequestOptions,
    mut attempt: F,
) -> Result<T>
where
    F: AsyncFnMut(&RequestOptions, i64, Option<Duration>) -> Result<T> + Send,
{
    let idempotent = options.idempotent().unwrap_or(false);
    let retry_throttler = policies.get_retry_throttler(&options);
    let retry_policy = policies.get_retry_policy(&options);
    let backoff_policy = policies.get_backoff_policy(&options);
    let mut prior_attempt_count: i64 = 0;
    let inner = async move |remaining_time: Option<Duration>| {
        let current_attempt = prior_attempt_count;
        prior_attempt_count += 1;
        attempt(&options, current_attempt, remaining_time).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headers::X_GOOG_API_KEY;
    use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider, EntityTag};
    use google_cloud_auth::errors::CredentialsError;
    use google_cloud_gax::backoff_policy::BackoffPolicy;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt as _};
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_gax::retry_throttler::CircuitBreaker;
    use google_cloud_test_utils::test_layer::{AttributeValue, TestLayer};
    use http::{Extensions, header::HeaderName, header::HeaderValue};
    use opentelemetry::trace::{
        FutureExt as _, SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
    };
    use pretty_assertions::assert_eq;
    use std::collections::HashMap;
    use std::sync::Arc;
    use test_case::test_case;

    type AuthResult<T> = std::result::Result<T, CredentialsError>;
    type TestResult = anyhow::Result<()>;

    mockall::mock! {
        #[derive(Debug)]
        Credentials {}

        impl CredentialsProvider for Credentials {
            async fn headers(&self, extensions: Extensions) -> AuthResult<CacheableResource<HeaderMap>>;
            async fn universe_domain(&self) -> Option<String>;
        }
    }

    const API_CLIENT_HEADER: &str = "test-client/1.0";

    #[tokio::test]
    async fn add_auth_headers_merges_auth_and_client_headers() -> TestResult {
        // Arrange
        let credential_auth = "authorization";
        let credential_token = "bearer test-token";
        let credential_project = "credential-quota-project";

        let request_project = "request-quota-project";
        let request_header = "x-request-header";
        let request_value = "request-value";

        let auth_headers = HeaderMap::from_iter([
            (
                HeaderName::from_static(credential_auth),
                HeaderValue::from_static(credential_token),
            ),
            (
                X_GOOG_USER_PROJECT,
                HeaderValue::from_static(credential_project),
            ),
        ]);

        let mut provider = MockCredentials::new();
        provider.expect_headers().return_once(|_extensions| {
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: auth_headers,
            })
        });
        let credentials = Credentials::from(provider);

        let mut request_headers = HeaderMap::new();
        request_headers.insert(
            // This one should take precedence.
            X_GOOG_USER_PROJECT,
            HeaderValue::from_static(request_project),
        );
        request_headers.insert(
            HeaderName::from_static(request_header),
            HeaderValue::from_static(request_value),
        );

        // Act
        let headers = add_auth_headers(request_headers, &credentials).await?;

        // Assert
        assert_eq!(
            headers.get(credential_auth).expect("auth header"),
            credential_token
        );
        assert_eq!(
            headers
                .get(&X_GOOG_USER_PROJECT)
                .expect("user project header"),
            request_project
        );
        assert_eq!(
            headers.get(request_header).expect("request header"),
            request_value
        );
        Ok(())
    }

    #[tokio::test]
    async fn make_credentials_uses_config_credentials() -> TestResult {
        // No good way to directly check which credentials are used, so
        // we check it indirectly.
        // Arrange
        let expected_domain = "domain";

        let mut provider = MockCredentials::new();
        provider
            .expect_universe_domain()
            .times(1)
            .return_once(|| Some(expected_domain.to_string()));
        let credentials = Credentials::from(provider);

        let mut config = ClientConfig::default();
        config.cred = Some(credentials);

        // Act
        let result = make_credentials(&config)?;

        // Assert
        assert_eq!(
            result.universe_domain().await.as_deref(),
            Some(expected_domain)
        );
        Ok(())
    }

    #[test]
    fn make_headers_with_standard_headers() -> TestResult {
        // Arrange
        const USER_AGENT: &str = "custom-user-agent/v1.2.3";
        const QUOTA_PROJECT: &str = "user-quota-project";
        const REQUEST_PARAMS: &str = "resource=projects%2Ftest";

        let mut options = RequestOptions::default();
        options.set_user_agent(USER_AGENT);
        options.set_quota_project(QUOTA_PROJECT);

        // Act
        let headers = make_headers(
            &crate::options::Extensions::new(),
            API_CLIENT_HEADER,
            REQUEST_PARAMS,
            &options,
        )?;

        // Assert
        assert_eq!(headers.get(X_GOOG_API_CLIENT).unwrap(), API_CLIENT_HEADER);
        assert_eq!(headers.get(X_GOOG_REQUEST_PARAMS).unwrap(), REQUEST_PARAMS);
        assert_eq!(headers.get(X_GOOG_USER_PROJECT).unwrap(), QUOTA_PROJECT);
        assert_eq!(headers.get(http::header::USER_AGENT).unwrap(), USER_AGENT);
        Ok(())
    }

    #[test]
    fn make_headers_omits_unset_params() -> TestResult {
        // Act
        let headers = make_headers(
            &crate::options::Extensions::new(),
            API_CLIENT_HEADER,
            "",
            &RequestOptions::default(),
        )?;

        // Assert
        assert_eq!(headers.get(X_GOOG_API_CLIENT).unwrap(), API_CLIENT_HEADER);
        assert!(headers.get(X_GOOG_REQUEST_PARAMS).is_none(), "{headers:?}");
        assert!(headers.get(X_GOOG_USER_PROJECT).is_none(), "{headers:?}");
        assert!(
            headers.get(http::header::USER_AGENT).is_none(),
            "{headers:?}"
        );
        Ok(())
    }

    #[test]
    fn make_headers_with_global_headers() -> TestResult {
        // Arrange
        const GLOBAL_HEADER_NAME: &str = "x-global-header";
        const GLOBAL_HEADER_VAL: &str = "global-val";
        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            GLOBAL_HEADER_NAME,
            HeaderValue::from_static(GLOBAL_HEADER_VAL),
        );
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(global_headers);

        // Act
        let headers = make_headers(
            &extensions,
            API_CLIENT_HEADER,
            "",
            &RequestOptions::default(),
        )?;

        // Assert
        assert_eq!(headers.get(GLOBAL_HEADER_NAME).unwrap(), GLOBAL_HEADER_VAL);
        Ok(())
    }

    #[test]
    fn make_headers_precedence_request_over_global() -> TestResult {
        // Arrange
        const KEY: &str = "x-test-precedence";
        let mut global_headers = HeaderMap::new();
        global_headers.insert(KEY, HeaderValue::from_static("global-wins")); // Initial global
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(global_headers);
        let mut request_headers = HeaderMap::new();
        request_headers.insert(KEY, HeaderValue::from_static("request-wins")); // Request overrides global
        let options = RequestOptions::default().insert_extension(request_headers);

        // Act
        let headers = make_headers(&extensions, API_CLIENT_HEADER, "", &options)?;

        // Assert
        assert_eq!(headers.get(KEY).unwrap(), "request-wins"); // Request merged on top of global
        Ok(())
    }

    #[test]
    fn make_headers_with_custom_headers() -> TestResult {
        // Arrange
        const CUSTOM_HEADER_NAME: &str = "x-custom-header";
        const CUSTOM_HEADER: &str = "custom-value";
        const CUSTOM_REQUEST_PARAMS: &str = "param=1";

        let mut custom_headers = HeaderMap::new();
        custom_headers.insert(CUSTOM_HEADER_NAME, HeaderValue::from_static(CUSTOM_HEADER));

        let options = RequestOptions::default().insert_extension(custom_headers);

        // Act
        let headers = make_headers(
            &crate::options::Extensions::new(),
            API_CLIENT_HEADER,
            CUSTOM_REQUEST_PARAMS,
            &options,
        )?;

        // Assert
        assert_eq!(headers.get(X_GOOG_API_CLIENT).unwrap(), API_CLIENT_HEADER);
        assert_eq!(
            headers.get(X_GOOG_REQUEST_PARAMS).unwrap(),
            CUSTOM_REQUEST_PARAMS
        );
        assert_eq!(headers.get(CUSTOM_HEADER_NAME).unwrap(), CUSTOM_HEADER);
        Ok(())
    }

    #[test]
    fn make_headers_with_invalid_header_values() {
        // Invalid user agent
        let mut options = RequestOptions::default();
        options.set_user_agent("invalid\nagent");
        let res = make_headers(
            &crate::options::Extensions::new(),
            API_CLIENT_HEADER,
            "param=1",
            &options,
        );
        assert!(res.is_err(), "{res:?}");

        // Invalid quota project
        let mut options = RequestOptions::default();
        options.set_quota_project("invalid\nproject");
        let res = make_headers(
            &crate::options::Extensions::new(),
            API_CLIENT_HEADER,
            "param=1",
            &options,
        );
        assert!(res.is_err(), "{res:?}");

        // Invalid request params
        let options = RequestOptions::default();
        let res = make_headers(
            &crate::options::Extensions::new(),
            API_CLIENT_HEADER,
            "invalid\nparams",
            &options,
        );
        assert!(res.is_err(), "{res:?}");
    }

    fn test_custom_headers() -> HeaderMap {
        let mut custom_headers = HeaderMap::new();
        // Try to override system headers with conflicting custom values
        custom_headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("custom-agent"),
        );
        custom_headers.insert(
            X_GOOG_USER_PROJECT,
            HeaderValue::from_static("custom-project"),
        );
        custom_headers.insert(X_GOOG_API_CLIENT, HeaderValue::from_static("custom-client"));
        custom_headers.insert(
            X_GOOG_REQUEST_PARAMS,
            HeaderValue::from_static("custom-params"),
        );
        custom_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("custom-authorization"),
        );
        custom_headers.insert(X_GOOG_API_KEY, HeaderValue::from_static("custom-api-key"));
        // A legitimate custom header
        custom_headers.insert(
            "x-legitimate-header",
            HeaderValue::from_static("legitimate-value"),
        );
        custom_headers
    }

    fn test_global_custom_headers() -> HeaderMap {
        let mut custom_headers = HeaderMap::new();
        // Try to override system headers with conflicting global values
        custom_headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("global-agent"),
        );
        custom_headers.insert(
            X_GOOG_USER_PROJECT,
            HeaderValue::from_static("global-project"),
        );
        custom_headers.insert(X_GOOG_API_CLIENT, HeaderValue::from_static("global-client"));
        custom_headers.insert(
            X_GOOG_REQUEST_PARAMS,
            HeaderValue::from_static("global-params"),
        );
        custom_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("global-authorization"),
        );
        custom_headers.insert(X_GOOG_API_KEY, HeaderValue::from_static("global-api-key"));
        // A legitimate custom header, distinct from the request-level one
        custom_headers.insert(
            "x-legitimate-header",
            HeaderValue::from_static("global-legitimate-value"),
        );
        custom_headers
    }

    #[test]
    fn make_headers_enforces_system_precedence_with_values() -> TestResult {
        // Arrange
        const TEST_USER_AGENT: &str = "system-user-agent/v1.2.3";
        const TEST_QUOTA_PROJECT: &str = "system-quota-project";
        const TEST_REQUEST_PARAMS: &str = "resource=projects%2Ftest";

        let mut options = RequestOptions::default();
        options.set_user_agent(TEST_USER_AGENT);
        options.set_quota_project(TEST_QUOTA_PROJECT);
        let options = options.insert_extension(test_custom_headers());
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(test_global_custom_headers());
        // Act
        let headers = make_headers(
            &extensions,
            API_CLIENT_HEADER,
            TEST_REQUEST_PARAMS,
            &options,
        )?;

        // Assert
        let expected = HeaderMap::from_iter([
            (
                http::header::USER_AGENT,
                HeaderValue::from_static(TEST_USER_AGENT),
            ),
            (
                X_GOOG_USER_PROJECT,
                HeaderValue::from_static(TEST_QUOTA_PROJECT),
            ),
            (
                X_GOOG_REQUEST_PARAMS,
                HeaderValue::from_static(TEST_REQUEST_PARAMS),
            ),
            (
                X_GOOG_API_CLIENT,
                HeaderValue::from_static(API_CLIENT_HEADER),
            ),
            (
                HeaderName::from_static("x-legitimate-header"),
                HeaderValue::from_static("legitimate-value"),
            ),
        ]);
        assert_eq!(headers, expected);

        Ok(())
    }

    #[test]
    fn make_headers_enforces_system_precedence_without_values() -> TestResult {
        // Arrange
        let options = RequestOptions::default().insert_extension(test_custom_headers());
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(test_global_custom_headers());
        // Act (pass empty request params, empty user agent, empty quota project)
        let headers = make_headers(&extensions, API_CLIENT_HEADER, "", &options)?;

        // Assert
        let expected = HeaderMap::from_iter([
            (
                X_GOOG_API_CLIENT,
                HeaderValue::from_static(API_CLIENT_HEADER),
            ),
            (
                HeaderName::from_static("x-legitimate-header"),
                HeaderValue::from_static("legitimate-value"),
            ),
        ]);
        assert_eq!(headers, expected);

        Ok(())
    }

    #[test]
    fn make_headers_with_client_x_goog_api_client() -> TestResult {
        let options = RequestOptions::default();
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(crate::api_header::XGoogApiClient {
            name: "spanner",
            library_type: crate::api_header::GCCL,
            version: "1.2.3",
        });

        let headers = make_headers(&extensions, API_CLIENT_HEADER, "", &options)?;
        let val = headers.get(X_GOOG_API_CLIENT).unwrap().to_str().unwrap();
        assert!(val.contains("gccl/1.2.3"), "{val}");
        assert!(val.contains("grpc/"), "{val}");
        assert!(!val.contains("gapic/"), "{val}");

        Ok(())
    }

    fn mock_auth_credentials(token: &'static str) -> Credentials {
        let mut provider = MockCredentials::new();
        provider.expect_headers().times(1).return_once(move |_| {
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: HeaderMap::from_iter([(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_static(token),
                )]),
            })
        });
        Credentials::from(provider)
    }

    fn test_trace_context() -> anyhow::Result<(opentelemetry::Context, &'static str)> {
        let span_context = SpanContext::new(
            TraceId::from_hex("00000000000000000000000000000001")?,
            SpanId::from_hex("0000000000000002")?,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        // Use an OpenTelemetry context without a tracing span so
        // `inject_context` falls back to `Context::current()`.
        let context = opentelemetry::Context::new().with_remote_span_context(span_context);
        let traceparent = "00-00000000000000000000000000000001-0000000000000002-01";
        Ok((context, traceparent))
    }

    fn header_str(headers: &HeaderMap, name: impl http::header::AsHeaderName) -> Option<&str> {
        headers.get(name).and_then(|v| v.to_str().ok())
    }

    #[tokio::test]
    async fn streaming_headers_injects_trace_context_after_intercept() -> TestResult {
        // Arrange
        const AUTH_TOKEN: &str = "bearer test-token";
        const GLOBAL_HEADER_NAME: &str = "x-global-header";
        const GLOBAL_HEADER_VAL: &str = "global-val";
        const USER_AGENT: &str = "custom-user-agent/1.0";
        const QUOTA_PROJECT: &str = "custom-quota-project";
        const REQUEST_PARAMS: &str = "resource=projects%2Ftest";

        let (context, traceparent) = test_trace_context()?;
        let credentials = mock_auth_credentials(AUTH_TOKEN);
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(HeaderMap::from_iter([(
            HeaderName::from_static(GLOBAL_HEADER_NAME),
            HeaderValue::from_static(GLOBAL_HEADER_VAL),
        )]));
        let mut options = RequestOptions::default();
        options.set_user_agent(USER_AGENT);
        options.set_quota_project(QUOTA_PROJECT);
        let mut auth_seen_by_intercept = None;
        let mut global_seen_by_intercept = None;

        // Act
        let headers = streaming_headers(
            &extensions,
            &credentials,
            API_CLIENT_HEADER,
            REQUEST_PARAMS,
            &options,
            |headers| {
                auth_seen_by_intercept =
                    header_str(headers, http::header::AUTHORIZATION).map(str::to_owned);
                global_seen_by_intercept =
                    header_str(headers, GLOBAL_HEADER_NAME).map(str::to_owned);
                headers.insert("traceparent", HeaderValue::from_static("intercepted"));
                headers.insert("x-intercepted", HeaderValue::from_static("true"));
            },
        )
        .with_context(context)
        .await?;

        // Assert
        assert_eq!(auth_seen_by_intercept.as_deref(), Some(AUTH_TOKEN));
        assert_eq!(global_seen_by_intercept.as_deref(), Some(GLOBAL_HEADER_VAL));
        assert_eq!(header_str(&headers, "traceparent"), Some(traceparent));
        assert_eq!(header_str(&headers, "x-intercepted"), Some("true"));
        assert_eq!(
            header_str(&headers, GLOBAL_HEADER_NAME),
            Some(GLOBAL_HEADER_VAL)
        );
        assert_eq!(
            header_str(&headers, http::header::AUTHORIZATION),
            Some(AUTH_TOKEN)
        );
        assert_eq!(
            header_str(&headers, http::header::USER_AGENT),
            Some(USER_AGENT)
        );
        assert_eq!(
            header_str(&headers, X_GOOG_USER_PROJECT),
            Some(QUOTA_PROJECT)
        );
        assert_eq!(
            header_str(&headers, X_GOOG_REQUEST_PARAMS),
            Some(REQUEST_PARAMS)
        );
        assert_eq!(
            header_str(&headers, X_GOOG_API_CLIENT),
            Some(API_CLIENT_HEADER)
        );
        Ok(())
    }

    #[cfg(google_cloud_unstable_grpc_rust)]
    #[tokio::test]
    async fn streaming_grpc_rust_headers_sets_auth_options_and_trace_context() -> TestResult {
        // Arrange
        const AUTH_TOKEN: &str = "bearer grpc-rust-token";
        const GLOBAL_HEADER_NAME: &str = "x-global-header";
        const GLOBAL_HEADER_VAL: &str = "global-val";
        const USER_AGENT: &str = "grpc-rust-user-agent/1.0";
        const QUOTA_PROJECT: &str = "grpc-rust-quota-project";
        const REQUEST_PARAMS: &str = "resource=projects%2Ftest";

        let (context, traceparent) = test_trace_context()?;
        let credentials = mock_auth_credentials(AUTH_TOKEN);
        let mut extensions = crate::options::Extensions::new();
        extensions.insert(HeaderMap::from_iter([(
            HeaderName::from_static(GLOBAL_HEADER_NAME),
            HeaderValue::from_static(GLOBAL_HEADER_VAL),
        )]));
        extensions.insert(crate::api_header::XGoogApiClient {
            name: "spanner",
            library_type: crate::api_header::GCCL,
            version: "1.2.3",
        });
        let mut options = RequestOptions::default();
        options.set_user_agent(USER_AGENT);
        options.set_quota_project(QUOTA_PROJECT);

        // Act
        let headers = streaming_grpc_rust_headers(
            &extensions,
            &credentials,
            API_CLIENT_HEADER,
            REQUEST_PARAMS,
            &options,
        )
        .with_context(context)
        .await?;

        // Assert
        assert_eq!(header_str(&headers, "traceparent"), Some(traceparent));
        assert_eq!(
            header_str(&headers, GLOBAL_HEADER_NAME),
            Some(GLOBAL_HEADER_VAL)
        );
        assert_eq!(
            header_str(&headers, http::header::AUTHORIZATION),
            Some(AUTH_TOKEN)
        );
        assert_eq!(
            header_str(&headers, http::header::USER_AGENT),
            Some(USER_AGENT)
        );
        assert_eq!(
            header_str(&headers, X_GOOG_USER_PROJECT),
            Some(QUOTA_PROJECT)
        );
        assert_eq!(
            header_str(&headers, X_GOOG_REQUEST_PARAMS),
            Some(REQUEST_PARAMS)
        );
        let want_grpc = format!("grpc/{}-grpc-rust", env!("CARGO_PKG_VERSION"));
        let api_client = header_str(&headers, X_GOOG_API_CLIENT).expect("x-goog-api-client header");
        assert!(api_client.contains(&want_grpc), "{api_client}");
        assert!(api_client.contains("gccl/1.2.3"), "{api_client}");
        assert!(!api_client.contains("gapic/"), "{api_client}");
        Ok(())
    }

    fn test_recorder() -> crate::observability::RequestRecorder {
        const INFO: crate::options::InstrumentationClientInfo =
            crate::options::InstrumentationClientInfo {
                service_name: "test-service",
                client_version: "1.2.3",
                client_artifact: "test-artifact",
                default_host: "test-service.googleapis.com",
            };
        crate::observability::RequestRecorder::new(INFO)
    }

    #[test]
    fn record_grpc_helpers_outside_scope_are_noops() {
        // Arrange
        let path = http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Chat");
        assert!(crate::observability::RequestRecorder::current().is_none());

        // Act & Assert
        record_grpc_request(&path);
        record_grpc_result::<()>(&Ok(()));
        record_grpc_result::<()>(&Err(tonic::Status::unavailable("no recorder")));
    }

    #[tokio::test]
    async fn record_grpc_request_and_result_update_recorder() -> TestResult {
        // Arrange
        const PATH: &str = "/google.test.v1.EchoService/Chat";
        let path = http::uri::PathAndQuery::from_static(PATH);
        let recorder = test_recorder();

        // Act & Assert
        recorder
            .clone()
            .scope(async {
                let before = recorder.client_snapshot();
                assert_eq!(before.rpc_system(), None);
                assert_eq!(before.sanitized_url(), None);
                assert_eq!(before.http_resend_count(), None);

                record_grpc_request(&path);
                let after_request = recorder.client_snapshot();
                assert_eq!(after_request.rpc_system(), Some("grpc"));
                assert_eq!(after_request.sanitized_url(), Some(PATH));
                assert_eq!(after_request.http_method(), Some("POST"));
                assert_eq!(after_request.http_resend_count(), None);

                // `http_resend_count` stays `None` until the second completed attempt.
                record_grpc_result::<()>(&Err(tonic::Status::unavailable("try again")));
                assert_eq!(recorder.client_snapshot().http_resend_count(), None);

                record_grpc_result::<()>(&Ok(()));
                assert_eq!(recorder.client_snapshot().http_resend_count(), Some(1));

                record_grpc_result::<()>(&Err(tonic::Status::internal("boom")));
                assert_eq!(recorder.client_snapshot().http_resend_count(), Some(2));

                record_grpc_result::<()>(&Ok(()));
                assert_eq!(recorder.client_snapshot().http_resend_count(), Some(3));

                Ok(())
            })
            .await?;
        Ok(())
    }

    #[test]
    fn test_unary_make_request_span_none_attrs() {
        // Arrange
        let guard = TestLayer::initialize();
        let attrs = None;
        let path = http::uri::PathAndQuery::from_static("/google.pubsub.v1.Publisher/Publish");
        let prior_attempt_count = 0;

        // Act
        let span = unary_make_request_span(attrs, &path, prior_attempt_count);

        // Assert
        assert!(span.is_none());

        let captured = TestLayer::capture(&guard);
        assert!(captured.is_empty());
    }

    #[test]
    fn test_unary_make_request_span_with_instrumentation_and_resend_count() {
        // Arrange
        const TEST_INFO: crate::options::InstrumentationClientInfo =
            crate::options::InstrumentationClientInfo {
                service_name: "test-service",
                client_version: "1.2.3",
                client_artifact: "test-artifact",
                default_host: "test-service.googleapis.com",
            };
        let guard = TestLayer::initialize();
        let attrs = super::super::TracingAttributes {
            server_address: "pubsub.googleapis.com".to_string(),
            server_port: Some(443),
            url_domain: "pubsub.googleapis.com".to_string(),
            instrumentation: Some(&TEST_INFO),
        };

        let path = http::uri::PathAndQuery::from_static("/google.pubsub.v1.Publisher/Publish");
        let prior_attempt_count = 2;

        // Act
        let _span = unary_make_request_span(Some(&attrs), &path, prior_attempt_count);

        // Assert
        let captured = TestLayer::capture(&guard);
        assert_eq!(captured.len(), 1);

        let span = &captured[0];
        let expected_attributes: HashMap<String, AttributeValue> = [
            ("otel.name", "google.pubsub.v1.Publisher/Publish".into()),
            ("rpc.system.name", attributes::RPC_SYSTEM_GRPC.into()),
            ("otel.kind", "Client".into()),
            ("rpc.method", "google.pubsub.v1.Publisher/Publish".into()),
            ("server.address", "pubsub.googleapis.com".into()),
            ("server.port", 443_i64.into()),
            ("url.domain", "pubsub.googleapis.com".into()),
            ("gcp.client.service", "test-service".into()),
            ("gcp.client.version", "1.2.3".into()),
            ("gcp.client.repo", "googleapis/google-cloud-rust".into()),
            ("gcp.client.artifact", "test-artifact".into()),
            ("gcp.grpc.resend_count", 2_i64.into()),
            ("otel.status_code", "UNSET".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        assert_eq!(span.attributes, expected_attributes);
    }

    /// Runs a retry loop whose attempts always fail with `UNAVAILABLE`, and
    /// returns the prior attempt count passed to each attempt.
    async fn prior_attempt_counts(options: RequestOptions) -> Vec<i64> {
        let policies = TransportPolicies::from_config(&ClientConfig::default());
        let unavailable = Status::default().set_code(Code::Unavailable);
        let mut counts = Vec::new();
        let result: Result<()> = run_retry_loop(&policies, options, async |_, count, _| {
            counts.push(count);
            Err(Error::service(unavailable.clone()))
        })
        .await;
        assert!(result.is_err(), "{result:?}");
        counts
    }

    #[tokio::test(start_paused = true)]
    async fn run_retry_loop_passes_prior_attempt_count() {
        // Arrange
        let mut options = RequestOptions::default();
        options.set_idempotency(true);
        options.set_retry_policy(Aip194Strict.with_attempt_limit(3));
        options.set_retry_throttler(CircuitBreaker::clamp(1000, 0, 0)); // Never throttles.

        // Act
        let counts = prior_attempt_counts(options).await;

        // Assert
        assert_eq!(counts, [0, 1, 2]);
    }

    #[test_case(None)]
    #[test_case(Some(false))]
    #[tokio::test(start_paused = true)]
    async fn run_retry_loop_does_not_retry_non_idempotent(idempotent: Option<bool>) {
        // Arrange
        let mut options = RequestOptions::default();
        if let Some(idempotent) = idempotent {
            options.set_idempotency(idempotent);
        }

        // Act
        let counts = prior_attempt_counts(options).await;

        // Assert
        assert_eq!(counts, [0]);
    }

    #[tokio::test(start_paused = true)]
    async fn run_retry_loop_passes_options_and_remaining_time() -> TestResult {
        #[derive(Debug)]
        struct FixedBackoff(Duration);

        impl BackoffPolicy for FixedBackoff {
            fn on_failure(&self, _state: &RetryState) -> Duration {
                self.0
            }
        }

        // Arrange
        let unavailable = Status::default().set_code(Code::Unavailable);
        let attempt_timeout = Duration::from_secs(1);
        let time_limit = Duration::from_secs(5);
        let backoff = Duration::from_secs(2);

        // Split policies across `ClientConfig` and `RequestOptions` to exercise both.
        let mut config = ClientConfig::default();
        config.backoff_policy = Some(Arc::new(FixedBackoff(backoff)));
        let policies = TransportPolicies::from_config(&config);

        let mut options = RequestOptions::default();
        options.set_idempotency(true);
        options.set_attempt_timeout(attempt_timeout);
        options.set_retry_policy(Aip194Strict.with_time_limit(time_limit));
        options.set_retry_throttler(CircuitBreaker::clamp(1000, 0, 0)); // Never throttles.

        // Act
        let start = tokio::time::Instant::now();
        let mut attempts = Vec::new();
        let response = run_retry_loop(
            &policies,
            options,
            async |attempt_options, count, remaining_time| {
                attempts.push((*attempt_options.attempt_timeout(), count, remaining_time));
                match count {
                    0 | 1 => Err(Error::service(unavailable.clone())),
                    _ => Ok("recovered"),
                }
            },
        )
        .await?;

        // Assert
        assert_eq!(response, "recovered");
        assert_eq!(start.elapsed(), Duration::from_secs(4));
        // `gax::retry_loop` measures `remaining_time` before sleeping for backoff.
        assert_eq!(
            attempts,
            [
                (Some(attempt_timeout), 0, Some(Duration::from_secs(5))),
                (Some(attempt_timeout), 1, Some(Duration::from_secs(5))),
                (Some(attempt_timeout), 2, Some(Duration::from_secs(3))),
            ]
        );
        Ok(())
    }
}
