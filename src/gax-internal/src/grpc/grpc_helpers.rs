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

use crate::headers::{
    X_GOOG_API_CLIENT, X_GOOG_REQUEST_PARAMS, X_GOOG_USER_PROJECT, sanitize_custom_headers,
};
use crate::observability::attributes::{self, keys::*, otel_status_codes};
use crate::observability::{
    DestinationBackfill, RequestRecorder, WithTransportLogging, WithTransportMetric,
    WithTransportSpan,
};
use crate::options::ClientConfig;
use google_cloud_auth::credentials::{
    Builder as CredentialsBuilder, CacheableResource, Credentials,
};
use google_cloud_gax::Result;
use google_cloud_gax::client_builder::{Error as BuilderError, Result as ClientBuilderResult};
use google_cloud_gax::error::Error;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::options::internal::RequestOptionsExt as _;
use http::HeaderMap;
use opentelemetry_semantic_conventions::{attribute as otel_attr, trace as otel_trace};
use std::future::Future;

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
        crate::api_header::resolve_grpc_header_value(extensions, api_client_header)?,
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

/// Returns a unary gRPC attempt span and an optional destination backfill guard.
///
/// Keep the guard with the `grpc.request` span until the attempt ends.
/// Without `attrs`, returns a disabled span and no guard.
pub(crate) fn unary_make_request_span(
    attrs: Option<&super::TracingAttributes>,
    path: &http::uri::PathAndQuery,
    prior_attempt_count: i64,
) -> (tracing::Span, Option<DestinationBackfill>) {
    let Some(attrs) = attrs else {
        return (tracing::Span::none(), None);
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

    let destination = RequestRecorder::current().and_then(|r| r.resource_destination());
    let known = destination.as_ref().and_then(|d| d.known());
    let span = tracing::info_span!(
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
        { GCP_RESOURCE_DESTINATION_ID } = known.and_then(|d| d.id()),
        { GCP_RESOURCE_DESTINATION_LOCATION } = known.and_then(|d| d.location()),
    );
    let backfill = destination.and_then(|d| d.backfill(&span));
    (span, backfill)
}

/// Wraps a unary gRPC request future with observability instrumentation.
///
/// * `metric` - The [`TransportMetric`] instance used to record transport-level duration metrics.
/// * `span` - The [`tracing::Span`] for the attempt, attached to the request execution context.
/// * `backfill` - The guard created with the attempt span, if needed.
/// * `prior_attempt_count` - The zero-based count of prior request attempts.
/// * `pending` - The [`Future`] for the pending unary gRPC call execution.
pub(crate) async fn unary_wrap_and_record_request<Fut, Response>(
    metric: crate::observability::TransportMetric,
    span: tracing::Span,
    backfill: Option<DestinationBackfill>,
    prior_attempt_count: i64,
    pending: Fut,
) -> Result<Response>
where
    Fut: Future<Output = Result<Response>>,
{
    let pending = WithTransportMetric::new(metric, pending, prior_attempt_count as u32);
    let pending = WithTransportLogging::new(pending);
    let pending = WithTransportSpan::new(span, pending).with_backfill(backfill);

    // Use the request recorder context if present.
    if let Some(recorder) = RequestRecorder::current() {
        recorder.scope(pending).await
    } else {
        pending.await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headers::{X_ALLOWED_LOCATIONS, X_GOOG_API_KEY};
    use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider, EntityTag};
    use google_cloud_auth::errors::CredentialsError;
    use http::{Extensions, header::HeaderName, header::HeaderValue};
    use pretty_assertions::assert_eq;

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
            result.try_universe_domain().await?.as_deref(),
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
            http::header::HOST,
            HeaderValue::from_static("custom.example.com"),
        );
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
        custom_headers.insert(
            X_ALLOWED_LOCATIONS,
            HeaderValue::from_static("custom-allowed-locations"),
        );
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
            http::header::HOST,
            HeaderValue::from_static("global.example.com"),
        );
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
        custom_headers.insert(
            X_ALLOWED_LOCATIONS,
            HeaderValue::from_static("global-allowed-locations"),
        );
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

    use google_cloud_test_utils::test_layer::{AttributeValue, TestLayer};
    use std::collections::HashMap;

    #[tokio::test]
    async fn unary_destination() -> TestResult {
        use crate::observability::{
            ClientRequestAttributes, DestinationAttributes, ResourceDestination, TransportMetric,
        };
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Arrange.
        let attrs = super::super::TracingAttributes {
            server_address: "example.com".into(),
            server_port: Some(443),
            url_domain: "example.com".into(),
            instrumentation: None,
        };
        let path = http::uri::PathAndQuery::from_static("/test.Service/Method");
        let resource = || {
            ResourceDestination::default()
                .set_id("resolved")
                .set_location("us-east1")
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let cold = DestinationAttributes::Deferred(Arc::new(move || {
            count.fetch_add(1, Ordering::Relaxed);
            resource()
        }));
        struct Case {
            destination: Option<DestinationAttributes>,
            initial_id: Option<&'static str>,
            initial_location: Option<&'static str>,
            expected_id: &'static str,
            expected_location: Option<&'static str>,
            expected_calls: usize,
            cancel: bool,
        }
        let deferred = |cancel| Case {
            destination: Some(cold.clone()),
            initial_id: None,
            initial_location: None,
            expected_id: "resolved",
            expected_location: Some("us-east1"),
            expected_calls: 1,
            cancel,
        };
        for case in [
            Case {
                destination: None,
                initial_id: None,
                initial_location: None,
                expected_id: "legacy",
                expected_location: None,
                expected_calls: 0,
                cancel: false,
            },
            Case {
                destination: Some(DestinationAttributes::Known(resource())),
                initial_id: Some("resolved"),
                initial_location: Some("us-east1"),
                expected_id: "resolved",
                expected_location: Some("us-east1"),
                expected_calls: 0,
                cancel: false,
            },
            deferred(false),
            deferred(true),
        ] {
            let recorder = RequestRecorder::new(Default::default());
            recorder.on_client_request(
                ClientRequestAttributes::default().set_resource_name("legacy".into()),
            );
            if let Some(destination) = case.destination {
                recorder.on_resource_destination(destination);
            }
            calls.store(0, Ordering::Relaxed);

            // Act. Take a separate creation snapshot because TestLayer drains the log.
            let layer = TestLayer::initialize();
            recorder
                .scope(async {
                    let first = unary_make_request_span(Some(&attrs), &path, 0);
                    let spans = TestLayer::capture(&layer);
                    let fields = &spans[0].attributes;
                    assert_eq!(
                        fields.get(GCP_RESOURCE_DESTINATION_ID).cloned(),
                        case.initial_id.map(Into::into)
                    );
                    assert_eq!(
                        fields.get(GCP_RESOURCE_DESTINATION_LOCATION).cloned(),
                        case.initial_location.map(Into::into)
                    );
                    assert_eq!(calls.load(Ordering::Relaxed), 0);
                    drop(first);
                    calls.store(0, Ordering::Relaxed);

                    let (span, backfill) = unary_make_request_span(Some(&attrs), &path, 0);
                    RequestRecorder::current().unwrap().on_grpc_request(&path);
                    let mut future = Box::pin(unary_wrap_and_record_request(
                        TransportMetric::new(None),
                        span,
                        backfill,
                        0,
                        async {
                            if case.cancel {
                                std::future::pending::<()>().await;
                            }
                            Ok(())
                        },
                    ));
                    if case.cancel {
                        assert!(futures::poll!(&mut future).is_pending());
                        assert_eq!(calls.load(Ordering::Relaxed), 0);
                        drop(future);
                    } else {
                        future.await?;
                    }
                    Ok(())
                })
                .await?;

            // Assert.
            let spans = TestLayer::capture(&layer);
            let fields = &spans[0].attributes;
            if case.cancel {
                assert_eq!(fields[OTEL_STATUS_CODE], "ERROR".into());
                assert_eq!(fields[ERROR_TYPE], "CLIENT_CANCELLED".into());
            } else {
                assert_eq!(fields[OTEL_STATUS_CODE], "UNSET".into());
                assert!(!fields.contains_key(ERROR_TYPE));
            }
            assert_eq!(fields[GCP_RESOURCE_DESTINATION_ID], case.expected_id.into());
            assert_eq!(
                fields.get(GCP_RESOURCE_DESTINATION_LOCATION).cloned(),
                case.expected_location.map(Into::into)
            );
            assert_eq!(calls.load(Ordering::Relaxed), case.expected_calls);
        }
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
        let (span, backfill) = unary_make_request_span(attrs, &path, prior_attempt_count);

        // Assert
        assert!(span.is_none());
        assert!(backfill.is_none());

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
}
