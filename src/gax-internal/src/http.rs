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

//! Implements the HTTP client for the client libraries.
//!
//! This is a wrapper around `reqwest::Client` with some helpers to simplify
//! authentication, the retry loops, the telemetry headers, default endpoints,
//! etc.  We are not trying to make it a secret that we use `reqwest`. We
//! must be careful to export enough symbols so the callers can use this crate
//! without having to link `reqwest` directly. That leads to unexpected breaking
//! changes.

pub mod http_request_builder;
pub mod reqwest;

use crate::as_inner::as_inner;
use crate::attempt_info::AttemptInfo;
use crate::headers::{X_GOOG_API_CLIENT, X_GOOG_USER_PROJECT, sanitize_custom_headers};
use crate::observability::{HttpResultExt, RequestRecorder, create_http_attempt_span};
use crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN;
use ::reqwest::Url;
use google_cloud_api::model::HttpBody;
use google_cloud_auth::credentials::{
    Builder as CredentialsBuilder, CacheableResource, Credentials,
};
use google_cloud_auth::internal::TargetEndpoint;
use google_cloud_gax::Result;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::client_builder::Error as BuilderError;
use google_cloud_gax::client_builder::Result as ClientBuilderResult;
use google_cloud_gax::error::{Error, rpc::Status};
use google_cloud_gax::exponential_backoff::ExponentialBackoff;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::polling_backoff_policy::PollingBackoffPolicy;
use google_cloud_gax::polling_error_policy::{
    Aip194Strict as PollingAip194Strict, PollingErrorPolicy,
};
use google_cloud_gax::response::{Parts, Response};
use google_cloud_gax::retry_loop_internal::retry_loop;
use google_cloud_gax::retry_policy::{
    Aip194Strict as RetryAip194Strict, RetryPolicy, RetryPolicyExt as _,
};
use google_cloud_gax::retry_throttler::SharedRetryThrottler;
use http::Extensions;
pub use http_request_builder::HttpRequestBuilder;
use reqwest::Method;
use std::any::Any;
use std::sync::Arc;
use std::time::Duration;
use tracing::Instrument;

#[derive(Clone, Debug)]
pub struct ReqwestClient {
    inner: ::reqwest::Client,
    cred: Credentials,
    url: Url,
    host: String,
    retry_policy: Arc<dyn RetryPolicy>,
    backoff_policy: Arc<dyn BackoffPolicy>,
    retry_throttler: SharedRetryThrottler,
    polling_error_policy: Arc<dyn PollingErrorPolicy>,
    polling_backoff_policy: Arc<dyn PollingBackoffPolicy>,
    attempt_timeout: Option<Duration>,
    instrumentation: Option<&'static crate::options::InstrumentationClientInfo>,
    _tracing_enabled: bool,
    universe_domain: String,
    transport_metric: Option<crate::observability::TransportMetric>,
    extensions: crate::options::Extensions,
}

impl ReqwestClient {
    pub async fn new(
        config: crate::options::ClientConfig,
        default_endpoint: &str,
    ) -> ClientBuilderResult<Self> {
        let cred = Self::make_credentials(&config).await?;
        let mut builder = ::reqwest::Client::builder();
        // Force http1 as http2 with not currently supported.
        // TODO(#4298): Remove after adding HTTP2 support.
        builder = builder.http1_only();
        if config.disable_automatic_decompression {
            builder = builder.no_gzip().no_brotli().no_deflate().no_zstd();
        }
        let redirect_policy = if config.disable_follow_redirects {
            ::reqwest::redirect::Policy::none()
        } else {
            same_origin_redirect_policy()
        };
        builder = builder.redirect(redirect_policy);
        if let Some(timeout) = config.connect_timeout {
            builder = builder.connect_timeout(timeout);
        }
        if let Some(timeout) = config.read_timeout {
            builder = builder.read_timeout(timeout);
        }

        if let Some(custom_headers) = config.extensions.get::<http::HeaderMap>() {
            let mut sanitized = custom_headers.clone();
            sanitize_custom_headers(&mut sanitized);
            builder = builder.default_headers(sanitized);
        }
        let inner = builder.build().map_err(BuilderError::transport)?;
        let universe_domain =
            crate::universe_domain::resolve(config.universe_domain.as_deref(), &cred).await?;
        let host = crate::host::header(
            config.endpoint.as_deref(),
            default_endpoint,
            &universe_domain,
        )
        .map_err(|e| e.client_builder())?;
        let service_endpoint = default_endpoint.replace(DEFAULT_UNIVERSE_DOMAIN, &universe_domain);
        let tracing_enabled = crate::options::tracing_enabled(&config);
        let endpoint = config.endpoint.as_deref().unwrap_or(&service_endpoint);
        let url = Url::parse(endpoint).map_err(BuilderError::transport)?;
        Ok(Self {
            inner,
            cred,
            url,
            host,
            retry_policy: config.retry_policy.unwrap_or_else(|| {
                Arc::new(
                    RetryAip194Strict
                        .with_attempt_limit(10)
                        .with_time_limit(Duration::from_secs(60)),
                )
            }),
            backoff_policy: config
                .backoff_policy
                .unwrap_or_else(|| Arc::new(ExponentialBackoff::default())),
            retry_throttler: config.retry_throttler,
            polling_error_policy: config
                .polling_error_policy
                .unwrap_or_else(|| Arc::new(PollingAip194Strict)),
            polling_backoff_policy: config
                .polling_backoff_policy
                .unwrap_or_else(|| Arc::new(ExponentialBackoff::default())),
            instrumentation: None,
            _tracing_enabled: tracing_enabled,
            universe_domain,
            attempt_timeout: config.attempt_timeout,
            transport_metric: None,
            extensions: config.extensions,
        })
    }

    pub fn with_instrumentation(
        mut self,
        instrumentation: &'static crate::options::InstrumentationClientInfo,
    ) -> Self {
        self.instrumentation = Some(instrumentation);
        if self._tracing_enabled {
            self.transport_metric = Some(crate::observability::TransportMetric::new(Some(
                instrumentation,
            )));
        }
        self
    }

    pub fn builder(&self, method: Method, path: String) -> reqwest::RequestBuilder {
        let url = self.endpoint_with_path(&path);
        self.inner
            .request(method, url)
            .header(::reqwest::header::HOST, &self.host)
    }

    /// Creates a builder for a full URL.
    ///
    /// Most clients use a single endpoint for all requests. Therefore, the
    /// [builder()][Self::builder()] prepends the endpoint to a request path.
    /// The most notable exception is the storage client, which receives the URL
    /// for uploads dynamically, and needs to make requests to arbitrary URLs.
    #[deprecated = "this is unsafe, as the URL may include path traversal tricks"]
    pub fn builder_with_url(&self, method: Method, url: &str) -> reqwest::RequestBuilder {
        let url = reqwest::Url::parse(url).expect("a valid URL");
        self.inner.request(method, url)
    }

    /// Creates a builder for a plain HTTP request.
    ///
    /// Most crates in google-cloud-rust use this struct to make RPCs over HTTP,
    /// with a JSON payload and response. The Storage client (and maybe others)
    /// use plain HTTP requests, with streaming requests and responses,
    /// alternative endpoints and a number of other features.
    ///
    /// This function is used to make such requests. It returns a builder that
    /// is more constrained than a `reqwest::RequestBuilder`, but also harder to
    /// use incorrectly.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_gax_internal::http::ReqwestClient;
    /// use google_cloud_gax_internal::http::reqwest::Method;
    /// use google_cloud_gax::options::RequestOptions;
    /// use google_cloud_gax_internal::attempt_info::AttemptInfo;
    /// async fn sample(client: &ReqwestClient, options: RequestOptions) -> anyhow::Result<()> {
    ///     let builder = client.http_builder(Method::GET, "storage/v1/b/my-bucket/o/my-object")
    ///         .query("alt", "media")
    ///         .header("x-goog-api-client", "client/1.2.3");
    ///     let response = builder.send(options, AttemptInfo::new(0)).await?;
    ///     println!("status={:?}", response.status());
    ///     Ok(())
    /// }
    /// ```
    pub fn http_builder(&self, method: Method, path: &str) -> HttpRequestBuilder {
        let url = self.endpoint_with_path(path);
        let builder = self
            .inner
            .request(method, url)
            .header(::reqwest::header::HOST, &self.host);
        HttpRequestBuilder::new(self.clone(), builder)
    }

    fn endpoint_with_path(&self, path: &str) -> Url {
        let mut url = self.url.clone();
        match (url.path().ends_with('/'), path.starts_with('/')) {
            (false, false) => url.set_path(&format!("{}/{}", url.path(), path)),
            (true, true) => url.set_path(&format!("{}{}", url.path(), &path[1..])),
            _ => url.set_path(&format!("{}{}", url.path(), path)),
        }
        url
    }

    /// Validates that `url` is an allowed target for this client.
    ///
    /// A URL is allowed when it uses `http` or `https`, contains no userinfo,
    /// and either:
    /// - has the same origin (scheme, host, and port) as the configured
    ///   endpoint, or
    /// - uses `https` on port 443 to a valid service host in the active
    ///   universe domain (only when the configured endpoint itself uses
    ///   `https`).
    pub fn validate_url(
        &self,
        url: &str,
        default_endpoint: &str,
    ) -> std::result::Result<Url, ValidateUrlError> {
        let parsed = Url::parse(url)
            .map_err(|e| ValidateUrlError(ValidateUrlErrorKind::Parse(Box::new(e))))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(ValidateUrlError(ValidateUrlErrorKind::UnsupportedScheme(
                parsed.scheme().to_string(),
            )));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(ValidateUrlError(ValidateUrlErrorKind::UserinfoNotAllowed));
        }
        if parsed.origin() == self.url.origin() {
            return Ok(parsed);
        }
        if self.url.scheme() == "https"
            && parsed.scheme() == "https"
            && parsed.port_or_known_default() == Some(443)
            && parsed.host_str().is_some_and(|host| {
                crate::host::is_service_host_in_universe(
                    host,
                    default_endpoint,
                    &self.universe_domain,
                )
            })
        {
            return Ok(parsed);
        }
        Err(ValidateUrlError(ValidateUrlErrorKind::UnexpectedOrigin {
            target: parsed.origin().ascii_serialization(),
            configured: self.url.origin().ascii_serialization(),
        }))
    }

    /// Creates a builder for a plain HTTP request.
    ///
    /// Most crates in google-cloud-rust use this struct to make RPCs over HTTP,
    /// with a JSON payload and response. The Storage client (and maybe others)
    /// use plain HTTP requests, with streaming requests and responses,
    /// alternative endpoints and a number of other features.
    ///
    /// This function is used to make such requests. It returns a builder that
    /// is more constrained than a `reqwest::RequestBuilder`, but also harder to
    /// use incorrectly.
    ///
    /// `url` is validated with [`Self::validate_url()`] before creating the
    /// request builder. Callers that want an earlier or domain-specific error
    /// may also call [`Self::validate_url()`] directly.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_gax_internal::http::ReqwestClient;
    /// use google_cloud_gax_internal::http::reqwest::Method;
    /// use google_cloud_gax::options::RequestOptions;
    /// use google_cloud_gax_internal::attempt_info::AttemptInfo;
    /// async fn sample(client: &ReqwestClient, options: RequestOptions) -> anyhow::Result<()> {
    ///     let builder = client.http_builder_with_url(
    ///         Method::GET,
    ///         "https://storage.googleapis.com/storage/v1/b/my-bucket/o/my-object",
    ///         "https://storage.googleapis.com",
    ///     )?
    ///     .query("alt", "media")
    ///     .header("x-goog-api-client", "client/1.2.3");
    ///     let response = builder.send(options, AttemptInfo::new(0)).await?;
    ///     println!("status={:?}", response.status());
    ///     Ok(())
    /// }
    /// ```
    pub fn http_builder_with_url(
        &self,
        method: Method,
        url: &str,
        default_endpoint: &str,
    ) -> Result<HttpRequestBuilder> {
        let parsed_url = self
            .validate_url(url, default_endpoint)
            .map_err(Error::binding)?;
        let host = crate::host::header(
            Some(parsed_url.as_str()),
            default_endpoint,
            &self.universe_domain,
        )
        .map_err(|e| e.gax())?;
        let builder = self
            .inner
            .request(method, parsed_url)
            .header(::reqwest::header::HOST, &host);

        Ok(HttpRequestBuilder::new(self.clone(), builder))
    }

    pub async fn execute<
        I: serde::ser::Serialize + 'static,
        O: serde::de::DeserializeOwned + Default + 'static,
    >(
        &self,
        mut builder: reqwest::RequestBuilder,
        body: Option<I>,
        options: RequestOptions,
    ) -> Result<Response<O>> {
        if let Some(body) = body {
            builder = self::apply_body(builder, body);
        }
        self.retry_loop::<O>(builder, options).await
    }

    pub(crate) async fn execute_http(
        &self,
        builder: reqwest::RequestBuilder,
        options: RequestOptions,
        attempt_info: AttemptInfo,
    ) -> Result<reqwest::Response> {
        let request = self
            .request(builder, &options, attempt_info.remaining_time)
            .await?;
        if self._tracing_enabled {
            return self
                .execute_http_traced(request, options, attempt_info)
                .await;
        }
        self.execute_http_inner(request).await
    }

    async fn execute_http_traced(
        &self,
        request: reqwest::Request,
        options: RequestOptions,
        attempt_info: AttemptInfo,
    ) -> Result<reqwest::Response> {
        let span = create_http_attempt_span(
            &request,
            &options,
            self.instrumentation,
            attempt_info.attempt_count,
        );
        if let Some(recorder) = RequestRecorder::current() {
            recorder.on_http_request(&request);
        }
        let result = self
            .execute_http_inner(request)
            .instrument(span.clone())
            .await;
        if let Some(recorder) = RequestRecorder::current() {
            match &result {
                Ok(r) => recorder.on_http_response(r),
                Err(e) => recorder.on_http_error(e),
            }
        }
        result.record_http(&span)
    }

    async fn execute_http_inner(&self, mut request: reqwest::Request) -> Result<reqwest::Response> {
        // We want to send the tracing propagation headers even if tracing is disabled in the
        // client. A global trace (say from the incoming HTTP request to Cloud Run) could be
        // propagated.
        crate::observability::propagation::inject_context(
            &tracing::Span::current(),
            request.headers_mut(),
        );
        self.inner.execute(request).await.map_err(map_send_error)
    }

    #[deprecated]
    /// Executes a streaming request.
    ///
    /// The `builder` should be configured with the HTTP method, URL, and any
    /// request body.
    ///
    /// This method does *not* handle retries. The caller is responsible for
    /// handling retries if necessary.
    pub async fn execute_streaming_once(
        &self,
        builder: reqwest::RequestBuilder,
        options: RequestOptions,
        remaining_time: Option<std::time::Duration>,
        attempt_count: u32,
    ) -> Result<Response<impl futures::Stream<Item = Result<bytes::Bytes>>>> {
        use futures::TryStreamExt;

        let response = self
            .request_attempt(builder, &options, remaining_time, attempt_count)
            .await?;

        let response = http::Response::from(response);
        let (parts, body) = response.into_parts();
        let stream = http_body_util::BodyStream::new(body)
            .map_ok(|frame| frame.into_data().unwrap_or_default())
            .map_err(Error::io);

        Ok(Response::from_parts(
            Parts::new().set_headers(parts.headers),
            stream,
        ))
    }

    async fn make_credentials(
        config: &crate::options::ClientConfig,
    ) -> ClientBuilderResult<Credentials> {
        if let Some(c) = config.cred.clone() {
            return Ok(c);
        }
        CredentialsBuilder::default()
            .build()
            .map_err(BuilderError::cred)
    }

    async fn retry_loop<O: serde::de::DeserializeOwned + Default + 'static>(
        &self,
        builder: reqwest::RequestBuilder,
        options: RequestOptions,
    ) -> Result<Response<O>> {
        let idempotent = options.idempotent().unwrap_or(false);
        let throttler = self.get_retry_throttler(&options);
        let retry = self.get_retry_policy(&options);
        let backoff = self.get_backoff_policy(&options);
        let this = self.clone();

        let mut attempt_count = 0u32;

        let inner = async move |d| {
            let builder = builder
                .try_clone()
                .expect("client libraries only create builders where `try_clone()` succeeds");

            let current_attempt = attempt_count;
            attempt_count += 1;

            let response = this
                .request_attempt(builder, &options, d, current_attempt)
                .await?;
            self::to_http_response(response).await
        };
        let sleep = async |d| tokio::time::sleep(d).await;
        retry_loop(inner, sleep, idempotent, throttler, retry, backoff).await
    }

    fn target_endpoint_from_request(request: &reqwest::Request) -> TargetEndpoint {
        let target = TargetEndpoint::new(request.url().host_str().unwrap_or(""));
        match request.headers().get(http::header::HOST) {
            Some(host) => target.with_authority(host.to_str().unwrap_or("")),
            None => target,
        }
    }

    async fn request(
        &self,
        mut builder: reqwest::RequestBuilder,
        options: &RequestOptions,
        remaining_time: Option<std::time::Duration>,
    ) -> Result<reqwest::Request> {
        let timeout = crate::options::resolve_effective_timeout(
            options,
            self.attempt_timeout,
            remaining_time,
        );
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }

        let request = builder.build().map_err(map_send_error)?;
        let target_endpoint = Self::target_endpoint_from_request(&request);

        use google_cloud_gax::options::internal::RequestOptionsExt;
        let mut headers = options
            .get_extension::<http::HeaderMap>()
            .cloned()
            .unwrap_or_default();

        // Sanitize user custom headers by stripping away any keys conflicting with system headers or authentication headers.
        sanitize_custom_headers(&mut headers);

        let mut cred_extensions = Extensions::new();
        cred_extensions.insert(target_endpoint);
        let cred_headers = match self.cred.headers(cred_extensions).await {
            Err(e) => return Err(Error::authentication(e)),
            Ok(CacheableResource::New { data, .. }) => data,
            Ok(CacheableResource::NotModified) => unreachable!("headers are not cached"),
        };
        headers.extend(cred_headers);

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

        if let Some(h) = self.extensions.get::<crate::api_header::XGoogApiClient>() {
            headers.insert(
                X_GOOG_API_CLIENT,
                http::header::HeaderValue::from_str(&h.rest_header_value()).map_err(Error::ser)?,
            );
        }

        let builder =
            ::reqwest::RequestBuilder::from_parts(self.inner.clone(), request).headers(headers);

        builder.build().map_err(map_send_error)
    }

    async fn request_attempt(
        &self,
        builder: reqwest::RequestBuilder,
        options: &RequestOptions,
        remaining_time: Option<std::time::Duration>,
        _attempt_count: u32,
    ) -> Result<reqwest::Response> {
        let request = self.request(builder, options, remaining_time).await?;
        if self._tracing_enabled {
            return self
                .request_attempt_traced(request, options, _attempt_count)
                .await;
        }
        self.request_attempt_inner(request).await
    }

    async fn request_attempt_traced(
        &self,
        request: reqwest::Request,
        options: &RequestOptions,
        attempt_count: u32,
    ) -> Result<reqwest::Response> {
        let span = create_http_attempt_span(&request, options, self.instrumentation, attempt_count);
        if let Some(recorder) = RequestRecorder::current() {
            recorder.on_http_request(&request);
        }
        let pending = self.request_attempt_inner(request);
        let pending = crate::observability::WithTransportLogging::new(pending);
        let metric = self
            .transport_metric
            .clone()
            .unwrap_or_else(|| crate::observability::TransportMetric::new(None));
        let pending =
            crate::observability::WithTransportMetric::new(metric, pending, attempt_count);
        crate::observability::WithTransportSpan::new(span, pending).await
    }

    async fn request_attempt_inner(
        &self,
        mut request: reqwest::Request,
    ) -> Result<reqwest::Response> {
        // We want to send the tracing propagation headers even if tracing is disabled in the
        // client. A global trace (say from the incoming HTTP request to Cloud Run) could be
        // propagated.
        crate::observability::propagation::inject_context(
            &tracing::Span::current(),
            request.headers_mut(),
        );
        let result = self.inner.execute(request).await.map_err(map_send_error);
        if let Some(recorder) = RequestRecorder::current() {
            match &result {
                Ok(r) => recorder.on_http_response(r),
                Err(e) => recorder.on_http_error(e),
            }
        }
        let response = result?;
        if !response.status().is_success() {
            return self::to_http_error(response).await;
        }
        Ok(response)
    }

    fn get_retry_policy(&self, options: &RequestOptions) -> Arc<dyn RetryPolicy> {
        options
            .retry_policy()
            .clone()
            .unwrap_or_else(|| self.retry_policy.clone())
    }

    pub(crate) fn get_backoff_policy(&self, options: &RequestOptions) -> Arc<dyn BackoffPolicy> {
        options
            .backoff_policy()
            .clone()
            .unwrap_or_else(|| self.backoff_policy.clone())
    }

    pub(crate) fn get_retry_throttler(&self, options: &RequestOptions) -> SharedRetryThrottler {
        options
            .retry_throttler()
            .clone()
            .unwrap_or_else(|| self.retry_throttler.clone())
    }

    pub fn get_polling_error_policy(
        &self,
        options: &RequestOptions,
    ) -> Arc<dyn PollingErrorPolicy> {
        options
            .polling_error_policy()
            .clone()
            .unwrap_or_else(|| self.polling_error_policy.clone())
    }

    pub fn get_polling_backoff_policy(
        &self,
        options: &RequestOptions,
    ) -> Arc<dyn PollingBackoffPolicy> {
        options
            .polling_backoff_policy()
            .clone()
            .unwrap_or_else(|| self.polling_backoff_policy.clone())
    }
}

fn same_origin_redirect_policy() -> ::reqwest::redirect::Policy {
    ::reqwest::redirect::Policy::custom(|attempt| {
        let Some(origin_url) = attempt.previous().first() else {
            return attempt.stop();
        };
        if !is_same_origin_redirect(origin_url, attempt.url()) {
            return attempt.stop();
        }
        ::reqwest::redirect::Policy::default().redirect(attempt)
    })
}

fn is_same_origin_redirect(previous: &Url, next: &Url) -> bool {
    matches!(previous.scheme(), "http" | "https")
        && matches!(next.scheme(), "http" | "https")
        && next.username().is_empty()
        && next.password().is_none()
        && next.origin() == previous.origin()
}

pub fn map_send_error(err: ::reqwest::Error) -> Error {
    if as_inner::<hyper::Error, _>(&err).is_some_and(|e| e.is_user()) {
        return Error::ser(err);
    }
    match err {
        e if e.is_connect() => Error::connect(e),
        e if e.is_timeout() => Error::timeout(e),
        e => Error::io(e),
    }
}

/// Error returned when an explicit URL fails validation in [`ReqwestClient::validate_url`].
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ValidateUrlError(ValidateUrlErrorKind);

#[derive(Debug, thiserror::Error)]
enum ValidateUrlErrorKind {
    #[error("invalid URL: {0}")]
    Parse(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("unsupported URL scheme `{0}`")]
    UnsupportedScheme(String),
    #[error("URL must not contain userinfo")]
    UserinfoNotAllowed,
    #[error("URL origin `{target}` does not match configured endpoint `{configured}`")]
    UnexpectedOrigin { target: String, configured: String },
}

#[derive(Default)]
pub struct NoBody;

impl serde::Serialize for NoBody {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;
        let map = serializer.serialize_map(Some(0))?;
        map.end()
    }
}

pub fn handle_empty<T: Default>(body: Option<T>, method: &Method) -> Option<T> {
    body.or_else(|| {
        if method == Method::PUT || method == Method::POST {
            Some(T::default())
        } else {
            None
        }
    })
}

// Returns `true` if the method is idempotent by default, and `false`, if not.
pub fn default_idempotency(m: &Method) -> bool {
    m == Method::GET || m == Method::PUT || m == Method::DELETE
}

pub async fn to_http_error<O>(response: reqwest::Response) -> Result<O> {
    let status_code = response.status().as_u16();
    let response = http::Response::from(response);
    let (parts, body) = response.into_parts();

    let body = http_body_util::BodyExt::collect(body)
        .await
        .map_err(Error::io)?
        .to_bytes();

    let error = match Status::try_from(&body) {
        Ok(status) => {
            Error::service_with_http_metadata(status, Some(status_code), Some(parts.headers))
        }
        Err(_) => Error::http(status_code, parts.headers, body),
    };
    Err(error)
}

fn apply_body<I: serde::ser::Serialize + 'static>(
    mut builder: reqwest::RequestBuilder,
    mut body: I,
) -> reqwest::RequestBuilder {
    if let Some(http_body) = <dyn Any>::downcast_mut::<HttpBody>(&mut body) {
        if !http_body.content_type.is_empty() {
            builder = builder.header(::reqwest::header::CONTENT_TYPE, &http_body.content_type);
        }
        builder.body(std::mem::take(&mut http_body.data))
    } else {
        builder.json(&body)
    }
}

async fn to_http_response<O: serde::de::DeserializeOwned + Default + 'static>(
    response: reqwest::Response,
) -> Result<Response<O>> {
    // 204 No Content has no body and throws EOF error if we try to parse with serde::json
    let no_content_status = response.status() == reqwest::StatusCode::NO_CONTENT;
    let response = http::Response::from(response);
    let (parts, body) = response.into_parts();

    let body = http_body_util::BodyExt::collect(body)
        .await
        .map_err(Error::io)?;

    let response = match body.to_bytes() {
        content if (content.is_empty() && no_content_status) => O::default(),
        content => self::deserialize_body(content, &parts.headers)?,
    };

    Ok(Response::from_parts(
        Parts::new().set_headers(parts.headers),
        response,
    ))
}

fn deserialize_body<O: serde::de::DeserializeOwned + Default + 'static>(
    content: bytes::Bytes,
    headers: &http::HeaderMap,
) -> Result<O> {
    if std::any::TypeId::of::<O>() == std::any::TypeId::of::<HttpBody>() {
        let mut response = O::default();
        if let Some(http_body) = <dyn Any>::downcast_mut::<HttpBody>(&mut response) {
            if let Some(content_type) = headers
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
            {
                http_body.content_type = content_type.to_string();
            }
            http_body.data = content;
        }
        return Ok(response);
    }
    serde_json::from_slice::<O>(&content).map_err(Error::deser)
}

#[cfg(test)]
mod tests {
    #[test]
    fn nobody_serializes_to_empty_object() -> anyhow::Result<()> {
        let serialized = serde_json::to_string(&super::NoBody)?;
        assert_eq!(serialized, "{}");
        Ok(())
    }

    use super::*;
    use crate::options::ClientConfig;
    use crate::options::InstrumentationClientInfo;
    use google_cloud_api::model::HttpBody;
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider};
    use google_cloud_auth::errors::CredentialsError;
    use http::{HeaderMap, HeaderValue, Method};
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use scoped_env::ScopedEnv;
    use serial_test::serial;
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

    #[tokio::test]
    async fn client_http_error_bytes() -> anyhow::Result<()> {
        let http_resp = http::Response::builder()
            .header("Content-Type", "application/json")
            .status(400)
            .body(r#"{"error": "bad request"}"#)?;
        let response: reqwest::Response = http_resp.into();
        assert!(response.status().is_client_error());
        let response = super::to_http_error::<()>(response).await;
        assert!(response.is_err(), "{response:?}");
        let err = response.err().unwrap();
        assert_eq!(err.http_status_code(), Some(400));
        let mut want = HeaderMap::new();
        want.insert("content-type", HeaderValue::from_static("application/json"));
        assert_eq!(err.http_headers(), Some(&want));
        assert_eq!(
            err.http_payload(),
            Some(bytes::Bytes::from(r#"{"error": "bad request"}"#)).as_ref()
        );
        Ok(())
    }

    #[tokio::test]
    async fn client_error_with_status() -> anyhow::Result<()> {
        use google_cloud_gax::error::rpc::{Code, Status, StatusDetails::LocalizedMessage};
        let body = serde_json::json!({"error": {
            "code": 404,
            "message": "The thing is not there, oh noes!",
            "status": "NOT_FOUND",
            "details": [{
                    "@type": "type.googleapis.com/google.rpc.LocalizedMessage",
                    "locale": "en-US",
                    "message": "we searched everywhere, honest",
                }]
        }});
        let http_resp = http::Response::builder()
            .header("Content-Type", "application/json")
            .status(404)
            .body(body.to_string())?;
        let response: reqwest::Response = http_resp.into();
        assert!(response.status().is_client_error());
        let response = super::to_http_error::<()>(response).await;
        assert!(response.is_err(), "{response:?}");
        let err = response.err().unwrap();
        let want_status = Status::default()
            .set_code(Code::NotFound)
            .set_message("The thing is not there, oh noes!")
            .set_details([LocalizedMessage(
                google_cloud_rpc::model::LocalizedMessage::new()
                    .set_locale("en-US")
                    .set_message("we searched everywhere, honest"),
            )]);
        assert_eq!(err.status(), Some(&want_status));
        assert_eq!(err.http_status_code(), Some(404_u16));
        let mut want = HeaderMap::new();
        want.insert("content-type", HeaderValue::from_static("application/json"));
        assert_eq!(err.http_headers(), Some(&want));
        Ok(())
    }

    #[tokio::test]
    #[test_case(reqwest::StatusCode::OK, "{}"; "200 with empty object")]
    #[test_case(reqwest::StatusCode::NO_CONTENT, "{}"; "204 with empty object")]
    #[test_case(reqwest::StatusCode::NO_CONTENT, ""; "204 with empty content")]
    async fn client_empty_content(code: reqwest::StatusCode, content: &str) -> anyhow::Result<()> {
        let response = resp_from_code_content(code, content)?;
        assert!(response.status().is_success());

        let response = super::to_http_response::<wkt::Empty>(response).await?;
        let body = response.into_body();
        assert_eq!(body, wkt::Empty::default());
        Ok(())
    }

    #[tokio::test]
    #[test_case(reqwest::StatusCode::OK, ""; "200 with empty content")]
    async fn client_error_with_empty_content(
        code: reqwest::StatusCode,
        content: &str,
    ) -> anyhow::Result<()> {
        let response = resp_from_code_content(code, content)?;
        assert!(response.status().is_success());

        let response = super::to_http_response::<wkt::Empty>(response).await;
        assert!(response.is_err(), "{response:?}");
        Ok(())
    }

    fn resp_from_code_content(
        code: reqwest::StatusCode,
        content: &str,
    ) -> http::Result<reqwest::Response> {
        let http_resp = http::Response::builder()
            .header("Content-Type", "application/json")
            .status(code)
            .body(content.to_string())?;

        let response: reqwest::Response = http_resp.into();
        Ok(response)
    }

    #[test_case(Method::GET, false)]
    #[test_case(Method::POST, true)]
    #[test_case(Method::PUT, true)]
    #[test_case(Method::DELETE, false)]
    #[test_case(Method::PATCH, false)]
    fn handle_empty(input: Method, expected: bool) {
        assert!(super::handle_empty(None::<super::NoBody>, &input).is_some() == expected);

        let s = Some(wkt::Empty {});
        assert_eq!(s, super::handle_empty(s.clone(), &input));
    }

    #[test_case(Method::GET, true)]
    #[test_case(Method::POST, false)]
    #[test_case(Method::PUT, true)]
    #[test_case(Method::DELETE, true)]
    #[test_case(Method::PATCH, false)]
    fn default_idempotency(input: Method, expected: bool) {
        assert!(super::default_idempotency(&input) == expected);
    }

    static TEST_INSTRUMENTATION_INFO: InstrumentationClientInfo = InstrumentationClientInfo {
        service_name: "test-service",
        client_version: "1.2.3",
        client_artifact: "test-artifact",
        default_host: "test.googleapis.com",
    };

    #[tokio::test]
    async fn reqwest_client_new() {
        let config = ClientConfig::default();
        let client = ReqwestClient::new(config, "https://test.googleapis.com")
            .await
            .unwrap();
        assert!(client.instrumentation.is_none(), "{client:?}");
    }

    #[tokio::test]
    async fn reqwest_client_new_bad_endpoint() {
        let mut config = ClientConfig::default();
        config.endpoint = Some("bad-bad-bad".into());
        let result = ReqwestClient::new(config, "https://test.googleapis.com").await;
        assert!(
            matches!(result, Err(ref e) if e.is_transport()),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn reqwest_client_new_bad_default_endpoint() {
        let config = ClientConfig::default();
        let result = ReqwestClient::new(config, "bad-bad-bad").await;
        assert!(
            matches!(result, Err(ref e) if e.is_transport()),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn reqwest_client_with_instrumentation() {
        let config = ClientConfig::default();
        let client = ReqwestClient::new(config, "https://test.googleapis.com")
            .await
            .unwrap();
        assert!(client.instrumentation.is_none(), "{client:?}");

        let client = client.with_instrumentation(&TEST_INSTRUMENTATION_INFO);
        assert!(client.instrumentation.is_some(), "{client:?}");
        let info = client.instrumentation.unwrap();
        assert_eq!(info.service_name, "test-service");
        assert_eq!(info.client_version, "1.2.3");
        assert_eq!(info.client_artifact, "test-artifact");
        assert_eq!(info.default_host, "test.googleapis.com");
    }

    #[test_case(None, "test.googleapis.com"; "default")]
    #[test_case(Some("http://www.googleapis.com"), "test.googleapis.com"; "global")]
    #[test_case(Some("http://private.googleapis.com"), "test.googleapis.com"; "VPC-SC private")]
    #[test_case(Some("http://restricted.googleapis.com"), "test.googleapis.com"; "VPC-SC restricted")]
    #[test_case(Some("http://test-my-private-ep.p.googleapis.com"), "test.googleapis.com"; "PSC custom endpoint")]
    #[test_case(Some("https://us-central1-test.googleapis.com"), "us-central1-test.googleapis.com"; "locational endpoint")]
    #[test_case(Some("https://test.us-central1.rep.googleapis.com"), "test.us-central1.rep.googleapis.com"; "regional endpoint")]
    #[test_case(Some("localhost:5678"), "localhost"; "emulator")]
    #[tokio::test]
    async fn host_from_endpoint(
        custom_endpoint: Option<&str>,
        expected_host: &str,
    ) -> anyhow::Result<()> {
        let mut config = ClientConfig::default();
        config.endpoint = custom_endpoint.map(String::from);
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config.clone(), "https://test.googleapis.com/").await?;
        assert_eq!(client.host, expected_host);

        // Rarely, (I think only in GCS), does the default endpoint end without
        // a `/`. Make sure everything still works.
        let client = ReqwestClient::new(config, "https://test.googleapis.com").await?;
        assert_eq!(client.host, expected_host);

        Ok(())
    }

    #[tokio::test]
    async fn custom_host_header_does_not_override_computed_host() -> anyhow::Result<()> {
        use google_cloud_gax::options::internal::RequestOptionsExt;

        let mut global_headers = HeaderMap::new();
        global_headers.insert(
            http::header::HOST,
            HeaderValue::from_static("global-override.example.com"),
        );
        global_headers.insert(
            http::header::HeaderName::from_static("x-global-custom"),
            HeaderValue::from_static("global-val"),
        );

        let mut config = ClientConfig::default();
        config.endpoint = Some("https://private.googleapis.com".to_string());
        config.cred = Some(Anonymous::new().build());
        config.extensions.insert(global_headers);

        let client = ReqwestClient::new(config, "https://test.googleapis.com").await?;

        let mut request_headers = HeaderMap::new();
        request_headers.insert(
            http::header::HOST,
            HeaderValue::from_static("request-override.example.com"),
        );
        request_headers.insert(
            http::header::HeaderName::from_static("x-request-custom"),
            HeaderValue::from_static("request-val"),
        );
        let options = RequestOptions::default().insert_extension(request_headers);

        let builder = client.builder(Method::GET, "/v1/resource".to_string());
        let request = client.request(builder, &options, None).await?;
        assert_eq!(
            request
                .headers()
                .get(http::header::HOST)
                .and_then(|v| v.to_str().ok()),
            Some("test.googleapis.com"),
            "{request:?}"
        );
        assert_eq!(
            request
                .headers()
                .get("x-request-custom")
                .and_then(|v| v.to_str().ok()),
            Some("request-val"),
            "{request:?}"
        );

        Ok(())
    }

    // Verify `builder()` appends the path to any path in the endpoint URL.
    //
    // This behavior is not documented, and it may change in the future. Nonethless, we want to
    // avoid behavioral breaking changes unless we have good reason to, and this is easy enough to
    // preserve.
    #[test_case("http://t0.com", "v1/projects/p", "/v1/projects/p")]
    #[test_case("http://t1.com/", "v1/projects/p", "/v1/projects/p")]
    #[test_case("http://t2.com", "/v1/projects/p", "/v1/projects/p")]
    #[test_case("http://t3.com/", "/v1/projects/p", "/v1/projects/p")]
    #[test_case("http://t4.com/p1/p2", "v1/projects/p", "/p1/p2/v1/projects/p")]
    #[test_case("http://t5.com/p1/p2/", "v1/projects/p", "/p1/p2/v1/projects/p")]
    #[test_case("http://t6.com/p1/p2", "/v1/projects/p", "/p1/p2/v1/projects/p")]
    #[test_case("http://t7.com/p1/p2/", "/v1/projects/p", "/p1/p2/v1/projects/p")]
    #[tokio::test]
    async fn builder_appends(endpoint: &str, path: &str, want_path: &str) -> anyhow::Result<()> {
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config, endpoint).await?;
        let builder = client.builder(Method::GET, path.to_string());
        let request = client
            .request(builder, &RequestOptions::default(), None)
            .await?;
        assert_eq!(request.url().path(), want_path, "{request:?}");
        assert!(request.url().query().is_none(), "{request:?}");
        Ok(())
    }

    #[tokio::test]
    #[test_case(None, "test.my-custom-universe.com"; "default")]
    #[test_case(Some("http://www.my-custom-universe.com"), "test.my-custom-universe.com"; "global")]
    #[test_case(Some("http://private.my-custom-universe.com"), "test.my-custom-universe.com"; "VPC-SC private")]
    #[test_case(Some("http://restricted.my-custom-universe.com"), "test.my-custom-universe.com"; "VPC-SC restricted")]
    #[test_case(Some("http://test-my-private-ep.p.my-custom-universe.com"), "test.my-custom-universe.com"; "PSC custom endpoint")]
    #[test_case(Some("https://us-central1-test.my-custom-universe.com"), "us-central1-test.my-custom-universe.com"; "locational endpoint")]
    #[test_case(Some("https://test.us-central1.rep.my-custom-universe.com"), "test.us-central1.rep.my-custom-universe.com"; "regional endpoint")]
    #[serial]
    async fn host_from_endpoint_with_universe_domain_success(
        endpoint_override: Option<&str>,
        expected_host: &str,
    ) -> TestResult {
        let _env = ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
        let universe_domain = "my-custom-universe.com";
        let mut config = ClientConfig::default();
        config.universe_domain = Some(universe_domain.to_string());
        config.endpoint = endpoint_override.map(String::from);

        let mut cred = MockCredentials::new();
        cred.expect_universe_domain()
            .returning(move || Some(universe_domain.to_string()));
        config.cred = Some(cred.into());

        let client = ReqwestClient::new(config, "https://test.googleapis.com").await?;
        assert_eq!(client.universe_domain, universe_domain);
        assert_eq!(client.host, expected_host);

        Ok(())
    }

    #[tokio::test]
    async fn host_from_endpoint_with_universe_domain_mismatch_fails() -> TestResult {
        let mut config = ClientConfig::default();
        config.universe_domain = Some("custom.com".to_string());
        let mut cred = MockCredentials::new();
        cred.expect_universe_domain()
            .returning(|| Some("googleapis.com".to_string()));
        config.cred = Some(cred.into());

        let err = ReqwestClient::new(config, "https://language.googleapis.com")
            .await
            .unwrap_err();

        assert!(err.is_universe_domain_mismatch(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn host_from_endpoint_with_anonymous_custom_universe_domain() -> TestResult {
        let mut config = ClientConfig::default();
        config.universe_domain = Some("custom.com".to_string());
        config.cred = Some(Anonymous::new().build());

        let client = ReqwestClient::new(config, "https://language.googleapis.com").await?;
        assert_eq!(client.universe_domain, "custom.com");
        assert_eq!(client.host, "language.custom.com");

        Ok(())
    }

    #[test_case(None; "default")]
    #[test_case(Some("localhost:5678"); "custom")]
    #[tokio::test]
    async fn host_from_endpoint_showcase(custom_endpoint: Option<&str>) -> anyhow::Result<()> {
        let mut config = ClientConfig::default();
        config.endpoint = custom_endpoint.map(String::from);
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config.clone(), "https://localhost:7469/").await?;
        assert_eq!(client.host, "localhost");

        Ok(())
    }

    #[tokio::test]
    async fn reqwest_client_decompression_config() -> anyhow::Result<()> {
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        config.disable_automatic_decompression = true;
        let _client = ReqwestClient::new(config.clone(), "https://test.googleapis.com").await?;

        config.disable_automatic_decompression = false;
        let _client = ReqwestClient::new(config, "https://test.googleapis.com").await?;
        Ok(())
    }

    #[tokio::test]
    async fn builder_escapes_path() -> anyhow::Result<()> {
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config, "https://localhost:1").await?;
        let builder = client.builder(Method::GET, "path?$httpMethod=DELETE".to_string());
        let request = builder.build()?;
        let url = request.url();
        assert_eq!(url.path(), "/path%3F$httpMethod=DELETE", "{url:?}");
        Ok(())
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn execute_streaming_success() -> anyhow::Result<()> {
        let server = httptest::Server::run();
        server.expect(
            httptest::Expectation::matching(httptest::matchers::request::method_path(
                "GET", "/foo",
            ))
            .respond_with(httptest::responders::status_code(200).body("hello world")),
        );

        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config, &server.url_str("/")).await?;
        let builder = client.builder(Method::GET, "foo".to_string());
        let options = RequestOptions::default();

        let response = client
            .execute_streaming_once(builder, options, None, 0)
            .await?;

        use futures::TryStreamExt;
        let body_bytes = response
            .into_body()
            .map_ok(|b| b.to_vec())
            .try_concat()
            .await?;
        assert_eq!(body_bytes, b"hello world");
        Ok(())
    }

    /// 308 (Permanent Redirect) is used in Resumable Uploads to indicate "Resume Incomplete".
    /// We need to ensure that `execute_streaming_once` treats this as an error (and not a success)
    /// so that the caller can handle the 308 status code appropriately (e.g., to query the upload status).
    #[tokio::test]
    #[allow(deprecated)]
    async fn execute_streaming_308() -> anyhow::Result<()> {
        let server = httptest::Server::run();
        server.expect(
            httptest::Expectation::matching(httptest::matchers::request::method_path(
                "PUT", "/upload",
            ))
            .respond_with(
                httptest::responders::status_code(308)
                    .append_header("Location", "/new-location")
                    .body("Resume Incomplete"),
            ),
        );

        let mut config = ClientConfig::default();
        config.disable_follow_redirects = true;
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config, &server.url_str("/")).await?;

        let builder = client.builder(Method::PUT, "upload".to_string());
        let options = RequestOptions::default();

        let result = client
            .execute_streaming_once(builder, options, None, 0)
            .await;
        assert!(
            result.is_err(),
            "expected error, got successful stream: {:?}",
            {
                let (parts, _body) = result.unwrap().into_parts();
                parts
            }
        );
        assert_eq!(result.err().unwrap().http_status_code(), Some(308));
        Ok(())
    }

    #[tokio::test]
    async fn http_body_response_binary() -> anyhow::Result<()> {
        let raw_bytes: &[u8] = b"\x49\x49\x2a\x00\x08\x00\x00\x00";
        let http_resp = http::Response::builder()
            .header("Content-Type", "image/tiff")
            .status(reqwest::StatusCode::OK)
            .body(raw_bytes.to_vec())?;
        let response: reqwest::Response = http_resp.into();

        let response = super::to_http_response::<HttpBody>(response).await?;
        let body = response.into_body();
        assert_eq!(body.content_type, "image/tiff");
        assert_eq!(body.data, bytes::Bytes::from_static(raw_bytes));
        Ok(())
    }

    #[tokio::test]
    async fn http_body_response_json_bytes() -> anyhow::Result<()> {
        let json_bytes = br#"{"format-version": 2, "table-uuid": "1234"}"#;
        let http_resp = http::Response::builder()
            .header("Content-Type", "application/json")
            .status(reqwest::StatusCode::OK)
            .body(json_bytes.to_vec())?;
        let response: reqwest::Response = http_resp.into();

        let response = super::to_http_response::<HttpBody>(response).await?;
        let body = response.into_body();
        assert_eq!(body.content_type, "application/json");
        assert_eq!(body.data, bytes::Bytes::from_static(json_bytes));
        Ok(())
    }

    #[tokio::test]
    async fn http_body_response_missing_content_type() -> anyhow::Result<()> {
        let raw_bytes: &[u8] = b"raw-bytes-without-content-type";
        let http_resp = http::Response::builder()
            .status(reqwest::StatusCode::OK)
            .body(raw_bytes.to_vec())?;
        let response: reqwest::Response = http_resp.into();

        let response = super::to_http_response::<HttpBody>(response).await?;
        let body = response.into_body();
        assert_eq!(body.content_type, "");
        assert_eq!(body.data, bytes::Bytes::from_static(raw_bytes));
        Ok(())
    }

    #[tokio::test]
    async fn http_body_response_no_content() -> anyhow::Result<()> {
        let http_resp = http::Response::builder()
            .header("Content-Type", "application/json")
            .status(reqwest::StatusCode::NO_CONTENT)
            .body(Vec::<u8>::new())?;
        let response: reqwest::Response = http_resp.into();

        let response = super::to_http_response::<HttpBody>(response).await?;
        let body = response.into_body();
        assert_eq!(body, HttpBody::default());
        Ok(())
    }

    #[tokio::test]
    async fn execute_http_body_request_and_response() -> anyhow::Result<()> {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/webhook"),
                request::headers(contains(("content-type", "application/octet-stream"))),
                request::body(b"\x00\x01\x02\x03".as_slice()),
            ])
            .respond_with(
                status_code(200)
                    .append_header("Content-Type", "application/json")
                    .body("{}"),
            ),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/empty-webhook"),
                not(request::headers(contains(key("content-type")))),
                request::body(""),
            ])
            .respond_with(
                status_code(200)
                    .append_header("Content-Type", "application/json")
                    .body("{}"),
            ),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/no-content-type"),
                not(request::headers(contains(key("content-type")))),
                request::body("raw without content-type"),
            ])
            .respond_with(status_code(200).body("response without header")),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/geotiff")).respond_with(
                status_code(200)
                    .append_header("Content-Type", "image/tiff")
                    .body(b"TIFF_DATA".as_slice()),
            ),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/echo-raw"),
                request::headers(contains(("content-type", "text/plain"))),
                request::body("raw input"),
            ])
            .respond_with(
                status_code(200)
                    .append_header("Content-Type", "text/plain")
                    .body("raw output"),
            ),
        );

        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config, &server.url_str("/")).await?;

        // 1. HttpBody request -> JSON response
        let req_body = HttpBody::new()
            .set_content_type("application/octet-stream")
            .set_data(bytes::Bytes::from_static(b"\x00\x01\x02\x03"));
        let builder = client.builder(Method::POST, "webhook".to_string());
        let resp: Response<wkt::Empty> = client
            .execute(builder, Some(req_body), RequestOptions::default())
            .await?;
        assert_eq!(resp.into_body(), wkt::Empty::default());

        // 2. Default HttpBody request (empty Content-Type from handle_empty on POST) -> JSON response
        let default_body = super::handle_empty(None::<HttpBody>, &Method::POST);
        let builder = client.builder(Method::POST, "empty-webhook".to_string());
        let resp: Response<wkt::Empty> = client
            .execute(builder, default_body, RequestOptions::default())
            .await?;
        assert_eq!(resp.into_body(), wkt::Empty::default());

        // 3. HttpBody request with empty content_type but non-empty data -> HttpBody response without Content-Type
        let req_body =
            HttpBody::new().set_data(bytes::Bytes::from_static(b"raw without content-type"));
        let builder = client.builder(Method::POST, "no-content-type".to_string());
        let resp: Response<HttpBody> = client
            .execute(builder, Some(req_body), RequestOptions::default())
            .await?;
        let body = resp.into_body();
        assert_eq!(body.content_type, "");
        assert_eq!(
            body.data,
            bytes::Bytes::from_static(b"response without header")
        );

        // 4. NoBody request -> HttpBody response
        let builder = client.builder(Method::GET, "geotiff".to_string());
        let resp: Response<HttpBody> = client
            .execute(builder, None::<NoBody>, RequestOptions::default())
            .await?;
        let body = resp.into_body();
        assert_eq!(body.content_type, "image/tiff");
        assert_eq!(body.data, bytes::Bytes::from_static(b"TIFF_DATA"));

        // 5. HttpBody request -> HttpBody response
        let req_body = HttpBody::new()
            .set_content_type("text/plain")
            .set_data(bytes::Bytes::from_static(b"raw input"));
        let builder = client.builder(Method::POST, "echo-raw".to_string());
        let resp: Response<HttpBody> = client
            .execute(builder, Some(req_body), RequestOptions::default())
            .await?;
        let body = resp.into_body();
        assert_eq!(body.content_type, "text/plain");
        assert_eq!(body.data, bytes::Bytes::from_static(b"raw output"));

        Ok(())
    }

    #[test_case("https://service.googleapis.com/a", "https://service.googleapis.com/b", true; "same origin https")]
    #[test_case("https://service.googleapis.com/a", "HTTPS://SERVICE.GOOGLEAPIS.COM:443/b", true; "same origin case insensitive default port")]
    #[test_case("http://127.0.0.1:8080/a", "http://127.0.0.1:8080/b", true; "same origin local http")]
    #[test_case("http://[::1]:8080/a", "http://[::1]:8080/b", true; "same origin ipv6")]
    #[test_case("https://service.googleapis.com/a", "http://service.googleapis.com/b", false; "https to http downgrade")]
    #[test_case("https://service.googleapis.com/a", "http://service.googleapis.com:443/b", false; "https to http downgrade explicit port")]
    #[test_case("http://127.0.0.1:8080/a", "https://127.0.0.1:8080/b", false; "http to https scheme change")]
    #[test_case("https://service.googleapis.com/a", "https://other.example.com/b", false; "cross host")]
    #[test_case("https://service.my-universe.com/a", "https://service.googleapis.com/b", false; "cross universe")]
    #[test_case("https://storage.googleapis.com/a", "https://us-central1-storage.googleapis.com/b", false; "different host in same universe")]
    #[test_case("https://service.googleapis.com/a", "https://service.googleapis.com:8443/b", false; "different port")]
    #[test_case("https://service.googleapis.com/a", "https://service.googleapis.com./b", false; "trailing dot host")]
    #[test_case("https://service.googleapis.com/a", "https://user:pass@service.googleapis.com/b", false; "userinfo user and pass")]
    #[test_case("https://service.googleapis.com/a", "https://user@service.googleapis.com/b", false; "userinfo user only")]
    #[test_case("https://service.googleapis.com/a", "https://:pass@service.googleapis.com/b", false; "userinfo pass only")]
    #[test_case("https://service.googleapis.com/a", "ftp://service.googleapis.com/b", false; "non http scheme")]
    fn same_origin_redirect_check(previous: &str, next: &str, want: bool) -> anyhow::Result<()> {
        let previous = Url::parse(previous)?;
        let next = Url::parse(next)?;
        assert_eq!(super::is_same_origin_redirect(&previous, &next), want);
        Ok(())
    }

    fn sensitive_test_credentials() -> Credentials {
        use google_cloud_auth::credentials::EntityTag;

        let mut cred = MockCredentials::new();
        cred.expect_universe_domain().returning(|| None);
        cred.expect_headers().returning(|_| {
            let mut headers = HeaderMap::new();
            let mut api_key = HeaderValue::from_static("secret-api-key");
            api_key.set_sensitive(true);
            headers.insert("x-goog-api-key", api_key);
            headers.insert(
                "x-allowed-locations",
                HeaderValue::from_static("0x12345678"),
            );
            headers.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_static("Bearer secret-token"),
            );
            Ok(CacheableResource::New {
                data: headers,
                entity_tag: EntityTag::default(),
            })
        });
        cred.into()
    }

    #[test_case(301, Method::POST; "301 POST")]
    #[test_case(302, Method::POST; "302 POST")]
    #[test_case(307, Method::POST; "307 POST")]
    #[test_case(308, Method::POST; "308 POST")]
    #[test_case(301, Method::PUT; "301 PUT")]
    #[test_case(302, Method::PUT; "302 PUT")]
    #[test_case(307, Method::PUT; "307 PUT")]
    #[test_case(308, Method::PUT; "308 PUT")]
    #[tokio::test]
    async fn default_does_not_follow_cross_origin_redirects(
        status: u16,
        method: Method,
    ) -> anyhow::Result<()> {
        let origin = Server::run();
        let trap = Server::run();
        let trap_url = trap.url_str("/steal");
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(all_of![
                request::method_path(method.as_str().to_string(), "/v1/resource"),
                request::headers(contains(("x-goog-api-key", "secret-api-key"))),
                request::headers(contains(("x-goog-user-project", "quota-proj"))),
                request::headers(contains(("x-goog-request-params", "name=projects/p"))),
                request::headers(contains(("x-allowed-locations", "0x12345678"))),
                request::headers(contains(key("host"))),
                request::body(json_decoded(eq(serde_json::json!({"secret": "payload"})))),
            ])
            .times(1)
            .respond_with(status_code(status).append_header("Location", trap_url.as_str())),
        );

        let mut config = ClientConfig::default();
        config.cred = Some(sensitive_test_credentials());
        let client = ReqwestClient::new(config, &origin.url_str("/")).await?;

        let builder = client
            .builder(method, "v1/resource".to_string())
            .header("x-goog-request-params", "name=projects/p");
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");
        let body = serde_json::json!({"secret": "payload"});

        let err = client
            .execute::<serde_json::Value, wkt::Empty>(builder, Some(body), options)
            .await
            .expect_err("redirect response should not be followed");
        assert_eq!(err.http_status_code(), Some(status), "{err:?}");
        assert_eq!(
            err.http_headers().and_then(|h| h.get("location")),
            Some(&HeaderValue::from_str(&trap_url)?),
            "{err:?}"
        );
        Ok(())
    }

    #[test_case(
        None,
        "https://storage.googleapis.com",
        "storage.googleapis.com",
        "storage.googleapis.com";
        "default global"
    )]
    #[test_case(
        Some("https://private.googleapis.com"),
        "https://iam.googleapis.com",
        "private.googleapis.com",
        "iam.googleapis.com";
        "vpc-sc iam preserves endpoint and authority"
    )]
    #[test_case(
        Some("https://storage.us-central1.rep.googleapis.com"),
        "https://storage.googleapis.com",
        "storage.us-central1.rep.googleapis.com",
        "storage.us-central1.rep.googleapis.com";
        "regional endpoint"
    )]
    #[test_case(
        Some("https://storage.us-central1.rep.mtls.googleapis.com"),
        "https://storage.googleapis.com",
        "storage.us-central1.rep.mtls.googleapis.com",
        "storage.googleapis.com";
        "regional mtls preserves endpoint"
    )]
    #[test_case(
        Some("http://localhost:8080"),
        "https://storage.googleapis.com",
        "localhost",
        "localhost";
        "emulator"
    )]
    #[tokio::test]
    async fn passes_target_endpoint_to_credentials(
        endpoint_override: Option<&str>,
        default_endpoint: &str,
        want_endpoint: &str,
        want_authority: &str,
    ) -> TestResult {
        use google_cloud_auth::credentials::EntityTag;

        let want = TargetEndpoint::new(want_endpoint).with_authority(want_authority);
        let mut cred = MockCredentials::new();
        cred.expect_universe_domain().returning(|| None);
        cred.expect_headers().times(2).returning(move |extensions| {
            assert_eq!(extensions.get::<TargetEndpoint>(), Some(&want));
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: HeaderMap::new(),
            })
        });

        let mut config = ClientConfig::default();
        config.endpoint = endpoint_override.map(String::from);
        config.cred = Some(cred.into());
        let client = ReqwestClient::new(config, default_endpoint).await?;

        // 1. Standard JSON RPC builder path.
        let builder = client.builder(Method::GET, "/v1/test".to_string());
        let _ = client
            .request(builder, &RequestOptions::default(), None)
            .await?;

        // 2. Plain HttpRequestBuilder path.
        let _ = client
            .http_builder(Method::GET, "/v1/test")
            .build_for_tests()
            .await?;

        Ok(())
    }

    #[tokio::test]
    async fn default_does_not_follow_same_origin_or_http_builder_redirects() -> anyhow::Result<()> {
        let origin = Server::run();
        let trap = Server::run();
        let trap_url = trap.url_str("/steal");
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/start"))
                .times(1)
                .respond_with(status_code(302).append_header("Location", "/final")),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/final"))
                .times(0)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(request::method_path("PUT", "/upload"))
                .times(1)
                .respond_with(status_code(307).append_header("Location", trap_url.as_str())),
        );

        let mut config = ClientConfig::default();
        config.cred = Some(sensitive_test_credentials());
        let client = ReqwestClient::new(config, &origin.url_str("/")).await?;

        // Same-origin redirect is not followed by default.
        let builder = client.builder(Method::GET, "start".to_string());
        let err = client
            .execute::<NoBody, wkt::Empty>(builder, None, RequestOptions::default())
            .await
            .expect_err("same-origin redirect should not be followed by default");
        assert_eq!(err.http_status_code(), Some(302), "{err:?}");

        // `http_builder_with_url` also does not follow redirects past `validate_url()`.
        let response = client
            .http_builder_with_url(
                Method::PUT,
                &origin.url_str("/upload"),
                &origin.url_str("/"),
            )?
            .body("upload-payload")
            .send(RequestOptions::default(), AttemptInfo::new(0))
            .await?;
        assert_eq!(response.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(
            response.headers().get("location"),
            Some(&HeaderValue::from_str(&trap_url)?)
        );
        Ok(())
    }

    #[test_case(301, Method::POST; "301 POST")]
    #[test_case(302, Method::POST; "302 POST")]
    #[test_case(307, Method::POST; "307 POST")]
    #[test_case(308, Method::POST; "308 POST")]
    #[test_case(301, Method::PUT; "301 PUT")]
    #[test_case(302, Method::PUT; "302 PUT")]
    #[test_case(307, Method::PUT; "307 PUT")]
    #[test_case(308, Method::PUT; "308 PUT")]
    #[tokio::test]
    async fn opt_in_follow_redirects_blocks_cross_origin(
        status: u16,
        method: Method,
    ) -> anyhow::Result<()> {
        let origin = Server::run();
        let trap = Server::run();
        let trap_url = trap.url_str("/steal");
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(request::method_path(
                method.as_str().to_string(),
                "/v1/resource",
            ))
            .times(1)
            .respond_with(status_code(status).append_header("Location", trap_url.as_str())),
        );

        let mut config = ClientConfig::default();
        config.disable_follow_redirects = false;
        config.cred = Some(sensitive_test_credentials());
        let client = ReqwestClient::new(config, &origin.url_str("/")).await?;

        let builder = client.builder(method, "v1/resource".to_string());
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");
        let body = serde_json::json!({"secret": "payload"});

        let err = client
            .execute::<serde_json::Value, wkt::Empty>(builder, Some(body), options)
            .await
            .expect_err("cross-origin redirect must not be followed even when opted in");
        assert_eq!(err.http_status_code(), Some(status), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn opt_in_follow_redirects_allows_same_origin_and_blocks_unsafe() -> anyhow::Result<()> {
        let origin = Server::run();
        let trap = Server::run();
        let trap_url = trap.url_str("/steal");
        let protocol_relative = format!("//{}/steal", trap.addr());
        let userinfo_url = format!("http://user:pass@{}/blocked", origin.addr());
        let scheme_change_url = format!("https://{}/blocked", origin.addr());
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/start"))
                .times(1)
                .respond_with(status_code(302).append_header("Location", "/final")),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/final"))
                .times(1)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/userinfo"))
                .times(1)
                .respond_with(status_code(302).append_header("Location", userinfo_url.as_str())),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/scheme-change"))
                .times(1)
                .respond_with(
                    status_code(302).append_header("Location", scheme_change_url.as_str()),
                ),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/blocked"))
                .times(0)
                .respond_with(status_code(200).body("{}")),
        );
        origin.expect(
            Expectation::matching(request::method_path("GET", "/proto-rel"))
                .times(1)
                .respond_with(
                    status_code(302).append_header("Location", protocol_relative.as_str()),
                ),
        );
        origin.expect(
            Expectation::matching(request::method_path("PUT", "/upload"))
                .times(1)
                .respond_with(status_code(307).append_header("Location", trap_url.as_str())),
        );

        let mut config = ClientConfig::default();
        config.disable_follow_redirects = false;
        config.cred = Some(Anonymous::new().build());
        let client = ReqwestClient::new(config, &origin.url_str("/")).await?;

        // Same-origin redirect is followed when opted in.
        let builder = client.builder(Method::GET, "start".to_string());
        let resp: Response<wkt::Empty> = client
            .execute(builder, None::<NoBody>, RequestOptions::default())
            .await?;
        assert_eq!(resp.into_body(), wkt::Empty::default());

        // Userinfo redirect on same host/port is blocked.
        let builder = client.builder(Method::GET, "userinfo".to_string());
        let err = client
            .execute::<NoBody, wkt::Empty>(builder, None, RequestOptions::default())
            .await
            .expect_err("userinfo redirect should be blocked");
        assert_eq!(err.http_status_code(), Some(302), "{err:?}");

        // Scheme change redirect on same host/port is blocked.
        let builder = client.builder(Method::GET, "scheme-change".to_string());
        let err = client
            .execute::<NoBody, wkt::Empty>(builder, None, RequestOptions::default())
            .await
            .expect_err("scheme change redirect should be blocked");
        assert_eq!(err.http_status_code(), Some(302), "{err:?}");

        // Protocol-relative cross-origin redirect is blocked.
        let builder = client.builder(Method::GET, "proto-rel".to_string());
        let err = client
            .execute::<NoBody, wkt::Empty>(builder, None, RequestOptions::default())
            .await
            .expect_err("protocol-relative cross-origin redirect should be blocked");
        assert_eq!(err.http_status_code(), Some(302), "{err:?}");

        // `http_builder_with_url` cross-origin redirect is blocked even when opted in.
        let response = client
            .http_builder_with_url(
                Method::PUT,
                &origin.url_str("/upload"),
                &origin.url_str("/"),
            )?
            .body("upload-payload")
            .send(RequestOptions::default(), AttemptInfo::new(0))
            .await?;
        assert_eq!(response.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
        Ok(())
    }

    #[tokio::test]
    async fn http_builder_with_url_passes_dynamic_target_endpoint() -> TestResult {
        use google_cloud_auth::credentials::EntityTag;

        let want = TargetEndpoint::new("storage.us-central1.rep.googleapis.com")
            .with_authority("storage.us-central1.rep.googleapis.com");
        let mut cred = MockCredentials::new();
        cred.expect_universe_domain().returning(|| None);
        cred.expect_headers().times(1).returning(move |extensions| {
            assert_eq!(extensions.get::<TargetEndpoint>(), Some(&want));
            Ok(CacheableResource::New {
                entity_tag: EntityTag::default(),
                data: HeaderMap::new(),
            })
        });

        let mut config = ClientConfig::default();
        config.cred = Some(cred.into());
        let client = ReqwestClient::new(config, "https://storage.googleapis.com").await?;

        // Dynamic regional upload URL on a client configured with the global endpoint.
        let _ = client
            .http_builder_with_url(
                Method::PUT,
                "https://storage.us-central1.rep.googleapis.com/upload/storage/v1/b/bucket/o",
                "https://storage.googleapis.com",
            )?
            .build_for_tests()
            .await?;

        Ok(())
    }
}
