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

//! Defines types to make raw HTTP requests.
//!
//! Most client libraries use [ReqwestClient] to issue RPCs with JSON
//! payloads and responses. Storage uses [ReqwestClient] to issue
//! regular HTTP requests, with the body and responses consisting of
//! byte streams.

use super::reqwest::{Body, Request, RequestBuilder, Response};
use super::reqwest::{HeaderName, HeaderValue};
use super::{RequestOptions, ReqwestClient, Result};
use crate::attempt_info::AttemptInfo;

/// A builder for plain HTTP requests.
///
/// This builder is returned by [ReqwestClient::http_builder] and [ReqwestClient::http_builder_with_url].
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
#[derive(Debug)]
pub struct HttpRequestBuilder {
    client: ReqwestClient,
    builder: RequestBuilder,
}

impl HttpRequestBuilder {
    pub(crate) fn new(client: ReqwestClient, builder: RequestBuilder) -> Self {
        Self { client, builder }
    }

    /// Sends the request adding the required headers for an attempt.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_gax_internal::http::ReqwestClient;
    /// use google_cloud_gax_internal::http::reqwest::Method;
    /// use google_cloud_gax_internal::attempt_info::AttemptInfo;
    /// use google_cloud_gax::options::RequestOptions;
    /// async fn sample(client: &ReqwestClient, options: RequestOptions) -> anyhow::Result<()> {
    ///     let mut err = Vec::new();
    ///     for count in (0..3) {
    ///         let builder = client.http_builder(Method::GET, "storage/v1/b/my-bucket/o/my-object")
    ///             .query("alt", "media");
    ///         let result = builder.send(options.clone(), AttemptInfo::new(count)).await;
    ///         if result.is_ok() {
    ///             println!("success! {result:?}");
    ///             return Ok(())
    ///         }
    ///         err.push(result.unwrap_err());
    ///     }
    ///     println!("exhausted: {err:?}");
    ///     Ok(())
    /// }
    /// ```
    pub async fn send(
        self,
        options: RequestOptions,
        attempt_info: AttemptInfo,
    ) -> Result<Response> {
        self.client
            .execute_http(self.builder, options, attempt_info)
            .await
    }

    /// Adds a query parameter to the request.
    pub fn query<V>(self, key: &str, value: V) -> Self
    where
        V: ToString,
    {
        Self::new(self.client, self.builder.query(&[(key, value.to_string())]))
    }

    /// Adds a header to the request.
    pub fn header<K, V>(self, key: K, value: V) -> Self
    where
        HeaderName: TryFrom<K>,
        <HeaderName as TryFrom<K>>::Error: Into<http::Error>,
        HeaderValue: TryFrom<V>,
        <HeaderValue as TryFrom<V>>::Error: Into<http::Error>,
    {
        Self::new(self.client, self.builder.header(key, value))
    }

    /// Adds the body to the request.
    pub fn body<B>(self, body: B) -> Self
    where
        B: Into<Body>,
    {
        Self::new(self.client, self.builder.body(body))
    }

    /// The storage client tests verify the right headers and query parameters are set.
    pub async fn build_for_tests(self) -> Result<Request> {
        self.client
            .request(self.builder, &RequestOptions::default(), None)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::reqwest::{HeaderMap, HeaderValue, Method};
    use crate::options::ClientConfig;
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use test_case::test_case;

    fn test_config() -> ClientConfig {
        let mut config = ClientConfig::default();
        config.cred = Some(Anonymous::default().build());
        config
    }

    // Verify `http_builder()` appends the path to any path in the endpoint URL.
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
    async fn http_builder_appends(
        endpoint: &str,
        path: &str,
        want_path: &str,
    ) -> anyhow::Result<()> {
        let client = ReqwestClient::new(test_config(), endpoint).await?;
        let request = client
            .http_builder(Method::GET, path)
            .build_for_tests()
            .await?;
        assert_eq!(request.url().path(), want_path, "{request:?}");
        assert!(request.url().query().is_none(), "{request:?}");
        Ok(())
    }

    #[tokio::test]
    async fn escape_path() -> anyhow::Result<()> {
        let client = ReqwestClient::new(test_config(), "http://example.com").await?;
        let request = client
            .http_builder(Method::GET, "/path?$httpMethod=DELETE")
            .build_for_tests()
            .await?;
        assert_eq!(
            request.url().path(),
            "/path%3F$httpMethod=DELETE",
            "{request:?}"
        );
        assert!(request.url().query().is_none(), "{request:?}");
        Ok(())
    }

    #[tokio::test]
    async fn bad_url() -> anyhow::Result<()> {
        let client = ReqwestClient::new(test_config(), "http://example.com").await?;
        let request =
            client.http_builder_with_url(Method::GET, "bad-bad-bad", "http://localhost:1");
        assert!(
            matches!(request, Err(ref e) if e.is_binding()),
            "{request:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[test_case(
        None,
        None,
        "https://storage.googleapis.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "same origin default GDU"
    )]
    #[test_case(
        None,
        None,
        "HTTPS://STORAGE.GOOGLEAPIS.COM:443/upload/storage/v1/b/bucket/o?upload_id=abc";
        "same origin uppercase with explicit 443"
    )]
    #[test_case(
        Some("my-universe.com"),
        None,
        "https://storage.my-universe.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "same origin custom universe"
    )]
    #[test_case(
        None,
        Some("https://private.googleapis.com"),
        "https://private.googleapis.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "same origin VPC-SC GDU"
    )]
    #[test_case(
        None,
        Some("https://private.googleapis.com"),
        "https://storage.googleapis.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "VPC-SC GDU to service host in active universe"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://private.my-universe.com"),
        "https://storage.my-universe.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "VPC-SC custom universe to service host in active universe"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://restricted.my-universe.com"),
        "https://storage.my-universe.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "restricted VPC-SC custom universe to service host"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://storage-myep.p.my-universe.com"),
        "https://storage.my-universe.com/upload/storage/v1/b/bucket/o?upload_id=abc";
        "PSC custom universe to service host"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://storage.us-central1.rep.my-universe.com"),
        "https://storage.us-central1.rep.my-universe.com/upload/storage/v1/b/bucket/o";
        "same origin regional custom universe"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://private.my-universe.com"),
        "https://storage.us-central1.rep.my-universe.com/upload/storage/v1/b/bucket/o";
        "VPC-SC to regional host in active universe"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://private.my-universe.com"),
        "https://us-central1-storage.my-universe.com/upload/storage/v1/b/bucket/o";
        "VPC-SC to locational host in active universe"
    )]
    #[test_case(
        None,
        Some("https://custom.proxy.example.com:8443"),
        "https://custom.proxy.example.com:8443/upload/session/1";
        "same origin custom https proxy with port"
    )]
    #[test_case(
        None,
        Some("http://127.0.0.1:8080"),
        "http://127.0.0.1:8080/upload/session/1";
        "same origin localhost emulator"
    )]
    #[test_case(
        None,
        Some("http://[::1]:8080"),
        "http://[::1]:8080/upload/session/1";
        "same origin ipv6 emulator"
    )]
    #[serial_test::serial]
    async fn http_builder_with_url_allows_valid_urls(
        universe_domain: Option<&str>,
        endpoint: Option<&str>,
        url: &str,
    ) -> anyhow::Result<()> {
        let _env = scoped_env::ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
        let client = test_client_with_universe(universe_domain, endpoint).await?;
        let request = client
            .http_builder_with_url(Method::PUT, url, "https://storage.googleapis.com")?
            .build_for_tests()
            .await?;
        let expected = crate::http::reqwest::Url::parse(url)?;
        assert_eq!(request.url().as_str(), expected.as_str());
        Ok(())
    }

    #[tokio::test]
    #[test_case(
        None,
        None,
        "http://storage.googleapis.com/upload?upload_id=session-123";
        "http scheme on default universe"
    )]
    #[test_case(
        Some("my-universe.com"),
        None,
        "http://storage.my-universe.com/upload?upload_id=session-123";
        "http scheme on custom universe"
    )]
    #[test_case(
        Some("my-universe.com"),
        None,
        "https://storage.googleapis.com/upload?upload_id=session-123";
        "different universe from custom universe to GDU"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://private.my-universe.com"),
        "https://storage.googleapis.com/upload?upload_id=session-123";
        "different universe from VPC-SC custom universe to GDU"
    )]
    #[test_case(
        None,
        None,
        "https://storage.other-universe.com/upload?upload_id=session-123";
        "different universe from GDU to custom universe"
    )]
    #[test_case(
        None,
        None,
        "https://other.example.com/upload?upload_id=session-123";
        "different host"
    )]
    #[test_case(
        None,
        None,
        "https://storage.googleapis.com.example.com/upload?upload_id=session-123";
        "extra domain suffix"
    )]
    #[test_case(
        None,
        None,
        "https://storage.notgoogleapis.com/upload?upload_id=session-123";
        "missing dot boundary in universe domain"
    )]
    #[test_case(
        None,
        None,
        "https://storage.googleapis.com./upload?upload_id=session-123";
        "trailing dot host"
    )]
    #[test_case(
        None,
        None,
        "https://other.googleapis.com/upload?upload_id=session-123";
        "different service in same universe"
    )]
    #[test_case(
        None,
        None,
        "https://storage..rep.googleapis.com/upload?upload_id=session-123";
        "malformed regional host with empty region"
    )]
    #[test_case(
        None,
        None,
        "https://-storage.googleapis.com/upload?upload_id=session-123";
        "malformed locational host with empty location"
    )]
    #[test_case(
        None,
        None,
        "https://storage.googleapis.com:8443/upload?upload_id=session-123";
        "non-default port on service host"
    )]
    #[test_case(
        None,
        None,
        "https://user:pass@storage.googleapis.com/upload?upload_id=session-123";
        "userinfo in service host URL"
    )]
    #[test_case(
        None,
        None,
        "https://storage.googleapis.com@other.example.com/upload?upload_id=session-123";
        "userinfo before different host"
    )]
    #[test_case(
        None,
        None,
        "ftp://storage.googleapis.com/upload?upload_id=session-123";
        "non-http scheme"
    )]
    #[test_case(
        None,
        None,
        "/upload/storage/v1/b/bucket/o?upload_id=session-123";
        "relative URL"
    )]
    #[test_case(
        None,
        Some("http://127.0.0.1:8080"),
        "http://127.0.0.1:9090/upload?upload_id=session-123";
        "different port on local http endpoint"
    )]
    #[test_case(
        None,
        Some("http://127.0.0.1:8080"),
        "https://storage.googleapis.com/upload?upload_id=session-123";
        "https service host when configured endpoint is http"
    )]
    #[test_case(
        None,
        Some("http://127.0.0.1:8080"),
        "http://192.0.2.1/upload?upload_id=session-123";
        "different host on local http endpoint"
    )]
    #[serial_test::serial]
    async fn http_builder_with_url_rejects_invalid_urls(
        universe_domain: Option<&str>,
        endpoint: Option<&str>,
        url: &str,
    ) -> anyhow::Result<()> {
        let _env = scoped_env::ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
        let client = test_client_with_universe(universe_domain, endpoint).await?;
        let err = client
            .http_builder_with_url(Method::PUT, url, "https://storage.googleapis.com")
            .expect_err("invalid URL should be rejected");
        assert!(err.is_binding(), "{err:?}");
        assert!(
            !err.to_string().contains("session-123"),
            "error should omit query parameters: {err}"
        );
        assert!(
            !err.to_string().contains("user:pass"),
            "error should omit userinfo: {err}"
        );
        Ok(())
    }

    async fn test_client_with_universe(
        universe_domain: Option<&str>,
        endpoint: Option<&str>,
    ) -> anyhow::Result<ReqwestClient> {
        use google_cloud_auth::credentials::{
            CacheableResource, Credentials, CredentialsProvider, EntityTag,
        };
        use google_cloud_auth::errors::CredentialsError;

        #[derive(Debug)]
        struct FixedUniverseCredentials(Option<String>);

        impl CredentialsProvider for FixedUniverseCredentials {
            async fn headers(
                &self,
                _extensions: http::Extensions,
            ) -> std::result::Result<CacheableResource<http::HeaderMap>, CredentialsError>
            {
                Ok(CacheableResource::New {
                    data: http::HeaderMap::new(),
                    entity_tag: EntityTag::default(),
                })
            }

            async fn universe_domain(&self) -> Option<String> {
                self.0.clone()
            }
        }

        let mut config = ClientConfig::default();
        config.universe_domain = universe_domain.map(str::to_string);
        config.endpoint = endpoint.map(str::to_string);
        config.cred = Some(Credentials::from(FixedUniverseCredentials(
            universe_domain.map(str::to_string),
        )));
        Ok(ReqwestClient::new(config, "https://storage.googleapis.com").await?)
    }

    #[tokio::test]
    async fn query() -> anyhow::Result<()> {
        let client = ReqwestClient::new(test_config(), "http://example.com").await?;
        let request = client
            .http_builder(Method::GET, "/some/path")
            .build_for_tests()
            .await?;
        assert!(request.url().query().is_none(), "{request:?}");
        let request = client
            .http_builder(Method::GET, "/some/path")
            .query("a", "b")
            .query("c", 123)
            .build_for_tests()
            .await?;
        assert_eq!(request.url().query(), Some("a=b&c=123"), "{request:?}");
        Ok(())
    }

    #[tokio::test]
    async fn headers() -> anyhow::Result<()> {
        let client = ReqwestClient::new(test_config(), "http://example.com").await?;
        let request = client
            .http_builder(Method::GET, "/some/path")
            .build_for_tests()
            .await?;
        let want = {
            let mut hm = HeaderMap::new();
            hm.insert("host", HeaderValue::from_static("example.com"));
            hm
        };
        assert_eq!(request.headers(), &want, "{request:?}");
        let request = client
            .http_builder(Method::GET, "/some/path")
            .header("x-goog-a", "a")
            .header("x-goog-b", "b")
            .build_for_tests()
            .await?;
        let want = {
            let mut hm = HeaderMap::new();
            hm.insert("x-goog-a", HeaderValue::from_static("a"));
            hm.insert("x-goog-b", HeaderValue::from_static("b"));
            hm.insert("host", HeaderValue::from_static("example.com"));
            hm
        };
        assert_eq!(request.headers(), &want, "{request:?}");
        Ok(())
    }

    #[tokio::test]
    async fn body() -> anyhow::Result<()> {
        let client = ReqwestClient::new(test_config(), "http://example.com").await?;
        let request = client
            .http_builder(Method::POST, "/some/path")
            .build_for_tests()
            .await?;
        assert!(request.body().is_none(), "{request:?}");
        let request = client
            .http_builder(Method::GET, "/some/path")
            .body("hello world")
            .build_for_tests()
            .await?;
        assert_eq!(
            request.body().and_then(|b| b.as_bytes()),
            Some("hello world".as_bytes()),
            "{request:?}"
        );
        Ok(())
    }
}
