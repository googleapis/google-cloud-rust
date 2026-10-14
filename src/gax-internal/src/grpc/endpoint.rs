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

//! Resolves the endpoint of a gRPC client from its configuration.

use super::TracingAttributes;
use crate::options::InstrumentationClientInfo;
use crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN;
use google_cloud_gax::client_builder::{Error as BuilderError, Result as ClientBuilderResult};
use http::Uri;

/// A gRPC endpoint resolved from the client configuration.
#[derive(Debug)]
pub(crate) struct ResolvedEndpoint {
    /// The URI to connect to.
    pub(crate) target: Uri,
    /// The URI that provides the request authority, see [`crate::host::origin`].
    pub(crate) origin: Uri,
    /// Whether `target` uses HTTPS.
    pub(crate) use_tls: bool,
    /// The host of `target`.
    pub(crate) host: String,
    /// The port of `target`, or the default port for its scheme.
    pub(crate) port: Option<u16>,
    /// The host of the default endpoint, used as `url.domain` in tracing spans.
    url_domain: String,
}

/// Resolves the endpoint of a gRPC client.
///
/// The connection target and the request authority are resolved
/// independently. VIP and private-network overrides are used as connection
/// targets, while requests use the default service authority.
///
/// When there is no `endpoint` override, `universe_domain` is substituted
/// into `default_endpoint` to get the target. The universe domain also
/// selects the request authority for Google Cloud endpoints.
pub(crate) fn resolve_endpoint(
    endpoint: Option<&str>,
    default_endpoint: &str,
    universe_domain: &str,
) -> ClientBuilderResult<ResolvedEndpoint> {
    // Resolve the origin first, as both clients did before, so its errors win.
    let origin = crate::host::origin(endpoint, default_endpoint, universe_domain)
        .map_err(|e| e.client_builder())?;
    let target = endpoint
        .map(str::to_string)
        .unwrap_or_else(|| default_endpoint.replace(DEFAULT_UNIVERSE_DOMAIN, universe_domain))
        .parse::<Uri>()
        .map_err(BuilderError::transport)?;
    let use_tls = target.scheme() == Some(&http::uri::Scheme::HTTPS);
    let host = target.host().unwrap_or_default().to_string();
    let port = target.port_u16().or_else(|| match target.scheme_str() {
        Some("https") => Some(443),
        Some("http") => Some(80),
        _ => None,
    });
    let url_domain = default_endpoint
        .parse::<Uri>()
        .map_err(BuilderError::transport)?
        .host()
        .unwrap_or_default()
        .to_string();
    Ok(ResolvedEndpoint {
        target,
        origin,
        use_tls,
        host,
        port,
        url_domain,
    })
}

impl ResolvedEndpoint {
    /// Returns the tracing attributes for requests sent to this endpoint.
    pub(crate) fn tracing_attributes(
        &self,
        instrumentation: Option<&'static InstrumentationClientInfo>,
    ) -> TracingAttributes {
        TracingAttributes {
            server_address: self.host.clone(),
            server_port: self.port.map(i64::from),
            url_domain: self.url_domain.clone(),
            instrumentation,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use test_case::test_case;

    const DEFAULT_ENDPOINT: &str = "https://test.googleapis.com";

    #[test_case(None, DEFAULT_UNIVERSE_DOMAIN, "https://test.googleapis.com/", "test.googleapis.com", true, "test.googleapis.com", Some(443); "default GDU")]
    #[test_case(None, "my-custom-universe.com", "https://test.my-custom-universe.com/", "test.my-custom-universe.com", true, "test.my-custom-universe.com", Some(443); "default custom universe domain")]
    #[test_case(Some("https://test.googleapis.com/"), DEFAULT_UNIVERSE_DOMAIN, "https://test.googleapis.com/", "test.googleapis.com", true, "test.googleapis.com", Some(443); "GDU override")]
    #[test_case(Some("https://test.googleapis.com:8443"), DEFAULT_UNIVERSE_DOMAIN, "https://test.googleapis.com:8443/", "test.googleapis.com", true, "test.googleapis.com", Some(8443); "explicit HTTPS port")]
    #[test_case(Some("https://another-custom-universe.com/"), "my-custom-universe.com", "https://another-custom-universe.com/", "another-custom-universe.com", true, "another-custom-universe.com", Some(443); "custom endpoint override with universe domain")]
    #[test_case(Some("https://test.us-central1.rep.googleapis.com/"), "my-custom-universe.com", "https://test.us-central1.rep.googleapis.com/", "test.us-central1.rep.googleapis.com", true, "test.us-central1.rep.googleapis.com", Some(443); "regional endpoint with universe domain")]
    #[test_case(Some("http://www.my-custom-universe.com/"), "my-custom-universe.com", "http://www.my-custom-universe.com/", "test.my-custom-universe.com", false, "www.my-custom-universe.com", Some(80); "global custom universe")]
    #[test_case(Some("http://private.my-custom-universe.com/"), "my-custom-universe.com", "http://private.my-custom-universe.com/", "test.my-custom-universe.com", false, "private.my-custom-universe.com", Some(80); "VPC-SC private custom universe")]
    #[test_case(Some("http://restricted.my-custom-universe.com/"), "my-custom-universe.com", "http://restricted.my-custom-universe.com/", "test.my-custom-universe.com", false, "restricted.my-custom-universe.com", Some(80); "VPC-SC restricted custom universe")]
    #[test_case(Some("http://test-my-private-ep.p.my-custom-universe.com/"), "my-custom-universe.com", "http://test-my-private-ep.p.my-custom-universe.com/", "test.my-custom-universe.com", false, "test-my-private-ep.p.my-custom-universe.com", Some(80); "PSC custom endpoint custom universe")]
    #[test_case(Some("https://us-central1-test.my-custom-universe.com/"), "my-custom-universe.com", "https://us-central1-test.my-custom-universe.com/", "us-central1-test.my-custom-universe.com", true, "us-central1-test.my-custom-universe.com", Some(443); "locational custom universe")]
    #[test_case(Some("https://us-central1-test.googleapis.com/"), "my-custom-universe.com", "https://us-central1-test.googleapis.com/", "us-central1-test.googleapis.com", true, "us-central1-test.googleapis.com", Some(443); "locational endpoint with universe domain")]
    #[test_case(Some("https://us-central1-test.googleapis.com/"), DEFAULT_UNIVERSE_DOMAIN, "https://us-central1-test.googleapis.com/", "us-central1-test.googleapis.com", true, "us-central1-test.googleapis.com", Some(443); "locational GDU")]
    #[test_case(Some("https://test.us-central1.rep.my-custom-universe.com/"), "my-custom-universe.com", "https://test.us-central1.rep.my-custom-universe.com/", "test.us-central1.rep.my-custom-universe.com", true, "test.us-central1.rep.my-custom-universe.com", Some(443); "regional custom universe")]
    #[test_case(Some("https://test.us-central1.rep.googleapis.com/"), DEFAULT_UNIVERSE_DOMAIN, "https://test.us-central1.rep.googleapis.com/", "test.us-central1.rep.googleapis.com", true, "test.us-central1.rep.googleapis.com", Some(443); "regional GDU")]
    #[test_case(Some("https://private.googleapis.com"), DEFAULT_UNIVERSE_DOMAIN, "https://private.googleapis.com/", "test.googleapis.com", true, "private.googleapis.com", Some(443); "VPC-SC private GDU")]
    #[test_case(Some("http://localhost:8080"), DEFAULT_UNIVERSE_DOMAIN, "http://localhost:8080/", "localhost:8080", false, "localhost", Some(8080); "emulator")]
    #[test_case(Some("http://[::1]:8080"), DEFAULT_UNIVERSE_DOMAIN, "http://[::1]:8080/", "[::1]:8080", false, "[::1]", Some(8080); "IPv6 emulator")]
    #[test_case(Some("example.com"), DEFAULT_UNIVERSE_DOMAIN, "example.com", "example.com", false, "example.com", None; "schemeless without port")]
    fn resolve_endpoint_cases(
        endpoint: Option<&str>,
        universe_domain: &str,
        want_target: &str,
        want_authority: &str,
        want_tls: bool,
        want_host: &str,
        want_port: Option<u16>,
    ) -> anyhow::Result<()> {
        // Act
        let got = resolve_endpoint(endpoint, DEFAULT_ENDPOINT, universe_domain)?;

        // Assert
        assert_eq!(got.target.to_string(), want_target);
        let authority = got.origin.authority().map(|a| a.as_str());
        assert_eq!(authority, Some(want_authority));
        assert_eq!(got.use_tls, want_tls);
        assert_eq!(got.host, want_host);
        assert_eq!(got.port, want_port);
        Ok(())
    }

    #[test_case("https://bad host", DEFAULT_ENDPOINT; "invalid URI")]
    #[test_case("/no/authority", DEFAULT_ENDPOINT; "missing authority")]
    #[test_case("https://bad host", "http://localhost:1234"; "invalid target URI with non-Google default")]
    fn resolve_endpoint_errors(endpoint: &str, default_endpoint: &str) {
        // Act
        let err = resolve_endpoint(Some(endpoint), default_endpoint, DEFAULT_UNIVERSE_DOMAIN)
            .expect_err("the endpoint should be rejected");

        // Assert
        assert!(err.is_transport(), "{err:?}");
    }

    #[test_case(None, DEFAULT_UNIVERSE_DOMAIN, true, "test.googleapis.com", Some(443); "default HTTPS with instrumentation")]
    #[test_case(None, "my-custom-universe.com", false, "test.my-custom-universe.com", Some(443); "universe domain without instrumentation")]
    #[test_case(Some("http://localhost:8080"), DEFAULT_UNIVERSE_DOMAIN, false, "localhost", Some(8080); "override with custom port")]
    #[test_case(Some("example.com"), DEFAULT_UNIVERSE_DOMAIN, true, "example.com", None; "missing port")]
    fn tracing_attributes_cases(
        endpoint: Option<&str>,
        universe_domain: &str,
        with_instrumentation: bool,
        want_address: &str,
        want_port: Option<i64>,
    ) -> anyhow::Result<()> {
        // Arrange
        static TEST_INFO: InstrumentationClientInfo = InstrumentationClientInfo {
            service_name: "test",
            client_version: "1.0.0",
            client_artifact: "google-cloud-test",
            default_host: "test.googleapis.com",
        };
        let instrumentation = with_instrumentation.then_some(&TEST_INFO);
        let resolved = resolve_endpoint(endpoint, DEFAULT_ENDPOINT, universe_domain)?;

        // Act
        let got = resolved.tracing_attributes(instrumentation);

        // Assert
        assert_eq!(got.server_address, want_address);
        assert_eq!(got.server_port, want_port);
        assert_eq!(got.url_domain, "test.googleapis.com");
        assert_eq!(got.instrumentation, instrumentation);
        Ok(())
    }
}
