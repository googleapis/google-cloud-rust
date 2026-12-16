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

use crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN;
use google_cloud_gax::client_builder::Error as BuilderError;
#[cfg(any(test, feature = "_internal-http-client"))]
use google_cloud_gax::error::Error;
use http::Uri;
use std::str::FromStr;

/// Calculate the host header given the endpoint and default endpoint.
///
/// Notably, locational and regional endpoints are detected and used as the
/// host. For VIPs and private networks, we need to use the default host.
#[cfg(any(test, feature = "_internal-http-client"))]
pub(crate) fn header(
    endpoint: Option<&str>,
    default_endpoint: &str,
    universe_domain: &str,
) -> Result<String, HostError> {
    origin_and_header(endpoint, default_endpoint, universe_domain).map(|(_, header)| header)
}

/// Calculate the gRPC authority given the endpoint and default endpoint.
///
/// Notably, locational and regional endpoints are detected and used as the
/// host. For VIPs and private networks, we need to use the default host.
///
/// Tonic consumes the authority as a [http::Uri].
#[cfg(any(test, feature = "_internal-grpc-client"))]
pub(crate) fn origin(
    endpoint: Option<&str>,
    default_endpoint: &str,
    universe_domain: &str,
) -> Result<Uri, HostError> {
    origin_and_header(endpoint, default_endpoint, universe_domain).map(|(origin, _)| origin)
}

/// Returns true if `host` is a valid global, regional, or locational host for
/// the service identified by `default_endpoint` within `universe_domain`.
#[cfg(any(test, feature = "_internal-http-client"))]
pub(crate) fn is_service_host_in_universe(
    host: &str,
    default_endpoint: &str,
    universe_domain: &str,
) -> bool {
    let Ok(default_origin) = Uri::from_str(default_endpoint) else {
        return false;
    };
    let Some(service) = default_origin
        .authority()
        .and_then(|a| service_from_host(a.host()))
    else {
        return false;
    };
    matches!(
        parse_host_in_universe(host, service, universe_domain),
        Some(UniverseHost::Global | UniverseHost::Regional | UniverseHost::Locational)
    )
}

#[derive(Debug, PartialEq, Eq)]
enum UniverseHost {
    /// Global endpoint: `{service}.{universe_domain}`
    Global,
    /// Regional endpoint: `{service}.{region}.rep.{universe_domain}`
    Regional,
    /// Locational endpoint: `{region}-{service}.{universe_domain}`
    Locational,
    /// Another host inside `universe_domain` (for example VPC-SC or PSC).
    Other,
}

fn strip_ascii_suffix<'a>(value: &'a str, suffix: &str) -> Option<&'a str> {
    if suffix.is_empty() {
        return None;
    }
    let split = value.len().checked_sub(suffix.len())?;
    let (prefix, tail) = value.split_at_checked(split)?;
    tail.eq_ignore_ascii_case(suffix).then_some(prefix)
}

fn service_from_host(host: &str) -> Option<&str> {
    strip_ascii_suffix(host, DEFAULT_UNIVERSE_DOMAIN)
        .and_then(|s| s.strip_suffix('.'))
        .filter(|s| !s.is_empty() && !s.contains('.'))
}

fn parse_host_in_universe(
    host: &str,
    service: &str,
    universe_domain: &str,
) -> Option<UniverseHost> {
    let prefix = strip_ascii_suffix(host, universe_domain).and_then(|s| s.strip_suffix('.'))?;

    // Accept any valid DNS label for `{region}` because the universe domain
    // owner controls those subdomains.
    let mut parts = prefix.split('.');
    let kind = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        // Global endpoint: `{service}.{universe_domain}`
        (Some(s), None, None, None) if s.eq_ignore_ascii_case(service) => UniverseHost::Global,
        // Regional endpoint: `{service}.{region}.rep.{universe_domain}`
        (Some(s), Some(region), Some(rep), None)
            if s.eq_ignore_ascii_case(service)
                && rep.eq_ignore_ascii_case("rep")
                && is_valid_dns_label(region) =>
        {
            UniverseHost::Regional
        }
        // Locational endpoint: `{region}-{service}.{universe_domain}`
        (Some(location), None, None, None)
            if strip_ascii_suffix(location, service)
                .and_then(|s| s.strip_suffix('-'))
                .is_some_and(is_valid_dns_label) =>
        {
            UniverseHost::Locational
        }
        _ => UniverseHost::Other,
    };
    Some(kind)
}

fn is_valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn origin_and_header(
    endpoint: Option<&str>,
    default_endpoint: &str,
    universe_domain: &str,
) -> Result<(Uri, String), HostError> {
    let default_origin = Uri::from_str(default_endpoint).map_err(HostError::Uri)?;
    let default_host = default_origin
        .authority()
        .expect("missing authority in default endpoint")
        .host()
        .to_string();
    let scheme = default_origin.scheme().map(|s| s.as_str());

    let Some(service) = service_from_host(&default_host) else {
        // Emulators, endpoint showcase and/or test servers pass localhost and
        // should fallback to use the passed-in service host.
        return Ok((default_origin, default_host));
    };

    let Some(endpoint) = endpoint else {
        // No endpoint provided, use the default service host.
        return service_at_universe(scheme, service, universe_domain);
    };
    let custom_origin = Uri::from_str(endpoint).map_err(HostError::Uri)?;
    let custom_host = custom_origin
        .authority()
        .ok_or_else(|| HostError::MissingAuthority(endpoint.to_string()))?
        .host()
        .to_string();

    let (kind, universe_domain) =
        if let Some(kind) = parse_host_in_universe(&custom_host, service, universe_domain) {
            (kind, universe_domain)
        } else if let Some(kind) =
            parse_host_in_universe(&custom_host, service, DEFAULT_UNIVERSE_DOMAIN)
        {
            (kind, DEFAULT_UNIVERSE_DOMAIN)
        } else {
            // Not a GCP universe domain. Use the endpoint override.
            return Ok((custom_origin, custom_host));
        };
    match kind {
        UniverseHost::Regional | UniverseHost::Locational => Ok((custom_origin, custom_host)),
        // Global endpoints and VPC-SC/PSC fall back to `{service}.{universe_domain}`.
        UniverseHost::Global | UniverseHost::Other => {
            service_at_universe(scheme, service, universe_domain)
        }
    }
}

fn service_at_universe(
    scheme: Option<&str>,
    service: &str,
    universe_domain: &str,
) -> Result<(Uri, String), HostError> {
    let host = format!("{service}.{universe_domain}");
    let origin = if let Some(s) = scheme {
        let o = format!("{s}://{host}");
        Uri::from_str(&o)
    } else {
        Uri::from_str(&host)
    }
    .map_err(HostError::Uri)?;
    Ok((origin, host))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HostError {
    #[error("one of the URIs was invalid {0}")]
    Uri(http::uri::InvalidUri),
    #[error("missing authority in endpoint: {0}")]
    MissingAuthority(String),
}

impl HostError {
    pub fn client_builder(self) -> BuilderError {
        match self {
            Self::Uri(e) => BuilderError::transport(e),
            Self::MissingAuthority(e) => BuilderError::transport(Self::error_message(e)),
        }
    }

    #[cfg(any(test, feature = "_internal-http-client"))]
    pub fn gax(self) -> Error {
        match self {
            Self::Uri(e) => Error::io(e),
            Self::MissingAuthority(e) => Error::io(Self::error_message(e)),
        }
    }

    fn error_message(endpoint: String) -> String {
        format!("missing authority in endpoint: {endpoint}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::universe_domain::DEFAULT_UNIVERSE_DOMAIN;
    use std::error::Error as _;
    use test_case::test_case;

    #[test_case("http://www.googleapis.com", "test.googleapis.com"; "global")]
    #[test_case("http://private.googleapis.com", "test.googleapis.com"; "VPC-SC private")]
    #[test_case("http://PRIVATE.GOOGLEAPIS.COM", "test.googleapis.com"; "VPC-SC private uppercase")]
    #[test_case("http://restricted.googleapis.com", "test.googleapis.com"; "VPC-SC restricted")]
    #[test_case("http://test-my-private-ep.p.googleapis.com", "test.googleapis.com"; "PSC custom endpoint")]
    #[test_case("https://us-central1-test.googleapis.com", "us-central1-test.googleapis.com"; "locational endpoint")]
    #[test_case("https://US-CENTRAL1-TEST.GOOGLEAPIS.COM", "US-CENTRAL1-TEST.GOOGLEAPIS.COM"; "locational endpoint uppercase")]
    #[test_case("https://us-central1-wrong.googleapis.com", "test.googleapis.com"; "locational but with bad service")]
    #[test_case("https://us-central1test.googleapis.com", "test.googleapis.com"; "maybe locational with missing dash")]
    #[test_case("https://-test.googleapis.com", "test.googleapis.com"; "maybe locational with missing location")]
    #[test_case("https://us-central1--test.googleapis.com", "test.googleapis.com"; "locational with invalid trailing hyphen")]
    #[test_case("https://test.us-central1.rep.googleapis.com", "test.us-central1.rep.googleapis.com"; "regional endpoint")]
    #[test_case("https://TEST.US-CENTRAL1.REP.GOOGLEAPIS.COM", "TEST.US-CENTRAL1.REP.GOOGLEAPIS.COM"; "regional endpoint uppercase")]
    #[test_case("https://test..rep.googleapis.com", "test.googleapis.com"; "regional with empty region")]
    #[test_case("https://test.-us.rep.googleapis.com", "test.googleapis.com"; "regional with invalid leading hyphen")]
    #[test_case("https://test.my-universe-domain.com", "test.my-universe-domain.com"; "universe domain")]
    #[test_case("localhost:5678", "localhost"; "emulator")]
    #[test_case("https://localhost:5678", "localhost"; "emulator with scheme")]
    fn header_success(input: &str, want: &str) -> anyhow::Result<()> {
        let got = header(
            Some(input),
            "https://test.googleapis.com",
            DEFAULT_UNIVERSE_DOMAIN,
        )?;
        assert_eq!(got, want, "input={input:?}");
        Ok(())
    }

    #[test_case("https://service.googleapis.com", "service.googleapis.com")]
    #[test_case("http://service.googleapis.com", "service.googleapis.com")]
    #[test_case("https://storage.googleapis.com/", "storage.googleapis.com")]
    #[test_case("http://storage.googleapis.com/", "storage.googleapis.com")]
    #[test_case("test.googleapis.com", "test.googleapis.com")]
    #[test_case("localhost:5678", "localhost"; "emulator")]
    #[test_case("https://localhost:5678", "localhost"; "emulator with scheme")]
    fn header_default(input: &str, want: &str) -> anyhow::Result<()> {
        let got = header(None, input, DEFAULT_UNIVERSE_DOMAIN)?;
        assert_eq!(got, want, "input={input:?}");
        Ok(())
    }

    #[test_case("http://www.my-custom-universe.com", "test.my-custom-universe.com"; "global")]
    #[test_case("https://test.my-custom-universe.com", "test.my-custom-universe.com"; "service endpoint with universe domain") ]
    #[test_case("http://private.my-custom-universe.com", "test.my-custom-universe.com"; "VPC-SC private")]
    #[test_case("http://restricted.my-custom-universe.com", "test.my-custom-universe.com"; "VPC-SC restricted")]
    #[test_case("http://test-my-private-ep.p.my-custom-universe.com", "test.my-custom-universe.com"; "PSC custom endpoint")]
    #[test_case("https://us-central1-test.my-custom-universe.com", "us-central1-test.my-custom-universe.com"; "locational endpoint")]
    #[test_case("https://test.us-central1.rep.my-custom-universe.com", "test.us-central1.rep.my-custom-universe.com"; "regional endpoint")]
    #[test_case("https://www.googleapis.com", "test.googleapis.com"; "Global GDU endpoint with universe domain") ]
    #[test_case("https://private.googleapis.com", "test.googleapis.com"; "VPC-SC private GDU endpoint with universe domain") ]
    #[test_case("https://restricted.googleapis.com", "test.googleapis.com"; "VPC-SC restricted GDU endpoint with universe domain") ]
    #[test_case("https://test.googleapis.com", "test.googleapis.com"; "GDU endpoint with universe domain") ]
    #[test_case("https://us-central1-test.googleapis.com", "us-central1-test.googleapis.com"; "locational GDU endpoint with universe domain") ]
    fn header_universe_domain(input: &str, want: &str) -> anyhow::Result<()> {
        let got = header(
            Some(input),
            "https://test.googleapis.com",
            "my-custom-universe.com",
        )?;
        assert_eq!(got, want, "input={input:?}");
        Ok(())
    }

    #[test_case("http://www.googleapis.com", "https://test.googleapis.com"; "global")]
    #[test_case("http://private.googleapis.com", "https://test.googleapis.com"; "VPC-SC private")]
    #[test_case("http://restricted.googleapis.com", "https://test.googleapis.com"; "VPC-SC restricted")]
    #[test_case("http://test-my-private-ep.p.googleapis.com", "https://test.googleapis.com"; "PSC custom endpoint")]
    #[test_case("https://us-central1-test.googleapis.com", "https://us-central1-test.googleapis.com"; "locational endpoint")]
    #[test_case("https://us-central1-wrong.googleapis.com", "https://test.googleapis.com"; "locational but with bad service")]
    #[test_case("https://us-central1test.googleapis.com", "https://test.googleapis.com"; "maybe locational with missing dash")]
    #[test_case("https://-test.googleapis.com", "https://test.googleapis.com"; "maybe locational with missing location")]
    #[test_case("https://test.us-central1.rep.googleapis.com", "https://test.us-central1.rep.googleapis.com"; "regional endpoint")]
    #[test_case("https://test.my-universe-domain.com", "https://test.my-universe-domain.com"; "universe domain")]
    #[test_case("localhost:5678", "localhost:5678"; "emulator")]
    #[test_case("http://localhost:5678", "http://localhost:5678"; "emulator with scheme")]
    fn origin_success(input: &str, want: &str) -> anyhow::Result<()> {
        let got = origin(
            Some(input),
            "https://test.googleapis.com",
            DEFAULT_UNIVERSE_DOMAIN,
        )?;
        assert_eq!(got, want, "input={input:?}");
        Ok(())
    }

    #[test_case("https://service.googleapis.com", "https://service.googleapis.com")]
    #[test_case("http://service.googleapis.com", "http://service.googleapis.com")]
    #[test_case("https://storage.googleapis.com/", "https://storage.googleapis.com")]
    #[test_case("http://storage.googleapis.com/", "http://storage.googleapis.com")]
    #[test_case("test.googleapis.com", "test.googleapis.com")]
    #[test_case("https://localhost:5678", "https://localhost:5678")]
    #[test_case("http://localhost:5678", "http://localhost:5678")]
    fn origin_default(input: &str, want: &str) -> anyhow::Result<()> {
        let got = origin(None, input, DEFAULT_UNIVERSE_DOMAIN)?;
        assert_eq!(got, want, "input={input:?}");
        Ok(())
    }

    #[test_case("http://www.my-custom-universe.com", "https://test.my-custom-universe.com"; "global")]
    #[test_case("http://private.my-custom-universe.com", "https://test.my-custom-universe.com"; "VPC-SC private")]
    #[test_case("http://restricted.my-custom-universe.com", "https://test.my-custom-universe.com"; "VPC-SC restricted")]
    #[test_case("http://test-my-private-ep.p.my-custom-universe.com", "https://test.my-custom-universe.com"; "PSC custom endpoint")]
    #[test_case("https://us-central1-test.my-custom-universe.com", "https://us-central1-test.my-custom-universe.com"; "locational endpoint")]
    #[test_case("https://test.us-central1.rep.my-custom-universe.com", "https://test.us-central1.rep.my-custom-universe.com"; "regional endpoint")]
    fn origin_universe_domain(input: &str, want: &str) -> anyhow::Result<()> {
        let got = origin(
            Some(input),
            "https://test.googleapis.com",
            "my-custom-universe.com",
        )?;
        assert_eq!(got, want, "input={input:?}");
        Ok(())
    }

    #[test]
    fn errors() {
        let got = origin_and_header(
            Some("https:///a/b/c"),
            "https://test.googleapis.com",
            DEFAULT_UNIVERSE_DOMAIN,
        );
        assert!(matches!(got, Err(HostError::Uri(_))), "{got:?}");
        let got = origin_and_header(
            Some("/a/b/c"),
            "https://test.googleapis.com",
            DEFAULT_UNIVERSE_DOMAIN,
        );
        assert!(
            matches!(got, Err(HostError::MissingAuthority(ref e)) if e == "/a/b/c"),
            "{got:?}"
        );
        let got = origin_and_header(None, "https:///", DEFAULT_UNIVERSE_DOMAIN);
        assert!(matches!(got, Err(HostError::Uri(_))), "{got:?}");
    }

    #[test]
    fn uri_as_builder() {
        let p = Uri::from_str("https:///a/b/c").unwrap_err();
        let got = HostError::Uri(p).client_builder();
        assert!(got.is_transport(), "{got:?}");
        let source = got.source();
        assert!(
            source
                .and_then(|e| e.downcast_ref::<http::uri::InvalidUri>())
                .is_some(),
            "{got:?}"
        );
    }

    #[test]
    fn uri_as_gax() {
        let p = Uri::from_str("https:///a/b/c").unwrap_err();
        let got = HostError::Uri(p).gax();
        assert!(got.is_io(), "{got:?}");
        let source = got.source();
        assert!(
            source
                .and_then(|e| e.downcast_ref::<http::uri::InvalidUri>())
                .is_some(),
            "{got:?}"
        );
    }

    #[test]
    fn missing_authority_as_builder() {
        let got = HostError::MissingAuthority("a".to_string()).client_builder();
        assert!(got.is_transport(), "{got:?}");
        let source = got.source();
        assert!(source.is_some(), "{got:?}");
    }

    #[test]
    fn missing_authority_as_gax() {
        let got = HostError::MissingAuthority("a".to_string()).gax();
        assert!(got.is_io(), "{got:?}");
        let source = got.source();
        assert!(source.is_some(), "{got:?}");
    }

    #[test_case("storage.googleapis.com", "https://storage.googleapis.com", "googleapis.com", true; "global GDU")]
    #[test_case("STORAGE.MY-UNIVERSE.COM", "https://storage.googleapis.com", "My-Universe.COM", true; "case insensitive custom universe")]
    #[test_case("storage.us-central1.rep.my-universe.com", "https://storage.googleapis.com", "my-universe.com", true; "regional custom universe")]
    #[test_case("us-central1-storage.my-universe.com", "https://storage.googleapis.com", "my-universe.com", true; "locational custom universe")]
    #[test_case("storage.googleapis.com", "https://storage.googleapis.com", "my-universe.com", false; "cross-universe GDU rejected")]
    #[test_case("other.googleapis.com", "https://storage.googleapis.com", "googleapis.com", false; "other service rejected")]
    #[test_case("a.storage.googleapis.com", "https://storage.googleapis.com", "googleapis.com", false; "extra subdomain rejected")]
    #[test_case("storage.googleapis.com.", "https://storage.googleapis.com", "googleapis.com", false; "trailing dot rejected")]
    #[test_case("storage..rep.googleapis.com", "https://storage.googleapis.com", "googleapis.com", false; "empty region rejected")]
    #[test_case("storage.-us.rep.googleapis.com", "https://storage.googleapis.com", "googleapis.com", false; "leading hyphen region rejected")]
    #[test_case("-storage.googleapis.com", "https://storage.googleapis.com", "googleapis.com", false; "empty location rejected")]
    #[test_case("us-central1--storage.googleapis.com", "https://storage.googleapis.com", "googleapis.com", false; "trailing hyphen location rejected")]
    #[test_case("storage.", "https://storage.googleapis.com", "", false; "empty universe domain rejected")]
    #[test_case("localhost", "http://localhost:8080", "googleapis.com", false; "non-googleapis default endpoint rejected")]
    #[test_case("storage.googleapis.com", "not a uri", "googleapis.com", false; "unparsable default endpoint rejected")]
    #[test_case("storage.googleapis.com", "/relative/path", "googleapis.com", false; "default endpoint without authority rejected")]
    #[test_case("storage.googleapis.com", "https://.googleapis.com", "googleapis.com", false; "empty service in default endpoint rejected")]
    #[test_case("a.b.googleapis.com", "https://a.b.googleapis.com", "googleapis.com", false; "multi-label service in default endpoint rejected")]
    fn service_host_in_universe(
        host: &str,
        default_endpoint: &str,
        universe_domain: &str,
        want: bool,
    ) {
        assert_eq!(
            is_service_host_in_universe(host, default_endpoint, universe_domain),
            want,
            "host={host}, default_endpoint={default_endpoint}, universe_domain={universe_domain}"
        );
    }
}
