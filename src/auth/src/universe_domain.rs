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

use crate::build_errors::Error as BuilderError;
use crate::constants::DEFAULT_UNIVERSE_DOMAIN;
use crate::credentials::Credentials;
use crate::errors::CredentialsError;
use crate::{BuildResult, Result};

const MAX_DNS_LABEL_LEN: usize = 63;
const MAX_DNS_DOMAIN_LEN: usize = 253;

fn is_valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= MAX_DNS_LABEL_LEN
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Normalizes and validates a universe domain string.
///
/// Trims surrounding whitespace, strips at most one trailing DNS root dot,
/// validates RFC 1035 / RFC 1123 hostname labels (each 1..=63 bytes, total
/// length <= 253 bytes), and ASCII-lowercases the result.
pub(crate) fn normalize_universe_domain(raw: &str) -> Option<String> {
    let domain = raw.trim();
    let domain = domain.strip_suffix('.').unwrap_or(domain);
    if domain.is_empty()
        || domain.len() > MAX_DNS_DOMAIN_LEN
        || !domain.split('.').all(is_valid_dns_label)
    {
        return None;
    }
    Some(domain.to_ascii_lowercase())
}

/// Parses and normalizes a universe domain during credential building.
pub(crate) fn parse_universe_domain(raw: &str) -> BuildResult<String> {
    normalize_universe_domain(raw)
        .ok_or_else(|| BuilderError::parsing(format!("invalid universe domain: {raw:?}")))
}

/// Returns `true` if the given universe domain is the default universe (`googleapis.com`).
///
/// This serves as a feature gate for capabilities that are only supported in the default
/// universe (e.g., `googleapis.com`). For example, Regional Access Boundaries should be disabled,
/// and User Account credentials should return an error when running outside the default universe.
pub(crate) fn is_default_universe_domain(universe_domain: &str) -> bool {
    normalize_universe_domain(universe_domain).as_deref() == Some(DEFAULT_UNIVERSE_DOMAIN)
}

/// Resolves the effective universe domain for a credential, defaulting to
/// [`DEFAULT_UNIVERSE_DOMAIN`] when none is configured and propagating lookup errors.
pub(crate) async fn resolve(cred: &Credentials) -> Result<String> {
    match cred.try_universe_domain().await? {
        Some(raw) => normalize_universe_domain(&raw).ok_or_else(|| {
            CredentialsError::from_msg(
                false,
                format!("invalid universe domain in credentials: {raw:?}"),
            )
        }),
        None => Ok(DEFAULT_UNIVERSE_DOMAIN.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::{CacheableResource, CredentialsProvider};
    use crate::errors::CredentialsError;
    use http::{Extensions, HeaderMap};
    use test_case::test_case;

    #[test_case("googleapis.com", "googleapis.com"; "default")]
    #[test_case("  MY-TPC.COM. \n", "my-tpc.com"; "trimmed lowercased and single trailing dot stripped")]
    #[test_case("123.example.com", "123.example.com"; "leading digit label")]
    #[test_case("localhost", "localhost"; "single label")]
    fn test_normalize_universe_domain_valid(input: &str, expected: &str) {
        assert_eq!(normalize_universe_domain(input).as_deref(), Some(expected));
    }

    #[test_case(""; "empty")]
    #[test_case("   "; "whitespace only")]
    #[test_case("."; "single dot")]
    #[test_case(".."; "double dot")]
    #[test_case("my-tpc.com.."; "double trailing dot")]
    #[test_case(".my-tpc.com"; "leading dot")]
    #[test_case("my..tpc.com"; "empty inner label")]
    #[test_case("my tpc.com"; "internal whitespace")]
    #[test_case("-bad.com"; "leading hyphen")]
    #[test_case("bad-.com"; "trailing hyphen")]
    #[test_case("[::1]"; "ipv6 literal")]
    #[test_case("my_tpc.com"; "underscore")]
    #[test_case("tpc.example@evil.com"; "userinfo delimiter")]
    #[test_case("tpc.example/path"; "path delimiter")]
    #[test_case("tpc.example:443"; "port delimiter")]
    #[test_case("tpc.example?a=b"; "query delimiter")]
    #[test_case("tpc.example#frag"; "fragment delimiter")]
    #[test_case("my-tpc.com\r\nX-Evil: 1"; "crlf injection")]
    #[test_case("münchen.com"; "non-ascii")]
    fn test_normalize_universe_domain_invalid(input: &str) {
        assert_eq!(normalize_universe_domain(input), None, "input={input:?}");
    }

    #[test]
    fn test_normalize_universe_domain_length_boundaries() {
        let label_63 = "a".repeat(MAX_DNS_LABEL_LEN);
        let label_64 = "a".repeat(MAX_DNS_LABEL_LEN + 1);
        let valid_63 = format!("{label_63}.com");
        assert_eq!(
            normalize_universe_domain(&valid_63).as_deref(),
            Some(valid_63.as_str())
        );
        assert_eq!(normalize_universe_domain(&format!("{label_64}.com")), None);

        let domain_253 = format!("{label_63}.{label_63}.{label_63}.{}", "a".repeat(61));
        assert_eq!(domain_253.len(), MAX_DNS_DOMAIN_LEN);
        assert_eq!(
            normalize_universe_domain(&domain_253).as_deref(),
            Some(domain_253.as_str())
        );

        let domain_253_dot = format!("{domain_253}.");
        assert_eq!(
            normalize_universe_domain(&domain_253_dot).as_deref(),
            Some(domain_253.as_str())
        );

        let domain_254 = format!("{label_63}.{label_63}.{label_63}.{}", "a".repeat(62));
        assert_eq!(domain_254.len(), MAX_DNS_DOMAIN_LEN + 1);
        assert_eq!(normalize_universe_domain(&domain_254), None);
    }

    #[test_case(DEFAULT_UNIVERSE_DOMAIN, true; "exact default")]
    #[test_case("GOOGLEAPIS.COM", true; "uppercase default")]
    #[test_case("  googleapis.com. \n", true; "trimmed trailing dot default")]
    #[test_case("some-universe-domain.com", false; "custom universe")]
    #[test_case("", false; "empty rejected")]
    #[test_case("   ", false; "whitespace rejected")]
    #[test_case("googleapis.com..", false; "double dot rejected")]
    #[test_case("googleapis.com/evil", false; "path delimiter rejected")]
    fn test_is_default_universe_domain(universe_domain: &str, expected: bool) {
        assert_eq!(is_default_universe_domain(universe_domain), expected);
    }

    #[tokio::test]
    async fn test_resolve_default() -> anyhow::Result<()> {
        let mut mock = crate::credentials::tests::MockCredentials::new();
        mock.expect_universe_domain().return_once(|| None);
        let creds = Credentials::from(mock);
        assert_eq!(resolve(&creds).await?, DEFAULT_UNIVERSE_DOMAIN);
        Ok(())
    }

    #[tokio::test]
    #[test_case("my-custom-universe.com", "my-custom-universe.com"; "canonical custom")]
    #[test_case("  MY-CUSTOM-UNIVERSE.COM. \n", "my-custom-universe.com"; "normalized custom")]
    async fn test_resolve_custom(raw: &str, expected: &str) -> anyhow::Result<()> {
        let raw = raw.to_string();
        let mut mock = crate::credentials::tests::MockCredentials::new();
        mock.expect_universe_domain().return_once(move || Some(raw));
        let creds = Credentials::from(mock);
        assert_eq!(resolve(&creds).await?, expected);
        Ok(())
    }

    #[tokio::test]
    #[test_case(""; "empty")]
    #[test_case("   "; "whitespace")]
    #[test_case("my-tpc.com/evil"; "malformed")]
    async fn test_resolve_invalid_domain_fails_closed(raw: &str) {
        let raw = raw.to_string();
        let mut mock = crate::credentials::tests::MockCredentials::new();
        mock.expect_universe_domain().return_once(move || Some(raw));
        let creds = Credentials::from(mock);
        let err = resolve(&creds).await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
    }

    #[tokio::test]
    async fn test_resolve_error() {
        #[derive(Debug)]
        struct ErrorCredentials;

        impl CredentialsProvider for ErrorCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> Result<CacheableResource<HeaderMap>> {
                unreachable!()
            }

            async fn try_universe_domain(&self) -> Result<Option<String>> {
                Err(CredentialsError::from_msg(true, "mds unavailable"))
            }
        }

        let creds = Credentials::from(ErrorCredentials);
        let err = resolve(&creds).await.unwrap_err();
        assert!(err.is_transient(), "{err:?}");
    }
}
