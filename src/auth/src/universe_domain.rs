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

use crate::constants::DEFAULT_UNIVERSE_DOMAIN;
use crate::credentials::Credentials;
use crate::{Result, errors};

fn is_valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn validate_universe_domain(raw: &str) -> Option<&str> {
    let trimmed = raw.trim_matches([' ', '\t', '\r', '\n']);
    let stripped = trimmed.strip_suffix('.').unwrap_or(trimmed);
    let (_, last_label) = stripped.rsplit_once('.')?;
    if last_label.bytes().all(|b| b.is_ascii_digit())
        || !stripped.split('.').all(is_valid_dns_label)
    {
        return None;
    }
    Some(stripped)
}

/// Returns `true` if the given universe domain is the default universe (`googleapis.com`).
///
/// This serves as a feature gate for capabilities that are only supported in the default
/// universe (e.g., `googleapis.com`). For example, Regional Access Boundaries should be disabled,
/// and User Account credentials should return an error when running outside the default universe.
pub(crate) fn is_default_universe_domain(universe_domain: &str) -> bool {
    validate_universe_domain(universe_domain)
        .is_some_and(|ud| ud.eq_ignore_ascii_case(DEFAULT_UNIVERSE_DOMAIN))
}

/// Resolves the effective universe domain for a credential, defaulting to
/// [`DEFAULT_UNIVERSE_DOMAIN`] when none is configured and propagating lookup errors.
pub(crate) async fn resolve(cred: &Credentials) -> Result<String> {
    let cred_universe = cred.try_universe_domain().await?;
    match cred_universe.as_deref() {
        Some(raw) => validate_universe_domain(raw)
            .map(str::to_ascii_lowercase)
            .ok_or_else(|| errors::non_retryable_from_str("invalid universe domain")),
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

    #[test_case(DEFAULT_UNIVERSE_DOMAIN, true; "default")]
    #[test_case("  GoogleApis.COM.  ", true; "whitespace uppercase and trailing dot")]
    #[test_case("googleapis.com..", false; "invalid domain")]
    #[test_case("some-universe-domain.com", false; "custom universe")]
    fn test_is_default_universe_domain(universe_domain: &str, expected: bool) {
        assert_eq!(is_default_universe_domain(universe_domain), expected);
    }

    #[test_case(""; "empty")]
    #[test_case("   "; "ascii whitespace")]
    #[test_case("\u{00a0}googleapis.com"; "unicode whitespace")]
    #[test_case("\x0cgoogleapis.com"; "form feed")]
    #[test_case("localhost."; "single label")]
    #[test_case("127.0.0.1"; "all-numeric final label")]
    #[test_case(".googleapis.com"; "leading dot")]
    #[test_case("example..com"; "empty interior label")]
    #[test_case("googleapis.com.."; "double trailing dot")]
    #[test_case("googleapis.com ."; "space before trailing dot")]
    #[test_case("-example.com"; "leading hyphen")]
    #[test_case("example.com-"; "trailing hyphen")]
    #[test_case("example.com/path"; "invalid character")]
    #[test_case("my-\u{00fc}.com"; "non-ascii")]
    fn test_validate_universe_domain_invalid(input: &str) {
        assert_eq!(validate_universe_domain(input), None);
    }

    #[tokio::test]
    async fn test_resolve_default() -> anyhow::Result<()> {
        let mut mock = crate::credentials::tests::MockCredentials::new();
        mock.expect_universe_domain().return_once(|| None);
        let creds = Credentials::from(mock);
        assert_eq!(resolve(&creds).await?, DEFAULT_UNIVERSE_DOMAIN);
        Ok(())
    }

    #[test_case("my-custom-universe.com", "my-custom-universe.com"; "already normalized")]
    #[test_case("  MY-CUSTOM-UNIVERSE.COM.  ", "my-custom-universe.com"; "trimmed lowercased and dot stripped")]
    #[test_case("\tMY-UNIVERSE.1A\r\n", "my-universe.1a"; "tab crlf and alphanumeric final label")]
    #[tokio::test]
    async fn test_resolve_custom(input: &str, expected: &str) -> anyhow::Result<()> {
        let mut mock = crate::credentials::tests::MockCredentials::new();
        let input = input.to_string();
        mock.expect_universe_domain()
            .return_once(move || Some(input));
        let creds = Credentials::from(mock);
        assert_eq!(resolve(&creds).await?, expected);
        Ok(())
    }

    #[test_case(""; "empty")]
    #[test_case("example.com/path"; "invalid syntax")]
    #[tokio::test]
    async fn test_resolve_invalid(input: &str) {
        use std::error::Error as _;

        let mut mock = crate::credentials::tests::MockCredentials::new();
        let input = input.to_string();
        mock.expect_universe_domain()
            .return_once(move || Some(input));
        let creds = Credentials::from(mock);
        let err = resolve(&creds).await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(err.source().is_none(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "invalid universe domain and future attempts will not succeed"
        );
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
