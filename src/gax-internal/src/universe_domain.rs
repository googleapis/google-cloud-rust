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

use google_cloud_auth::credentials::Credentials;
use google_cloud_gax::client_builder::{Error, Result};

pub(crate) const DEFAULT_UNIVERSE_DOMAIN: &str = "googleapis.com";
const UNIVERSE_DOMAIN_VAR: &str = "GOOGLE_CLOUD_UNIVERSE_DOMAIN";

pub(crate) async fn resolve(
    universe_domain_client_override: Option<&str>,
    cred: &Credentials,
) -> Result<String> {
    let env_universe = read_env_universe_domain()?;
    let raw_client_universe = env_universe
        .as_deref()
        .or(universe_domain_client_override)
        .unwrap_or(DEFAULT_UNIVERSE_DOMAIN);
    let client_universe = normalize_universe_domain(raw_client_universe).ok_or_else(|| {
        Error::transport(format!("invalid universe domain: {raw_client_universe:?}"))
    })?;

    let cred_universe = cred.try_universe_domain().await.map_err(Error::cred)?;
    if let Some(raw_cred_universe) = cred_universe.as_deref() {
        let cred_universe = normalize_universe_domain(raw_cred_universe).ok_or_else(|| {
            Error::cred(format!(
                "invalid universe domain in credentials: {raw_cred_universe:?}"
            ))
        })?;
        if cred_universe != client_universe {
            return Err(Error::universe_domain_mismatch(
                &client_universe,
                &cred_universe,
            ));
        }
    }

    Ok(client_universe)
}

fn read_env_universe_domain() -> Result<Option<String>> {
    match std::env::var(UNIVERSE_DOMAIN_VAR) {
        Ok(v) if v.is_empty() => Ok(None),
        Ok(v) => Ok(Some(v)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(e @ std::env::VarError::NotUnicode(_)) => Err(Error::transport(e)),
    }
}

const MAX_DNS_LABEL_LEN: usize = 63;
const MAX_DNS_DOMAIN_LEN: usize = 253;

pub(crate) fn is_valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= MAX_DNS_LABEL_LEN
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn normalize_universe_domain(raw: &str) -> Option<String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider};
    use google_cloud_auth::errors::CredentialsError;
    use http::{Extensions, HeaderMap};
    use scoped_env::ScopedEnv;
    use serial_test::serial;
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;
    type AuthResult<T> = std::result::Result<T, CredentialsError>;

    mockall::mock! {
        #[derive(Debug)]
        Credentials {}

        impl CredentialsProvider for Credentials {
            async fn headers(&self, extensions: Extensions) -> AuthResult<CacheableResource<HeaderMap>>;
            async fn universe_domain(&self) -> Option<String>;
        }
    }

    fn mock_credentials(universe_domain: Option<&str>) -> Credentials {
        let mut provider = MockCredentials::new();
        let universe_domain = universe_domain.map(|s| s.to_string());
        provider
            .expect_universe_domain()
            .returning(move || universe_domain.clone());
        Credentials::from(provider)
    }

    #[test_case("googleapis.com", "googleapis.com"; "default")]
    #[test_case("  MY-TPC.COM. \n", "my-tpc.com"; "trimmed lowercased and single trailing dot stripped")]
    #[test_case("123.example.com", "123.example.com"; "leading digit label")]
    #[test_case("localhost", "localhost"; "single label")]
    fn normalize_universe_domain_valid(input: &str, expected: &str) {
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
    fn normalize_universe_domain_invalid(input: &str) {
        assert_eq!(normalize_universe_domain(input), None, "input={input:?}");
    }

    #[test]
    fn normalize_universe_domain_length_boundaries() {
        let label_63 = "a".repeat(MAX_DNS_LABEL_LEN);
        let label_64 = "a".repeat(MAX_DNS_LABEL_LEN + 1);
        let valid_63 = format!("{label_63}.com");
        assert_eq!(
            normalize_universe_domain(&valid_63).as_deref(),
            Some(valid_63.as_str())
        );
        assert_eq!(normalize_universe_domain(&format!("{label_64}.com")), None);

        // 63 + 1 + 63 + 1 + 63 + 1 + 61 = 253 bytes.
        let domain_253 = format!("{label_63}.{label_63}.{label_63}.{}", "a".repeat(61));
        assert_eq!(domain_253.len(), MAX_DNS_DOMAIN_LEN);
        assert_eq!(
            normalize_universe_domain(&domain_253).as_deref(),
            Some(domain_253.as_str())
        );

        // 253-byte domain plus a single trailing DNS root dot (254 raw bytes) is valid.
        let domain_253_dot = format!("{domain_253}.");
        assert_eq!(domain_253_dot.len(), MAX_DNS_DOMAIN_LEN + 1);
        assert_eq!(
            normalize_universe_domain(&domain_253_dot).as_deref(),
            Some(domain_253.as_str())
        );

        // 254-byte domain without a trailing dot exceeds RFC 1035 max length.
        let domain_254 = format!("{label_63}.{label_63}.{label_63}.{}", "a".repeat(62));
        assert_eq!(domain_254.len(), MAX_DNS_DOMAIN_LEN + 1);
        assert_eq!(normalize_universe_domain(&domain_254), None);
    }

    #[tokio::test]
    #[test_case(None, None, None, DEFAULT_UNIVERSE_DOMAIN; "default")]
    #[test_case(Some("universe.com"), None, Some("universe.com"), "universe.com"; "env var only")]
    #[test_case(None, Some("universe.com"), Some("universe.com"), "universe.com"; "client override only")]
    #[test_case(Some("universe.com"), Some("universe.com"), Some("universe.com"), "universe.com"; "all")]
    #[test_case(Some("env.com"), Some("client.com"), Some("env.com"), "env.com"; "env var overrides client override")]
    #[test_case(Some(""), None, None, DEFAULT_UNIVERSE_DOMAIN; "empty env var falls back to default")]
    #[test_case(Some(""), Some("universe.com"), Some("universe.com"), "universe.com"; "empty env var falls back to client override")]
    #[test_case(Some("  UNIVERSE.COM \n"), None, Some("universe.com"), "universe.com"; "env var trimmed and lowercased")]
    #[test_case(None, Some("  My-TPC.Com  "), Some("MY-TPC.COM"), "my-tpc.com"; "client and cred case and whitespace normalized")]
    #[test_case(None, None, Some("  GOOGLEAPIS.COM  "), DEFAULT_UNIVERSE_DOMAIN; "default client matches uppercase cred")]
    #[test_case(None, Some("my-tpc.com."), Some("my-tpc.com"), "my-tpc.com"; "client trailing dot matches cred")]
    #[test_case(None, Some("my-tpc.com"), Some("my-tpc.com."), "my-tpc.com"; "cred trailing dot matches client")]
    #[test_case(Some("  MY-TPC.COM. "), None, Some("my-tpc.com."), "my-tpc.com"; "both trailing dots case and whitespace normalized")]
    #[test_case(None, None, Some("googleapis.com."), DEFAULT_UNIVERSE_DOMAIN; "default client matches cred trailing dot")]
    #[serial]
    async fn universe_domain_resolve_success(
        env_domain: Option<&str>,
        client_override: Option<&str>,
        cred_domain: Option<&str>,
        expected: &str,
    ) -> TestResult {
        let _env = match env_domain {
            Some(domain) => ScopedEnv::set(UNIVERSE_DOMAIN_VAR, domain),
            None => ScopedEnv::remove(UNIVERSE_DOMAIN_VAR),
        };
        let cred = mock_credentials(cred_domain);

        let universe_domain = resolve(client_override, &cred).await?;
        assert_eq!(universe_domain.as_str(), expected, "{universe_domain:?}");

        Ok(())
    }

    #[tokio::test]
    #[test_case(None, None, Some("universe.com"), DEFAULT_UNIVERSE_DOMAIN, "universe.com"; "credentials only")]
    #[test_case(None, Some("test.com"), Some("universe.com"), "test.com", "universe.com"; "client override mismatch")]
    #[test_case(Some("test.com"), None, Some("universe.com"), "test.com", "universe.com"; "env var override mismatch")]
    #[test_case(None, Some("universe.com"), Some(DEFAULT_UNIVERSE_DOMAIN), "universe.com", DEFAULT_UNIVERSE_DOMAIN; "client override only mismatch")]
    #[test_case(Some(""), None, Some("universe.com"), DEFAULT_UNIVERSE_DOMAIN, "universe.com"; "empty env var defaults to GDU and mismatches custom cred")]
    #[test_case(None, Some("TEST.COM."), Some("  UNIVERSE.COM. "), "test.com", "universe.com"; "normalized different domains mismatch")]
    #[serial]
    async fn universe_domain_resolve_failure(
        env_domain: Option<&str>,
        client_override: Option<&str>,
        cred_domain: Option<&str>,
        expected_client: &str,
        expected_cred: &str,
    ) -> TestResult {
        let _env = match env_domain {
            Some(domain) => ScopedEnv::set(UNIVERSE_DOMAIN_VAR, domain),
            None => ScopedEnv::remove(UNIVERSE_DOMAIN_VAR),
        };
        let cred = mock_credentials(cred_domain);

        let err = resolve(client_override, &cred).await.unwrap_err();
        assert!(err.is_universe_domain_mismatch(), "{err:?}");
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("({expected_client})"))
                && msg.contains(&format!("({expected_cred})")),
            "expected normalized domains ({expected_client}) and ({expected_cred}) in error: {msg}"
        );

        Ok(())
    }

    #[tokio::test]
    #[test_case(None, Some(""), Some(""); "both empty")]
    #[test_case(None, Some(""), None; "client override empty")]
    #[test_case(Some(""), Some(""), Some(""); "empty env var falls back to empty client override")]
    #[test_case(Some("   "), None, None; "whitespace env var")]
    #[test_case(Some("   "), Some("universe.com"), Some("universe.com"); "whitespace env var overrides valid client")]
    #[test_case(None, Some("tpc.example/path"), Some("tpc.example/path"); "invalid client override")]
    #[serial]
    async fn universe_domain_resolve_invalid_client_domain(
        env_domain: Option<&str>,
        client_override: Option<&str>,
        cred_domain: Option<&str>,
    ) -> TestResult {
        let _env = match env_domain {
            Some(domain) => ScopedEnv::set(UNIVERSE_DOMAIN_VAR, domain),
            None => ScopedEnv::remove(UNIVERSE_DOMAIN_VAR),
        };
        let cred = mock_credentials(cred_domain);

        let err = resolve(client_override, &cred).await.unwrap_err();
        assert!(err.is_transport(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    #[test_case(""; "empty credential universe")]
    #[test_case("tpc.example/path"; "invalid credential universe")]
    #[serial]
    async fn universe_domain_resolve_invalid_credential_domain(cred_domain: &str) -> TestResult {
        let _env = ScopedEnv::remove(UNIVERSE_DOMAIN_VAR);
        let cred = mock_credentials(Some(cred_domain));

        let err = resolve(None, &cred).await.unwrap_err();
        assert!(err.is_default_credentials(), "{err:?}");

        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn universe_domain_resolve_non_utf8_env_fails_closed() -> TestResult {
        use std::os::unix::ffi::OsStrExt;
        let non_utf8 = std::ffi::OsStr::from_bytes(b"my-tpc.\xff.com");
        let _env = ScopedEnv::set(std::ffi::OsStr::new(UNIVERSE_DOMAIN_VAR), non_utf8);
        let cred = mock_credentials(None);

        let err = resolve(None, &cred).await.unwrap_err();
        assert!(err.is_transport(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    #[test_case(None; "default universe")]
    #[test_case(Some("universe.com"); "custom universe env var")]
    #[serial]
    async fn universe_domain_resolve_credentials_error(env_domain: Option<&str>) -> TestResult {
        #[derive(Debug)]
        struct ErrorUniverseCredentials;

        impl CredentialsProvider for ErrorUniverseCredentials {
            async fn headers(
                &self,
                _extensions: Extensions,
            ) -> AuthResult<CacheableResource<HeaderMap>> {
                unreachable!()
            }

            async fn universe_domain(&self) -> Option<String> {
                None
            }

            async fn try_universe_domain(&self) -> AuthResult<Option<String>> {
                Err(CredentialsError::from_msg(true, "mds unavailable"))
            }
        }

        let _env = match env_domain {
            Some(domain) => ScopedEnv::set(UNIVERSE_DOMAIN_VAR, domain),
            None => ScopedEnv::remove(UNIVERSE_DOMAIN_VAR),
        };
        let cred = Credentials::from(ErrorUniverseCredentials);

        let err = resolve(None, &cred).await.unwrap_err();
        assert!(err.is_default_credentials(), "{err:?}");

        Ok(())
    }

    #[derive(Debug)]
    struct NoUniverseCredentials;

    impl CredentialsProvider for NoUniverseCredentials {
        async fn headers(
            &self,
            _extensions: Extensions,
        ) -> AuthResult<CacheableResource<HeaderMap>> {
            unreachable!()
        }

        async fn try_universe_domain(&self) -> AuthResult<Option<String>> {
            Ok(None)
        }
    }

    #[tokio::test]
    #[test_case(None, None, DEFAULT_UNIVERSE_DOMAIN; "default universe")]
    #[test_case(Some(""), None, DEFAULT_UNIVERSE_DOMAIN; "empty env var defaults to GDU")]
    #[test_case(None, Some("universe.com"), "universe.com"; "custom client override")]
    #[test_case(Some("universe.com"), None, "universe.com"; "custom env var")]
    #[test_case(None, Some("  MY-TPC.COM. "), "my-tpc.com"; "normalized custom client override")]
    #[serial]
    async fn universe_domain_resolve_credentials_none(
        env_domain: Option<&str>,
        client_override: Option<&str>,
        expected: &str,
    ) -> TestResult {
        let _env = match env_domain {
            Some(domain) => ScopedEnv::set(UNIVERSE_DOMAIN_VAR, domain),
            None => ScopedEnv::remove(UNIVERSE_DOMAIN_VAR),
        };
        let cred = Credentials::from(NoUniverseCredentials);

        let universe_domain = resolve(client_override, &cred).await?;
        assert_eq!(universe_domain, expected);

        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn universe_domain_resolve_credentials_none_rejects_empty_override() -> TestResult {
        let _env = ScopedEnv::remove(UNIVERSE_DOMAIN_VAR);
        let cred = Credentials::from(NoUniverseCredentials);

        let err = resolve(Some(""), &cred).await.unwrap_err();
        assert!(err.is_transport(), "{err:?}");

        Ok(())
    }

    #[cfg(feature = "_internal-http-client")]
    #[tokio::test]
    #[serial]
    async fn normalized_universe_domain_consistent_with_host_and_http_validate_url() -> TestResult {
        let _env = ScopedEnv::remove(UNIVERSE_DOMAIN_VAR);
        let default_endpoint = "https://storage.googleapis.com";

        let cred = mock_credentials(Some("my-tpc.com."));
        let resolved = resolve(Some("  MY-TPC.COM. "), &cred).await?;
        assert_eq!(resolved, "my-tpc.com");

        assert_eq!(
            crate::host::header(None, default_endpoint, &resolved)?,
            "storage.my-tpc.com"
        );
        assert_eq!(
            crate::host::header(
                Some("https://private.my-tpc.com"),
                default_endpoint,
                &resolved,
            )?,
            "storage.my-tpc.com"
        );
        assert!(crate::host::is_service_host_in_universe(
            "storage.my-tpc.com",
            default_endpoint,
            &resolved,
        ));
        assert!(!crate::host::is_service_host_in_universe(
            "storage.my-tpc.com.",
            default_endpoint,
            &resolved,
        ));

        let mut config = crate::options::ClientConfig::default();
        config.universe_domain = Some("  MY-TPC.COM. ".to_string());
        config.cred = Some(mock_credentials(Some("my-tpc.com.")));
        let client = crate::http::ReqwestClient::new(config, default_endpoint).await?;

        assert!(
            client
                .validate_url(
                    "https://storage.my-tpc.com/upload/storage/v1/b/b/o?upload_id=1",
                    default_endpoint,
                )
                .is_ok()
        );
        assert!(
            client
                .validate_url(
                    "https://storage.my-tpc.com./upload/storage/v1/b/b/o?upload_id=1",
                    default_endpoint,
                )
                .is_err()
        );

        let mut empty_config = crate::options::ClientConfig::default();
        empty_config.universe_domain = Some(String::new());
        empty_config.cred = Some(mock_credentials(Some("")));
        let err = crate::http::ReqwestClient::new(empty_config, default_endpoint)
            .await
            .unwrap_err();
        assert!(err.is_transport(), "{err:?}");

        Ok(())
    }

    #[cfg(feature = "_internal-grpc-client")]
    #[tokio::test]
    #[serial]
    async fn normalized_universe_domain_consistent_with_grpc_client() -> TestResult {
        let _env = ScopedEnv::remove(UNIVERSE_DOMAIN_VAR);
        let default_endpoint = "https://test.googleapis.com";

        let cred = mock_credentials(Some("my-tpc.com."));
        let resolved = resolve(Some("  MY-TPC.COM. "), &cred).await?;
        assert_eq!(resolved, "my-tpc.com");
        assert_eq!(
            crate::host::origin(None, default_endpoint, &resolved)?,
            "https://test.my-tpc.com"
        );
        assert_eq!(
            crate::host::origin(
                Some("https://private.my-tpc.com"),
                default_endpoint,
                &resolved,
            )?,
            "https://test.my-tpc.com"
        );

        let mut config = crate::options::ClientConfig::default();
        config.universe_domain = Some("  MY-TPC.COM. ".to_string());
        config.cred = Some(mock_credentials(Some("my-tpc.com.")));
        let _client = crate::grpc::Client::new(config, default_endpoint).await?;

        let mut empty_config = crate::options::ClientConfig::default();
        empty_config.universe_domain = Some(String::new());
        empty_config.cred = Some(mock_credentials(Some("")));
        let err = crate::grpc::Client::new(empty_config, default_endpoint)
            .await
            .unwrap_err();
        assert!(err.is_transport(), "{err:?}");

        Ok(())
    }
}
