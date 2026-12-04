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

use crate::Result;
use crate::constants::DEFAULT_UNIVERSE_DOMAIN;
use crate::credentials::Credentials;

/// Returns `true` if the given universe domain is the Default Google Universe (GDU).
///
/// This serves as a feature gate for capabilities that are only supported in the GDU
/// (e.g., `googleapis.com`). For example, Regional Access Boundaries should be disabled,
/// and User Account credentials should return an error when running outside the GDU.
pub(crate) fn is_default_universe_domain(universe_domain: Option<&str>) -> bool {
    match universe_domain {
        Some(ud) => ud == DEFAULT_UNIVERSE_DOMAIN,
        None => true,
    }
}

/// Resolves the effective universe domain for a credential, defaulting to
/// [`DEFAULT_UNIVERSE_DOMAIN`] when none is configured and propagating lookup errors.
pub(crate) async fn resolve(cred: &Credentials) -> Result<String> {
    let cred_universe = cred.try_universe_domain().await?;
    Ok(cred_universe.unwrap_or_else(|| DEFAULT_UNIVERSE_DOMAIN.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::{CacheableResource, CredentialsProvider};
    use crate::errors::CredentialsError;
    use http::{Extensions, HeaderMap};
    use test_case::test_case;

    #[test_case(None, true)]
    #[test_case(Some(DEFAULT_UNIVERSE_DOMAIN), true)]
    #[test_case(Some("some-universe-domain.com"), false)]
    fn test_is_default_universe_domain(universe_domain: Option<&str>, expected: bool) {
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
    async fn test_resolve_custom() -> anyhow::Result<()> {
        let mut mock = crate::credentials::tests::MockCredentials::new();
        mock.expect_universe_domain()
            .return_once(|| Some("my-custom-universe.com".to_string()));
        let creds = Credentials::from(mock);
        assert_eq!(resolve(&creds).await?, "my-custom-universe.com");
        Ok(())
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
