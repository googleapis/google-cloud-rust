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

#[cfg(test)]
mod tests {
    use google_cloud_auth::credentials::service_account::Builder as ServiceAccount;
    use google_cloud_auth::signer::{Result as SignResult, Signer, SigningProvider};
    use google_cloud_storage::builder::storage::{PostPolicyV4Builder, SignedUrlBuilder};
    use scoped_env::ScopedEnv;
    use serial_test::serial;

    type TestResult = anyhow::Result<()>;

    /// Custom signer inheriting the default `universe_domain() -> Ok(None)`.
    #[derive(Debug)]
    struct NoUniverseSigner;

    impl SigningProvider for NoUniverseSigner {
        async fn client_email(&self) -> SignResult<String> {
            Ok("test@example.com".to_string())
        }

        async fn sign(&self, _content: &[u8]) -> SignResult<bytes::Bytes> {
            Ok(bytes::Bytes::from_static(b"test-signature"))
        }
    }

    fn test_service_account_signer(universe_domain: Option<&str>) -> anyhow::Result<Signer> {
        let service_account_key: serde_json::Value = serde_json::from_slice(include_bytes!(
            "../src/storage/conformance/test_service_account.not-a-test.json"
        ))?;
        let mut builder = ServiceAccount::new(service_account_key);
        if let Some(domain) = universe_domain {
            builder = builder.with_universe_domain(domain);
        }
        Ok(builder.build_signer()?)
    }

    #[tokio::test]
    #[serial]
    async fn signed_url_ignores_universe_domain_env_var() -> TestResult {
        let _env = ScopedEnv::set("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "env-universe.com");
        for (signer, builder_universe, expected_prefix) in [
            (
                test_service_account_signer(None)?,
                None,
                "https://storage.googleapis.com/test-bucket/test-object?",
            ),
            (
                test_service_account_signer(Some("my-universe.com"))?,
                None,
                "https://storage.my-universe.com/test-bucket/test-object?",
            ),
            (
                Signer::from(NoUniverseSigner),
                None,
                "https://storage.googleapis.com/test-bucket/test-object?",
            ),
            (
                Signer::from(NoUniverseSigner),
                Some("my-universe.com"),
                "https://storage.my-universe.com/test-bucket/test-object?",
            ),
        ] {
            let mut builder =
                SignedUrlBuilder::for_object("projects/_/buckets/test-bucket", "test-object");
            if let Some(domain) = builder_universe {
                builder = builder.with_universe_domain(domain);
            }
            let signed_url = builder.sign_with(&signer).await?;
            assert!(
                signed_url.starts_with(expected_prefix),
                "builder_universe={builder_universe:?}, signed_url={signed_url}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn post_policy_v4_ignores_universe_domain_env_var() -> TestResult {
        let _env = ScopedEnv::set("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "env-universe.com");
        for (signer, builder_universe, expected_url) in [
            (
                test_service_account_signer(None)?,
                None,
                "https://storage.googleapis.com/test-bucket/",
            ),
            (
                test_service_account_signer(Some("my-universe.com"))?,
                None,
                "https://storage.my-universe.com/test-bucket/",
            ),
            (
                Signer::from(NoUniverseSigner),
                None,
                "https://storage.googleapis.com/test-bucket/",
            ),
            (
                Signer::from(NoUniverseSigner),
                Some("my-universe.com"),
                "https://storage.my-universe.com/test-bucket/",
            ),
        ] {
            let mut builder =
                PostPolicyV4Builder::for_object("projects/_/buckets/test-bucket", "test-object");
            if let Some(domain) = builder_universe {
                builder = builder.with_universe_domain(domain);
            }
            let result = builder.sign_with(&signer).await?;
            assert_eq!(
                result.url, expected_url,
                "builder_universe={builder_universe:?}"
            );
        }
        Ok(())
    }
}
