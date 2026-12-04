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

//! Process-isolated tests verifying metadata HTTP clients bypass ambient proxy
//! environment variables (`HTTP_PROXY`, `http_proxy`, `ALL_PROXY`, `all_proxy`).
//!
//! Kept in a separate integration test binary so mutating proxy environment
//! variables cannot interfere with unrelated unit tests running in parallel.

#[cfg(test)]
mod tests {
    use google_cloud_auth::credentials::external_account;
    use http::Extensions;
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use scoped_env::ScopedEnv;
    use serde_json::json;
    use serial_test::serial;

    type TestResult = anyhow::Result<()>;

    #[tokio::test]
    #[serial]
    async fn aws_imds_bypasses_http_proxy() -> TestResult {
        // Clear any ambient AWS env vars so `aws_sourced` must query IMDS.
        let _e1 = ScopedEnv::remove("AWS_REGION");
        let _e2 = ScopedEnv::remove("AWS_DEFAULT_REGION");
        let _e3 = ScopedEnv::remove("AWS_ACCESS_KEY_ID");
        let _e4 = ScopedEnv::remove("AWS_SECRET_ACCESS_KEY");
        let _e5 = ScopedEnv::remove("AWS_SESSION_TOKEN");
        // Clear NO_PROXY/no_proxy so loopback addresses are not vacuously bypassed.
        let _e6 = ScopedEnv::remove("NO_PROXY");
        let _e7 = ScopedEnv::remove("no_proxy");

        let imds = Server::run();
        imds.expect(
            Expectation::matching(all_of![request::method("PUT"), request::path("/token")])
                .times(1)
                .respond_with(status_code(200).body("imds-session-token")),
        );
        imds.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/zone"),
                request::headers(contains(("x-aws-ec2-metadata-token", "imds-session-token"))),
            ])
            .times(1)
            .respond_with(status_code(200).body("us-east-1d")),
        );
        imds.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/role"),
                request::headers(contains(("x-aws-ec2-metadata-token", "imds-session-token"))),
            ])
            .times(1)
            .respond_with(status_code(200).body("my-role")),
        );
        imds.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/role/my-role"),
                request::headers(contains(("x-aws-ec2-metadata-token", "imds-session-token"))),
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "AccessKeyId": "ACCESS_KEY_ID_IMDS",
                "SecretAccessKey": "SECRET_IMDS",
                "Token": "TOKEN_IMDS"
            }))),
        );

        // Route proxy traffic to a dedicated proxy server. It expects ONLY the
        // STS POST request (proving HTTP_PROXY is genuinely active) and must
        // never receive any of the AWS IMDS requests.
        let proxy = Server::run();
        proxy.expect(
            Expectation::matching(all_of![
                request::method("POST"),
                request::path("/sts/token")
            ])
            .times(1)
            .respond_with(json_encoded(json!({
                "access_token": "proxied-sts-token",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "token_type": "Bearer",
                "expires_in": 3600
            }))),
        );

        let proxy_url = format!("http://{}", proxy.addr());
        let _p1 = ScopedEnv::set("HTTP_PROXY", &proxy_url);
        let _p2 = ScopedEnv::set("http_proxy", &proxy_url);
        let _p3 = ScopedEnv::set("ALL_PROXY", &proxy_url);
        let _p4 = ScopedEnv::set("all_proxy", &proxy_url);

        let config = json!({
            "type": "external_account",
            "audience": "test-audience",
            "subject_token_type": "urn:ietf:params:aws:token-type:aws4_request",
            "token_url": "http://sts.example.invalid/sts/token",
            "credential_source": {
                "environment_id": "aws1",
                "region_url": imds.url("/zone").to_string(),
                "url": imds.url("/role").to_string(),
                "regional_cred_verification_url": "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
                "imdsv2_session_token_url": imds.url("/token").to_string(),
            }
        });

        let creds = external_account::Builder::new(config).build()?;
        let headers = creds.headers(Extensions::new()).await?;
        let auth = match headers {
            google_cloud_auth::credentials::CacheableResource::New { data, .. } => data
                .get(http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string),
            _ => None,
        };
        assert_eq!(auth.as_deref(), Some("Bearer proxied-sts-token"));

        Ok(())
    }
}
