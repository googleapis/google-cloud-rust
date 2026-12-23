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

use crate::{
    Result,
    credentials::subject_token::{
        Builder as SubjectTokenBuilder, SubjectToken, SubjectTokenProvider,
    },
    errors,
    http_client::mds_client,
};
use google_cloud_gax::error::CredentialsError;
use hmac::{Hmac, KeyInit, Mac};
use jiff::Timestamp;
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const AWS_REGION: &str = "AWS_REGION";
const AWS_DEFAULT_REGION: &str = "AWS_DEFAULT_REGION";
const AWS_ACCESS_KEY_ID: &str = "AWS_ACCESS_KEY_ID";
const AWS_SECRET_ACCESS_KEY: &str = "AWS_SECRET_ACCESS_KEY";
const AWS_SESSION_TOKEN: &str = "AWS_SESSION_TOKEN";
const AWS_CONTAINER_CREDENTIALS_RELATIVE_URI: &str = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI";

/// The link-local host serving credentials to Amazon ECS tasks, including tasks
/// running on AWS Fargate.
///
/// See the [ECS task IAM role] documentation.
///
/// [ECS task IAM role]: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-iam-roles.html
const DEFAULT_CONTAINER_CREDENTIALS_HOST: &str = "http://169.254.170.2";

const IMDSV2_TOKEN_TTL_HEADER: &str = "x-aws-ec2-metadata-token-ttl-seconds";
const IMDSV2_TOKEN_HEADER: &str = "x-aws-ec2-metadata-token";
const IMDSV2_DEFAULT_TOKEN_TTL_SECONDS: &str = "21600";

const X_AMZ_DATE: &str = "x-amz-date";
const X_AMZ_SECURITY_TOKEN: &str = "x-amz-security-token";
const X_GOOG_CLOUD_TARGET_RESOURCE: &str = "x-goog-cloud-target-resource";

const AWS4_HMAC_SHA256: &str = "AWS4-HMAC-SHA256";
const AWS4_REQUEST: &str = "aws4_request";
const AWS_STS_SERVICE: &str = "sts";

const DEFAULT_REGIONAL_CRED_VERIFICATION_URL: &str =
    "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15";

const MSG: &str = "failed to fetch AWS credentials for subject token";

/// Credential source for AWS workloads using Workload Identity Federation.
///
/// This provider fetches a subject token by making a signed AWS STS `GetCallerIdentity`
/// request, following the specifications in [AIP-4117].
///
/// [AIP-4117]: https://google.aip.dev/auth/4117
#[derive(Debug, Clone)]
pub(crate) struct AwsSourcedCredentials {
    /// The URL to fetch the AWS region from IMDS.
    pub region_url: Option<String>,
    /// The URL to fetch the AWS IAM role credentials from IMDS.
    pub role_url: Option<String>,
    /// The regional AWS STS endpoint used for verification.
    pub regional_cred_verification_url: Option<String>,
    /// The URL to fetch an IMDSv2 session token.
    pub imdsv2_session_token_url: Option<String>,
    /// The audience for the x-goog-cloud-target-resource header.
    pub audience: String,
    /// The host serving container credentials (Amazon ECS and AWS Fargate).
    ///
    /// The path comes from the `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`
    /// environment variable.
    pub container_credentials_host: String,
}

impl AwsSourcedCredentials {
    pub(crate) fn new(
        region_url: Option<String>,
        role_url: Option<String>,
        regional_cred_verification_url: Option<String>,
        imdsv2_session_token_url: Option<String>,
        audience: String,
    ) -> Self {
        Self {
            region_url,
            role_url,
            regional_cred_verification_url,
            imdsv2_session_token_url,
            audience,
            container_credentials_host: DEFAULT_CONTAINER_CREDENTIALS_HOST.to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct AwsSecurityCredentials {
    #[serde(rename = "AccessKeyId")]
    access_key_id: String,
    #[serde(rename = "SecretAccessKey")]
    secret_access_key: String,
    #[serde(rename = "Token")]
    token: Option<String>,
}

#[derive(Serialize)]
struct AwsStsRequest {
    url: String,
    method: String,
    headers: Vec<AwsHeader>,
    body: String,
}

#[derive(Serialize)]
struct AwsHeader {
    key: String,
    value: String,
}

impl SubjectTokenProvider for AwsSourcedCredentials {
    type Error = CredentialsError;

    async fn subject_token(&self) -> Result<SubjectToken> {
        let client = mds_client().map_err(|e| errors::from_http_error(e, MSG))?;

        let imdsv2_token = if requires_metadata_server() {
            self.resolve_imdsv2_token(&client).await?
        } else {
            None
        };

        let region = self
            .resolve_region(&client, imdsv2_token.as_deref())
            .await?;
        let creds = self
            .resolve_credentials(&client, imdsv2_token.as_deref())
            .await?;

        let now = Timestamp::now();
        let amz_date = now.strftime("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.strftime("%Y%m%d").to_string();

        let url = resolve_sts_url(self.regional_cred_verification_url.as_deref(), &region)?;
        let host = url.host_str().unwrap(); // unwrap is safe because resolve_sts_url checks for a host
        let sts_url = url.to_string();

        let method = "POST";
        let body = "";
        let canonical_uri = "/";

        let query_params: BTreeMap<_, _> = url.query_pairs().collect();
        let canonical_query = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(query_params)
            .finish();

        let mut headers = BTreeMap::new();
        headers.insert("host".to_string(), host.to_string());
        headers.insert(X_AMZ_DATE.to_string(), amz_date.clone());
        if let Some(token) = &creds.token {
            headers.insert(X_AMZ_SECURITY_TOKEN.to_string(), token.clone());
        }
        headers.insert(
            X_GOOG_CLOUD_TARGET_RESOURCE.to_string(),
            self.audience.clone(),
        );

        let signed_headers = headers.keys().cloned().collect::<Vec<_>>().join(";");
        let canonical_headers = headers.iter().fold(String::new(), |mut acc, (k, v)| {
            acc.push_str(&format!("{}:{}\n", k, v.trim()));
            acc
        });

        let payload_hash = hash_sha256(body);

        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method, canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash
        );

        let credential_scope = format!(
            "{}/{}/{}/{}",
            date_stamp, region, AWS_STS_SERVICE, AWS4_REQUEST
        );
        let string_to_sign = format!(
            "{}\n{}\n{}\n{}",
            AWS4_HMAC_SHA256,
            amz_date,
            credential_scope,
            hash_sha256(&canonical_request)
        );

        let signing_key = get_signing_key(
            &creds.secret_access_key,
            &date_stamp,
            &region,
            AWS_STS_SERVICE,
        )?;
        let signature =
            base16ct::lower::encode_string(&hmac_sha256(&signing_key, &string_to_sign)?);

        let authorization_header = format!(
            "{} Credential={}/{}, SignedHeaders={}, Signature={}",
            AWS4_HMAC_SHA256, creds.access_key_id, credential_scope, signed_headers, signature
        );

        let final_headers: Vec<_> = headers
            .into_iter()
            .map(|(key, value)| AwsHeader { key, value })
            .chain(std::iter::once(AwsHeader {
                key: "Authorization".to_string(),
                value: authorization_header,
            }))
            .collect();

        let aws_sts_request = AwsStsRequest {
            url: sts_url,
            method: method.to_string(),
            headers: final_headers,
            body: body.to_string(),
        };

        let json_token = serde_json::to_string(&aws_sts_request)
            .map_err(|e| CredentialsError::from_source(false, e))?;

        let subject_token: String =
            url::form_urlencoded::byte_serialize(json_token.as_bytes()).collect();

        Ok(SubjectTokenBuilder::new(subject_token).build())
    }
}

/// Returns the AWS credentials set in the environment, if any.
fn env_credentials() -> Option<AwsSecurityCredentials> {
    let access_key_id = std::env::var(AWS_ACCESS_KEY_ID).ok()?;
    let secret_access_key = std::env::var(AWS_SECRET_ACCESS_KEY).ok()?;
    Some(AwsSecurityCredentials {
        access_key_id,
        secret_access_key,
        token: std::env::var(AWS_SESSION_TOKEN).ok(),
    })
}

/// Returns the relative URI of the container credentials endpoint, if set.
fn container_credentials_relative_uri() -> Option<String> {
    std::env::var(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI)
        .ok()
        .filter(|uri| !uri.trim().is_empty())
}

/// Returns true if AWS credentials are set in the environment.
fn has_env_credentials() -> bool {
    std::env::var_os(AWS_ACCESS_KEY_ID).is_some()
        && std::env::var_os(AWS_SECRET_ACCESS_KEY).is_some()
}

/// Returns true if the container credentials endpoint is configured.
fn has_container_credentials() -> bool {
    std::env::var_os(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI)
        .is_some_and(|uri| !uri.to_string_lossy().trim().is_empty())
}

/// Returns true if the region or the credentials must come from the EC2
/// metadata server.
///
/// When both are available without it, the IMDSv2 session token is not
/// requested. This matters on AWS Fargate, where there is no EC2 metadata
/// server at all.
fn requires_metadata_server() -> bool {
    let region_in_env =
        std::env::var(AWS_REGION).is_ok() || std::env::var(AWS_DEFAULT_REGION).is_ok();
    let credentials_without_imds = has_env_credentials() || has_container_credentials();
    !(region_in_env && credentials_without_imds)
}

fn resolve_sts_url(template: Option<&str>, region: &str) -> Result<url::Url> {
    let sts_url = template
        .unwrap_or(DEFAULT_REGIONAL_CRED_VERIFICATION_URL)
        .replace("{region}", region);
    let sts_url = if sts_url.starts_with("http") {
        sts_url
    } else {
        format!("https://{sts_url}")
    };
    let url = url::Url::parse(&sts_url)
        .map_err(|e| CredentialsError::from_msg(false, format!("invalid AWS STS URL: {e}")))?;

    if url.host_str().is_none() {
        return Err(CredentialsError::from_msg(
            false,
            "invalid AWS STS URL: missing host",
        ));
    }
    Ok(url)
}

fn hash_sha256(data: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    base16ct::lower::encode_string(&hasher.finalize())
}

fn hmac_sha256(key: &[u8], data: &str) -> Result<Vec<u8>> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|e| {
        CredentialsError::from_msg(
            false,
            format!("failed to initialize HMAC from secret key: {e}"),
        )
    })?;
    mac.update(data.as_bytes());
    Ok(mac.finalize().into_bytes().to_vec())
}

fn get_signing_key(secret: &str, date: &str, region: &str, service: &str) -> Result<Vec<u8>> {
    let secret_key = format!("AWS4{}", secret);
    let k_date = hmac_sha256(secret_key.as_bytes(), date)?;
    let k_region = hmac_sha256(&k_date, region)?;
    let k_service = hmac_sha256(&k_region, service)?;
    hmac_sha256(&k_service, AWS4_REQUEST)
}

// Zone name "us-east-1d" -> Region "us-east-1"
fn parse_region_from_zone(zone: &str) -> Option<&str> {
    let zone = zone.trim();
    if zone.is_empty() {
        return None;
    }
    if let Some(last_char) = zone.chars().last()
        && last_char.is_ascii_alphabetic()
        && zone.len() > 1
    {
        let potential_region = &zone[..zone.len() - 1];
        if potential_region
            .chars()
            .last()
            .is_some_and(|c| c.is_ascii_digit())
        {
            return Some(potential_region);
        }
    }
    Some(zone)
}

impl AwsSourcedCredentials {
    async fn resolve_imdsv2_token(&self, client: &Client) -> Result<Option<String>> {
        if let Some(url) = &self.imdsv2_session_token_url {
            let response = client
                .put(url)
                .header(IMDSV2_TOKEN_TTL_HEADER, IMDSV2_DEFAULT_TOKEN_TTL_SECONDS)
                .send()
                .await
                .map_err(|e| errors::from_http_error(e, MSG))?;

            if !response.status().is_success() {
                return Err(
                    errors::from_http_response(response, "failed to resolve IMDSv2 token").await,
                );
            }

            let token = response
                .text()
                .await
                .map_err(|e| errors::from_http_error(e, "failed to read IMDSv2 token body"))?;

            return Ok(Some(token));
        }
        Ok(None)
    }

    async fn get_with_imdsv2_token(
        &self,
        client: &Client,
        url: &str,
        imdsv2_token: Option<&str>,
        error_msg: &str,
    ) -> Result<Response> {
        let request = client.get(url);
        let request = if let Some(token) = imdsv2_token {
            request.header(IMDSV2_TOKEN_HEADER, token)
        } else {
            request
        };
        let response = request
            .send()
            .await
            .map_err(|e| errors::from_http_error(e, MSG))?;
        if !response.status().is_success() {
            return Err(errors::from_http_response(response, error_msg).await);
        }
        Ok(response)
    }

    async fn resolve_region(&self, client: &Client, imdsv2_token: Option<&str>) -> Result<String> {
        if let Ok(region) = std::env::var(AWS_REGION) {
            return Ok(region);
        }
        if let Ok(region) = std::env::var(AWS_DEFAULT_REGION) {
            return Ok(region);
        }

        if let Some(url) = &self.region_url {
            let response = self
                .get_with_imdsv2_token(client, url, imdsv2_token, "could not resolve AWS region")
                .await?;

            let zone = response
                .text()
                .await
                .map_err(|e| errors::from_http_error(e, "failed to read AWS region body"))?;
            if let Some(region) = parse_region_from_zone(&zone) {
                return Ok(region.to_string());
            }
        }
        Err(CredentialsError::from_msg(
            false,
            "could not resolve AWS region",
        ))
    }

    async fn resolve_role_name(
        &self,
        client: &Client,
        imdsv2_token: Option<&str>,
    ) -> Result<String> {
        if let Some(url) = &self.role_url {
            let response = self
                .get_with_imdsv2_token(client, url, imdsv2_token, "could not resolve AWS role name")
                .await?;

            let role_name = response
                .text()
                .await
                .map_err(|e| errors::from_http_error(e, "failed to read AWS role name body"))?;

            return Ok(role_name.trim().to_string());
        }
        Err(CredentialsError::from_msg(
            false,
            "unable to determine the AWS metadata server security credentials endpoint",
        ))
    }

    async fn resolve_role_credentials(
        &self,
        client: &Client,
        role_name: &str,
        imdsv2_token: Option<&str>,
    ) -> Result<AwsSecurityCredentials> {
        if let Some(url) = &self.role_url {
            let role_url = format!("{}/{}", url.trim_end_matches('/'), role_name.trim());
            let response = self
                .get_with_imdsv2_token(
                    client,
                    &role_url,
                    imdsv2_token,
                    "could not resolve AWS credentials",
                )
                .await?;

            let creds = response
                .json()
                .await
                .map_err(|e| errors::from_http_error(e, "failed to parse AWS credentials JSON"))?;
            return Ok(creds);
        }
        Err(CredentialsError::from_msg(
            false,
            "unable to determine the AWS metadata server security credentials endpoint",
        ))
    }

    async fn resolve_container_credentials(
        &self,
        client: &Client,
        relative_uri: &str,
    ) -> Result<AwsSecurityCredentials> {
        let relative_uri = relative_uri.trim();
        let separator = if relative_uri.starts_with('/') {
            ""
        } else {
            "/"
        };
        let url = format!(
            "{}{separator}{relative_uri}",
            self.container_credentials_host.trim_end_matches('/')
        );
        let response = client
            .get(&url)
            .send()
            .await
            .map_err(|e| errors::from_http_error(e, MSG))?;
        if !response.status().is_success() {
            return Err(errors::from_http_response(
                response,
                "could not resolve AWS container credentials",
            )
            .await);
        }
        response.json().await.map_err(|e| {
            errors::from_http_error(e, "failed to parse AWS container credentials JSON")
        })
    }

    /// Resolves the AWS credentials used to sign the `GetCallerIdentity` request.
    ///
    /// The sources are tried in the order the AWS SDKs use: the environment, the
    /// container credentials endpoint (Amazon ECS and AWS Fargate), then the EC2
    /// metadata server.
    async fn resolve_credentials(
        &self,
        client: &Client,
        imdsv2_token: Option<&str>,
    ) -> Result<AwsSecurityCredentials> {
        if let Some(creds) = env_credentials() {
            return Ok(creds);
        }

        if let Some(relative_uri) = container_credentials_relative_uri() {
            return self
                .resolve_container_credentials(client, &relative_uri)
                .await;
        }

        let role_name = self.resolve_role_name(client, imdsv2_token).await?;
        let role_credentials = self
            .resolve_role_credentials(client, &role_name, imdsv2_token)
            .await?;

        Ok(role_credentials)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use scoped_env::ScopedEnv;
    use serde_json::json;
    use serial_test::{parallel, serial};
    use test_case::test_case;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test_case("us-east-1a", Some("us-east-1"); "zone_to_region")]
    #[test_case("us-east-1", Some("us-east-1"); "already_region")]
    #[test_case("us-gov-west-1a", Some("us-gov-west-1"); "gov_zone_to_region")]
    #[test_case("us-gov-west-1", Some("us-gov-west-1"); "gov_already_region")]
    #[test_case("  us-east-1a  ", Some("us-east-1"); "trimmed_zone")]
    #[test_case("", None; "empty")]
    #[test_case("   ", None; "whitespace")]
    #[test_case("a", Some("a"); "short_zone")]
    fn test_parse_region_from_zone(zone: &str, expected: Option<&str>) {
        assert_eq!(parse_region_from_zone(zone), expected);
    }

    #[test_case(None, "us-east-1", "https://sts.us-east-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15"; "default_template")]
    #[test_case(Some("http://custom.sts.url/{region}"), "us-west-2", "http://custom.sts.url/us-west-2"; "custom_template_with_region")]
    #[test_case(Some("sts.amazonaws.com"), "us-east-1", "https://sts.amazonaws.com/"; "no_scheme")]
    #[test_case(Some("https://sts.amazonaws.com"), "us-east-1", "https://sts.amazonaws.com/"; "with_scheme")]
    fn test_resolve_sts_url(template: Option<&str>, region: &str, expected: &str) {
        let url = resolve_sts_url(template, region).expect("should resolve");
        assert_eq!(url.as_str(), expected);
    }

    #[test]
    fn test_resolve_sts_url_invalid() {
        let result = resolve_sts_url(Some("not a url"), "region");
        assert!(result.is_err());
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_region_env() -> TestResult {
        let _e = ScopedEnv::set(AWS_REGION, "us-west-2");
        let _e2 = ScopedEnv::remove(AWS_DEFAULT_REGION);
        let creds = AwsSourcedCredentials::new(
            None,
            None,
            Some("sts.{region}.amazonaws.com".into()),
            None,
            "aud".into(),
        );
        let client = Client::new();
        assert_eq!(
            creds.resolve_region(&client, None).await?,
            "us-west-2",
            "{creds:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_resolve_region_imds() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/zone"))
                .respond_with(status_code(200).body("us-east-1d")),
        );

        let creds = AwsSourcedCredentials::new(
            Some(server.url("/zone").to_string()),
            None,
            Some("sts.{region}.amazonaws.com".into()),
            None,
            "aud".into(),
        );
        let client = Client::new();
        assert_eq!(
            creds.resolve_region(&client, None).await?,
            "us-east-1",
            "{creds:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_credentials_env() -> TestResult {
        let _e1 = ScopedEnv::set(AWS_ACCESS_KEY_ID, "ACCESS_KEY_ID");
        let _e2 = ScopedEnv::set(AWS_SECRET_ACCESS_KEY, "SECRET");
        let _e3 = ScopedEnv::remove(AWS_SESSION_TOKEN);
        let creds = AwsSourcedCredentials::new(
            None,
            None,
            Some("sts.{region}.amazonaws.com".into()),
            None,
            "aud".into(),
        );
        let client = Client::new();
        let resolved = creds.resolve_credentials(&client, None).await?;
        assert_eq!(resolved.access_key_id, "ACCESS_KEY_ID", "{resolved:?}");
        assert_eq!(resolved.secret_access_key, "SECRET", "{resolved:?}");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_resolve_credentials_imds() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/role"))
                .respond_with(status_code(200).body("my-role")),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/role/my-role")).respond_with(
                status_code(200).body(
                    json!({
                        "AccessKeyId": "ACCESS_KEY_ID_IMDS",
                        "SecretAccessKey": "SECRET_IMDS",
                        "Token": "TOKEN_IMDS"
                    })
                    .to_string(),
                ),
            ),
        );

        let creds = AwsSourcedCredentials::new(
            None,
            Some(server.url("/role").to_string()),
            Some("sts.{region}.amazonaws.com".into()),
            None,
            "aud".into(),
        );
        let client = Client::new();
        let resolved = creds.resolve_credentials(&client, None).await?;
        assert_eq!(resolved.access_key_id, "ACCESS_KEY_ID_IMDS", "{resolved:?}");
        assert_eq!(resolved.secret_access_key, "SECRET_IMDS", "{resolved:?}");
        assert_eq!(
            resolved.token,
            Some("TOKEN_IMDS".to_string()),
            "{resolved:?}"
        );
        Ok(())
    }

    fn container_test_credentials(
        server: &Server,
        role_url: Option<String>,
        imdsv2_session_token_url: Option<String>,
    ) -> AwsSourcedCredentials {
        AwsSourcedCredentials {
            container_credentials_host: server.url("/").to_string(),
            ..AwsSourcedCredentials::new(
                None,
                role_url,
                Some("sts.{region}.amazonaws.com".into()),
                imdsv2_session_token_url,
                "aud".into(),
            )
        }
    }

    fn container_credentials_body() -> String {
        json!({
            "AccessKeyId": "ACCESS_KEY_ID_CONTAINER",
            "SecretAccessKey": "SECRET_CONTAINER",
            "Token": "TOKEN_CONTAINER",
            "Expiration": "2026-11-30T12:00:00Z",
            "RoleArn": "arn:aws:iam::123456789012:role/task-role"
        })
        .to_string()
    }

    #[test]
    fn test_default_container_credentials_host() {
        let creds = AwsSourcedCredentials::new(None, None, None, None, "aud".into());
        assert_eq!(
            creds.container_credentials_host, "http://169.254.170.2",
            "{creds:?}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_credentials_container() -> TestResult {
        let _e1 = ScopedEnv::remove(AWS_ACCESS_KEY_ID);
        let _e2 = ScopedEnv::remove(AWS_SECRET_ACCESS_KEY);
        let _e3 = ScopedEnv::set(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI, "/v2/credentials/id");
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v2/credentials/id"))
                .respond_with(status_code(200).body(container_credentials_body())),
        );

        let creds = container_test_credentials(&server, None, None);
        let client = Client::new();
        let resolved = creds.resolve_credentials(&client, None).await?;
        assert_eq!(
            resolved.access_key_id, "ACCESS_KEY_ID_CONTAINER",
            "{resolved:?}"
        );
        assert_eq!(
            resolved.secret_access_key, "SECRET_CONTAINER",
            "{resolved:?}"
        );
        assert_eq!(
            resolved.token,
            Some("TOKEN_CONTAINER".to_string()),
            "{resolved:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_credentials_container_before_imds() -> TestResult {
        let _e1 = ScopedEnv::remove(AWS_ACCESS_KEY_ID);
        let _e2 = ScopedEnv::remove(AWS_SECRET_ACCESS_KEY);
        let _e3 = ScopedEnv::set(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI, "/v2/credentials/id");
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v2/credentials/id"))
                .respond_with(status_code(200).body(container_credentials_body())),
        );
        server.expect(
            Expectation::matching(request::path(matches("^/role")))
                .times(0)
                .respond_with(status_code(500)),
        );

        let creds =
            container_test_credentials(&server, Some(server.url("/role").to_string()), None);
        let client = Client::new();
        let resolved = creds.resolve_credentials(&client, None).await?;
        assert_eq!(
            resolved.access_key_id, "ACCESS_KEY_ID_CONTAINER",
            "{resolved:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_credentials_env_before_container() -> TestResult {
        let _e1 = ScopedEnv::set(AWS_ACCESS_KEY_ID, "ACCESS_KEY_ID");
        let _e2 = ScopedEnv::set(AWS_SECRET_ACCESS_KEY, "SECRET");
        let _e3 = ScopedEnv::remove(AWS_SESSION_TOKEN);
        let _e4 = ScopedEnv::set(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI, "/v2/credentials/id");
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path(matches(".*")))
                .times(0)
                .respond_with(status_code(500)),
        );

        let creds = container_test_credentials(&server, None, None);
        let client = Client::new();
        let resolved = creds.resolve_credentials(&client, None).await?;
        assert_eq!(resolved.access_key_id, "ACCESS_KEY_ID", "{resolved:?}");
        assert_eq!(resolved.secret_access_key, "SECRET", "{resolved:?}");
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_credentials_container_error() -> TestResult {
        let _e1 = ScopedEnv::remove(AWS_ACCESS_KEY_ID);
        let _e2 = ScopedEnv::remove(AWS_SECRET_ACCESS_KEY);
        let _e3 = ScopedEnv::set(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI, "/v2/credentials/id");
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v2/credentials/id"))
                .respond_with(status_code(404).body("not found")),
        );

        let creds = container_test_credentials(&server, None, None);
        let client = Client::new();
        let err = creds
            .resolve_credentials(&client, None)
            .await
            .expect_err("a 404 should fail");
        assert!(err.to_string().contains("container credentials"), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_subject_token_container_skips_imds() -> TestResult {
        let _e1 = ScopedEnv::set(AWS_REGION, "us-west-2");
        let _e2 = ScopedEnv::remove(AWS_ACCESS_KEY_ID);
        let _e3 = ScopedEnv::remove(AWS_SECRET_ACCESS_KEY);
        let _e4 = ScopedEnv::set(AWS_CONTAINER_CREDENTIALS_RELATIVE_URI, "/v2/credentials/id");
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v2/credentials/id"))
                .respond_with(status_code(200).body(container_credentials_body())),
        );
        // There is no EC2 metadata server on AWS Fargate, so a configured IMDSv2
        // session token URL must not be called when nothing needs it.
        server.expect(
            Expectation::matching(request::path("/token"))
                .times(0)
                .respond_with(status_code(500)),
        );

        let creds =
            container_test_credentials(&server, None, Some(server.url("/token").to_string()));
        let subject_token = creds.subject_token().await?;
        let decoded_json: String = url::form_urlencoded::parse(subject_token.token.as_bytes())
            .map(|(k, _)| k)
            .collect();
        let val: serde_json::Value = serde_json::from_str(&decoded_json)?;
        assert_eq!(
            val["url"], "https://sts.us-west-2.amazonaws.com/",
            "{val:?}"
        );
        let headers = val["headers"]
            .as_array()
            .ok_or("headers should be an array")?;
        let security_token = headers
            .iter()
            .find(|h| h["key"] == X_AMZ_SECURITY_TOKEN)
            .ok_or("missing security token header")?;
        assert_eq!(security_token["value"], "TOKEN_CONTAINER", "{val:?}");
        let auth = headers
            .iter()
            .find(|h| h["key"] == "Authorization")
            .ok_or("missing auth header")?;
        assert!(
            auth["value"]
                .as_str()
                .unwrap()
                .contains("ACCESS_KEY_ID_CONTAINER"),
            "{val:?}"
        );
        Ok(())
    }

    #[test_case(true, false, true, false, false; "env_region_env_credentials")]
    #[test_case(true, false, false, true, false; "env_region_container_credentials")]
    #[test_case(false, true, false, true, false; "default_region_container_credentials")]
    #[test_case(false, false, false, true, true; "no_region")]
    #[test_case(true, false, false, false, true; "no_credentials")]
    #[serial]
    fn test_requires_metadata_server(
        region: bool,
        default_region: bool,
        env_credentials: bool,
        container_credentials: bool,
        expected: bool,
    ) {
        fn set_or_remove(
            name: &'static str,
            value: &'static str,
            set: bool,
        ) -> ScopedEnv<&'static str> {
            if set {
                ScopedEnv::set(name, value)
            } else {
                ScopedEnv::remove(name)
            }
        }
        let _e1 = set_or_remove(AWS_REGION, "us-east-1", region);
        let _e2 = set_or_remove(AWS_DEFAULT_REGION, "us-east-1", default_region);
        let _e3 = set_or_remove(AWS_ACCESS_KEY_ID, "ACCESS_KEY_ID", env_credentials);
        let _e4 = set_or_remove(AWS_SECRET_ACCESS_KEY, "SECRET", env_credentials);
        let _e5 = set_or_remove(
            AWS_CONTAINER_CREDENTIALS_RELATIVE_URI,
            "/v2/credentials/id",
            container_credentials,
        );
        assert_eq!(requires_metadata_server(), expected);
    }

    #[tokio::test]
    #[parallel]
    async fn test_resolve_imdsv2_token() -> TestResult {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method("PUT"),
                request::path("/token"),
                request::headers(contains((
                    IMDSV2_TOKEN_TTL_HEADER,
                    IMDSV2_DEFAULT_TOKEN_TTL_SECONDS
                )))
            ])
            .respond_with(status_code(200).body("test-token")),
        );

        let creds = AwsSourcedCredentials::new(
            None,
            None,
            Some("sts.{region}.amazonaws.com".into()),
            Some(server.url("/token").to_string()),
            "aud".into(),
        );
        let client = Client::new();
        let token = creds.resolve_imdsv2_token(&client).await?;
        assert_eq!(token, Some("test-token".to_string()), "{token:?}");
        Ok(())
    }

    #[tokio::test]
    #[parallel]
    async fn test_subject_token_imdsv2_success() -> TestResult {
        let server = Server::run();
        // IMDSv2 Token
        server.expect(
            Expectation::matching(all_of![request::method("PUT"), request::path("/token")])
                .respond_with(status_code(200).body("test-token")),
        );
        // Region
        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/zone"),
                request::headers(contains((IMDSV2_TOKEN_HEADER, "test-token")))
            ])
            .respond_with(status_code(200).body("us-east-1d")),
        );
        // Role Name
        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/role"),
                request::headers(contains((IMDSV2_TOKEN_HEADER, "test-token")))
            ])
            .respond_with(status_code(200).body("my-role")),
        );
        // Role Credentials
        server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path("/role/my-role"),
                request::headers(contains((IMDSV2_TOKEN_HEADER, "test-token")))
            ])
            .respond_with(
                status_code(200)
                    .insert_header("Content-Type", "application/json")
                    .body(
                        json!({
                            "AccessKeyId": "ACCESS_KEY_ID_IMDS",
                            "SecretAccessKey": "SECRET_IMDS",
                            "Token": "TOKEN_IMDS"
                        })
                        .to_string(),
                    ),
            ),
        );

        let creds = AwsSourcedCredentials::new(
            Some(server.url("/zone").to_string()),
            Some(server.url("/role").to_string()),
            Some("sts.{region}.amazonaws.com".into()),
            Some(server.url("/token").to_string()),
            "another_audience".into(),
        );

        let subject_token = creds.subject_token().await?;
        let token_str = subject_token.token;

        // Subject token is URL encoded, so we need to decode it once before parsing JSON.
        let decoded_json: String = url::form_urlencoded::parse(token_str.as_bytes())
            .map(|(k, _)| k)
            .collect();

        let val: serde_json::Value = serde_json::from_str(&decoded_json)?;

        assert_eq!(val["method"], "POST", "{val:?}");
        assert_eq!(
            val["url"], "https://sts.us-east-1.amazonaws.com/",
            "{val:?}"
        );

        let headers = val["headers"]
            .as_array()
            .ok_or("headers should be an array")?;

        // Find x-goog-cloud-target-resource
        let target_resource = headers
            .iter()
            .find(|h| h["key"] == X_GOOG_CLOUD_TARGET_RESOURCE)
            .ok_or("missing target resource header")?;
        assert_eq!(target_resource["value"], "another_audience", "{val:?}");

        // Find Authorization
        let auth = headers
            .iter()
            .find(|h| h["key"] == "Authorization")
            .ok_or("missing auth header")?;
        assert!(
            auth["value"].as_str().unwrap().contains("AWS4-HMAC-SHA256"),
            "{val:?}"
        );
        assert!(
            auth["value"]
                .as_str()
                .unwrap()
                .contains("ACCESS_KEY_ID_IMDS"),
            "{val:?}"
        );
        assert_signature_is_lowercase_hex(auth)?;

        Ok(())
    }

    #[tokio::test]
    #[serial]
    async fn test_subject_token_env_success() -> TestResult {
        let _e1 = ScopedEnv::set(AWS_REGION, "us-west-2");
        let _e2 = ScopedEnv::set(AWS_ACCESS_KEY_ID, "AN_ACCESS_KEY_ID");
        let _e3 = ScopedEnv::set(AWS_SECRET_ACCESS_KEY, "SECRET_ENV");
        let _e4 = ScopedEnv::remove(AWS_SESSION_TOKEN);

        let creds = AwsSourcedCredentials::new(
            None,
            None,
            Some("sts.{region}.amazonaws.com".into()),
            None,
            "some_audience".into(),
        );

        let subject_token = creds.subject_token().await?;
        let token_str = subject_token.token;
        let decoded_json: String = url::form_urlencoded::parse(token_str.as_bytes())
            .map(|(k, _)| k)
            .collect();
        let val: serde_json::Value = serde_json::from_str(&decoded_json)?;

        assert_eq!(
            val["url"], "https://sts.us-west-2.amazonaws.com/",
            "{val:?}"
        );

        let headers = val["headers"]
            .as_array()
            .ok_or("headers should be an array")?;
        let auth = headers
            .iter()
            .find(|h| h["key"] == "Authorization")
            .ok_or("missing auth header")?;
        assert!(
            auth["value"].as_str().unwrap().contains("AN_ACCESS_KEY_ID"),
            "{auth:?}"
        );
        assert_signature_is_lowercase_hex(auth)?;

        Ok(())
    }

    // Check only the expected format because `subject_token` includes the current
    // timestamp in the signature, so the exact value changes on each run.
    fn assert_signature_is_lowercase_hex(auth: &serde_json::Value) -> TestResult {
        let value = auth["value"]
            .as_str()
            .ok_or("Authorization header value should be a string")?;
        let (_, signature) = value
            .split_once(", Signature=")
            .ok_or("missing Signature= in Authorization header")?;
        assert_eq!(signature.len(), 64, "{value}");
        assert!(
            signature
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "expected lowercase hex signature, got {signature}"
        );
        Ok(())
    }

    #[test]
    fn test_hash_sha256() {
        assert_eq!(
            hash_sha256(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hash_sha256("hello"),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[tokio::test]
    #[parallel]
    async fn imds_does_not_follow_redirects() -> TestResult {
        let trap = Server::run();
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200)),
        );

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("PUT", "/token"))
                .times(1)
                .respond_with(status_code(200).body("secret-imds-token")),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/zone"),
                request::headers(contains((IMDSV2_TOKEN_HEADER, "secret-imds-token"))),
            ])
            .times(1)
            .respond_with(
                status_code(302).insert_header("Location", trap.url("/steal").to_string()),
            ),
        );

        let creds = AwsSourcedCredentials::new(
            Some(server.url("/zone").to_string()),
            Some(server.url("/role").to_string()),
            Some("sts.{region}.amazonaws.com".into()),
            Some(server.url("/token").to_string()),
            "audience".into(),
        );

        let err = creds.subject_token().await.unwrap_err();
        assert!(!err.is_transient(), "{err:?}");
        assert!(err.to_string().contains("302"), "{err}");
        Ok(())
    }
}
