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

//! Shared HTTP client constructors for authentication requests.
//!
//! Authentication endpoints must not follow HTTP redirects automatically, as
//! redirects can leak sensitive headers or POST payloads (refresh tokens,
//! subject tokens, signed assertions) across origins or downgrade HTTPS
//! requests to plaintext HTTP.

use reqwest::{Client, ClientBuilder, redirect::Policy};
use std::time::Duration;

const MDS_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const MDS_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Returns a [`ClientBuilder`] with automatic HTTP redirect following disabled.
pub(crate) fn client_builder() -> ClientBuilder {
    Client::builder().redirect(Policy::none())
}

/// Builds a [`Client`] with automatic HTTP redirect following disabled.
pub(crate) fn client() -> std::result::Result<Client, reqwest::Error> {
    client_builder().build()
}

/// Builds a [`Client`] for link-local metadata servers (GCE MDS, AWS IMDS).
///
/// Link-local metadata endpoints are unreachable through proxies, should never
/// redirect, and should fail fast rather than hanging indefinitely.
pub(crate) fn mds_client() -> std::result::Result<Client, reqwest::Error> {
    client_builder()
        .no_proxy()
        .connect_timeout(MDS_CONNECT_TIMEOUT)
        .timeout(MDS_REQUEST_TIMEOUT)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use test_case::test_case;

    type TestResult = anyhow::Result<()>;

    #[test_case(301; "moved permanently")]
    #[test_case(302; "found")]
    #[test_case(307; "temporary redirect")]
    #[test_case(308; "permanent redirect")]
    #[tokio::test]
    async fn client_does_not_follow_redirects(code: u16) -> TestResult {
        let trap = Server::run();
        trap.expect(
            Expectation::matching(any())
                .times(0)
                .respond_with(status_code(200)),
        );

        let origin = Server::run();
        origin.expect(
            Expectation::matching(request::method_path("POST", "/token"))
                .times(2)
                .respond_with(
                    status_code(code).insert_header("Location", trap.url("/steal").to_string()),
                ),
        );

        let clients = [client()?, mds_client()?];
        for http in clients {
            let resp = http
                .post(origin.url("/token").to_string())
                .body("secret=payload")
                .send()
                .await?;
            assert_eq!(resp.status().as_u16(), code);
        }
        Ok(())
    }
}
