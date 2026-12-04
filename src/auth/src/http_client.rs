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

//! Shared HTTP client builders for authentication requests.
//!
//! Authentication endpoints must not follow HTTP redirects automatically, as
//! redirects can leak sensitive headers or POST payloads (refresh tokens,
//! subject tokens, signed assertions) across origins or downgrade HTTPS
//! requests to plaintext HTTP.

use reqwest::{Client, ClientBuilder, redirect::Policy};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Returns a [`ClientBuilder`] with automatic HTTP redirect following disabled.
pub(crate) fn builder() -> ClientBuilder {
    Client::builder().redirect(Policy::none())
}

/// Returns a [`ClientBuilder`] for link-local metadata servers (such as GCE MDS
/// and AWS IMDS).
///
/// Configured to bypass environment proxies (so link-local metadata traffic is
/// never routed through `HTTP_PROXY`/`ALL_PROXY`) and disable HTTP redirects.
pub(crate) fn metadata_builder() -> ClientBuilder {
    builder().no_proxy()
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Standard,
    Metadata,
}

/// A lazily initialized, cloneable HTTP client cached per credential provider.
///
/// Defers constructing the underlying [`reqwest::Client`] (including TLS
/// initialization and loading OS root certificates) until the first request,
/// avoiding eager panics during synchronous credential construction while
/// reusing the initialized client across subsequent requests.
#[derive(Clone, Debug)]
pub(crate) struct LazyClient {
    cell: Arc<OnceCell<Client>>,
    kind: Kind,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
}

impl LazyClient {
    /// Creates a lazy [`Client`] with automatic HTTP redirect following disabled.
    pub(crate) fn new() -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            kind: Kind::Standard,
            connect_timeout: None,
            request_timeout: None,
        }
    }

    /// Creates a lazy [`Client`] with automatic HTTP redirect following disabled
    /// and an explicit request timeout.
    pub(crate) fn with_timeout(request_timeout: Duration) -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            kind: Kind::Standard,
            connect_timeout: None,
            request_timeout: Some(request_timeout),
        }
    }

    /// Creates a lazy [`Client`] for link-local metadata servers with redirects
    /// disabled and environment proxies bypassed.
    pub(crate) fn metadata() -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            kind: Kind::Metadata,
            connect_timeout: None,
            request_timeout: None,
        }
    }

    /// Creates a lazy [`Client`] for link-local metadata servers with redirects
    /// disabled, environment proxies bypassed, and explicit connect and request
    /// timeouts.
    pub(crate) fn metadata_with_timeouts(
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            kind: Kind::Metadata,
            connect_timeout: Some(connect_timeout),
            request_timeout: Some(request_timeout),
        }
    }

    /// Returns the cached [`Client`], initializing it on first use.
    pub(crate) async fn get(&self) -> std::result::Result<&Client, reqwest::Error> {
        self.cell
            .get_or_try_init(|| async {
                let mut client_builder = match self.kind {
                    Kind::Standard => builder(),
                    Kind::Metadata => metadata_builder(),
                };
                if let Some(timeout) = self.connect_timeout {
                    client_builder = client_builder.connect_timeout(timeout);
                }
                if let Some(timeout) = self.request_timeout {
                    client_builder = client_builder.timeout(timeout);
                }
                client_builder.build()
            })
            .await
    }

    #[cfg(test)]
    pub(crate) fn is_initialized(&self) -> bool {
        self.cell.initialized()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use test_case::test_case;

    #[test_case(LazyClient::new(); "standard")]
    #[test_case(LazyClient::with_timeout(Duration::from_secs(60)); "standard_with_timeout")]
    #[test_case(LazyClient::metadata(); "metadata")]
    #[test_case(
        LazyClient::metadata_with_timeouts(Duration::from_secs(2), Duration::from_secs(10));
        "metadata_with_timeouts"
    )]
    #[tokio::test]
    async fn lazy_client_initializes_lazily_and_reuses_instance(lazy: LazyClient) {
        assert!(!lazy.cell.initialized());

        let cloned = lazy.clone();
        let first = lazy.get().await.expect("client build should succeed");
        assert!(lazy.cell.initialized());

        let second = lazy.get().await.expect("cached client should succeed");
        let via_clone = cloned.get().await.expect("cloned client should succeed");
        assert!(std::ptr::eq(first, second));
        assert!(std::ptr::eq(first, via_clone));
    }

    #[test_case(301; "moved permanently")]
    #[test_case(302; "found")]
    #[test_case(307; "temporary redirect")]
    #[test_case(308; "permanent redirect")]
    #[tokio::test]
    async fn client_does_not_follow_redirects(code: u16) {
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

        for lazy in [LazyClient::new(), LazyClient::metadata()] {
            let client = lazy.get().await.expect("client build should succeed");
            let resp = client
                .post(origin.url("/token").to_string())
                .body("secret=payload")
                .send()
                .await
                .expect("request should return 3xx response without following redirect");
            assert_eq!(resp.status().as_u16(), code);
        }
    }
}
