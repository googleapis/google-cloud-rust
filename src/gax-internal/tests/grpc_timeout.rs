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

#[cfg(all(test, feature = "_internal-grpc-client"))]
mod tests {
    use google_cloud_auth::credentials::{Credentials, anonymous::Builder as Anonymous};
    use google_cloud_gax::Result;
    use google_cloud_gax::backoff_policy::BackoffPolicy;
    use google_cloud_gax::client_builder::Result as ClientBuilderResult;
    use google_cloud_gax::options::RequestOptions;
    use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_gax::retry_throttler::{CircuitBreaker, RetryThrottlerArg};
    use google_cloud_gax_internal::grpc;
    use grpc_server::{builder, google, start_echo_server_with_paused_time};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn test_credentials() -> Credentials {
        Anonymous::new().build()
    }

    #[tokio::test(start_paused = true)]
    async fn test_no_timeout() -> anyhow::Result<()> {
        let (endpoint, _server) = start_echo_server_with_paused_time().await?;
        let client = test_client(endpoint).await?;

        let delay = Duration::from_millis(200);
        let request_options = RequestOptions::default();
        let start = tokio::time::Instant::now();
        let response = send_request(client, request_options, "great success!", Some(delay)).await?;
        assert_eq!(response.message, "great success!");
        assert_eq!(start.elapsed(), delay);

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_timeout_does_not_expire() -> anyhow::Result<()> {
        let (endpoint, _server) = start_echo_server_with_paused_time().await?;
        let client = test_client(endpoint).await?;

        let delay = Duration::from_millis(200);
        let timeout = Duration::from_millis(2000);
        let mut request_options = RequestOptions::default();
        request_options.set_attempt_timeout(timeout);
        let start = tokio::time::Instant::now();
        let response = send_request(client, request_options, "great success!", Some(delay)).await?;
        assert_eq!(response.message, "great success!");
        assert_eq!(start.elapsed(), delay);

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_timeout_expires() -> anyhow::Result<()> {
        let (endpoint, _server) = start_echo_server_with_paused_time().await?;
        let client = test_client(endpoint).await?;

        let delay = Duration::from_millis(200);
        let timeout = Duration::from_millis(150);
        let mut request_options = RequestOptions::default();
        request_options.set_attempt_timeout(timeout);

        let start = tokio::time::Instant::now();
        let r = send_request(client, request_options, "should timeout", Some(delay)).await;
        assert!(
            r.is_err(),
            "expected an error when timeout={}, got={r:?}",
            timeout.as_millis()
        );
        let err = r.unwrap_err();
        assert!(err.is_timeout(), "{err:?}");

        let elapsed = start.elapsed();
        assert_eq!(elapsed, timeout);

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn response_header_timeout_expires_before_headers() -> anyhow::Result<()> {
        let (endpoint, _server) = start_echo_server_with_paused_time().await?;
        let timeout = Duration::from_secs(1);
        let client = builder(endpoint)
            .with_credentials(test_credentials())
            .with_extension(grpc::ChannelOptions {
                response_header_timeout: Some(timeout),
                ..Default::default()
            })
            .build()
            .await?;
        let start = tokio::time::Instant::now();
        let error = send_request(client, RequestOptions::default(), "echo", Some(2 * timeout))
            .await
            .expect_err("the server delays its response headers");
        assert!(error.is_timeout(), "{error:?}");
        assert_eq!(start.elapsed(), timeout);
        Ok(())
    }

    #[tokio::test]
    async fn response_header_timeout_allows_slow_streams() -> anyhow::Result<()> {
        use google::test::v1::{EchoRequest, EchoResponse};

        let (endpoint, _server) = grpc_server::start_echo_server().await?;
        let client = builder(endpoint)
            .with_credentials(test_credentials())
            .with_extension(grpc::ChannelOptions {
                response_header_timeout: Some(Duration::from_secs(30)),
                ..Default::default()
            })
            .build()
            .await?;
        let response = client
            .server_streaming::<EchoRequest, EchoResponse>(
                tonic::Extensions::new(),
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Expand"),
                EchoRequest {
                    message: "slow".into(),
                    delay_ms: Some(60_000),
                },
                RequestOptions::default(),
                "test-only-api-client/1.0",
                "resource=test",
            )
            .await?;

        // Expand sends headers immediately and delays the first message.
        tokio::time::pause();
        let mut stream = response.into_inner();
        let row = stream.message().await?.expect("a delayed response");
        assert_eq!(row.message, "slow");
        assert!(!row.metadata.contains_key("grpc-timeout"));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_effective_timeout() -> anyhow::Result<()> {
        let (endpoint, _server) = start_echo_server_with_paused_time().await?;
        let client = test_client(endpoint).await?;

        // The first attempt should timeout, because of the attempt timeout of
        // 100ms. The next attempt should timeout, because of the overall
        // timeout at 150ms.
        let attempt_timeout = Duration::from_millis(100);
        let overall_timeout = Duration::from_millis(150);
        let delay = Duration::from_millis(200);

        #[derive(Default, Debug)]
        struct TestBackoffPolicy {
            pub elapsed_on_failure: Arc<Mutex<Option<Duration>>>,
        }

        impl BackoffPolicy for TestBackoffPolicy {
            fn on_failure(&self, state: &RetryState) -> std::time::Duration {
                if state.attempt_count == 1 {
                    *self.elapsed_on_failure.lock().unwrap() =
                        Some(tokio::time::Instant::now().into_std() - state.start);
                }

                std::time::Duration::ZERO
            }
        }

        let elapsed_on_failure = Arc::new(Mutex::new(None));
        let mut request_options: RequestOptions = RequestOptions::default();
        request_options.set_attempt_timeout(attempt_timeout);
        request_options.set_retry_policy(AlwaysRetry.with_time_limit(overall_timeout));
        request_options.set_backoff_policy(TestBackoffPolicy {
            elapsed_on_failure: elapsed_on_failure.clone(),
        });
        disable_throttling(&mut request_options);

        let start = tokio::time::Instant::now();
        let r = send_request(client, request_options, "should timeout", Some(delay)).await;
        assert!(r.is_err(), "expected a timeout error, got={r:?}");
        let err = r.unwrap_err();
        assert!(err.is_timeout(), "{err:?}");

        // Verify the time at which we expect the initial attempt to complete
        let elapsed = elapsed_on_failure
            .lock()
            .unwrap()
            .expect("Backoff policy should be called.");
        assert_eq!(elapsed, attempt_timeout);

        // Verify the time at which we expect the operation to complete
        let elapsed = start.elapsed();
        assert_eq!(elapsed, overall_timeout);

        Ok(())
    }

    #[tokio::test]
    async fn keep_alive_detects_a_silent_connection() -> anyhow::Result<()> {
        use anyhow::Context;
        use grpc_server::start_echo_server;
        use tokio::net::{TcpListener, TcpStream};

        let (endpoint, _server) = start_echo_server().await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let client = builder(format!("http://{}", listener.local_addr()?))
            .with_credentials(test_credentials())
            .with_extension(grpc::ChannelOptions {
                keep_alive_interval: Some(Duration::from_millis(100)),
                keep_alive_timeout: Some(Duration::from_millis(300)),
                ..Default::default()
            })
            .build()
            .await?;

        let warm = tokio::spawn(send_request(
            client.clone(),
            RequestOptions::default(),
            "warm",
            Some(Duration::from_secs(1)),
        ));
        let (mut downstream, _) = listener.accept().await?;
        let address = endpoint
            .strip_prefix("http://")
            .context("expected an HTTP endpoint from the echo server")?;
        let mut upstream = TcpStream::connect(address).await?;
        tokio::select! {
            response = warm => assert_eq!(response??.message, "warm"),
            result = tokio::io::copy_bidirectional(&mut downstream, &mut upstream) =>
                anyhow::bail!("relay closed during warmup: {result:?}"),
        }

        // Both TCP sockets remain open, but the relay stops forwarding HTTP/2 frames.
        let mut options = RequestOptions::default();
        options.set_retry_policy(google_cloud_gax::retry_policy::NeverRetry);
        let request = send_request(client, options, "lost", None);
        let err = tokio::time::timeout(Duration::from_secs(10), request)
            .await?
            .unwrap_err();
        assert!(err.is_transport(), "{err:?}");
        Ok(())
    }

    async fn test_client(endpoint: String) -> ClientBuilderResult<grpc::Client> {
        builder(endpoint)
            .with_credentials(test_credentials())
            .build()
            .await
    }

    fn disable_throttling(o: &mut RequestOptions) {
        o.set_retry_throttler(RetryThrottlerArg::from(
            CircuitBreaker::new(1000, 0, 0).expect("This is a valid configuration"),
        ));
    }

    async fn send_request(
        client: grpc::Client,
        request_options: RequestOptions,
        msg: &str,
        delay: Option<Duration>,
    ) -> Result<google::test::v1::EchoResponse> {
        let extensions = {
            let mut e = tonic::Extensions::new();
            e.insert(tonic::GrpcMethod::new(
                "google.test.v1.EchoServices",
                "Echo",
            ));
            e
        };
        let request = {
            let delay_ms = delay.map(|d| u64::try_from(d.as_millis()).unwrap());
            google::test::v1::EchoRequest {
                message: msg.into(),
                delay_ms,
            }
        };
        client
            .execute(
                extensions,
                http::uri::PathAndQuery::from_static("/google.test.v1.EchoService/Echo"),
                request,
                request_options,
                "test-only-api-client/1.0",
                "name=test-only",
            )
            .await
            .map(tonic::Response::into_inner)
    }
}
