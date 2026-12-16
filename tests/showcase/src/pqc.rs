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

//! Post-Quantum Cryptography (PQC) Transport Verification Tests.
//!
//! This module verifies that `google-cloud-rust` transports support and negotiate
//! post-quantum key exchange algorithms over TLS 1.3:
//!
//! * **Default Hybrid PQC (`X25519MLKEM768`, IANA `0x11ec` / 4588)**: Offered by
//!   default through `rustls` + `aws-lc-rs`.
//! * **Opt-In Pure PQC (`MLKEM1024`, IANA `0x0202` / 514)**: Not offered by default,
//!   and negotiated when the application installs a custom `rustls::crypto::CryptoProvider`
//!   enabling `aws_lc_rs::kx_group::MLKEM1024`.
//!
//! # Verification Mechanism
//!
//! An isolated instance of `gapic-showcase` is spawned with:
//! * `--tls`: Enables Auto-TLS, generating in-memory CA and server certificates.
//! * `--ca-cert-output-file <path>`: Exports the self-signed CA certificate PEM.
//! * `--tls-groups <group>`: Strictly restricts server-accepted key exchange groups
//!   to `0x11ec` (`X25519MLKEM768`) or `0x0202` (`MLKEM1024`).
//!
//! # Scope of Tests
//!
//! 1. **HTTP/REST (`reqwest`)**: Verifies HTTPS unary RPC execution and inspects
//!    the `x-showcase-tls-group` response header.
//! 2. **gRPC (`tonic`)**: Verifies bidirectional streaming (`Echo::chat`) and
//!    unary RPC (`gaxi::grpc::Client::execute`) over HTTP/2 TLS, inspecting the
//!    `x-showcase-tls-group` response metadata header.

use super::{Anonymous, NeverRetry};
use crate::Result;
use anyhow::Error;
use google_cloud_gax::options::RequestOptionsBuilder;
use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
use google_cloud_showcase_v1beta1::client::{Echo, Testing};
use google_cloud_showcase_v1beta1::model::EchoRequest;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};

/// Dedicated port for the hybrid PQC (`0x11ec`) Showcase server to prevent
/// collisions with the standard showcase test suite (running on `:7469`).
const PQC_PORT: &str = ":7471";
/// Dedicated fallback port to prevent collisions with the default `:1337`.
const PQC_FALLBACK_PORT: &str = ":1339";
const PQC_ENDPOINT: &str = "https://localhost:7471";

/// Dedicated port for the pure PQC (`0x0202` / `MLKEM1024`) opt-in Showcase server.
const MLKEM1024_PORT: &str = ":7474";
/// Dedicated fallback port for the `MLKEM1024` opt-in Showcase server.
const MLKEM1024_FALLBACK_PORT: &str = ":1344";
/// Endpoint for a dedicated `gapic-showcase` instance started with
/// `--tls-groups 0x0202`. `MLKEM1024` is disabled by default in Showcase's TLS
/// stack, so guaranteeing that the server enables and strictly enforces
/// `MLKEM1024` requires running a separate instance configured with that group.
const MLKEM1024_ENDPOINT: &str = "https://localhost:7474";

/// Dedicated port for the negative `MLKEM1024` Showcase server (isolated from
/// `MLKEM1024_PORT` so separate test binaries never collide under parallel runners).
const MLKEM1024_NEGATIVE_PORT: &str = ":7475";
/// Dedicated fallback port for the negative `MLKEM1024` Showcase server.
const MLKEM1024_NEGATIVE_FALLBACK_PORT: &str = ":1345";
const MLKEM1024_NEGATIVE_ADDR: &str = "localhost:7475";
const MLKEM1024_NEGATIVE_ENDPOINT: &str = "https://localhost:7475";

const TLS_GROUP_HEADER: &str = "x-showcase-tls-group";
/// IANA TLS named group code for hybrid `X25519MLKEM768` (passed to `--tls-groups`).
const TLS_GROUP_X25519MLKEM768_CODE: &str = "0x11ec";
/// Expected `x-showcase-tls-group` header value for hybrid `X25519MLKEM768`.
const TLS_GROUP_X25519MLKEM768_NAME: &str = "X25519MLKEM768";
/// IANA TLS named group code for pure `MLKEM1024` (passed to `--tls-groups`).
const TLS_GROUP_MLKEM1024_CODE: &str = "0x0202";
/// Expected `x-showcase-tls-group` header value for pure `MLKEM1024`.
const TLS_GROUP_MLKEM1024_NAME: &str = "MLKEM1024";

/// Minimal protobuf wire representation of `EchoRequest` / `EchoResponse` for
/// unary gRPC metadata header inspection via `gaxi::grpc::Client`.
#[derive(Clone, PartialEq, prost::Message)]
struct RawEchoMessage {
    #[prost(string, tag = "1")]
    content: String,
}

/// Guards a running TLS-enabled `gapic-showcase` child process, its exported
/// CA certificate file, and the scoped `SSL_CERT_FILE` environment variable.
struct ShowcaseTlsServer {
    _child: Child,
    _ssl_cert_env: scoped_env::ScopedEnv<String>,
    ca_cert_path: PathBuf,
}

impl Drop for ShowcaseTlsServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.ca_cert_path);
    }
}

/// Main entry point for the default hybrid PQC (`0x11ec`) integration test suite.
///
/// Spawns an isolated `gapic-showcase` server configured with Auto-TLS and pinned to
/// `0x11ec` (`X25519MLKEM768`), configures CA trust, and runs transport verifications.
pub async fn run() -> Result<()> {
    let _guard = google_cloud_test_utils::tracing::enable_tracing();

    let _server = spawn_showcase_tls_server(
        PQC_PORT,
        PQC_FALLBACK_PORT,
        TLS_GROUP_X25519MLKEM768_CODE,
        "x25519mlkem768",
    )
    .await?;

    if let Err(e) = wait_until_ready(PQC_ENDPOINT).await {
        return Err(Error::msg(format!(
            "showcase PQC server is not ready: {e:?}"
        )));
    }

    tracing::info!("testing default hybrid PQC transport (HTTP unary)");
    test_pqc_http(PQC_ENDPOINT, TLS_GROUP_X25519MLKEM768_NAME).await?;

    tracing::info!("testing default hybrid PQC transport (gRPC)");
    test_pqc_grpc(PQC_ENDPOINT, TLS_GROUP_X25519MLKEM768_NAME).await?;

    Ok(())
}

/// Verifies that an unconfigured default client fails the TLS handshake against
/// a `gapic-showcase` server restricted to pure PQC (`0x0202` / `MLKEM1024`).
///
/// Must run in a process that has NOT installed a custom `CryptoProvider` with
/// `MLKEM1024`.
pub async fn run_default_client_rejects_mlkem1024() -> Result<()> {
    let _guard = google_cloud_test_utils::tracing::enable_tracing();

    let _server = spawn_showcase_tls_server(
        MLKEM1024_NEGATIVE_PORT,
        MLKEM1024_NEGATIVE_FALLBACK_PORT,
        TLS_GROUP_MLKEM1024_CODE,
        "mlkem1024_negative",
    )
    .await?;

    wait_for_tcp_ready(MLKEM1024_NEGATIVE_ADDR).await?;

    let client = Echo::builder()
        .with_endpoint(MLKEM1024_NEGATIVE_ENDPOINT)
        .with_credentials(Anonymous::new().build())
        .with_retry_policy(NeverRetry)
        .with_tracing()
        .build()
        .await?;

    // HTTP/REST must fail the TLS handshake.
    let http_err = client
        .echo()
        .set_content("should fail without MLKEM1024 opt-in")
        .send()
        .await
        .expect_err("default HTTP client must fail TLS handshake against --tls-groups 0x0202");
    assert_tls_handshake_failure(&http_err, "HTTP");
    tracing::info!("Verified default HTTP client rejects 0x0202 server: {http_err:?}");

    // gRPC must also fail the TLS handshake.
    let (sender, mut resp_stream) = client.chat().build();
    let _ = sender
        .send(EchoRequest::new().set_content("should fail without MLKEM1024 opt-in"))
        .await;
    drop(sender);
    let grpc_err = resp_stream
        .next()
        .await
        .expect("expected TLS handshake error from gRPC stream")
        .expect_err("default gRPC client must fail TLS handshake against --tls-groups 0x0202");
    assert_tls_handshake_failure(&grpc_err, "gRPC");
    tracing::info!("Verified default gRPC client rejects 0x0202 server: {grpc_err:?}");

    Ok(())
}

fn assert_tls_handshake_failure(err: &google_cloud_gax::error::Error, transport: &str) {
    assert!(
        err.status().is_none(),
        "expected {transport} TLS handshake failure, not RPC status: {err:?}"
    );
    assert!(
        err.is_connect() || err.is_io() || err.is_transport(),
        "expected {transport} connect/io/transport error for TLS handshake failure: {err:?}"
    );
    let mut chain = format!("{err:?}").to_lowercase();
    let mut source = std::error::Error::source(err);
    while let Some(s) = source {
        chain.push_str(&format!(" | {s:?}").to_lowercase());
        source = s.source();
    }
    assert!(
        chain.contains("handshakefailure") || chain.contains("handshake"),
        "expected {transport} TLS handshake failure alert in error chain, got: {chain}"
    );
}

/// Entry point for the isolated pure PQC (`0x0202` / `MLKEM1024`) opt-in test.
///
/// Installs a process-global `rustls::crypto::CryptoProvider` configured with
/// `aws_lc_rs::kx_group::MLKEM1024`, spawns `gapic-showcase` with
/// `--tls --tls-groups 0x0202`, and verifies both HTTP/REST and gRPC transports
/// negotiate `x-showcase-tls-group: MLKEM1024`.
///
/// Because `CryptoProvider::install_default` is process-global and write-once,
/// this function must be invoked from its own integration test binary.
pub async fn run_mlkem1024() -> Result<()> {
    let _guard = google_cloud_test_utils::tracing::enable_tracing();

    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::MLKEM1024];
    rustls::crypto::CryptoProvider::install_default(provider)
        .map_err(|_| Error::msg("CryptoProvider::install_default was already called"))?;

    let _server = spawn_showcase_tls_server(
        MLKEM1024_PORT,
        MLKEM1024_FALLBACK_PORT,
        TLS_GROUP_MLKEM1024_CODE,
        "mlkem1024",
    )
    .await?;

    if let Err(e) = wait_until_ready(MLKEM1024_ENDPOINT).await {
        return Err(Error::msg(format!(
            "showcase MLKEM1024 server is not ready: {e:?}"
        )));
    }

    tracing::info!("testing MLKEM1024 opt-in transport (HTTP unary)");
    test_pqc_http(MLKEM1024_ENDPOINT, TLS_GROUP_MLKEM1024_NAME).await?;

    tracing::info!("testing MLKEM1024 opt-in transport (gRPC)");
    test_pqc_grpc(MLKEM1024_ENDPOINT, TLS_GROUP_MLKEM1024_NAME).await?;

    Ok(())
}

async fn spawn_showcase_tls_server(
    port: &str,
    fallback_port: &str,
    tls_groups: &str,
    label: &str,
) -> Result<ShowcaseTlsServer> {
    let path = super::install().await?;
    let showcase: PathBuf = [path.as_str(), "bin", "gapic-showcase"].iter().collect();

    let ca_cert_path = std::env::temp_dir().join(format!(
        "showcase_pqc_{label}_ca_{}.pem",
        std::process::id()
    ));
    if ca_cert_path.exists() {
        let _ = std::fs::remove_file(&ca_cert_path);
    }

    let ca_cert_path_str = ca_cert_path
        .to_str()
        .ok_or_else(|| Error::msg("temp dir path is not valid UTF-8"))?;

    tracing::info!(
        "starting {showcase:?} on {port} (fallback {fallback_port}) with Auto-TLS (--tls-groups {tls_groups})"
    );
    let mut child = Command::new(&showcase)
        .args([
            "run",
            "--port",
            port,
            "--fallback-port",
            fallback_port,
            "--tls",
            "--ca-cert-output-file",
            ca_cert_path_str,
            "--tls-groups",
            tls_groups,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(anyhow::Error::from)?;
    tracing::info!("started showcase PQC server: {child:?}");

    wait_for_ca_cert(&mut child).await?;
    let ssl_cert_env =
        scoped_env::ScopedEnv::set("SSL_CERT_FILE".to_string(), ca_cert_path_str.to_string());

    Ok(ShowcaseTlsServer {
        _child: child,
        _ssl_cert_env: ssl_cert_env,
        ca_cert_path,
    })
}

async fn wait_for_ca_cert(child: &mut Child) -> Result<()> {
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::msg("failed to capture showcase stdout"))?;
    let mut reader = BufReader::new(stdout).lines();

    let (ca_tx, ca_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut ca_tx = Some(ca_tx);
        while let Ok(Some(line)) = reader.next_line().await {
            tracing::debug!("[gapic-showcase] {line}");
            if line.contains("Wrote autogenerated CA certificate to")
                && let Some(tx) = ca_tx.take()
            {
                let _ = tx.send(());
            }
        }
    });

    match tokio::time::timeout(Duration::from_secs(30), ca_rx).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(Error::msg(
            "showcase process exited or closed stdout before writing CA certificate",
        )),
        Err(_) => Err(Error::msg(
            "timed out waiting for showcase to write CA certificate within 30s",
        )),
    }
}

async fn wait_for_tcp_ready(addr: &str) -> Result<()> {
    for _ in 0..50 {
        if TcpStream::connect(addr).await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(Error::msg(format!(
        "timed out waiting for showcase TCP listener on {addr}"
    )))
}

async fn wait_until_ready(endpoint: &str) -> Result<()> {
    let client = Testing::builder()
        .with_endpoint(endpoint)
        .with_credentials(Anonymous::new().build())
        .with_tracing()
        .build()
        .await?;

    let _list = client
        .list_sessions()
        .with_retry_policy(AlwaysRetry.with_attempt_limit(10))
        .with_attempt_timeout(Duration::from_secs(1))
        .send()
        .await?;
    Ok(())
}

/// Verifies that HTTP unary RPCs (`reqwest`) succeed and negotiate `expected_group`.
async fn test_pqc_http(endpoint: &str, expected_group: &str) -> Result<()> {
    let client = Echo::builder()
        .with_endpoint(endpoint)
        .with_credentials(Anonymous::new().build())
        .with_retry_policy(NeverRetry)
        .with_tracing()
        .build()
        .await?;

    const TEXT: &str = "testing PQC transport compliance (HTTP unary)";
    let response = client.echo().set_content(TEXT).send().await?;
    assert_eq!(response.content, TEXT);

    // Inspect the `x-showcase-tls-group` HTTP response header via an RPC that
    // returns structured error metadata with HTTP headers attached.
    let err = client
        .fail_echo_with_details()
        .set_message("inspect x-showcase-tls-group header")
        .send()
        .await
        .expect_err("fail_echo_with_details must return an error");
    let headers = err
        .http_headers()
        .expect("HTTP error response should include headers");
    let negotiated = headers.get(TLS_GROUP_HEADER).and_then(|v| v.to_str().ok());
    assert_eq!(
        negotiated,
        Some(expected_group),
        "unexpected {TLS_GROUP_HEADER} HTTP response header: {headers:?}"
    );

    tracing::info!("Verified HTTP unary RPC over PQC TLS channel ({expected_group})");
    Ok(())
}

/// Verifies that gRPC streaming (`Echo::chat`) and unary (`gaxi::grpc::Client`)
/// RPCs (`tonic`) succeed and negotiate `expected_group`.
async fn test_pqc_grpc(endpoint: &str, expected_group: &str) -> Result<()> {
    let client = Echo::builder()
        .with_endpoint(endpoint)
        .with_credentials(Anonymous::new().build())
        .with_retry_policy(NeverRetry)
        .with_tracing()
        .build()
        .await?;

    const TOTAL_MESSAGES: usize = 5;
    let (sender, mut resp_stream) = client.chat().build();

    for i in 0..TOTAL_MESSAGES {
        sender
            .send(EchoRequest::new().set_content(format!("pqc-grpc-msg-{i}")))
            .await?;
    }
    drop(sender);

    let mut received = Vec::new();
    while let Some(res) = resp_stream.next().await {
        received.push(res?.content);
    }

    let expected: Vec<String> = (0..TOTAL_MESSAGES)
        .map(|i| format!("pqc-grpc-msg-{i}"))
        .collect();
    assert_eq!(
        received, expected,
        "gRPC streaming message exchange over PQC TLS channel must match"
    );

    // Inspect `x-showcase-tls-group` response metadata via a unary gRPC RPC
    // (`gapic-showcase` injects TLS metadata headers in its unary interceptor).
    let mut config = gaxi::options::ClientConfig::default();
    config.endpoint = Some(endpoint.to_string());
    config.cred = Some(Anonymous::new().build());
    config.retry_policy = Some(Arc::new(NeverRetry));
    config.tracing = true;
    let grpc_client = gaxi::grpc::Client::new(config, endpoint).await?;

    const UNARY_TEXT: &str = "testing PQC transport compliance (gRPC unary)";
    let response: gaxi::grpc::tonic::Response<RawEchoMessage> = grpc_client
        .execute(
            gaxi::grpc::tonic::Extensions::new(),
            http::uri::PathAndQuery::from_static("/google.showcase.v1beta1.Echo/Echo"),
            RawEchoMessage {
                content: UNARY_TEXT.to_string(),
            },
            google_cloud_gax::options::RequestOptions::default(),
            "gl-rust/pqc-test",
            "",
        )
        .await?;
    let negotiated = response
        .metadata()
        .get(TLS_GROUP_HEADER)
        .and_then(|v| v.to_str().ok());
    assert_eq!(
        negotiated,
        Some(expected_group),
        "unexpected {TLS_GROUP_HEADER} gRPC metadata header: {:?}",
        response.metadata()
    );
    assert_eq!(response.get_ref().content, UNARY_TEXT);

    tracing::info!(
        "Verified gRPC streaming and unary RPCs over PQC TLS channel ({expected_group})"
    );
    Ok(())
}
