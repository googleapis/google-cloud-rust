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

//! End-to-end tests for `SPANNER_EMULATOR_HOST` precedence over programmatic
//! `ClientBuilder` options.
//!
//! Kept in a dedicated integration test binary and serialized with `#[serial]` so
//! process-wide environment mutations never race with parallel `--lib` unit tests.

use gaxi::grpc::tonic::Response;
use google_cloud_auth::credentials::{
    CacheableResource, Credentials, CredentialsProvider, EntityTag,
};
use google_cloud_auth::errors::CredentialsError;
use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
use google_cloud_spanner::omni::TlsConfig;
use google_cloud_test_macros::tokio_test_no_panics;
use http::{Extensions, HeaderMap, HeaderValue};
use scoped_env::ScopedEnv;
use serial_test::serial;
use spanner_grpc_mock::google::spanner::v1 as mock_v1;
use spanner_grpc_mock::{MockSpanner, start};
use std::result::Result as StdResult;

const SAMPLE_CA_PEM: &[u8] = include_bytes!("../../../testdata/tls/ca_cert.pem");

#[derive(Debug)]
struct LeakTokenCredentials;

impl CredentialsProvider for LeakTokenCredentials {
    async fn headers(
        &self,
        _extensions: Extensions,
    ) -> StdResult<CacheableResource<HeaderMap>, CredentialsError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer spanner-leak-token"),
        );
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: headers,
        })
    }

    async fn try_universe_domain(&self) -> StdResult<Option<String>, CredentialsError> {
        Ok(Some("googleapis.com".to_string()))
    }
}

#[tokio_test_no_panics]
#[serial]
async fn emulator_overrides_explicit_endpoint() -> anyhow::Result<()> {
    let mut mock = MockSpanner::new();
    mock.expect_create_session().once().returning(|_| {
        Ok(Response::new(mock_v1::Session {
            name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
            ..Default::default()
        }))
    });

    let (address, _server) = start("127.0.0.1:0", mock).await?;
    let host_port = address.strip_prefix("http://").unwrap_or(&address);

    let _emu = ScopedEnv::set("SPANNER_EMULATOR_HOST", host_port);
    let _ud = ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
    let _num = ScopedEnv::remove("SPANNER_NUM_CHANNELS");
    let _dyn = ScopedEnv::remove("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL");

    let spanner = Spanner::builder()
        .with_endpoint("https://spanner.googleapis.com")
        .build()
        .await?;
    let _db_client = spanner
        .database_client("projects/p/instances/i/databases/d")
        .build()
        .await?;

    Ok(())
}

#[tokio_test_no_panics]
#[serial]
async fn emulator_replaces_explicit_credentials() -> anyhow::Result<()> {
    let mut mock = MockSpanner::new();
    mock.expect_create_session().once().returning(|req| {
        assert!(
            req.metadata().get("authorization").is_none(),
            "emulator requests must never transmit explicit bearer credentials: {:?}",
            req.metadata()
        );
        Ok(Response::new(mock_v1::Session {
            name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
            ..Default::default()
        }))
    });

    let (address, _server) = start("127.0.0.1:0", mock).await?;
    let host_port = address.strip_prefix("http://").unwrap_or(&address);

    let _emu = ScopedEnv::set("SPANNER_EMULATOR_HOST", host_port);
    let _ud = ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
    let _num = ScopedEnv::remove("SPANNER_NUM_CHANNELS");
    let _dyn = ScopedEnv::remove("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL");

    let spanner = Spanner::builder()
        .with_credentials(Credentials::from(LeakTokenCredentials))
        .build()
        .await?;
    let _db_client = spanner
        .database_client("projects/p/instances/i/databases/d")
        .build()
        .await?;

    Ok(())
}

#[tokio_test_no_panics]
#[serial]
async fn emulator_succeeds_with_non_gdu_universe_domain() -> anyhow::Result<()> {
    let mut mock = MockSpanner::new();
    mock.expect_create_session().once().returning(|_| {
        Ok(Response::new(mock_v1::Session {
            name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
            ..Default::default()
        }))
    });

    let (address, _server) = start("127.0.0.1:0", mock).await?;
    let host_port = address.strip_prefix("http://").unwrap_or(&address);

    let _emu = ScopedEnv::set("SPANNER_EMULATOR_HOST", host_port);
    let _ud = ScopedEnv::set("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "tpc.example");
    let _num = ScopedEnv::remove("SPANNER_NUM_CHANNELS");
    let _dyn = ScopedEnv::remove("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL");

    let spanner = Spanner::builder()
        .with_universe_domain("tpc.example")
        .with_credentials(Credentials::from(LeakTokenCredentials))
        .build()
        .await?;
    let _db_admin = spanner.database_admin_builder().build().await?;
    let _inst_admin = spanner.instance_admin_builder().build().await?;
    let _db_client = spanner
        .database_client("projects/p/instances/i/databases/d")
        .build()
        .await?;

    Ok(())
}

#[tokio_test_no_panics]
#[serial]
async fn emulator_rejects_empty_and_invalid_host() {
    let _ud = ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
    let _num = ScopedEnv::remove("SPANNER_NUM_CHANNELS");
    let _dyn = ScopedEnv::remove("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL");

    let invalid_hosts = [
        "",
        "   ",
        "/",
        "///",
        "https://127.0.0.1:9010",
        "grpc://127.0.0.1:9010",
        "http://user:pass@127.0.0.1:9010",
        "127.0.0.1:0",
        "http://127.0.0.1:9010/path",
        "127.0.0.1:9010/path",
        "http://127.0.0.1:9010?q=1",
    ];

    for invalid_host in invalid_hosts {
        let _emu = ScopedEnv::set("SPANNER_EMULATOR_HOST", invalid_host);
        let err = Spanner::builder().build().await.expect_err(&format!(
            "invalid SPANNER_EMULATOR_HOST '{invalid_host}' must fail"
        ));
        assert!(
            err.is_transport(),
            "expected transport error for '{invalid_host}', got {err:?}"
        );
    }
}

#[tokio_test_no_panics]
#[serial]
async fn emulator_overrides_omni_tls() -> anyhow::Result<()> {
    let mut mock = MockSpanner::new();
    mock.expect_create_session().once().returning(|_| {
        Ok(Response::new(mock_v1::Session {
            name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
            ..Default::default()
        }))
    });

    let (address, _server) = start("127.0.0.1:0", mock).await?;
    let _emu = ScopedEnv::set("SPANNER_EMULATOR_HOST", &address);
    let _ud = ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");
    let _num = ScopedEnv::remove("SPANNER_NUM_CHANNELS");
    let _dyn = ScopedEnv::remove("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL");

    let tls_config = TlsConfig::new().with_root_certificate_pem(SAMPLE_CA_PEM);
    let spanner = Spanner::builder()
        .with_endpoint("https://spanner.internal:15000")
        .with_omni_tls(tls_config)
        .build()
        .await?;
    let _db_client = spanner
        .database_client("projects/p/instances/i/databases/d")
        .build()
        .await?;

    Ok(())
}
