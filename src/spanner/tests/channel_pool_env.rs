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

//! End-to-end tests for `SPANNER_NUM_CHANNELS` and
//! `SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL` precedence over programmatic
//! `ClientBuilder` options.
//!
//! Kept in a dedicated integration test binary and serialized with `#[serial]` so
//! process-wide environment mutations never race with parallel `--lib` unit tests.

use gaxi::grpc::tonic::Response;
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_spanner::channel_pool::{
    ChannelPoolConfig, DynamicChannelPoolConfig, StaticChannelPoolConfig,
};
use google_cloud_spanner::client::{Spanner, SpannerBuilderExt};
use google_cloud_test_macros::tokio_test_no_panics;
use scoped_env::ScopedEnv;
use serial_test::serial;
use spanner_grpc_mock::google::spanner::v1 as mock_v1;
use spanner_grpc_mock::{MockSpanner, start};

#[tokio_test_no_panics]
#[serial]
async fn pool_env_vars_override_builder_options() -> anyhow::Result<()> {
    let mut mock = MockSpanner::new();
    mock.expect_create_session().once().returning(|_| {
        Ok(Response::new(mock_v1::Session {
            name: "projects/p/instances/i/databases/d/sessions/123".to_string(),
            ..Default::default()
        }))
    });

    let (address, _server) = start("127.0.0.1:0", mock).await?;
    let _emu = ScopedEnv::remove("SPANNER_EMULATOR_HOST");
    let _ud = ScopedEnv::remove("GOOGLE_CLOUD_UNIVERSE_DOMAIN");

    // 1. Env pool tuning overrides programmatic DynamicChannelPoolConfig.
    {
        let _num = ScopedEnv::set("SPANNER_NUM_CHANNELS", "2");
        let _dyn = ScopedEnv::set("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL", "false");
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(
                DynamicChannelPoolConfig::new()
                    .with_initial_channels(4)
                    .with_min_channels(4),
            )
            .build()
            .await?;
        let expected_config = ChannelPoolConfig::Static(StaticChannelPoolConfig::new(2));
        let debug = format!("{spanner:?}");
        assert!(
            debug.contains(&format!("config: {expected_config:?}")),
            "expected static 2-channel config in debug output: {debug}"
        );
        assert!(
            debug.contains("active_channels: 2"),
            "expected 2 active channels in debug output: {debug}"
        );
        let _db_client = spanner
            .database_client("projects/p/instances/i/databases/d")
            .build()
            .await?;
    }

    // 2. Env pool tuning overrides programmatic StaticChannelPoolConfig with dynamic pool.
    {
        let _num = ScopedEnv::set("SPANNER_NUM_CHANNELS", "3");
        let _dyn = ScopedEnv::set("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL", "true");
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig::new(1))
            .build()
            .await?;
        let expected_config = ChannelPoolConfig::Dynamic(
            DynamicChannelPoolConfig::default()
                .with_initial_channels(3)
                .with_min_channels(3),
        );
        let debug = format!("{spanner:?}");
        assert!(
            debug.contains(&format!("config: {expected_config:?}")),
            "expected dynamic 3-channel config in debug output: {debug}"
        );
        assert!(
            debug.contains("active_channels: 3"),
            "expected 3 active channels in debug output: {debug}"
        );
    }

    // 3. Unrecognized SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL preserves programmatic dynamic pool.
    {
        let _num = ScopedEnv::remove("SPANNER_NUM_CHANNELS");
        let _dyn = ScopedEnv::set("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL", "enabled");
        let custom_dynamic = DynamicChannelPoolConfig::new()
            .with_initial_channels(3)
            .with_min_channels(3)
            .with_max_channels(10);
        let spanner = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(custom_dynamic.clone())
            .build()
            .await?;
        let expected_config = ChannelPoolConfig::Dynamic(custom_dynamic);
        let debug = format!("{spanner:?}");
        assert!(
            debug.contains(&format!("config: {expected_config:?}")),
            "expected programmatic dynamic config in debug output: {debug}"
        );
        assert!(
            debug.contains("active_channels: 3"),
            "expected 3 active channels in debug output: {debug}"
        );
    }

    // 4. Invalid SPANNER_NUM_CHANNELS fails fast despite valid programmatic StaticChannelPoolConfig.
    {
        let _num = ScopedEnv::set("SPANNER_NUM_CHANNELS", "not_a_number");
        let _dyn = ScopedEnv::remove("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL");
        let err = Spanner::builder()
            .with_endpoint(address.clone())
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig::new(2))
            .build()
            .await
            .expect_err("invalid SPANNER_NUM_CHANNELS must override programmatic config and fail");
        assert!(err.is_transport(), "expected transport error, got {err:?}");
    }

    // 5. Out-of-range SPANNER_NUM_CHANNELS fails fast despite valid programmatic StaticChannelPoolConfig.
    {
        let _num = ScopedEnv::set("SPANNER_NUM_CHANNELS", "300");
        let _dyn = ScopedEnv::set("SPANNER_ENABLE_DYNAMIC_CHANNEL_POOL", "true");
        let err = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .with_channel_pool(StaticChannelPoolConfig::new(2))
            .build()
            .await
            .expect_err("excessive SPANNER_NUM_CHANNELS must fail validation");
        assert!(err.is_transport(), "expected transport error, got {err:?}");
    }

    Ok(())
}
