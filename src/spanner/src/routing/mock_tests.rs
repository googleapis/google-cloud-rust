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

//! Mock server integration tests for Spanner location-aware routing and multi-server topologies.
//!
//! This test suite exercises:
//! - Inline `CacheUpdate` observation and cache population across single-use queries/reads, read-write
//!   transactions (commits, batch DML), write-only mutations, and partitioned DML.
//! - Direct multi-server routing, connection pre-warming, and gateway fallback on cache misses.
//! - Replica selection (leader vs. read-only replicas, candidate pool distribution, distance-tier
//!   prioritization, and directed read filtering).
//! - Cooldown and failure failover (leader cooldown fallback, replica skip/cooldown failover, and recovery).
//! - Dynamic range updates (split updates, generation ordering, and boundary lookups).
//! - Transaction affinity isolation across concurrent transactions and independence for read-only transactions.
//! - Proactive background cache synchronization via `CacheSubscriber`.

use crate::RequestOptions;
use crate::client::{Channel, Spanner, SpannerBuilderExt};
use crate::database_client::DatabaseClient;
use crate::generated::gapic_dataplane::stub::Spanner as SpannerStub;
use crate::key;
use crate::key::KeySet;
use crate::model::directed_read_options::replica_selection::Type as ReplicaType;
use crate::model::directed_read_options::{
    ExcludeReplicas, IncludeReplicas, ReplicaSelection, Replicas,
};
use crate::model::execute_batch_dml_request::Statement as BatchStatement;
use crate::model::key_recipe::part::{NullOrder, Order, ValueType};
use crate::model::key_recipe::{Part, Target};
use crate::model::tablet::Role;
use crate::model::transaction_options::{ReadOnly, ReadWrite};
use crate::model::{
    BeginTransactionRequest, CacheUpdate as ModelCacheUpdate, CommitRequest, DirectedReadOptions,
    ExecuteBatchDmlRequest, ExecuteSqlRequest, Group as ModelGroup, KeyRecipe,
    PartitionQueryRequest, PartitionReadRequest, Range as ModelRange, RecipeList, RollbackRequest,
    Tablet as ModelTablet, TransactionOptions, TransactionSelector, Type, TypeCode,
};
use crate::mutation::Mutation;
use crate::omni::{InstanceType, TlsConfig};
use crate::read::ReadRequest;
use crate::read_write_transaction::ReadWriteTransaction;
use crate::retry_delay::{ProtoRetryInfo, extract_status_code_from_error};
use crate::routing::connection_cache::ConnectionCache;
use crate::routing::directed_read::select_eligible_tablets_for_directed_read;
use crate::routing::key_range_cache::RangeMode;
use crate::routing::location_router::RoutingContext;
use crate::routing::server_connection::ServerConnection;
use crate::statement::Statement;
use crate::test::test_client_config;
use bytes::Bytes;
use gaxi::grpc::tonic::transport::server::TcpIncoming;
use gaxi::grpc::tonic::transport::{
    Certificate, ClientTlsConfig, Identity, Server, ServerTlsConfig,
};
use gaxi::grpc::tonic::{Code as TonicCode, MetadataMap, Response, Status as TonicStatus};
use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::options::RequestOptionsBuilder as _;
use google_cloud_gax::retry_policy::NeverRetry;
use google_cloud_test_macros::tokio_test_no_panics;
use mockall::Sequence;
use prost::Message as _;
use prost_types::{Duration as ProtoDuration, Timestamp, Value};
use spanner_grpc_mock::MockSpanner;
use spanner_grpc_mock::google::rpc::Status;
use spanner_grpc_mock::google::spanner::v1 as mock_v1;
use spanner_grpc_mock::google::spanner::v1::spanner_server::SpannerServer;
use spanner_grpc_mock::start;
use std::error::Error as StdError;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[tokio_test_no_panics]
async fn single_use_query_ingests_inline_cache_update_and_populates_caches() -> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_execute_streaming_sql().returning(|_| {
        let partial_result_set = sample_int64_partial_result_set(
            "SingerId",
            "42",
            Some(sample_mock_cache_update(
                123456789,
                5001,
                "tablet-5001-leader.spanner.internal:15000",
                "tablet-5001-follower.spanner.internal:15000",
            )),
        );
        let (sender, receiver) = mpsc::channel(1);
        sender
            .try_send(Ok(partial_result_set))
            .expect("should send partial result set");
        Ok(Response::from(receiver))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    assert_eq!(
        database_client.database_id(),
        Some(0),
        "database ID should initially be 0 before any cache update"
    );

    let transaction = database_client.single_use().build();
    let statement = Statement::builder("SELECT SingerId FROM Singers WHERE SingerId = 42").build();
    let mut result_set = transaction.execute_query(statement).await?;

    let row = result_set.next().await;
    assert!(row.is_some(), "result set should yield at least one row");
    let row = row.expect("row must exist")?;
    assert_eq!(row.raw_values().len(), 1, "row should have 1 column");

    assert_eq!(
        database_client.database_id(),
        Some(123456789),
        "database ID should match the ingested cache update"
    );

    let recipe_cache = database_client
        .key_recipe_cache()
        .expect("key recipe cache must be present");
    assert!(
        recipe_cache.get_table_recipe("Singers").is_some(),
        "Singers table recipe should be cached"
    );

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let range_lookup =
        router
            .key_range_cache()
            .find_range(b"singer_500", &[], RangeMode::CoveringSplit);
    assert!(
        range_lookup.is_some(),
        "key range covering singer_500 must be cached"
    );
    let cached_range = range_lookup.expect("cached range must exist");
    assert_eq!(
        cached_range.group_uid, 5001,
        "cached range must map to group 5001"
    );

    let group = router
        .key_range_cache()
        .get_group(5001)
        .expect("group 5001 must exist");
    assert_eq!(
        group.tablets.len(),
        2,
        "group should have leader and follower tablets"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn single_use_read_ingests_inline_cache_update() -> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_streaming_read().returning(|_| {
        let partial_result_set = sample_int64_partial_result_set(
            "SingerId",
            "100",
            Some(sample_mock_cache_update(
                987654321,
                7001,
                "tablet-7001-leader.spanner.internal:15000",
                "tablet-7001-follower.spanner.internal:15000",
            )),
        );
        let (sender, receiver) = mpsc::channel(1);
        sender
            .try_send(Ok(partial_result_set))
            .expect("should send streaming read partial result set");
        Ok(Response::from(receiver))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let transaction = database_client.single_use().build();
    let read_request = ReadRequest::builder("Singers", vec!["SingerId"])
        .with_keys(KeySet::all())
        .build();
    let mut result_set = transaction.execute_read(read_request).await?;

    let row = result_set.next().await;
    assert!(row.is_some(), "read should yield at least one row");

    assert_eq!(
        database_client.database_id(),
        Some(987654321),
        "database ID should update after streaming read"
    );

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let cached_range =
        router
            .key_range_cache()
            .find_range(b"singer_200", &[], RangeMode::CoveringSplit);
    assert!(
        cached_range.is_some(),
        "range covering singer_200 should be cached"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn read_write_transaction_commit_ingests_cache_update_and_sends_route_to_leader()
-> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_begin_transaction().returning(|_| {
        Ok(Response::new(mock_v1::Transaction {
            id: vec![1, 2, 3, 4],
            ..Default::default()
        }))
    });

    mock.expect_commit().returning(|request| {
        let headers = request.metadata();
        assert_eq!(
            headers
                .get("x-goog-spanner-route-to-leader")
                .and_then(|header_value| header_value.to_str().ok()),
            Some("true"),
            "commit request must include x-goog-spanner-route-to-leader header"
        );

        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000000,
                nanos: 0,
            }),
            cache_update: Some(sample_mock_cache_update(
                555555,
                9001,
                "tablet-9001-leader.spanner.internal:15000",
                "tablet-9001-follower.spanner.internal:15000",
            )),
            ..Default::default()
        }))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let runner = database_client.read_write_transaction().build();
    runner
        .run(|transaction: ReadWriteTransaction| async move {
            transaction.buffer(vec![
                Mutation::new_insert_builder("Singers")
                    .set("SingerId")
                    .to(101i64)
                    .set("Name")
                    .to("Alice")
                    .build(),
            ])?;
            Ok(())
        })
        .await?;

    assert_eq!(
        database_client.database_id(),
        Some(555555),
        "database ID should update after commit"
    );

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let cached_range =
        router
            .key_range_cache()
            .find_range(b"singer_100", &[], RangeMode::CoveringSplit);
    assert!(
        cached_range.is_some(),
        "range covering singer_100 should be cached from commit"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn read_write_transaction_batch_dml_ingests_cache_update() -> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_begin_transaction().returning(|_| {
        Ok(Response::new(mock_v1::Transaction {
            id: vec![1, 2, 3, 4],
            ..Default::default()
        }))
    });

    mock.expect_execute_batch_dml().returning(|_| {
        Ok(Response::new(mock_v1::ExecuteBatchDmlResponse {
            result_sets: vec![mock_v1::ResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    transaction: Some(mock_v1::Transaction {
                        id: vec![1, 2, 3, 4],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                cache_update: Some(sample_mock_cache_update(
                    333333,
                    4001,
                    "tablet-4001-leader.spanner.internal:15000",
                    "tablet-4001-follower.spanner.internal:15000",
                )),
                stats: Some(mock_v1::ResultSetStats {
                    row_count: Some(mock_v1::result_set_stats::RowCount::RowCountExact(1)),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            status: Some(Status {
                code: 0,
                ..Default::default()
            }),
            ..Default::default()
        }))
    });

    mock.expect_commit().returning(|_| {
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000001,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let runner = database_client.read_write_transaction().build();
    runner
        .run(|transaction: ReadWriteTransaction| async move {
            transaction
                .execute_batch_update(vec![Statement::from("UPDATE Singers SET Active = true")])
                .await?;
            Ok(())
        })
        .await?;

    assert_eq!(
        database_client.database_id(),
        Some(333333),
        "database ID should update after batch DML"
    );

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let cached_range =
        router
            .key_range_cache()
            .find_range(b"singer_300", &[], RangeMode::CoveringSplit);
    assert!(
        cached_range.is_some(),
        "range covering singer_300 should be cached from batch DML"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn write_only_transaction_ingests_cache_update() -> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_commit().returning(|_| {
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000002,
                nanos: 0,
            }),
            cache_update: Some(sample_mock_cache_update(
                222222,
                3001,
                "tablet-3001-leader.spanner.internal:15000",
                "tablet-3001-follower.spanner.internal:15000",
            )),
            ..Default::default()
        }))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(202i64)
        .set("Name")
        .to("Bob")
        .build();

    let transaction = database_client.write_only_transaction().build();
    transaction.write_at_least_once(vec![mutation]).await?;

    assert_eq!(
        database_client.database_id(),
        Some(222222),
        "database ID should update after write_at_least_once"
    );

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let cached_range =
        router
            .key_range_cache()
            .find_range(b"singer_400", &[], RangeMode::CoveringSplit);
    assert!(
        cached_range.is_some(),
        "range covering singer_400 should be cached from write_at_least_once"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn partitioned_dml_ingests_cache_update() -> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_begin_transaction().returning(|_| {
        Ok(Response::new(mock_v1::Transaction {
            id: vec![1, 2, 3, 4],
            ..Default::default()
        }))
    });
    mock.expect_execute_streaming_sql().returning(|_| {
        let partial_result_set = mock_v1::PartialResultSet {
            stats: Some(mock_v1::ResultSetStats {
                row_count: Some(mock_v1::result_set_stats::RowCount::RowCountLowerBound(50)),
                ..Default::default()
            }),
            cache_update: Some(sample_mock_cache_update(
                444444,
                6001,
                "tablet-6001-leader.spanner.internal:15000",
                "tablet-6001-follower.spanner.internal:15000",
            )),
            last: true,
            ..Default::default()
        };
        let (sender, receiver) = mpsc::channel(1);
        sender
            .try_send(Ok(partial_result_set))
            .expect("should send partial result set");
        Ok(Response::from(receiver))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let affected_rows = database_client
        .partitioned_dml_transaction()
        .build()
        .execute_update(Statement::from(
            "UPDATE Singers SET Active = true WHERE true",
        ))
        .await?;

    assert_eq!(affected_rows, 50, "partitioned DML should affect 50 rows");

    assert_eq!(
        database_client.database_id(),
        Some(444444),
        "database ID should update after partitioned DML"
    );

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let cached_range =
        router
            .key_range_cache()
            .find_range(b"singer_500", &[], RangeMode::CoveringSplit);
    assert!(
        cached_range.is_some(),
        "range covering singer_500 should be cached from partitioned DML"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn database_id_switch_clears_stale_caches_and_rejects_older_generations() -> anyhow::Result<()>
{
    let mock = create_base_mock();
    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest initial generation (database_id = 100)
    let initial_update = sample_model_cache_update(
        100,
        1001,
        "tablet-1001-leader.spanner.internal:15000",
        "tablet-1001-follower.spanner.internal:15000",
    );
    database_client.observe_cache_update(Some(initial_update));

    assert_eq!(
        database_client.database_id(),
        Some(100),
        "initial database ID should be 100"
    );
    assert!(
        router
            .key_range_cache()
            .find_range(b"singer_100", &[], RangeMode::CoveringSplit)
            .is_some(),
        "initial range should be present"
    );

    // Ingest newer generation (database_id = 200)
    let mut newer_update = sample_model_cache_update(
        200,
        2001,
        "tablet-2001-leader.spanner.internal:15000",
        "tablet-2001-follower.spanner.internal:15000",
    );
    newer_update.range[0].start_key = Bytes::from_static(b"newer_001");
    newer_update.range[0].limit_key = Bytes::from_static(b"newer_999");
    database_client.observe_cache_update(Some(newer_update));

    assert_eq!(
        database_client.database_id(),
        Some(200),
        "database ID should advance to 200"
    );
    assert!(
        router
            .key_range_cache()
            .find_range(b"singer_100", &[], RangeMode::CoveringSplit)
            .is_none(),
        "older generation ranges must be cleared on database ID transition"
    );
    assert!(
        router
            .key_range_cache()
            .find_range(b"newer_100", &[], RangeMode::CoveringSplit)
            .is_some(),
        "newer generation range must be present"
    );

    // Ingest stale generation (database_id = 150 < 200)
    let stale_update = sample_model_cache_update(
        150,
        3001,
        "tablet-3001-leader.spanner.internal:15000",
        "tablet-3001-follower.spanner.internal:15000",
    );
    database_client.observe_cache_update(Some(stale_update));

    assert_eq!(
        database_client.database_id(),
        Some(200),
        "database ID must not regress on stale update"
    );
    assert!(
        router
            .key_range_cache()
            .find_range(b"newer_100", &[], RangeMode::CoveringSplit)
            .is_some(),
        "valid generation ranges must remain intact"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn multi_server_routing_resolves_and_prewarms_tablet_endpoint() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_tablet = create_base_mock();
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest a cache update advertising the tablet mock server address
    let update = sample_model_cache_update(
        1001,
        8001,
        &tablet_address,
        "tablet-8001-follower.spanner.internal:15000",
    );
    database_client.observe_cache_update(Some(update));

    // Ensure connection cache has pre-warmed / connected to the tablet address
    let connection_cache = router.connection_cache();
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _prewarmed = connection_cache.get(&tablet_address, client_config).await?;

    // Route request targeting key inside the cached range
    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: true,
        ..Default::default()
    };
    let resolved = router.resolve_connection(&context);
    assert_eq!(
        resolved.address(),
        tablet_address,
        "routing must resolve directly to the tablet mock server"
    );

    // Route request targeting key outside any cached range -> falls back to gateway
    let unmapped_context = RoutingContext {
        routing_key: Some(b"unknown_key_999"),
        prefer_leader: true,
        ..Default::default()
    };
    let fallback = router.resolve_connection(&unmapped_context);
    assert_eq!(
        fallback.address(),
        gateway_address,
        "routing must fall back to the default gateway on cache miss"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn multi_replica_power_of_two_selection_distributes_requests() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_replica1 = create_base_mock();
    let (replica1_address, _replica1_server) = start("127.0.0.1:0", mock_replica1).await?;

    let mock_replica2 = create_base_mock();
    let (replica2_address, _replica2_server) = start("127.0.0.1:0", mock_replica2).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest cache update with two follower replicas
    let update = sample_model_cache_update(2002, 9001, &replica1_address, &replica2_address);
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&replica1_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&replica2_address, client_config)
        .await?;

    let group = router
        .key_range_cache()
        .get_group(9001)
        .expect("group 9001 must exist");

    // 1. Deterministically verify that both follower replicas are in the eligible candidate pool
    assert_eq!(
        group.eligible_replica_indices.len(),
        2,
        "group should have exactly 2 eligible follower replicas for load balancing"
    );
    let candidate_addresses: Vec<&str> = group
        .eligible_replica_indices
        .iter()
        .map(|&index| group.tablets[index].server_address.as_str())
        .collect();
    assert!(
        candidate_addresses.contains(&replica1_address.as_str()),
        "candidate pool must contain replica 1"
    );
    assert!(
        candidate_addresses.contains(&replica2_address.as_str()),
        "candidate pool must contain replica 2"
    );

    // 2. Deterministically verify that resolution returns one of the eligible candidate replicas
    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: false,
        ..Default::default()
    };
    let connection = router.resolve_connection(&context);
    let address = connection.address();
    assert!(
        address == replica1_address || address == replica2_address,
        "routing resolution must select an eligible candidate replica"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn non_leader_failover_when_candidate_replica_skipped() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_replica1 = create_base_mock();
    let (replica1_address, _replica1_server) = start("127.0.0.1:0", mock_replica1).await?;

    let mock_replica2 = create_base_mock();
    let (replica2_address, _replica2_server) = start("127.0.0.1:0", mock_replica2).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest topology where replica 1 is skipped, leaving only replica 2 eligible
    let update_skip1 = ModelCacheUpdate {
        database_id: 2003,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid: 9002,
            split_id: 9002,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 9002,
            leader_index: -1,
            tablets: vec![
                ModelTablet {
                    tablet_uid: 9001,
                    server_address: replica1_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: true,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: 9002,
                    server_address: replica2_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update_skip1));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&replica1_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&replica2_address, client_config)
        .await?;

    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: false,
        ..Default::default()
    };

    assert_eq!(
        router.resolve_connection(&context).address(),
        replica2_address,
        "when replica 1 is skipped, resolution must deterministically route to replica 2"
    );

    // Ingest update where replica 2 is skipped, leaving replica 1 eligible
    let update_skip2 = ModelCacheUpdate {
        database_id: 2003,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid: 9002,
            split_id: 9002,
            generation: Bytes::from_static(b"gen_2"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 9002,
            leader_index: -1,
            tablets: vec![
                ModelTablet {
                    tablet_uid: 9001,
                    server_address: replica1_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_2"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: 9002,
                    server_address: replica2_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_2"),
                    distance: 1,
                    skip: true,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_2"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update_skip2));

    assert_eq!(
        router.resolve_connection(&context).address(),
        replica1_address,
        "when replica 2 is skipped, resolution must deterministically route to replica 1"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn transaction_affinity_lifecycle_binds_and_clears_affinity() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_tablet = create_base_mock();
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let update = sample_model_cache_update(
        3003,
        7001,
        &tablet_address,
        "tablet-7001-follower.spanner.internal:15000",
    );
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let transaction_id = b"transaction-affinity-test-123";

    // First request in transaction: has routing key, establishes affinity to tablet
    let initial_context = RoutingContext {
        transaction_id: Some(transaction_id),
        use_transaction_affinity: true,
        routing_key: Some(b"singer_500"),
        prefer_leader: true,
    };
    let initial_connection = router.resolve_connection(&initial_context);
    assert_eq!(
        initial_connection.address(),
        tablet_address,
        "first transaction request should resolve to tablet replica"
    );

    // Second request in transaction: no routing key provided, but uses transaction affinity
    let subsequent_context = RoutingContext {
        transaction_id: Some(transaction_id),
        use_transaction_affinity: true,
        routing_key: None,
        prefer_leader: true,
    };
    let pinned_connection = router.resolve_connection(&subsequent_context);
    assert_eq!(
        pinned_connection.address(),
        tablet_address,
        "subsequent request in same transaction must be pinned to the affinity address"
    );

    // Clear transaction affinity (simulating commit or rollback)
    router.clear_transaction_affinity(transaction_id);

    // Subsequent request after affinity cleared: falls back to default gateway
    let post_commit_context = RoutingContext {
        transaction_id: Some(transaction_id),
        use_transaction_affinity: true,
        routing_key: None,
        prefer_leader: true,
    };
    let fallback_connection = router.resolve_connection(&post_commit_context);
    assert_eq!(
        fallback_connection.address(),
        gateway_address,
        "clearing transaction affinity must restore default fallback routing"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn read_only_transaction_does_not_bind_affinity_and_routes_independently()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_tablet1 = create_base_mock();
    let (tablet1_address, _tablet1_server) = start("127.0.0.1:0", mock_tablet1).await?;

    let mock_tablet2 = create_base_mock();
    let (tablet2_address, _tablet2_server) = start("127.0.0.1:0", mock_tablet2).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest two distinct ranges mapping to tablet 1 and tablet 2
    let update = ModelCacheUpdate {
        database_id: 3004,
        range: vec![
            ModelRange {
                start_key: Bytes::from_static(b"a"),
                limit_key: Bytes::from_static(b"m"),
                group_uid: 1001,
                split_id: 1001,
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
            ModelRange {
                start_key: Bytes::from_static(b"m"),
                limit_key: Bytes::from_static(b"z"),
                group_uid: 1002,
                split_id: 1002,
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
        ],
        group: vec![
            ModelGroup {
                group_uid: 1001,
                leader_index: 0,
                tablets: vec![ModelTablet {
                    tablet_uid: 1001,
                    server_address: tablet1_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                }],
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
            ModelGroup {
                group_uid: 1002,
                leader_index: 0,
                tablets: vec![ModelTablet {
                    tablet_uid: 1002,
                    server_address: tablet2_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                }],
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
        ],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet1_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&tablet2_address, client_config)
        .await?;

    let read_only_txn_id = b"read-only-txn-xyz";

    // Request 1 targeting range [a, m) with use_transaction_affinity: false
    let context_range1 = RoutingContext {
        transaction_id: Some(read_only_txn_id),
        use_transaction_affinity: false,
        routing_key: Some(b"f"),
        prefer_leader: false,
    };
    let connection1 = router.resolve_connection(&context_range1);
    assert_eq!(
        connection1.address(),
        tablet1_address,
        "first read-only query must route to tablet 1"
    );

    // Request 2 targeting range [m, z) with same transaction_id should route independently to tablet 2
    let context_range2 = RoutingContext {
        transaction_id: Some(read_only_txn_id),
        use_transaction_affinity: false,
        routing_key: Some(b"p"),
        prefer_leader: false,
    };
    let connection2 = router.resolve_connection(&context_range2);
    assert_eq!(
        connection2.address(),
        tablet2_address,
        "second read-only query in same transaction must route independently to tablet 2"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn concurrent_transactions_bind_independent_affinities() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_tablet1 = create_base_mock();
    let (tablet1_address, _tablet1_server) = start("127.0.0.1:0", mock_tablet1).await?;

    let mock_tablet2 = create_base_mock();
    let (tablet2_address, _tablet2_server) = start("127.0.0.1:0", mock_tablet2).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let update = ModelCacheUpdate {
        database_id: 3005,
        range: vec![
            ModelRange {
                start_key: Bytes::from_static(b"a"),
                limit_key: Bytes::from_static(b"m"),
                group_uid: 1001,
                split_id: 1001,
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
            ModelRange {
                start_key: Bytes::from_static(b"m"),
                limit_key: Bytes::from_static(b"z"),
                group_uid: 1002,
                split_id: 1002,
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
        ],
        group: vec![
            ModelGroup {
                group_uid: 1001,
                leader_index: 0,
                tablets: vec![ModelTablet {
                    tablet_uid: 1001,
                    server_address: tablet1_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                }],
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
            ModelGroup {
                group_uid: 1002,
                leader_index: 0,
                tablets: vec![ModelTablet {
                    tablet_uid: 1002,
                    server_address: tablet2_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                }],
                generation: Bytes::from_static(b"gen_1"),
                _unknown_fields: Default::default(),
            },
        ],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet1_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&tablet2_address, client_config)
        .await?;

    let txn_1 = b"transaction-1";
    let txn_2 = b"transaction-2";

    // Bind Txn 1 to tablet 1
    let context_txn1 = RoutingContext {
        transaction_id: Some(txn_1),
        use_transaction_affinity: true,
        routing_key: Some(b"f"),
        prefer_leader: true,
    };
    let connection1 = router.resolve_connection(&context_txn1);
    assert_eq!(
        connection1.address(),
        tablet1_address,
        "txn 1 binds to tablet 1"
    );

    // Bind Txn 2 to tablet 2
    let context_txn2 = RoutingContext {
        transaction_id: Some(txn_2),
        use_transaction_affinity: true,
        routing_key: Some(b"p"),
        prefer_leader: true,
    };
    let connection2 = router.resolve_connection(&context_txn2);
    assert_eq!(
        connection2.address(),
        tablet2_address,
        "txn 2 binds to tablet 2"
    );

    // Subsequent calls with no routing key verify isolation
    let pinned_txn1 = RoutingContext {
        transaction_id: Some(txn_1),
        use_transaction_affinity: true,
        routing_key: None,
        prefer_leader: true,
    };
    let pinned_txn2 = RoutingContext {
        transaction_id: Some(txn_2),
        use_transaction_affinity: true,
        routing_key: None,
        prefer_leader: true,
    };

    assert_eq!(
        router.resolve_connection(&pinned_txn1).address(),
        tablet1_address,
        "txn 1 remains pinned to tablet 1"
    );
    assert_eq!(
        router.resolve_connection(&pinned_txn2).address(),
        tablet2_address,
        "txn 2 remains pinned to tablet 2"
    );

    // Clear Txn 1 -> Txn 2 remains untouched
    router.clear_transaction_affinity(txn_1);
    assert_ne!(
        router.resolve_connection(&pinned_txn1).address(),
        tablet1_address,
        "clearing txn 1 resets its affinity"
    );
    assert_eq!(
        router.resolve_connection(&pinned_txn2).address(),
        tablet2_address,
        "txn 2 affinity remains valid after txn 1 is cleared"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn directed_read_routes_to_matching_location_and_role() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_central = create_base_mock();
    let (central_address, _central_server) = start("127.0.0.1:0", mock_central).await?;

    let mock_east = create_base_mock();
    let (east_address, _east_server) = start("127.0.0.1:0", mock_east).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    // Ingest custom topology with central and east replicas
    let update = ModelCacheUpdate {
        database_id: 4004,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid: 4001,
            split_id: 4001,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 4001,
            leader_index: 0,
            tablets: vec![
                ModelTablet {
                    tablet_uid: 4001,
                    server_address: central_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: 4002,
                    server_address: east_address.clone(),
                    location: "us-east1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 2,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let directed_options = DirectedReadOptions {
        replicas: Some(Replicas::IncludeReplicas(Box::new(IncludeReplicas {
            replica_selections: vec![ReplicaSelection {
                location: "us-east1".to_string(),
                r#type: ReplicaType::ReadOnly,
                _unknown_fields: Default::default(),
            }],
            auto_failover_disabled: false,
            _unknown_fields: Default::default(),
        }))),
        _unknown_fields: Default::default(),
    };

    let router = database_client
        .location_router()
        .expect("location router present");
    let group = router
        .key_range_cache()
        .get_group(4001)
        .expect("group 4001 must exist");

    let eligible = select_eligible_tablets_for_directed_read(
        &group.tablets,
        Some(0),
        false,
        Some(&directed_options),
    );

    assert_eq!(
        eligible.len(),
        1,
        "directed read must match exactly 1 replica"
    );
    assert_eq!(
        eligible[0].server_address, east_address,
        "directed read targeting us-east1 must select the east replica"
    );

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&central_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&east_address, client_config)
        .await?;

    let context = RoutingContext {
        transaction_id: None,
        routing_key: Some(b"singer_001"),
        prefer_leader: false,
        use_transaction_affinity: false,
    };
    let route = router.resolve_route(&context, Some(&directed_options), 4004, None, 1, None);
    assert_eq!(
        route.connection.address(),
        east_address,
        "LocationRouter with directed read targeting us-east1 must route to the east replica"
    );
    assert_eq!(
        route.routing_hint.as_ref().map(|hint| hint.tablet_uid),
        Some(4002),
        "RoutingHint must record the matched east tablet UID"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn end_to_end_single_use_read_with_directed_read_options_routes_to_matching_replica()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_central = create_base_mock();
    let (central_address, _central_server) = start("127.0.0.1:0", mock_central).await?;

    let mut mock_east = create_base_mock();
    let east_called = Arc::new(AtomicBool::new(false));
    let east_called_clone = Arc::clone(&east_called);
    mock_east.expect_streaming_read().returning(move |request| {
        east_called_clone.store(true, Ordering::SeqCst);
        let hint = request
            .get_ref()
            .routing_hint
            .as_ref()
            .expect("routing hint must be present on routed request");
        assert_eq!(
            hint.tablet_uid, 4002,
            "routing hint must target east tablet 4002"
        );
        let partial_result_set = sample_int64_partial_result_set("SingerId", "100", None);
        let (sender, receiver) = mpsc::channel(1);
        let _ = sender.try_send(Ok(partial_result_set));
        Ok(Response::from(receiver))
    });
    let (east_address, _east_server) = start("127.0.0.1:0", mock_east).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let update = ModelCacheUpdate {
        database_id: 4004,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b""),
            limit_key: Bytes::from_static(b""),
            group_uid: 4001,
            split_id: 4001,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 4001,
            leader_index: 0,
            tablets: vec![
                ModelTablet {
                    tablet_uid: 4001,
                    server_address: central_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: 4002,
                    server_address: east_address.clone(),
                    location: "us-east1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 2,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: Some(RecipeList {
            schema_generation: Bytes::from_static(b"schema_v1"),
            recipe: vec![KeyRecipe {
                target: Some(Target::TableName("Singers".to_string())),
                part: vec![
                    Part {
                        tag: 100,
                        order: Order::Unspecified,
                        null_order: NullOrder::Unspecified,
                        r#type: None,
                        struct_identifiers: vec![],
                        value_type: None,
                        _unknown_fields: Default::default(),
                    },
                    Part {
                        tag: 0,
                        order: Order::Ascending,
                        null_order: NullOrder::NullsFirst,
                        r#type: Some(Type {
                            code: TypeCode::Int64,
                            ..Default::default()
                        }),
                        struct_identifiers: vec![],
                        value_type: Some(ValueType::Identifier("SingerId".to_string())),
                        _unknown_fields: Default::default(),
                    },
                ],
                _unknown_fields: Default::default(),
            }],
            _unknown_fields: Default::default(),
        }),
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&central_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&east_address, client_config)
        .await?;

    let directed_options = DirectedReadOptions {
        replicas: Some(Replicas::IncludeReplicas(Box::new(IncludeReplicas {
            replica_selections: vec![ReplicaSelection {
                location: "us-east1".to_string(),
                r#type: ReplicaType::ReadOnly,
                _unknown_fields: Default::default(),
            }],
            auto_failover_disabled: false,
            _unknown_fields: Default::default(),
        }))),
        _unknown_fields: Default::default(),
    };

    let transaction = database_client.single_use().build();
    let read_request = ReadRequest::builder("Singers", vec!["SingerId"])
        .with_keys(KeySet::from(key![100i64]))
        .set_directed_read_options(directed_options)
        .build();

    let mut result_set = transaction.execute_read(read_request).await?;
    let row = result_set.next().await;
    assert!(row.is_some(), "read should return at least one row");
    assert!(
        east_called.load(Ordering::SeqCst),
        "streaming_read request must be dispatched directly to mock_east server"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn directed_read_exclude_replicas_filters_out_excluded_locations() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(&gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let update = ModelCacheUpdate {
        database_id: 4005,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid: 4005,
            split_id: 4005,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 4005,
            leader_index: 0,
            tablets: vec![
                ModelTablet {
                    tablet_uid: 5001,
                    server_address: "central-node:15000".to_string(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: 5002,
                    server_address: "east-node:15000".to_string(),
                    location: "us-east1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let exclude_options = DirectedReadOptions {
        replicas: Some(Replicas::ExcludeReplicas(Box::new(ExcludeReplicas {
            replica_selections: vec![ReplicaSelection {
                location: "us-central1".to_string(),
                r#type: ReplicaType::ReadOnly,
                _unknown_fields: Default::default(),
            }],
            _unknown_fields: Default::default(),
        }))),
        _unknown_fields: Default::default(),
    };

    let router = database_client
        .location_router()
        .expect("location router present");
    let group = router
        .key_range_cache()
        .get_group(4005)
        .expect("group 4005 must exist");

    let eligible = select_eligible_tablets_for_directed_read(
        &group.tablets,
        None,
        false,
        Some(&exclude_options),
    );

    assert_eq!(
        eligible.len(),
        1,
        "excluding us-central1 must leave only the east replica"
    );
    assert_eq!(
        eligible[0].server_address, "east-node:15000",
        "eligible replica must be east-node"
    );

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get("central-node:15000", client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get("east-node:15000", client_config)
        .await?;

    let context = RoutingContext {
        transaction_id: None,
        routing_key: Some(b"singer_001"),
        prefer_leader: false,
        use_transaction_affinity: false,
    };
    let route = router.resolve_route(&context, Some(&exclude_options), 4005, None, 2, None);
    assert_eq!(
        route.connection.address(),
        "east-node:15000",
        "LocationRouter excluding us-central1 must route to the east replica"
    );
    assert_eq!(
        route.routing_hint.as_ref().map(|hint| hint.tablet_uid),
        Some(5002),
        "RoutingHint must record the matched east tablet UID"
    );

    // When directed read options match no replica, route must fall back to default gateway
    let no_match_options = DirectedReadOptions {
        replicas: Some(Replicas::IncludeReplicas(Box::new(IncludeReplicas {
            replica_selections: vec![ReplicaSelection {
                location: "europe-west1".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }))),
        ..Default::default()
    };
    let route_fallback =
        router.resolve_route(&context, Some(&no_match_options), 4005, None, 3, None);
    assert_eq!(
        route_fallback.connection.address(),
        gateway_address,
        "must fall back to default gateway when directed read options match no replica"
    );
    assert_eq!(
        route_fallback
            .routing_hint
            .as_ref()
            .map(|hint| hint.tablet_uid),
        Some(0),
        "RoutingHint must record tablet_uid 0 on gateway fallback"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn multi_region_distance_tier_prioritizes_local_replicas() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_local = create_base_mock();
    let (local_address, _local_server) = start("127.0.0.1:0", mock_local).await?;

    let mock_remote = create_base_mock();
    let (remote_address, _remote_server) = start("127.0.0.1:0", mock_remote).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let update = ModelCacheUpdate {
        database_id: 6001,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid: 6001,
            split_id: 6001,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 6001,
            leader_index: -1,
            tablets: vec![
                ModelTablet {
                    tablet_uid: 6001,
                    server_address: local_address.clone(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: 6002,
                    server_address: remote_address.clone(),
                    location: "europe-west1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 10,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&local_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&remote_address, client_config)
        .await?;

    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: false,
        ..Default::default()
    };

    // When both local (dist=1) and remote (dist=10) are present, resolution strictly selects the local replica
    for _ in 0..10 {
        let connection = router.resolve_connection(&context);
        assert_eq!(
            connection.address(),
            local_address,
            "routing resolution must prioritize local distance tier replicas"
        );
    }

    Ok(())
}

#[tokio_test_no_panics]
async fn endpoint_cooldown_leader_on_cooldown_falls_back_to_follower_then_gateway()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_leader = create_base_mock();
    let (leader_address, _leader_server) = start("127.0.0.1:0", mock_leader).await?;

    let mock_follower = create_base_mock();
    let (follower_address, _follower_server) = start("127.0.0.1:0", mock_follower).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let update = sample_model_cache_update(777, 8001, &leader_address, &follower_address);
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&leader_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&follower_address, client_config)
        .await?;

    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: true,
        ..Default::default()
    };

    let resolved_connection = router.resolve_connection(&context);
    assert_eq!(
        resolved_connection.address(),
        leader_address,
        "should resolve to leader address before cooldown"
    );

    // Place the leader on cooldown
    router.cooldown_tracker().record_failure(&leader_address);

    // When the leader is on cooldown, prefer_leader: true requests fall back to a healthy follower replica in the group
    let resolved_fallback = router.resolve_connection(&context);
    assert_eq!(
        resolved_fallback.address(),
        follower_address,
        "prefer_leader request must fall back to healthy follower replica when leader is on cooldown"
    );

    // Place the follower on cooldown as well
    router.cooldown_tracker().record_failure(&follower_address);

    // When all replicas in the group are on cooldown, router falls back to default gateway
    let resolved_gateway = router.resolve_connection(&context);
    assert_eq!(
        resolved_gateway.address(),
        gateway_address,
        "request must fall back to default gateway when all group replicas are on cooldown"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn endpoint_cooldown_recovers_after_clear() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_leader = create_base_mock();
    let (leader_address, _leader_server) = start("127.0.0.1:0", mock_leader).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let update = sample_model_cache_update(
        888,
        8002,
        &leader_address,
        "tablet-8002-follower.spanner.internal:15000",
    );
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&leader_address, client_config)
        .await?;

    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: true,
        ..Default::default()
    };

    router.cooldown_tracker().record_failure(&leader_address);
    assert_eq!(
        router.resolve_connection(&context).address(),
        gateway_address,
        "single replica on cooldown falls back to default gateway"
    );

    // Clear cooldown state
    router.cooldown_tracker().clear();

    assert_eq!(
        router.resolve_connection(&context).address(),
        leader_address,
        "clearing cooldown restores routing eligibility for the tablet"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn all_replicas_on_cooldown_falls_back_to_gateway() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_rep1 = create_base_mock();
    let (rep1_address, _rep1_server) = start("127.0.0.1:0", mock_rep1).await?;

    let mock_rep2 = create_base_mock();
    let (rep2_address, _rep2_server) = start("127.0.0.1:0", mock_rep2).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let update = sample_model_cache_update(999, 9001, &rep1_address, &rep2_address);
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&rep1_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&rep2_address, client_config)
        .await?;

    // Mark both replicas on cooldown
    router.cooldown_tracker().record_failure(&rep1_address);
    router.cooldown_tracker().record_failure(&rep2_address);

    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: false,
        ..Default::default()
    };

    let resolved = router.resolve_connection(&context);
    assert_eq!(
        resolved.address(),
        gateway_address,
        "when all replicas are on cooldown, routing must gracefully fall back to gateway"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn skipped_tablets_fall_back_to_gateway() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let update = ModelCacheUpdate {
        database_id: 111,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid: 1111,
            split_id: 1111,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 1111,
            leader_index: 0,
            tablets: vec![ModelTablet {
                tablet_uid: 1111,
                server_address: "skipped-leader:15000".to_string(),
                location: "us-central1".to_string(),
                role: Role::ReadWrite,
                incarnation: Bytes::from_static(b"inc_1"),
                distance: 1,
                skip: true,
                _unknown_fields: Default::default(),
            }],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router present");
    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: true,
        ..Default::default()
    };

    let resolved = router.resolve_connection(&context);
    assert_eq!(
        resolved.address(),
        gateway_address,
        "tablets marked skip: true must be bypassed, falling back to gateway"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn split_updates_replaces_parent_ranges_and_routes_to_new_groups() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    // Ingest initial wide range [a, z)
    let initial_update = ModelCacheUpdate {
        database_id: 500,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"a"),
            limit_key: Bytes::from_static(b"z"),
            group_uid: 5001,
            split_id: 5001,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 5001,
            leader_index: 0,
            tablets: vec![ModelTablet {
                tablet_uid: 5001,
                server_address: "tablet-5001:15000".to_string(),
                location: "us-central1".to_string(),
                role: Role::ReadWrite,
                incarnation: Bytes::from_static(b"inc_1"),
                distance: 1,
                skip: false,
                _unknown_fields: Default::default(),
            }],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(initial_update));

    let router = database_client
        .location_router()
        .expect("location router present");
    assert_eq!(
        router
            .key_range_cache()
            .find_range(b"f", &[], RangeMode::CoveringSplit)
            .expect("range for f must exist")
            .group_uid,
        5001
    );

    // Ingest split: [a, m) -> group 6001, [m, z) -> group 6002 with gen_2
    let split_update = ModelCacheUpdate {
        database_id: 500,
        range: vec![
            ModelRange {
                start_key: Bytes::from_static(b"a"),
                limit_key: Bytes::from_static(b"m"),
                group_uid: 6001,
                split_id: 6001,
                generation: Bytes::from_static(b"gen_2"),
                _unknown_fields: Default::default(),
            },
            ModelRange {
                start_key: Bytes::from_static(b"m"),
                limit_key: Bytes::from_static(b"z"),
                group_uid: 6002,
                split_id: 6002,
                generation: Bytes::from_static(b"gen_2"),
                _unknown_fields: Default::default(),
            },
        ],
        group: vec![
            ModelGroup {
                group_uid: 6001,
                leader_index: 0,
                tablets: vec![ModelTablet {
                    tablet_uid: 6001,
                    server_address: "tablet-6001:15000".to_string(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_2"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                }],
                generation: Bytes::from_static(b"gen_2"),
                _unknown_fields: Default::default(),
            },
            ModelGroup {
                group_uid: 6002,
                leader_index: 0,
                tablets: vec![ModelTablet {
                    tablet_uid: 6002,
                    server_address: "tablet-6002:15000".to_string(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_2"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                }],
                generation: Bytes::from_static(b"gen_2"),
                _unknown_fields: Default::default(),
            },
        ],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(split_update));

    assert_eq!(
        router
            .key_range_cache()
            .find_range(b"f", &[], RangeMode::CoveringSplit)
            .expect("range for f must exist")
            .group_uid,
        6001,
        "key f in [a, m) must route to split group 6001"
    );
    assert_eq!(
        router
            .key_range_cache()
            .find_range(b"r", &[], RangeMode::CoveringSplit)
            .expect("range for r must exist")
            .group_uid,
        6002,
        "key r in [m, z) must route to split group 6002"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn overlapping_key_range_stale_generation_rejected() -> anyhow::Result<()> {
    let mock = create_base_mock();
    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest gen_2 range
    let update_gen2 = ModelCacheUpdate {
        database_id: 100,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"a"),
            limit_key: Bytes::from_static(b"z"),
            group_uid: 2000,
            split_id: 2000,
            generation: Bytes::from_static(b"gen_2"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 2000,
            leader_index: 0,
            tablets: vec![ModelTablet {
                tablet_uid: 2000,
                server_address: "node-gen2:15000".to_string(),
                location: "us-central1".to_string(),
                role: Role::ReadWrite,
                incarnation: Bytes::from_static(b"inc_2"),
                distance: 1,
                skip: false,
                _unknown_fields: Default::default(),
            }],
            generation: Bytes::from_static(b"gen_2"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update_gen2));

    let range = router
        .key_range_cache()
        .find_range(b"f", &[], RangeMode::CoveringSplit)
        .expect("range for f must exist");
    assert_eq!(range.group_uid, 2000);
    assert_eq!(range.generation.as_ref(), b"gen_2");

    // Ingest stale gen_1 update covering the same range
    let update_gen1 = ModelCacheUpdate {
        database_id: 100,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"a"),
            limit_key: Bytes::from_static(b"z"),
            group_uid: 1000,
            split_id: 1000,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 1000,
            leader_index: 0,
            tablets: vec![ModelTablet {
                tablet_uid: 1000,
                server_address: "node-gen1:15000".to_string(),
                location: "us-central1".to_string(),
                role: Role::ReadWrite,
                incarnation: Bytes::from_static(b"inc_1"),
                distance: 1,
                skip: false,
                _unknown_fields: Default::default(),
            }],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update_gen1));

    // Range must remain gen_2 and group 2000
    let range_after = router
        .key_range_cache()
        .find_range(b"f", &[], RangeMode::CoveringSplit)
        .expect("range for f must still exist");
    assert_eq!(
        range_after.group_uid, 2000,
        "stale gen_1 update must not overwrite active gen_2 range"
    );
    assert_eq!(
        range_after.generation.as_ref(),
        b"gen_2",
        "cached generation must remain gen_2"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn key_range_boundary_lookup_covering_split() -> anyhow::Result<()> {
    let mock = create_base_mock();
    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest range [singer_100, singer_200)
    let update = ModelCacheUpdate {
        database_id: 50,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_100"),
            limit_key: Bytes::from_static(b"singer_200"),
            group_uid: 7777,
            split_id: 7777,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid: 7777,
            leader_index: 0,
            tablets: vec![ModelTablet {
                tablet_uid: 7777,
                server_address: "node-7777:15000".to_string(),
                location: "us-central1".to_string(),
                role: Role::ReadWrite,
                incarnation: Bytes::from_static(b"inc_1"),
                distance: 1,
                skip: false,
                _unknown_fields: Default::default(),
            }],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: None,
        _unknown_fields: Default::default(),
    };
    database_client.observe_cache_update(Some(update));

    let cache = router.key_range_cache();

    // 1. Exact start_key (inclusive) -> Found
    let start_match = cache.find_range(b"singer_100", &[], RangeMode::CoveringSplit);
    assert!(
        start_match.is_some(),
        "start_key is inclusive and must match"
    );
    assert_eq!(start_match.expect("start_key match").group_uid, 7777);

    // 2. Middle of range -> Found
    let middle_match = cache.find_range(b"singer_150", &[], RangeMode::CoveringSplit);
    assert!(middle_match.is_some(), "middle key must match");

    // 3. Last internal key -> Found
    let last_internal_match = cache.find_range(b"singer_199", &[], RangeMode::CoveringSplit);
    assert!(
        last_internal_match.is_some(),
        "key before limit_key must match"
    );

    // 4. Exact limit_key (exclusive) -> None
    let limit_match = cache.find_range(b"singer_200", &[], RangeMode::CoveringSplit);
    assert!(
        limit_match.is_none(),
        "limit_key is exclusive and must not match"
    );

    // 5. Out of range keys -> None
    assert!(
        cache
            .find_range(b"singer_050", &[], RangeMode::CoveringSplit)
            .is_none()
    );
    assert!(
        cache
            .find_range(b"singer_250", &[], RangeMode::CoveringSplit)
            .is_none()
    );

    // 6. Empty key -> None
    assert!(
        cache
            .find_range(b"", &[], RangeMode::CoveringSplit)
            .is_none()
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn composite_key_recipe_ingestion_and_extraction() -> anyhow::Result<()> {
    let mut mock = create_base_mock();
    mock.expect_execute_streaming_sql().returning(|_| {
        let partial_result_set = mock_v1::PartialResultSet {
            metadata: Some(mock_v1::ResultSetMetadata {
                row_type: Some(mock_v1::StructType {
                    fields: vec![mock_v1::struct_type::Field {
                        name: "AlbumTitle".to_string(),
                        r#type: Some(mock_v1::Type {
                            code: mock_v1::TypeCode::String as i32,
                            ..Default::default()
                        }),
                    }],
                }),
                ..Default::default()
            }),
            values: vec![Value {
                kind: Some(prost_types::value::Kind::StringValue(
                    "Total Rust".to_string(),
                )),
            }],
            cache_update: Some(mock_v1::CacheUpdate {
                database_id: 8888,
                range: vec![],
                group: vec![],
                key_recipes: Some(mock_v1::RecipeList {
                    schema_generation: b"schema_v2".to_vec(),
                    recipe: vec![mock_v1::KeyRecipe {
                        target: Some(mock_v1::key_recipe::Target::TableName("Albums".to_string())),
                        part: vec![
                            mock_v1::key_recipe::Part {
                                tag: 200,
                                order: 0,
                                null_order: 0,
                                r#type: None,
                                struct_identifiers: vec![],
                                value_type: None,
                            },
                            mock_v1::key_recipe::Part {
                                tag: 0,
                                order: mock_v1::key_recipe::part::Order::Ascending as i32,
                                null_order: mock_v1::key_recipe::part::NullOrder::NullsFirst as i32,
                                r#type: Some(mock_v1::Type {
                                    code: mock_v1::TypeCode::Int64 as i32,
                                    ..Default::default()
                                }),
                                struct_identifiers: vec![],
                                value_type: Some(mock_v1::key_recipe::part::ValueType::Identifier(
                                    "SingerId".to_string(),
                                )),
                            },
                            mock_v1::key_recipe::Part {
                                tag: 0,
                                order: mock_v1::key_recipe::part::Order::Descending as i32,
                                null_order: mock_v1::key_recipe::part::NullOrder::NullsLast as i32,
                                r#type: Some(mock_v1::Type {
                                    code: mock_v1::TypeCode::Int64 as i32,
                                    ..Default::default()
                                }),
                                struct_identifiers: vec![],
                                value_type: Some(mock_v1::key_recipe::part::ValueType::Identifier(
                                    "AlbumId".to_string(),
                                )),
                            },
                        ],
                    }],
                }),
            }),
            last: true,
            ..Default::default()
        };
        let (sender, receiver) = mpsc::channel(1);
        sender
            .try_send(Ok(partial_result_set))
            .expect("should send composite recipe partial result set");
        Ok(Response::from(receiver))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    let transaction = database_client.single_use().build();
    let statement = Statement::builder("SELECT AlbumTitle FROM Albums WHERE SingerId = 1").build();
    let mut result_set = transaction.execute_query(statement).await?;
    let _ = result_set.next().await;

    let recipe_cache = database_client
        .key_recipe_cache()
        .expect("key recipe cache must be present");
    let album_recipe = recipe_cache
        .get_table_recipe("Albums")
        .expect("Albums table recipe must be cached");

    assert_eq!(
        album_recipe.part.len(),
        3,
        "composite recipe should contain 3 parts (table tag, SingerId, AlbumId)"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn concurrent_cache_updates_and_lookups_are_thread_safe() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = Arc::new(
        spanner
            .database_client("projects/test-project/instances/test-instance/databases/test-db")
            .with_location_aware_routing(true)
            .build()
            .await?,
    );

    let client_clone1 = Arc::clone(&database_client);
    let client_clone2 = Arc::clone(&database_client);

    // Task 1: Repeatedly ingests cache updates
    let updater_handle = tokio::spawn(async move {
        for index in 0..100 {
            let update = sample_model_cache_update(
                index + 1,
                1000 + index,
                &format!("node-{index}:15000"),
                &format!("node-follower-{index}:15000"),
            );
            client_clone1.observe_cache_update(Some(update));
            tokio::task::yield_now().await;
        }
    });

    // Task 2: Concurrently resolves connections
    let reader_handle = tokio::spawn(async move {
        for _ in 0..200 {
            if let Some(router) = client_clone2.location_router() {
                let context = RoutingContext {
                    routing_key: Some(b"singer_500"),
                    prefer_leader: true,
                    ..Default::default()
                };
                let _connection = router.resolve_connection(&context);
            }
            tokio::task::yield_now().await;
        }
    });

    let (updater_result, reader_result) = tokio::join!(updater_handle, reader_handle);
    updater_result.expect("updater task must complete cleanly");
    reader_result.expect("reader task must complete cleanly");

    Ok(())
}

#[tokio_test_no_panics]
async fn latency_aware_selection_prefers_lower_latency_replica() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mock_fast = create_base_mock();
    let (fast_address, _fast_server) = start("127.0.0.1:0", mock_fast).await?;

    let mock_slow = create_base_mock();
    let (slow_address, _slow_server) = start("127.0.0.1:0", mock_slow).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Ingest cache update with two follower replicas
    let update = sample_model_cache_update(4001, 4001, &fast_address, &slow_address);
    database_client.observe_cache_update(Some(update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&fast_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&slow_address, client_config)
        .await?;

    // Record 5ms latency for fast node and 500ms latency for slow node via DatabaseClient
    database_client.record_latency(4001, &fast_address, Duration::from_millis(5));
    database_client.record_latency(4001, &slow_address, Duration::from_millis(500));

    let context = RoutingContext {
        routing_key: Some(b"singer_500"),
        prefer_leader: false,
        ..Default::default()
    };

    // LocationRouter P2C selection compares fast (5ms) vs slow (500ms) and resolves to fast replica
    for _ in 0..10 {
        let connection = router.resolve_connection(&context);
        assert_eq!(
            connection.address(),
            fast_address,
            "router must consistently select the lower-latency replica"
        );
    }

    Ok(())
}

#[tokio_test_no_panics]
async fn proactive_cache_subscriber_streams_update_to_router() -> anyhow::Result<()> {
    let (attempt_sender, mut attempt_receiver) = mpsc::channel(4);
    let mut mock = MockSpanner::new();
    mock.expect_create_session().returning(|_| {
        Ok(Response::new(mock_v1::Session {
            name:
                "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1"
                    .to_string(),
            ..Default::default()
        }))
    });
    let update = sample_mock_cache_update(
        888888,
        9999,
        "tablet-9999-leader.spanner.internal:15000",
        "tablet-9999-follower.spanner.internal:15000",
    );

    mock.expect_fetch_cache_update().returning(move |_| {
        let _ = attempt_sender.try_send(());
        let (stream_sender, stream_receiver) = mpsc::channel(4);
        let _ = stream_sender.try_send(Ok(update.clone()));
        Ok(Response::from(stream_receiver))
    });

    let (database_client, _spanner, _server) = setup_mock_database_client(mock).await?;

    assert!(
        database_client.cache_subscriber().is_some(),
        "cache subscriber must be started by database_client"
    );

    // Deterministically wait for the initial connection and subsequent reconnection attempt,
    // which guarantees that the first stream's CacheUpdate was completely ingested into KeyRangeCache.
    attempt_receiver
        .recv()
        .await
        .expect("initial connection attempt should arrive");
    attempt_receiver
        .recv()
        .await
        .expect("reconnection attempt should arrive after first stream finishes");

    let router = database_client
        .location_router()
        .expect("location router present");
    let found_range = router
        .key_range_cache()
        .find_range(b"singer_500", &[], RangeMode::CoveringSplit)
        .expect("KeyRangeCache should receive streamed range from CacheSubscriber");
    assert_eq!(
        found_range.group_uid, 9999,
        "cached range must map to streamed group 9999"
    );
    assert_eq!(
        database_client.database_id(),
        Some(888888),
        "database_client.database_id() must immediately reflect the database ID from subscriber stream"
    );

    // Ingest a stale inline update with an older database ID (111111 < 888888)
    let stale_update = sample_model_cache_update(
        111111,
        1111,
        "stale-leader.spanner.internal:15000",
        "stale-follower.spanner.internal:15000",
    );
    database_client.observe_cache_update(Some(stale_update));

    assert_eq!(
        database_client.database_id(),
        Some(888888),
        "stale inline update must not regress database_id established by subscriber"
    );
    let preserved_range = router
        .key_range_cache()
        .find_range(b"singer_500", &[], RangeMode::CoveringSplit)
        .expect("streamed range must be preserved");
    assert_eq!(
        preserved_range.group_uid, 9999,
        "streamed ranges must not be wiped by stale inline update"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_commit_routes_to_affinity_address_and_clears_affinity() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_commit_received = Arc::new(AtomicBool::new(false));
    let tablet_commit_received_clone = Arc::clone(&tablet_commit_received);
    mock_tablet.expect_commit().returning(move |_| {
        tablet_commit_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000001,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let transaction_id = b"tx-commit-affinity-test";
    router.record_transaction_affinity(transaction_id, &tablet_address);
    assert_eq!(
        router.get_transaction_affinity(transaction_id),
        Some(Arc::from(tablet_address.as_str())),
        "affinity must be recorded before commit"
    );

    let commit_request = CommitRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_transaction_id(Bytes::copy_from_slice(transaction_id));

    let response = database_client
        .commit(commit_request, RequestOptions::default(), None)
        .await?;

    assert!(
        tablet_commit_received.load(Ordering::SeqCst),
        "commit request must be routed directly to the tablet affinity connection"
    );
    assert_eq!(
        response
            .commit_timestamp
            .as_ref()
            .map(|timestamp| timestamp.seconds()),
        Some(1700000001),
        "commit response timestamp must match mock"
    );
    assert_eq!(
        router.get_transaction_affinity(transaction_id),
        None,
        "commit completion must clear transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rollback_routes_to_affinity_address_and_clears_affinity() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_rollback_received = Arc::new(AtomicBool::new(false));
    let tablet_rollback_received_clone = Arc::clone(&tablet_rollback_received);
    mock_tablet.expect_rollback().returning(move |_| {
        tablet_rollback_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(()))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let transaction_id = b"tx-rollback-affinity-test";
    router.record_transaction_affinity(transaction_id, &tablet_address);
    assert_eq!(
        router.get_transaction_affinity(transaction_id),
        Some(Arc::from(tablet_address.as_str())),
        "affinity must be recorded before rollback"
    );

    let rollback_request = RollbackRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_transaction_id(Bytes::copy_from_slice(transaction_id));

    database_client
        .rollback(rollback_request, RequestOptions::default(), None)
        .await?;

    assert!(
        tablet_rollback_received.load(Ordering::SeqCst),
        "rollback request must be routed directly to the tablet affinity connection"
    );
    assert_eq!(
        router.get_transaction_affinity(transaction_id),
        None,
        "rollback completion must clear transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_single_use_commit_routes_to_leader_tablet_replica() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet_leader = create_base_mock();
    let leader_commit_received = Arc::new(AtomicBool::new(false));
    let leader_commit_received_clone = Arc::clone(&leader_commit_received);
    mock_tablet_leader.expect_commit().returning(move |_| {
        leader_commit_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000002,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });
    let (tablet_leader_address, _tablet_leader_server) =
        start("127.0.0.1:0", mock_tablet_leader).await?;

    let mock_tablet_follower = create_base_mock();
    let (tablet_follower_address, _tablet_follower_server) =
        start("127.0.0.1:0", mock_tablet_follower).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(
        10101,
        8001,
        &tablet_leader_address,
        &tablet_follower_address,
    );
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8001,
        split_id: 8001,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_leader_address, client_config)
        .await?;

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(101i64)
        .set("Name")
        .to("Alice")
        .build();

    let commit_request = CommitRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_mutations(vec![mutation.build_proto()]);

    let response = database_client
        .commit(commit_request, RequestOptions::default(), None)
        .await?;

    assert!(
        leader_commit_received.load(Ordering::SeqCst),
        "single-use commit must route directly to the leader tablet replica"
    );
    assert_eq!(
        response
            .commit_timestamp
            .as_ref()
            .map(|timestamp| timestamp.seconds()),
        Some(1700000002),
        "commit response timestamp must match mock"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_begin_transaction_with_mutation_key_routes_to_leader_and_records_affinity()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet_leader = create_base_mock();
    let leader_begin_received = Arc::new(AtomicBool::new(false));
    let leader_begin_received_clone = Arc::clone(&leader_begin_received);
    mock_tablet_leader
        .expect_begin_transaction()
        .returning(move |_| {
            leader_begin_received_clone.store(true, Ordering::SeqCst);
            Ok(Response::new(mock_v1::Transaction {
                id: b"tx-begin-routed-123".to_vec(),
                ..Default::default()
            }))
        });
    let (tablet_leader_address, _tablet_leader_server) =
        start("127.0.0.1:0", mock_tablet_leader).await?;

    let mock_tablet_follower = create_base_mock();
    let (tablet_follower_address, _tablet_follower_server) =
        start("127.0.0.1:0", mock_tablet_follower).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(
        10102,
        8002,
        &tablet_leader_address,
        &tablet_follower_address,
    );
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8002,
        split_id: 8002,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_leader_address, client_config)
        .await?;

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(101i64)
        .build();

    let begin_request = BeginTransactionRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_options(TransactionOptions::default().set_read_write(ReadWrite::default()))
        .set_mutation_key(mutation.build_proto());

    let response = database_client
        .begin_transaction(begin_request, RequestOptions::default(), None)
        .await?;

    assert!(
        leader_begin_received.load(Ordering::SeqCst),
        "explicit begin transaction with mutation key must route to the leader tablet"
    );
    assert_eq!(
        response.id.as_ref(),
        b"tx-begin-routed-123",
        "transaction ID must match mock"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-begin-routed-123"),
        Some(Arc::from(tablet_leader_address.as_str())),
        "read-write transaction ID returned from begin_transaction must bind server affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_begin_transaction_with_read_only_options_does_not_record_affinity()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet_leader = create_base_mock();
    let leader_begin_received = Arc::new(AtomicBool::new(false));
    let leader_begin_received_clone = Arc::clone(&leader_begin_received);
    mock_tablet_leader
        .expect_begin_transaction()
        .returning(move |_| {
            leader_begin_received_clone.store(true, Ordering::SeqCst);
            Ok(Response::new(mock_v1::Transaction {
                id: b"tx-ro-begin-123".to_vec(),
                ..Default::default()
            }))
        });
    let (tablet_leader_address, _tablet_leader_server) =
        start("127.0.0.1:0", mock_tablet_leader).await?;

    let mock_tablet_follower = create_base_mock();
    let (tablet_follower_address, _tablet_follower_server) =
        start("127.0.0.1:0", mock_tablet_follower).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(
        10103,
        8003,
        &tablet_leader_address,
        &tablet_follower_address,
    );
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8003,
        split_id: 8003,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_leader_address, client_config)
        .await?;

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(101i64)
        .build();

    let begin_request = BeginTransactionRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_options(TransactionOptions::default().set_read_only(ReadOnly::new().set_strong(true)))
        .set_mutation_key(mutation.build_proto());

    let response = database_client
        .begin_transaction(begin_request, RequestOptions::default(), None)
        .await?;

    assert!(
        leader_begin_received.load(Ordering::SeqCst),
        "read-only begin transaction with mutation key routes to tablet leader"
    );
    assert_eq!(
        response.id.as_ref(),
        b"tx-ro-begin-123",
        "transaction ID must match mock"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-ro-begin-123"),
        None,
        "read-only transaction must NOT bind transaction affinity in location router"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_execute_sql_routes_to_affinity_address() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_sql_received = Arc::new(AtomicBool::new(false));
    let tablet_sql_received_clone = Arc::clone(&tablet_sql_received);
    mock_tablet.expect_execute_sql().returning(move |_| {
        tablet_sql_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::ResultSet::default()))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let transaction_id = b"tx-sql-affinity-test";
    router.record_transaction_affinity(transaction_id, &tablet_address);

    let execute_sql_request = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default().set_id(Bytes::copy_from_slice(transaction_id)),
        );

    let _ = database_client
        .execute_sql(execute_sql_request, RequestOptions::default(), None)
        .await?;

    assert!(
        tablet_sql_received.load(Ordering::SeqCst),
        "execute_sql request with transaction affinity must route to affinity tablet"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_execute_sql_with_inline_begin_rw_records_affinity() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_sql_received = Arc::new(AtomicBool::new(false));
    let gateway_sql_received_clone = Arc::clone(&gateway_sql_received);
    mock_gateway.expect_execute_sql().returning(move |_| {
        gateway_sql_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::ResultSet {
            metadata: Some(mock_v1::ResultSetMetadata {
                transaction: Some(mock_v1::Transaction {
                    id: b"tx-inline-sql-rw".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }))
    });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let execute_sql_request = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        );

    let _ = database_client
        .execute_sql(execute_sql_request, RequestOptions::default(), None)
        .await?;

    assert!(
        gateway_sql_received.load(Ordering::SeqCst),
        "execute_sql with inline begin must be executed"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-sql-rw"),
        Some(Arc::from(gateway_address.as_str())),
        "inline begin in execute_sql must record transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_execute_batch_dml_routes_to_affinity_address() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_batch_received = Arc::new(AtomicBool::new(false));
    let tablet_batch_received_clone = Arc::clone(&tablet_batch_received);
    mock_tablet.expect_execute_batch_dml().returning(move |_| {
        tablet_batch_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::ExecuteBatchDmlResponse::default()))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let transaction_id = b"tx-batch-affinity-test";
    router.record_transaction_affinity(transaction_id, &tablet_address);

    let batch_dml_request = ExecuteBatchDmlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_transaction(
            TransactionSelector::default().set_id(Bytes::copy_from_slice(transaction_id)),
        )
        .set_statements(vec![
            BatchStatement::default().set_sql("UPDATE Singers SET Name = 'Bob' WHERE SingerId = 1"),
        ])
        .set_seqno(1);

    let _ = database_client
        .execute_batch_dml(batch_dml_request, RequestOptions::default(), None)
        .await?;

    assert!(
        tablet_batch_received.load(Ordering::SeqCst),
        "execute_batch_dml request with transaction affinity must route to affinity tablet"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_execute_batch_dml_with_inline_begin_rw_records_affinity() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_batch_received = Arc::new(AtomicBool::new(false));
    let gateway_batch_received_clone = Arc::clone(&gateway_batch_received);
    mock_gateway.expect_execute_batch_dml().returning(move |_| {
        gateway_batch_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::ExecuteBatchDmlResponse {
            result_sets: vec![mock_v1::ResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    transaction: Some(mock_v1::Transaction {
                        id: b"tx-inline-batch-rw".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }))
    });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let batch_dml_request = ExecuteBatchDmlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        )
        .set_statements(vec![
            BatchStatement::default().set_sql("UPDATE Singers SET Name = 'Bob' WHERE SingerId = 1"),
        ])
        .set_seqno(1);

    let _ = database_client
        .execute_batch_dml(batch_dml_request, RequestOptions::default(), None)
        .await?;

    assert!(
        gateway_batch_received.load(Ordering::SeqCst),
        "execute_batch_dml with inline begin must be executed"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-batch-rw"),
        Some(Arc::from(gateway_address.as_str())),
        "inline begin in execute_batch_dml must record transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_execute_sql_with_inline_begin_rw_records_affinity() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_sql_received = Arc::new(AtomicBool::new(false));
    let gateway_sql_received_clone = Arc::clone(&gateway_sql_received);
    mock_gateway
        .expect_execute_streaming_sql()
        .returning(move |_| {
            gateway_sql_received_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response_with_transaction(b"tx-inline-stream-sql-rw")
        });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let execute_sql_request = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        );

    let mut stream = database_client
        .execute_streaming_sql(execute_sql_request, RequestOptions::default(), None)
        .send()
        .await?;

    let message = stream.next_message().await;
    assert!(
        message.is_some(),
        "stream should yield at least one message"
    );
    let message = message.expect("message must exist")?;
    assert!(
        message.metadata.is_some(),
        "partial result set should contain metadata"
    );

    assert!(
        gateway_sql_received.load(Ordering::SeqCst),
        "execute_streaming_sql with inline begin must be executed"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-stream-sql-rw"),
        Some(Arc::from(gateway_address.as_str())),
        "inline begin in execute_streaming_sql must record transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_execute_sql_with_multiple_chunks_records_affinity_and_yields_all_rows()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_sql_received = Arc::new(AtomicBool::new(false));
    let gateway_sql_received_clone = Arc::clone(&gateway_sql_received);
    mock_gateway
        .expect_execute_streaming_sql()
        .returning(move |_| {
            gateway_sql_received_clone.store(true, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(2);
            // Chunk 1: metadata with transaction ID, first row, last: false
            let chunk_1 = mock_v1::PartialResultSet {
                metadata: Some(mock_v1::ResultSetMetadata {
                    row_type: Some(mock_v1::StructType {
                        fields: vec![mock_v1::struct_type::Field {
                            name: "SingerId".to_string(),
                            r#type: Some(mock_v1::Type {
                                code: mock_v1::TypeCode::Int64 as i32,
                                ..Default::default()
                            }),
                        }],
                    }),
                    transaction: Some(mock_v1::Transaction {
                        id: b"tx-multi-chunk-rw".to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                values: vec![Value {
                    kind: Some(prost_types::value::Kind::StringValue("1".to_string())),
                }],
                last: false,
                ..Default::default()
            };
            sender.try_send(Ok(chunk_1)).expect("send chunk 1");

            // Chunk 2: second row without transaction ID, last: true
            let chunk_2 = mock_v1::PartialResultSet {
                values: vec![Value {
                    kind: Some(prost_types::value::Kind::StringValue("2".to_string())),
                }],
                last: true,
                ..Default::default()
            };
            sender.try_send(Ok(chunk_2)).expect("send chunk 2");

            Ok(Response::from(receiver))
        });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let execute_sql_request = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT SingerId FROM Singers")
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        );

    let mut stream = database_client
        .execute_streaming_sql(execute_sql_request, RequestOptions::default(), None)
        .send()
        .await?;

    // First chunk
    let first_message = stream.next_message().await;
    assert!(
        first_message.is_some(),
        "first chunk should yield a message"
    );
    let first_message = first_message.expect("message 1 must exist")?;
    assert!(
        first_message.metadata.is_some(),
        "first chunk must contain metadata"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-multi-chunk-rw"),
        Some(Arc::from(gateway_address.as_str())),
        "affinity must be recorded on first chunk"
    );

    // Second chunk
    let second_message = stream.next_message().await;
    assert!(
        second_message.is_some(),
        "second chunk should yield a message"
    );
    let second_message = second_message.expect("message 2 must exist")?;
    assert!(second_message.last, "second chunk must have last flag set");
    assert_eq!(
        router.get_transaction_affinity(b"tx-multi-chunk-rw"),
        Some(Arc::from(gateway_address.as_str())),
        "affinity must remain bound after subsequent chunk"
    );

    // Stream conclusion (EOF)
    let end = stream.next_message().await;
    assert!(end.is_none(), "stream should conclude with None on EOF");

    assert!(
        gateway_sql_received.load(Ordering::SeqCst),
        "streaming sql must be received by gateway"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_read_with_inline_begin_rw_records_affinity() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_read_received = Arc::new(AtomicBool::new(false));
    let gateway_read_received_clone = Arc::clone(&gateway_read_received);
    mock_gateway.expect_streaming_read().returning(move |_| {
        gateway_read_received_clone.store(true, Ordering::SeqCst);
        single_row_streaming_response_with_transaction(b"tx-inline-stream-read-rw")
    });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let read_request = ReadRequest::builder("Singers", vec!["SingerId"])
        .with_keys(KeySet::all())
        .build()
        .into_request()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        );

    let mut stream = database_client
        .streaming_read(read_request, RequestOptions::default(), None)
        .send()
        .await?;

    let message = stream.next_message().await;
    assert!(
        message.is_some(),
        "stream should yield at least one message"
    );
    let message = message.expect("message must exist")?;
    assert!(
        message.metadata.is_some(),
        "partial result set should contain metadata"
    );

    assert!(
        gateway_read_received.load(Ordering::SeqCst),
        "streaming_read with inline begin must be executed"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-stream-read-rw"),
        Some(Arc::from(gateway_address.as_str())),
        "inline begin in streaming_read must record transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_execute_sql_with_inline_begin_ro_does_not_record_affinity() -> anyhow::Result<()>
{
    let mut mock_gateway = create_base_mock();
    let gateway_sql_received = Arc::new(AtomicBool::new(false));
    let gateway_sql_received_clone = Arc::clone(&gateway_sql_received);
    mock_gateway
        .expect_execute_streaming_sql()
        .returning(move |_| {
            gateway_sql_received_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response_with_transaction(b"tx-inline-stream-sql-ro")
        });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let execute_sql_request = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_only(ReadOnly::default())),
        );

    let mut stream = database_client
        .execute_streaming_sql(execute_sql_request, RequestOptions::default(), None)
        .send()
        .await?;

    let message = stream.next_message().await;
    assert!(
        message.is_some(),
        "stream should yield at least one message"
    );
    let message = message.expect("message must exist")?;
    assert!(
        message.metadata.is_some(),
        "partial result set should contain metadata"
    );

    assert!(
        gateway_sql_received.load(Ordering::SeqCst),
        "execute_streaming_sql with read-only inline begin must be executed"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-stream-sql-ro"),
        None,
        "read-only inline begin must not record transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_execute_sql_with_error_does_not_record_affinity() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_sql_received = Arc::new(AtomicBool::new(false));
    let gateway_sql_received_clone = Arc::clone(&gateway_sql_received);
    mock_gateway
        .expect_execute_streaming_sql()
        .returning(move |_| {
            gateway_sql_received_clone.store(true, Ordering::SeqCst);
            streaming_error_response(TonicStatus::invalid_argument("table not found"))
        });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let execute_sql_request = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT * FROM NonExistentTable")
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        );

    let mut stream = database_client
        .execute_streaming_sql(execute_sql_request, RequestOptions::default(), None)
        .send()
        .await?;

    let message = stream.next_message().await;
    assert!(message.is_some(), "stream should yield an error message");
    assert!(
        message.expect("message must exist").is_err(),
        "stream message must be an error"
    );

    assert!(
        gateway_sql_received.load(Ordering::SeqCst),
        "execute_streaming_sql must be executed"
    );
    assert_eq!(
        router.affinity_count(),
        0,
        "failed streaming execution must not record any affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn read_write_transaction_inline_begin_query_records_affinity_and_routes_commit_to_affinity()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_sql_received = Arc::new(AtomicBool::new(false));
    let gateway_sql_received_clone = Arc::clone(&gateway_sql_received);
    mock_gateway
        .expect_execute_streaming_sql()
        .returning(move |_| {
            gateway_sql_received_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response_with_transaction(b"tx-inline-runner-rw")
        });

    let gateway_commit_received = Arc::new(AtomicBool::new(false));
    let gateway_commit_received_clone = Arc::clone(&gateway_commit_received);
    mock_gateway.expect_commit().returning(move |request| {
        gateway_commit_received_clone.store(true, Ordering::SeqCst);
        assert_eq!(
            request.get_ref().transaction,
            Some(mock_v1::commit_request::Transaction::TransactionId(
                b"tx-inline-runner-rw".to_vec()
            )),
            "commit must carry the transaction ID returned by inline begin"
        );
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000000,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });

    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let affinity_verified_inside_runner = Arc::new(AtomicBool::new(false));
    let affinity_verified_inside_runner_clone = Arc::clone(&affinity_verified_inside_runner);
    let router_clone = Arc::clone(router);
    let gateway_address_clone = gateway_address.clone();

    let runner = database_client.read_write_transaction().build();
    runner
        .run(|transaction: ReadWriteTransaction| {
            let router_clone = Arc::clone(&router_clone);
            let gateway_address_clone = gateway_address_clone.clone();
            let affinity_verified = Arc::clone(&affinity_verified_inside_runner_clone);
            async move {
                let mut result_set = transaction.execute_query("SELECT 1").await?;
                let row = result_set.next().await;
                assert!(row.is_some(), "result set should yield a row");

                assert_eq!(
                    router_clone.get_transaction_affinity(b"tx-inline-runner-rw"),
                    Some(Arc::from(gateway_address_clone.as_str())),
                    "affinity must be recorded during inline begin execution"
                );
                affinity_verified.store(true, Ordering::SeqCst);

                Ok(())
            }
        })
        .await?;

    assert!(
        gateway_sql_received.load(Ordering::SeqCst),
        "streaming sql must be received by gateway"
    );
    assert!(
        affinity_verified_inside_runner.load(Ordering::SeqCst),
        "affinity must be verified inside transaction runner"
    );
    assert!(
        gateway_commit_received.load(Ordering::SeqCst),
        "commit must be received by gateway"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-runner-rw"),
        None,
        "commit must clear transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn read_write_transaction_inline_begin_read_records_affinity_and_routes_commit_to_affinity()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_read_received = Arc::new(AtomicBool::new(false));
    let gateway_read_received_clone = Arc::clone(&gateway_read_received);
    mock_gateway
        .expect_streaming_read()
        .returning(move |request| {
            gateway_read_received_clone.store(true, Ordering::SeqCst);
            assert!(
                request.get_ref().transaction.is_some(),
                "request must contain transaction selector"
            );
            single_row_streaming_response_with_transaction(b"tx-inline-runner-read-rw")
        });

    let gateway_commit_received = Arc::new(AtomicBool::new(false));
    let gateway_commit_received_clone = Arc::clone(&gateway_commit_received);
    mock_gateway.expect_commit().returning(move |request| {
        gateway_commit_received_clone.store(true, Ordering::SeqCst);
        assert_eq!(
            request.get_ref().transaction,
            Some(mock_v1::commit_request::Transaction::TransactionId(
                b"tx-inline-runner-read-rw".to_vec()
            )),
            "commit must route to transaction ID recorded by inline begin read"
        );
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000000,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });

    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let affinity_verified_inside_runner = Arc::new(AtomicBool::new(false));
    let affinity_verified = Arc::clone(&affinity_verified_inside_runner);
    let router_clone = Arc::clone(router);
    let gateway_address_clone = gateway_address.clone();

    let runner = database_client.read_write_transaction().build();
    runner
        .run(|transaction: ReadWriteTransaction| {
            let affinity_verified = Arc::clone(&affinity_verified);
            let router_clone = Arc::clone(&router_clone);
            let gateway_address_clone = gateway_address_clone.clone();
            async move {
                let read = ReadRequest::builder("Singers", vec!["SingerId"])
                    .with_keys(key![100i64])
                    .build();
                let mut result_set = transaction.execute_read(read).await?;
                let row = result_set.next().await;
                assert!(row.is_some(), "result set should yield a row");
                let row = row.expect("row must exist")?;
                assert_eq!(row.raw_values().len(), 1, "row must contain 1 column");

                assert_eq!(
                    router_clone.get_transaction_affinity(b"tx-inline-runner-read-rw"),
                    Some(Arc::from(gateway_address_clone.as_str())),
                    "affinity must be recorded during inline begin read execution"
                );
                affinity_verified.store(true, Ordering::SeqCst);

                Ok(())
            }
        })
        .await?;

    assert!(
        gateway_read_received.load(Ordering::SeqCst),
        "streaming read must be received by gateway"
    );
    assert!(
        affinity_verified_inside_runner.load(Ordering::SeqCst),
        "affinity must be verified inside transaction runner"
    );
    assert!(
        gateway_commit_received.load(Ordering::SeqCst),
        "commit must be received by gateway"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-runner-read-rw"),
        None,
        "commit must clear transaction affinity"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn read_write_transaction_inline_begin_query_aborted_retries_and_updates_affinity()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut sequence = mockall::Sequence::new();

    // Attempt 1: ExecuteStreamingSql succeeds with tx-attempt-1, but Commit fails with ABORTED
    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| single_row_streaming_response_with_transaction(b"tx-attempt-1"));

    mock_gateway
        .expect_commit()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|request| {
            assert_eq!(
                request.get_ref().transaction,
                Some(mock_v1::commit_request::Transaction::TransactionId(
                    b"tx-attempt-1".to_vec()
                )),
                "first commit attempt must carry tx-attempt-1"
            );
            Err(TonicStatus::aborted("Transaction concurrency conflict"))
        });

    // Attempt 2: ExecuteStreamingSql succeeds with tx-attempt-2, and Commit succeeds
    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| single_row_streaming_response_with_transaction(b"tx-attempt-2"));

    let commit_received = Arc::new(AtomicBool::new(false));
    let commit_received_clone = Arc::clone(&commit_received);
    mock_gateway
        .expect_commit()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(move |request| {
            commit_received_clone.store(true, Ordering::SeqCst);
            assert_eq!(
                request.get_ref().transaction,
                Some(mock_v1::commit_request::Transaction::TransactionId(
                    b"tx-attempt-2".to_vec()
                )),
                "second commit attempt must carry tx-attempt-2"
            );
            Ok(Response::new(mock_v1::CommitResponse {
                commit_timestamp: Some(Timestamp {
                    seconds: 1700000000,
                    nanos: 0,
                }),
                ..Default::default()
            }))
        });

    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts);
    let router_clone = Arc::clone(router);
    let gateway_address_clone = gateway_address.clone();

    let runner = database_client.read_write_transaction().build();
    runner
        .run(|transaction: ReadWriteTransaction| {
            let attempts = Arc::clone(&attempts_clone);
            let router_clone = Arc::clone(&router_clone);
            let gateway_address_clone = gateway_address_clone.clone();
            async move {
                let current_attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                let mut result_set = transaction.execute_query("SELECT 1").await?;
                let row = result_set.next().await;
                assert!(
                    row.is_some(),
                    "result set should yield a row on each attempt"
                );
                let row = row.expect("row must exist")?;
                assert_eq!(row.raw_values().len(), 1, "row must contain 1 column");

                if current_attempt == 1 {
                    assert_eq!(
                        router_clone.get_transaction_affinity(b"tx-attempt-1"),
                        Some(Arc::from(gateway_address_clone.as_str())),
                        "first attempt must bind affinity to gateway for tx-attempt-1"
                    );
                } else if current_attempt == 2 {
                    assert_eq!(
                        router_clone.get_transaction_affinity(b"tx-attempt-2"),
                        Some(Arc::from(gateway_address_clone.as_str())),
                        "retried attempt must bind affinity to gateway for tx-attempt-2"
                    );
                }

                Ok(())
            }
        })
        .await?;

    assert_eq!(
        attempts.load(Ordering::SeqCst),
        2,
        "transaction should succeed on second attempt"
    );
    assert!(
        commit_received.load(Ordering::SeqCst),
        "commit must be received for the retried attempt"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-attempt-2"),
        None,
        "commit must clear affinity for second attempt"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_read_with_inline_begin_rw_routed_to_tablet_records_tablet_affinity()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_read_received = Arc::new(AtomicBool::new(false));
    let tablet_read_received_clone = Arc::clone(&tablet_read_received);
    mock_tablet
        .expect_streaming_read()
        .returning(move |request| {
            tablet_read_received_clone.store(true, Ordering::SeqCst);
            let hint = request
                .get_ref()
                .routing_hint
                .as_ref()
                .expect("routing hint must be present on routed request");
            assert_eq!(
                hint.tablet_uid, 5001,
                "routing hint must target tablet 5001"
            );
            single_row_streaming_response_with_transaction(b"tx-inline-tablet-read-rw")
        });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let mut cache_update = sample_model_cache_update(5005, 5001, &tablet_address, &tablet_address);
    cache_update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 5001,
        split_id: 5001,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(cache_update));

    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let read_request = ReadRequest::builder("Singers", vec!["SingerId"])
        .with_keys(key![100i64])
        .build()
        .into_request()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_transaction(
            TransactionSelector::default()
                .set_begin(TransactionOptions::default().set_read_write(ReadWrite::default())),
        );

    let mut stream = database_client
        .streaming_read(read_request, RequestOptions::default(), None)
        .send()
        .await?;

    let message = stream.next_message().await;
    assert!(
        message.is_some(),
        "stream should yield at least one message"
    );
    let message = message.expect("message must exist")?;
    assert!(
        message.metadata.is_some(),
        "partial result set should contain metadata"
    );

    assert!(
        tablet_read_received.load(Ordering::SeqCst),
        "streaming_read with inline begin must be received by tablet"
    );
    assert_eq!(
        router.get_transaction_affinity(b"tx-inline-tablet-read-rw"),
        Some(Arc::from(tablet_address.as_str())),
        "inline begin routed to tablet must record affinity to tablet address"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_partition_read_routes_to_tablet_node() -> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_partition_read_received = Arc::new(AtomicBool::new(false));
    let tablet_partition_read_received_clone = Arc::clone(&tablet_partition_read_received);
    mock_tablet.expect_partition_read().returning(move |_| {
        tablet_partition_read_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::PartitionResponse::default()))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(10106, 8006, &tablet_address, &tablet_address);
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8006,
        split_id: 8006,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let key_set = KeySet::from(key![101i64]);
    let partition_read_request = PartitionReadRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_table("Singers")
        .set_key_set(key_set.into_proto());

    let _ = database_client
        .partition_read(partition_read_request, RequestOptions::default(), None)
        .await?;

    assert!(
        tablet_partition_read_received.load(Ordering::SeqCst),
        "partition_read request with point key must route to tablet connection"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_partition_query_does_not_use_transaction_affinity() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let gateway_partition_query_received = Arc::new(AtomicBool::new(false));
    let gateway_partition_query_received_clone = Arc::clone(&gateway_partition_query_received);
    mock_gateway.expect_partition_query().returning(move |_| {
        gateway_partition_query_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::PartitionResponse::default()))
    });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_partition_query_received = Arc::new(AtomicBool::new(false));
    let tablet_partition_query_received_clone = Arc::clone(&tablet_partition_query_received);
    mock_tablet.expect_partition_query().returning(move |_| {
        tablet_partition_query_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::PartitionResponse::default()))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // PartitionQuery is only used with read-only transactions, which do not use affinity.
    // Even if an affinity entry exists for the transaction ID, PartitionQuery must not route to it.
    let transaction_id = b"tx-part-query-affinity";
    router.record_transaction_affinity(transaction_id, &tablet_address);

    let partition_query_request = PartitionQueryRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT * FROM Singers")
        .set_transaction(
            TransactionSelector::default().set_id(Bytes::copy_from_slice(transaction_id)),
        );

    let _ = database_client
        .partition_query(partition_query_request, RequestOptions::default(), None)
        .await?;

    assert!(
        gateway_partition_query_received.load(Ordering::SeqCst),
        "partition_query request must route to gateway because read-only transactions do not use transaction affinity"
    );
    assert!(
        !tablet_partition_query_received.load(Ordering::SeqCst),
        "partition_query request must not route to affinity tablet"
    );

    Ok(())
}

fn create_base_mock() -> MockSpanner {
    let mut mock = MockSpanner::new();
    mock.expect_fetch_cache_update().returning(|_| {
        let (_sender, receiver) = tokio::sync::mpsc::channel(1);
        Ok(Response::from(receiver))
    });
    mock.expect_create_session().returning(|_| {
        Ok(Response::new(mock_v1::Session {
            name:
                "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1"
                    .to_string(),
            ..Default::default()
        }))
    });
    mock
}

async fn setup_mock_database_client(
    mock: MockSpanner,
) -> anyhow::Result<(DatabaseClient, Spanner, tokio::task::JoinHandle<()>)> {
    let (address, server) = start("127.0.0.1:0", mock).await?;

    let spanner = Spanner::builder()
        .with_endpoint(address)
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    Ok((database_client, spanner, server))
}

fn sample_int64_partial_result_set(
    column_name: &str,
    value: &str,
    cache_update: Option<mock_v1::CacheUpdate>,
) -> mock_v1::PartialResultSet {
    mock_v1::PartialResultSet {
        metadata: Some(mock_v1::ResultSetMetadata {
            row_type: Some(mock_v1::StructType {
                fields: vec![mock_v1::struct_type::Field {
                    name: column_name.to_string(),
                    r#type: Some(mock_v1::Type {
                        code: mock_v1::TypeCode::Int64 as i32,
                        ..Default::default()
                    }),
                }],
            }),
            ..Default::default()
        }),
        values: vec![Value {
            kind: Some(prost_types::value::Kind::StringValue(value.to_string())),
        }],
        cache_update,
        last: true,
        ..Default::default()
    }
}

fn sample_mock_cache_update(
    database_id: u64,
    group_uid: u64,
    leader_address: &str,
    follower_address: &str,
) -> mock_v1::CacheUpdate {
    mock_v1::CacheUpdate {
        database_id,
        range: vec![mock_v1::Range {
            start_key: b"singer_001".to_vec(),
            limit_key: b"singer_999".to_vec(),
            group_uid,
            split_id: group_uid,
            generation: b"gen_1".to_vec(),
        }],
        group: vec![mock_v1::Group {
            group_uid,
            leader_index: 0,
            tablets: vec![
                mock_v1::Tablet {
                    tablet_uid: group_uid,
                    server_address: leader_address.to_string(),
                    location: "us-central1".to_string(),
                    role: mock_v1::tablet::Role::ReadWrite as i32,
                    incarnation: b"inc_1".to_vec(),
                    distance: 1,
                    skip: false,
                },
                mock_v1::Tablet {
                    tablet_uid: group_uid + 1000,
                    server_address: follower_address.to_string(),
                    location: "us-central1".to_string(),
                    role: mock_v1::tablet::Role::ReadOnly as i32,
                    incarnation: b"inc_1".to_vec(),
                    distance: 1,
                    skip: false,
                },
            ],
            generation: b"gen_1".to_vec(),
        }],
        key_recipes: Some(mock_v1::RecipeList {
            schema_generation: b"schema_v1".to_vec(),
            recipe: vec![mock_v1::KeyRecipe {
                target: Some(mock_v1::key_recipe::Target::TableName(
                    "Singers".to_string(),
                )),
                part: vec![
                    mock_v1::key_recipe::Part {
                        tag: 100,
                        order: 0,
                        null_order: 0,
                        r#type: None,
                        struct_identifiers: vec![],
                        value_type: None,
                    },
                    mock_v1::key_recipe::Part {
                        tag: 0,
                        order: mock_v1::key_recipe::part::Order::Ascending as i32,
                        null_order: mock_v1::key_recipe::part::NullOrder::NullsFirst as i32,
                        r#type: Some(mock_v1::Type {
                            code: mock_v1::TypeCode::Int64 as i32,
                            ..Default::default()
                        }),
                        struct_identifiers: vec![],
                        value_type: Some(mock_v1::key_recipe::part::ValueType::Identifier(
                            "SingerId".to_string(),
                        )),
                    },
                ],
            }],
        }),
    }
}

fn sample_model_cache_update(
    database_id: u64,
    group_uid: u64,
    leader_address: &str,
    follower_address: &str,
) -> ModelCacheUpdate {
    ModelCacheUpdate {
        database_id,
        range: vec![ModelRange {
            start_key: Bytes::from_static(b"singer_001"),
            limit_key: Bytes::from_static(b"singer_999"),
            group_uid,
            split_id: group_uid,
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        group: vec![ModelGroup {
            group_uid,
            leader_index: 0,
            tablets: vec![
                ModelTablet {
                    tablet_uid: group_uid,
                    server_address: leader_address.to_string(),
                    location: "us-central1".to_string(),
                    role: Role::ReadWrite,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
                ModelTablet {
                    tablet_uid: group_uid + 1000,
                    server_address: follower_address.to_string(),
                    location: "us-central1".to_string(),
                    role: Role::ReadOnly,
                    incarnation: Bytes::from_static(b"inc_1"),
                    distance: 1,
                    skip: false,
                    _unknown_fields: Default::default(),
                },
            ],
            generation: Bytes::from_static(b"gen_1"),
            _unknown_fields: Default::default(),
        }],
        key_recipes: Some(RecipeList {
            schema_generation: Bytes::from_static(b"schema_v1"),
            recipe: vec![KeyRecipe {
                target: Some(Target::TableName("Singers".to_string())),
                part: vec![
                    Part {
                        tag: 100,
                        order: Order::Unspecified,
                        null_order: NullOrder::Unspecified,
                        r#type: None,
                        struct_identifiers: vec![],
                        value_type: None,
                        _unknown_fields: Default::default(),
                    },
                    Part {
                        tag: 0,
                        order: Order::Ascending,
                        null_order: NullOrder::NullsFirst,
                        r#type: Some(Type {
                            code: TypeCode::Int64,
                            ..Default::default()
                        }),
                        struct_identifiers: vec![],
                        value_type: Some(ValueType::Identifier("SingerId".to_string())),
                        _unknown_fields: Default::default(),
                    },
                ],
                _unknown_fields: Default::default(),
            }],
            _unknown_fields: Default::default(),
        }),
        _unknown_fields: Default::default(),
    }
}

fn single_row_streaming_response(
    column_name: &str,
    value: &str,
    cache_update: Option<mock_v1::CacheUpdate>,
) -> Result<Response<mpsc::Receiver<Result<mock_v1::PartialResultSet, TonicStatus>>>, TonicStatus> {
    let partial_result_set = sample_int64_partial_result_set(column_name, value, cache_update);
    let (sender, receiver) = mpsc::channel(1);
    sender
        .try_send(Ok(partial_result_set))
        .expect("send partial result set");
    Ok(Response::from(receiver))
}

fn single_row_streaming_response_with_transaction(
    transaction_id: &[u8],
) -> Result<Response<mpsc::Receiver<Result<mock_v1::PartialResultSet, TonicStatus>>>, TonicStatus> {
    let partial_result_set = mock_v1::PartialResultSet {
        metadata: Some(mock_v1::ResultSetMetadata {
            row_type: Some(mock_v1::StructType {
                fields: vec![mock_v1::struct_type::Field {
                    name: "SingerId".to_string(),
                    r#type: Some(mock_v1::Type {
                        code: mock_v1::TypeCode::Int64 as i32,
                        ..Default::default()
                    }),
                }],
            }),
            transaction: Some(mock_v1::Transaction {
                id: transaction_id.to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        values: vec![Value {
            kind: Some(prost_types::value::Kind::StringValue("42".to_string())),
        }],
        last: true,
        ..Default::default()
    };
    let (sender, receiver) = mpsc::channel(1);
    sender
        .try_send(Ok(partial_result_set))
        .expect("send partial result set");
    Ok(Response::from(receiver))
}

fn streaming_error_response(
    status: TonicStatus,
) -> Result<Response<mpsc::Receiver<Result<mock_v1::PartialResultSet, TonicStatus>>>, TonicStatus> {
    let (sender, receiver) = mpsc::channel(1);
    sender.try_send(Err(status)).expect("send streaming error");
    Ok(Response::from(receiver))
}

fn sample_query_mock_cache_update(
    database_id: u64,
    operation_uid: u64,
    group_uid: u64,
    tablet_address: &str,
) -> mock_v1::CacheUpdate {
    sample_query_mock_cache_update_with_tablets(
        database_id,
        operation_uid,
        group_uid,
        vec![mock_v1::Tablet {
            tablet_uid: group_uid,
            server_address: tablet_address.to_string(),
            location: "us-central1".to_string(),
            role: mock_v1::tablet::Role::ReadOnly as i32,
            incarnation: b"inc_1".to_vec(),
            distance: 0,
            skip: false,
        }],
    )
}

fn sample_query_mock_cache_update_with_tablets(
    database_id: u64,
    operation_uid: u64,
    group_uid: u64,
    tablets: Vec<mock_v1::Tablet>,
) -> mock_v1::CacheUpdate {
    mock_v1::CacheUpdate {
        database_id,
        range: vec![mock_v1::Range {
            start_key: Vec::new(),
            limit_key: vec![0xff, 0xff],
            group_uid,
            split_id: group_uid,
            generation: b"gen_1".to_vec(),
        }],
        group: vec![mock_v1::Group {
            group_uid,
            leader_index: 0,
            tablets,
            generation: b"gen_1".to_vec(),
        }],
        key_recipes: Some(mock_v1::RecipeList {
            schema_generation: b"schema_v1".to_vec(),
            recipe: vec![mock_v1::KeyRecipe {
                target: Some(mock_v1::key_recipe::Target::OperationUid(operation_uid)),
                part: vec![
                    mock_v1::key_recipe::Part {
                        tag: 10,
                        order: 0,
                        null_order: 0,
                        r#type: None,
                        struct_identifiers: Vec::new(),
                        value_type: None,
                    },
                    mock_v1::key_recipe::Part {
                        tag: 0,
                        order: mock_v1::key_recipe::part::Order::Ascending as i32,
                        null_order: mock_v1::key_recipe::part::NullOrder::NullsFirst as i32,
                        r#type: Some(mock_v1::Type {
                            code: mock_v1::TypeCode::Int64 as i32,
                            ..Default::default()
                        }),
                        struct_identifiers: Vec::new(),
                        value_type: Some(mock_v1::key_recipe::part::ValueType::Identifier(
                            "account_id".to_string(),
                        )),
                    },
                ],
            }],
        }),
    }
}

#[tokio_test_no_panics]
async fn end_to_end_execute_query_with_key_recipe_routes_to_tablet_replica() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    // 1. Tablet mock expects direct execute_streaming_sql on cache hit
    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);
    let captured_tablet_hint = Arc::new(Mutex::new(None));
    let captured_tablet_hint_clone = Arc::clone(&captured_tablet_hint);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            *captured_tablet_hint_clone
                .lock()
                .expect("lock captured tablet hint") = request.get_ref().routing_hint.clone();
            single_row_streaming_response("account_id", "42", None)
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    // 2. Gateway mock expects initial cold-start query, capturing operation UID and returning recipe
    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let captured_gateway_hint = Arc::new(Mutex::new(None));
    let captured_gateway_hint_clone = Arc::clone(&captured_gateway_hint);
    let tablet_address_for_update = tablet_address.clone();

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            *captured_gateway_hint_clone
                .lock()
                .expect("lock captured gateway hint") = request.get_ref().routing_hint.clone();

            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            single_row_streaming_response("account_id", "42", Some(cache_update))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    // 3. First execution (cold start): routes to gateway, assigns operation UID
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();

    let transaction = database_client.single_use().build();
    let mut result_set = transaction.execute_query(statement.clone()).await?;
    let row = result_set.next().await;
    assert!(row.is_some(), "first query should yield a row from gateway");

    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial query execution"
    );
    let gateway_hint = captured_gateway_hint
        .lock()
        .expect("lock captured gateway hint")
        .take()
        .expect("routing hint must be attached on initial query execution");
    assert_ne!(
        gateway_hint.operation_uid, 0,
        "operation UID must be assigned and sent on initial query execution"
    );

    // Pre-warm tablet connection in background/connection cache
    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // Reset gateway flag to verify it is NOT called for subsequent keyed query
    gateway_called.store(false, Ordering::SeqCst);

    // 4. Second execution (cache hit): routes directly to tablet mock
    let transaction2 = database_client.single_use().build();
    let mut result_set2 = transaction2.execute_query(statement).await?;
    let row2 = result_set2.next().await;
    assert!(
        row2.is_some(),
        "second query should yield a row from tablet"
    );

    assert!(
        tablet_called.load(Ordering::SeqCst),
        "tablet mock must receive the query on cache hit"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive the query after recipe and range are cached"
    );

    let tablet_hint = captured_tablet_hint
        .lock()
        .expect("lock captured tablet hint")
        .take()
        .expect("routing hint must be attached on tablet routed query");
    assert_eq!(
        tablet_hint.operation_uid, gateway_hint.operation_uid,
        "operation UID must match the initially assigned UID"
    );
    assert_eq!(
        tablet_hint.tablet_uid, 9001,
        "routing hint tablet UID must match target tablet"
    );
    assert_eq!(
        tablet_hint.database_id, 5555,
        "routing hint database ID must match updated database ID"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn end_to_end_unary_execute_sql_with_key_recipe_routes_to_tablet_replica()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    // 1. Tablet mock expects direct unary execute_sql on cache hit
    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);
    let captured_tablet_hint = Arc::new(Mutex::new(None));
    let captured_tablet_hint_clone = Arc::clone(&captured_tablet_hint);

    mock_tablet
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            *captured_tablet_hint_clone
                .lock()
                .expect("lock captured tablet hint") = request.get_ref().routing_hint.clone();
            Ok(Response::new(mock_v1::ResultSet::default()))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    // 2. Gateway mock expects initial cold-start unary execute_sql, capturing operation UID and returning recipe
    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let captured_gateway_hint = Arc::new(Mutex::new(None));
    let captured_gateway_hint_clone = Arc::clone(&captured_gateway_hint);
    let tablet_address_for_update = tablet_address.clone();

    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            *captured_gateway_hint_clone
                .lock()
                .expect("lock captured gateway hint") = request.get_ref().routing_hint.clone();

            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    // 3. First execution (cold start): routes to gateway, assigns operation UID in bootstrap hint
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let request1 = statement.clone().into_request();

    let _ = database_client
        .execute_sql(request1, RequestOptions::default(), None)
        .await?;

    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial unary execute_sql execution"
    );
    let gateway_hint = captured_gateway_hint
        .lock()
        .expect("lock captured gateway hint")
        .take()
        .expect("routing hint must be attached on initial unary execution");
    assert_ne!(
        gateway_hint.operation_uid, 0,
        "operation UID must be assigned and sent on initial unary execution"
    );

    // Pre-warm tablet connection in background/connection cache
    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // Reset gateway flag to verify it is NOT called for subsequent keyed query
    gateway_called.store(false, Ordering::SeqCst);

    // 4. Second execution (cache hit): routes directly to tablet mock with attached routing hint
    let request2 = statement.into_request();
    let _ = database_client
        .execute_sql(request2, RequestOptions::default(), None)
        .await?;

    assert!(
        tablet_called.load(Ordering::SeqCst),
        "tablet mock must receive unary execute_sql on cache hit"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive unary execute_sql after recipe and range are cached"
    );

    let tablet_hint = captured_tablet_hint
        .lock()
        .expect("lock captured tablet hint")
        .take()
        .expect("routing hint must be attached on tablet routed unary query");
    assert_eq!(
        tablet_hint.operation_uid, gateway_hint.operation_uid,
        "operation UID must match the initially assigned UID"
    );
    assert_eq!(
        tablet_hint.tablet_uid, 9001,
        "routing hint tablet UID must match target tablet"
    );
    assert_eq!(
        tablet_hint.database_id, 5555,
        "routing hint database ID must match updated database ID"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn execute_query_with_directed_read_options_and_key_recipe_routes_to_directed_replica()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_central = create_base_mock();
    let mut mock_east = create_base_mock();

    let east_called = Arc::new(AtomicBool::new(false));
    let east_called_clone = Arc::clone(&east_called);
    let captured_east_hint = Arc::new(Mutex::new(None));
    let captured_east_hint_clone = Arc::clone(&captured_east_hint);

    mock_east
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            east_called_clone.store(true, Ordering::SeqCst);
            *captured_east_hint_clone
                .lock()
                .expect("lock captured east hint") = request.get_ref().routing_hint.clone();
            single_row_streaming_response("account_id", "42", None)
        });

    let (east_address, _east_server) = start("127.0.0.1:0", mock_east).await?;

    let central_called = Arc::new(AtomicBool::new(false));
    let central_called_clone = Arc::clone(&central_called);
    mock_central
        .expect_execute_streaming_sql()
        .returning(move |_request| {
            central_called_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response("account_id", "42", None)
        });

    let (central_address, _central_server) = start("127.0.0.1:0", mock_central).await?;

    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let captured_gateway_hint = Arc::new(Mutex::new(None));
    let captured_gateway_hint_clone = Arc::clone(&captured_gateway_hint);
    let captured_gateway_directed_options = Arc::new(Mutex::new(None));
    let captured_gateway_directed_options_clone = Arc::clone(&captured_gateway_directed_options);
    let central_address_for_update = central_address.clone();
    let east_address_for_update = east_address.clone();

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            *captured_gateway_hint_clone
                .lock()
                .expect("lock captured gateway hint") = request.get_ref().routing_hint.clone();
            *captured_gateway_directed_options_clone
                .lock()
                .expect("lock captured gateway directed read options") =
                request.get_ref().directed_read_options.clone();

            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update_with_tablets(
                5555,
                operation_uid,
                9000,
                vec![
                    mock_v1::Tablet {
                        tablet_uid: 9001,
                        server_address: central_address_for_update.clone(),
                        location: "us-central1".to_string(),
                        role: mock_v1::tablet::Role::ReadWrite as i32,
                        incarnation: b"inc_1".to_vec(),
                        distance: 1,
                        skip: false,
                    },
                    mock_v1::Tablet {
                        tablet_uid: 9002,
                        server_address: east_address_for_update.clone(),
                        location: "us-east1".to_string(),
                        role: mock_v1::tablet::Role::ReadOnly as i32,
                        incarnation: b"inc_1".to_vec(),
                        distance: 2,
                        skip: false,
                    },
                ],
            );
            single_row_streaming_response("account_id", "42", Some(cache_update))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let directed_options = DirectedReadOptions {
        replicas: Some(Replicas::IncludeReplicas(Box::new(IncludeReplicas {
            replica_selections: vec![ReplicaSelection {
                location: "us-east1".to_string(),
                r#type: ReplicaType::ReadOnly,
                _unknown_fields: Default::default(),
            }],
            auto_failover_disabled: false,
            _unknown_fields: Default::default(),
        }))),
        _unknown_fields: Default::default(),
    };

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .set_directed_read_options(directed_options)
        .build();

    let transaction = database_client.single_use().build();
    let mut result_set = transaction.execute_query(statement.clone()).await?;
    let row = result_set.next().await;
    assert!(row.is_some(), "first query should yield a row from gateway");

    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial query execution"
    );
    let gateway_hint = captured_gateway_hint
        .lock()
        .expect("lock captured gateway hint")
        .take()
        .expect("routing hint must be attached on initial query execution");
    assert_ne!(
        gateway_hint.operation_uid, 0,
        "operation UID must be assigned and sent on initial query execution"
    );
    let captured_directed = captured_gateway_directed_options
        .lock()
        .expect("lock captured gateway directed read options")
        .take()
        .expect("directed read options must be forwarded to gateway");
    assert!(
        captured_directed.replicas.is_some(),
        "forwarded directed read options must contain replicas configuration"
    );

    // Pre-warm tablet connections in connection cache
    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&central_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&east_address, client_config)
        .await?;

    gateway_called.store(false, Ordering::SeqCst);

    // Cache hit: routes directly to mock_east replica matching directed read options
    let transaction2 = database_client.single_use().build();
    let mut result_set2 = transaction2.execute_query(statement).await?;
    let row2 = result_set2.next().await;
    assert!(
        row2.is_some(),
        "second query should yield a row from directed tablet"
    );

    assert!(
        east_called.load(Ordering::SeqCst),
        "mock_east must receive the query matching directed read options"
    );
    assert!(
        !central_called.load(Ordering::SeqCst),
        "mock_central must NOT be called because directed read options selected east"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive the query after recipe and range are cached"
    );

    let tablet_hint = captured_east_hint
        .lock()
        .expect("lock captured east hint")
        .take()
        .expect("routing hint must be attached on east routed query");
    assert_eq!(
        tablet_hint.operation_uid, gateway_hint.operation_uid,
        "operation UID must match the initially assigned UID"
    );
    assert_eq!(
        tablet_hint.tablet_uid, 9002,
        "routing hint tablet UID must match east tablet"
    );
    assert_eq!(
        tablet_hint.database_id, 5555,
        "routing hint database ID must match updated database ID"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_execute_sql_with_directed_read_options_and_key_recipe_routes_to_directed_replica()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_central = create_base_mock();
    let mut mock_east = create_base_mock();

    let east_called = Arc::new(AtomicBool::new(false));
    let east_called_clone = Arc::clone(&east_called);
    let captured_east_hint = Arc::new(Mutex::new(None));
    let captured_east_hint_clone = Arc::clone(&captured_east_hint);

    mock_east
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            east_called_clone.store(true, Ordering::SeqCst);
            *captured_east_hint_clone
                .lock()
                .expect("lock captured east hint") = request.get_ref().routing_hint.clone();
            Ok(Response::new(mock_v1::ResultSet::default()))
        });

    let (east_address, _east_server) = start("127.0.0.1:0", mock_east).await?;

    let central_called = Arc::new(AtomicBool::new(false));
    let central_called_clone = Arc::clone(&central_called);
    mock_central
        .expect_execute_sql()
        .returning(move |_request| {
            central_called_clone.store(true, Ordering::SeqCst);
            Ok(Response::new(mock_v1::ResultSet::default()))
        });

    let (central_address, _central_server) = start("127.0.0.1:0", mock_central).await?;

    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let captured_gateway_hint = Arc::new(Mutex::new(None));
    let captured_gateway_hint_clone = Arc::clone(&captured_gateway_hint);
    let captured_gateway_directed_options = Arc::new(Mutex::new(None));
    let captured_gateway_directed_options_clone = Arc::clone(&captured_gateway_directed_options);
    let central_address_for_update = central_address.clone();
    let east_address_for_update = east_address.clone();

    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            *captured_gateway_hint_clone
                .lock()
                .expect("lock captured gateway hint") = request.get_ref().routing_hint.clone();
            *captured_gateway_directed_options_clone
                .lock()
                .expect("lock captured gateway directed read options") =
                request.get_ref().directed_read_options.clone();

            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update_with_tablets(
                5555,
                operation_uid,
                9000,
                vec![
                    mock_v1::Tablet {
                        tablet_uid: 9001,
                        server_address: central_address_for_update.clone(),
                        location: "us-central1".to_string(),
                        role: mock_v1::tablet::Role::ReadWrite as i32,
                        incarnation: b"inc_1".to_vec(),
                        distance: 1,
                        skip: false,
                    },
                    mock_v1::Tablet {
                        tablet_uid: 9002,
                        server_address: east_address_for_update.clone(),
                        location: "us-east1".to_string(),
                        role: mock_v1::tablet::Role::ReadOnly as i32,
                        incarnation: b"inc_1".to_vec(),
                        distance: 2,
                        skip: false,
                    },
                ],
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let directed_options = DirectedReadOptions {
        replicas: Some(Replicas::IncludeReplicas(Box::new(IncludeReplicas {
            replica_selections: vec![ReplicaSelection {
                location: "us-east1".to_string(),
                r#type: ReplicaType::ReadOnly,
                _unknown_fields: Default::default(),
            }],
            auto_failover_disabled: false,
            _unknown_fields: Default::default(),
        }))),
        _unknown_fields: Default::default(),
    };

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .set_directed_read_options(directed_options)
        .build();

    let request1 = statement.clone().into_request();
    let _ = database_client
        .execute_sql(request1, RequestOptions::default(), None)
        .await?;

    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial unary execute_sql execution"
    );
    let gateway_hint = captured_gateway_hint
        .lock()
        .expect("lock captured gateway hint")
        .take()
        .expect("routing hint must be attached on initial unary execution");
    assert_ne!(
        gateway_hint.operation_uid, 0,
        "operation UID must be assigned and sent on initial unary execution"
    );
    let captured_directed = captured_gateway_directed_options
        .lock()
        .expect("lock captured gateway directed read options")
        .take()
        .expect("directed read options must be forwarded to gateway");
    assert!(
        captured_directed.replicas.is_some(),
        "forwarded directed read options must contain replicas configuration"
    );

    // Pre-warm tablet connections in connection cache
    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&central_address, client_config)
        .await?;
    let _ = router
        .connection_cache()
        .get(&east_address, client_config)
        .await?;

    gateway_called.store(false, Ordering::SeqCst);

    // Cache hit: routes directly to mock_east replica matching directed read options
    let request2 = statement.into_request();
    let _ = database_client
        .execute_sql(request2, RequestOptions::default(), None)
        .await?;

    assert!(
        east_called.load(Ordering::SeqCst),
        "mock_east must receive unary execute_sql matching directed read options"
    );
    assert!(
        !central_called.load(Ordering::SeqCst),
        "mock_central must NOT be called because directed read options selected east"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive unary execute_sql after recipe and range are cached"
    );

    let tablet_hint = captured_east_hint
        .lock()
        .expect("lock captured east hint")
        .take()
        .expect("routing hint must be attached on east routed unary query");
    assert_eq!(
        tablet_hint.operation_uid, gateway_hint.operation_uid,
        "operation UID must match the initially assigned UID"
    );
    assert_eq!(
        tablet_hint.tablet_uid, 9002,
        "routing hint tablet UID must match east tablet"
    );
    assert_eq!(
        tablet_hint.database_id, 5555,
        "routing hint database ID must match updated database ID"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn end_to_end_automatic_background_prewarming_populates_connection_cache()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_request| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response("account_id", "42", None)
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let tablet_address_for_update = tablet_address.clone();

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                7777,
                operation_uid,
                9002,
                &tablet_address_for_update,
            );
            single_row_streaming_response("account_id", "42", Some(cache_update))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Initially, only the default connection exists in the cache
    assert_eq!(
        router.connection_cache().len(),
        1,
        "connection cache should only have default connection initially"
    );
    assert!(
        router
            .connection_cache()
            .get_if_present(&tablet_address)
            .is_none(),
        "tablet connection should not exist in cache before any queries"
    );

    // Initial query cold-start: routes to gateway and ingests cache update
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();

    let transaction = database_client.single_use().build();
    let mut result_set = transaction.execute_query(statement.clone()).await?;
    let row = result_set.next().await;
    assert!(row.is_some(), "first query should yield a row from gateway");
    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial query execution"
    );

    // Wait deterministically for the background pre-warming task to populate the connection cache
    let prewarmed = tokio::time::timeout(Duration::from_secs(2), async {
        while router
            .connection_cache()
            .get_if_present(&tablet_address)
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        prewarmed.is_ok(),
        "CacheUpdater background task must automatically pre-warm tablet connection in ConnectionCache"
    );
    assert_eq!(
        router.connection_cache().len(),
        2,
        "cache must now contain both default connection and pre-warmed tablet connection"
    );

    gateway_called.store(false, Ordering::SeqCst);

    // Second execution: routes directly to tablet mock without any manual get() call
    let transaction2 = database_client.single_use().build();
    let mut result_set2 = transaction2.execute_query(statement).await?;
    let row2 = result_set2.next().await;
    assert!(
        row2.is_some(),
        "second query should yield a row from tablet"
    );

    assert!(
        tablet_called.load(Ordering::SeqCst),
        "tablet mock must receive the query directly via the pre-warmed ConnectionCache"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive the query once the tablet connection is cached"
    );

    Ok(())
}

const SAMPLE_CA_PEM: &[u8] = include_bytes!("../../../../testdata/tls/ca_cert.pem");
const SAMPLE_CERT_PEM: &[u8] = include_bytes!("../../../../testdata/tls/server_cert.pem");
const SAMPLE_KEY_PEM: &[u8] = include_bytes!("../../../../testdata/tls/server_key.pem");

async fn start_mock_with_mtls(
    service: MockSpanner,
) -> anyhow::Result<(String, tokio::task::JoinHandle<()>)> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse()?)?;
    let address = incoming.local_addr()?;

    let server_identity = Identity::from_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM);
    let client_ca_root = Certificate::from_pem(SAMPLE_CA_PEM);
    let mut server_builder = Server::builder().tls_config(
        ServerTlsConfig::new()
            .identity(server_identity)
            .client_ca_root(client_ca_root),
    )?;

    let server = tokio::spawn(async move {
        let _ = server_builder
            .add_service(SpannerServer::new(service))
            .serve_with_incoming(incoming)
            .await;
    });

    Ok((format!("127.0.0.1:{}", address.port()), server))
}

#[tokio_test_no_panics]
async fn end_to_end_routed_connection_with_omni_mtls() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_request| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response("account_id", "42", None)
        });

    let (tablet_address, _tablet_server) = start_mock_with_mtls(mock_tablet).await?;

    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let tablet_address_for_update = tablet_address.clone();

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                7777,
                operation_uid,
                9002,
                &tablet_address_for_update,
            );
            single_row_streaming_response("account_id", "42", Some(cache_update))
        });

    let (gateway_address, _gateway_server) = start_mock_with_mtls(mock_gateway).await?;

    let gateway_port = gateway_address
        .split(':')
        .nth(1)
        .expect("gateway address should contain a port");
    let default_endpoint = format!("https://localhost:{gateway_port}");

    // Configure Spanner client with Omni mTLS certificates (custom CA + client cert/key),
    // pointing to default endpoint with domain "localhost".
    // Crucially, no explicit domain_name_override is provided. Option 2 must automatically
    // extract "localhost" from default_endpoint and carry it over along with the mTLS
    // configuration to the routed tablet endpoint ("127.0.0.1:<tablet_port>").
    let omni_tls = TlsConfig::new()
        .with_root_certificate_pem(SAMPLE_CA_PEM)
        .with_client_certificate_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM);

    let spanner = Spanner::builder()
        .with_endpoint(default_endpoint)
        .with_omni_tls(omni_tls)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Initial query cold-start: routes to gateway over mTLS and ingests cache update
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();

    let transaction = database_client.single_use().build();
    let mut result_set = transaction.execute_query(statement.clone()).await?;
    let row = result_set.next().await;
    assert!(row.is_some(), "first query should yield a row from gateway");
    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial query execution"
    );

    // Wait deterministically for the background pre-warming task to establish the mTLS tablet connection
    let prewarmed = tokio::time::timeout(Duration::from_secs(2), async {
        while router
            .connection_cache()
            .get_if_present(&tablet_address)
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        prewarmed.is_ok(),
        "background pre-warming task must establish tablet connection over mTLS in cache"
    );
    assert_eq!(
        router.connection_cache().len(),
        2,
        "cache must contain both default connection and pre-warmed tablet connection"
    );

    gateway_called.store(false, Ordering::SeqCst);

    // Second execution: routes directly to tablet mock at "127.0.0.1:<tablet_port>" over mTLS!
    // This succeeds because Option 2 carried over the default endpoint's domain name ("localhost")
    // as domain_name_override, allowing Tonic to verify the tablet server's certificate for "localhost".
    let transaction2 = database_client.single_use().build();
    let mut result_set2 = transaction2.execute_query(statement).await?;
    let row2 = result_set2.next().await;
    assert!(
        row2.is_some(),
        "second query should yield a row from tablet over mTLS"
    );

    assert!(
        tablet_called.load(Ordering::SeqCst),
        "tablet mock must receive the query directly over mTLS"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive the second query once tablet connection is cached"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn end_to_end_routed_connection_with_omni_mtls_and_explicit_domain_override()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_request| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            single_row_streaming_response("account_id", "42", None)
        });

    let (tablet_address, _tablet_server) = start_mock_with_mtls(mock_tablet).await?;

    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);
    let tablet_address_for_update = tablet_address.clone();

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |request| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                7777,
                operation_uid,
                9002,
                &tablet_address_for_update,
            );
            single_row_streaming_response("account_id", "42", Some(cache_update))
        });

    let (gateway_address, _gateway_server) = start_mock_with_mtls(mock_gateway).await?;

    // In this test, default endpoint uses the bare IP address ("https://127.0.0.1:<port>"),
    // and the user explicitly configured with_domain_name_override("localhost").
    // Option 2 must preserve this explicit domain override when creating routed connections
    // to tablet endpoints.
    let default_endpoint = format!("https://{gateway_address}");
    let omni_tls = TlsConfig::new()
        .with_root_certificate_pem(SAMPLE_CA_PEM)
        .with_client_certificate_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM)
        .with_domain_name_override("localhost");

    let spanner = Spanner::builder()
        .with_endpoint(default_endpoint)
        .with_omni_tls(omni_tls)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();

    let transaction = database_client.single_use().build();
    let mut result_set = transaction.execute_query(statement.clone()).await?;
    let row = result_set.next().await;
    assert!(row.is_some(), "first query should yield a row from gateway");
    assert!(
        gateway_called.load(Ordering::SeqCst),
        "gateway must be called on initial query execution"
    );

    let prewarmed = tokio::time::timeout(Duration::from_secs(2), async {
        while router
            .connection_cache()
            .get_if_present(&tablet_address)
            .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        prewarmed.is_ok(),
        "background pre-warming task must establish tablet connection over mTLS in cache"
    );
    assert_eq!(
        router.connection_cache().len(),
        2,
        "cache must contain both default connection and pre-warmed tablet connection"
    );

    gateway_called.store(false, Ordering::SeqCst);

    let transaction2 = database_client.single_use().build();
    let mut result_set2 = transaction2.execute_query(statement).await?;
    let row2 = result_set2.next().await;
    assert!(
        row2.is_some(),
        "second query should yield a row from tablet over mTLS"
    );

    assert!(
        tablet_called.load(Ordering::SeqCst),
        "tablet mock must receive the query directly over mTLS"
    );
    assert!(
        !gateway_called.load(Ordering::SeqCst),
        "gateway mock must NOT receive the second query once tablet connection is cached"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn routed_connection_with_ip_default_rejects_mismatched_hostname_certificate()
-> anyhow::Result<()> {
    #[derive(Debug)]
    struct NoopSpannerStub;
    impl SpannerStub for NoopSpannerStub {}

    struct AbortOnDrop(JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    fn collect_error_chain(error: &(dyn StdError + 'static)) -> String {
        let mut messages = vec![error.to_string()];
        let mut current = error.source();
        while let Some(source) = current {
            messages.push(source.to_string());
            current = source.source();
        }
        messages.join(" -> ")
    }

    let mut mock_tablet = MockSpanner::new();
    let tablet_calls = Arc::new(AtomicUsize::new(0));
    let tablet_calls_clone = Arc::clone(&tablet_calls);
    mock_tablet
        .expect_create_session()
        .times(3)
        .returning(move |_request| {
            tablet_calls_clone.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(mock_v1::Session {
                name: "projects/test-project/instances/test-instance/databases/test-db/sessions/s1"
                    .to_string(),
                ..Default::default()
            }))
        });

    let (tablet_address, tablet_server) = start_mock_with_mtls(mock_tablet).await?;
    let _tablet_server_guard = AbortOnDrop(tablet_server);
    let tablet_port = tablet_address
        .rsplit_once(':')
        .expect("mock tablet address must include port")
        .1;
    // The mock certificate carries only `DNS:localhost` (no IP SAN). With an IP-literal default
    // endpoint and no explicit override, dialing `localhost:<port>` must stay pinned to the
    // default IP and reject the certificate before sending the RPC.
    let routed_hostname_address = format!("localhost:{tablet_port}");
    let ipv4_default = "https://127.0.0.1:1";
    let ipv6_default = "https://[::1]:1";
    let database_name = "projects/test-project/instances/test-instance/databases/test-db";

    let omni_tls = TlsConfig::new()
        .with_root_certificate_pem(SAMPLE_CA_PEM)
        .with_client_certificate_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM);
    let raw_tonic_tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(SAMPLE_CA_PEM))
        .identity(Identity::from_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM));

    let mut omni_only_config = test_client_config();
    omni_only_config.extensions.insert(omni_tls.clone());

    let mut factory_built_omni_config = test_client_config();
    factory_built_omni_config
        .extensions
        .insert(omni_tls.clone());
    factory_built_omni_config.extensions.insert(
        omni_tls
            .to_tonic_client_tls_config()
            .expect("omni mTLS config must convert to ClientTlsConfig"),
    );

    let mut raw_tonic_config = test_client_config();
    raw_tonic_config.extensions.insert(raw_tonic_tls.clone());

    let mut raw_tonic_with_domain_config = test_client_config();
    raw_tonic_with_domain_config
        .extensions
        .insert(raw_tonic_tls.clone().domain_name("localhost"));

    let mut empty_omni_with_raw_tonic_config = test_client_config();
    empty_omni_with_raw_tonic_config
        .extensions
        .insert(TlsConfig::new());
    empty_omni_with_raw_tonic_config
        .extensions
        .insert(raw_tonic_tls);

    for (label, default_address, expected_pinned_host, client_config) in [
        (
            "TlsConfig without override (IPv4 default)",
            ipv4_default,
            "127.0.0.1",
            omni_only_config.clone(),
        ),
        (
            "TlsConfig + ClientTlsConfig runtime shape (IPv4 default)",
            ipv4_default,
            "127.0.0.1",
            factory_built_omni_config,
        ),
        (
            "raw ClientTlsConfig (IPv4 default)",
            ipv4_default,
            "127.0.0.1",
            raw_tonic_config.clone(),
        ),
        (
            "raw ClientTlsConfig with pre-set domain_name overwritten (IPv4 default)",
            ipv4_default,
            "127.0.0.1",
            raw_tonic_with_domain_config,
        ),
        (
            "empty TlsConfig + custom ClientTlsConfig (IPv4 default)",
            ipv4_default,
            "127.0.0.1",
            empty_omni_with_raw_tonic_config.clone(),
        ),
        (
            "TlsConfig without override (IPv6 default)",
            ipv6_default,
            "::1",
            omni_only_config,
        ),
        (
            "raw ClientTlsConfig (IPv6 default)",
            ipv6_default,
            "::1",
            raw_tonic_config.clone(),
        ),
    ] {
        let default_connection = ServerConnection::new_default(
            default_address.to_string(),
            Channel::new_for_test(NoopSpannerStub),
        );
        let cache = ConnectionCache::new(default_connection);
        let connection = cache.get(&routed_hostname_address, &client_config).await?;
        let error = connection
            .channel()
            .inner
            .create_session()
            .set_database(database_name)
            .with_retry_policy(NeverRetry)
            .send()
            .await
            .expect_err("TLS handshake must reject mismatched hostname certificate");
        let error_chain = collect_error_chain(&error);
        let error_chain_lowercase = error_chain.to_ascii_lowercase();
        assert!(
            error_chain_lowercase.contains("not valid for name")
                && error_chain_lowercase.contains(expected_pinned_host),
            "expected certificate name mismatch for pinned host '{expected_pinned_host}' ({label}), got: {error_chain}"
        );
        assert_eq!(
            tablet_calls.load(Ordering::SeqCst),
            0,
            "mock tablet must not receive an RPC after certificate verification fails ({label})"
        );
    }

    // Control 1: configuring an explicit `domain_name_override("localhost")` allows the IP-default
    // routed connection to succeed over mTLS.
    let mut override_config = test_client_config();
    override_config
        .extensions
        .insert(omni_tls.with_domain_name_override("localhost"));

    // Controls 2 & 3: dialing the IP tablet address (`127.0.0.1:<port>`) from a `localhost`
    // default endpoint with raw `ClientTlsConfig` (alone and alongside an empty `TlsConfig::new()`)
    // succeeds only when both the custom root CA and mTLS client identity are preserved alongside
    // the pinned `localhost` server identity.
    for (expected_calls, default_address, routed_address, client_config) in [
        (
            1,
            ipv4_default,
            routed_hostname_address.as_str(),
            override_config,
        ),
        (
            2,
            "https://localhost:1",
            tablet_address.as_str(),
            raw_tonic_config,
        ),
        (
            3,
            "https://localhost:1",
            tablet_address.as_str(),
            empty_omni_with_raw_tonic_config,
        ),
    ] {
        let default_connection = ServerConnection::new_default(
            default_address.to_string(),
            Channel::new_for_test(NoopSpannerStub),
        );
        let cache = ConnectionCache::new(default_connection);
        let connection = cache.get(routed_address, &client_config).await?;
        connection
            .channel()
            .inner
            .create_session()
            .set_database(database_name)
            .with_retry_policy(NeverRetry)
            .send()
            .await?;
        assert_eq!(
            tablet_calls.load(Ordering::SeqCst),
            expected_calls,
            "mock tablet must receive the mTLS RPC for control case #{expected_calls}"
        );
    }

    Ok(())
}

fn encode_test_retry_info(seconds: i64, nanos: i32) -> Vec<u8> {
    let mut bytes = Vec::new();
    ProtoRetryInfo {
        retry_delay: Some(ProtoDuration { seconds, nanos }),
    }
    .encode(&mut bytes)
    .expect("encoding ProtoRetryInfo must succeed");
    bytes
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_success_records_latency_and_repairs_cooldown() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_sql()
        .times(3)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Ok(Response::new(mock_v1::ResultSet::default()))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // Record an expired failure in cooldown tracker (30s in the past so cooldown is over, but failure tier is 1)
    let past = Instant::now() - Duration::from_secs(30);
    router
        .cooldown_tracker()
        .record_failure_at(&tablet_address, past);
    assert!(
        !router.cooldown_tracker().is_empty(),
        "cooldown tracker should contain entry for tablet address before repair"
    );

    assert!(
        !router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry should have no score for tablet address before direct RPC execution"
    );

    // Execute 3 successful direct unary RPCs to the tablet
    for _ in 0..3 {
        let _ = database_client
            .execute_sql(
                statement.clone().into_request(),
                RequestOptions::default(),
                None,
            )
            .await?;
    }

    assert!(
        tablet_called.load(Ordering::SeqCst),
        "mock tablet must have received direct unary execute_sql calls"
    );

    // Verify latency was recorded
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded latency score for tablet address after successful direct execution"
    );
    let cost = router.latency_registry().get_selection_cost(
        Some(router.database_scope()),
        9001,
        0,
        &tablet_address,
    );
    assert!(
        cost > 0.0,
        "selection cost for tablet address must be greater than zero after latency recording"
    );

    // Verify that 3 consecutive successes repaired the failure tier and pruned the entry
    assert!(
        router.cooldown_tracker().is_empty(),
        "cooldown tracker must be empty after 3 successful RPCs repaired failure tier of expired entry"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_resource_exhausted_places_endpoint_on_cooldown_and_penalizes_latency()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    // Encode a RetryInfo with a 2-second delay
    let retry_info_bytes = encode_test_retry_info(2, 0);

    mock_tablet
        .expect_execute_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::with_details_and_metadata(
                TonicCode::ResourceExhausted,
                "tablet overloaded with resource exhaustion",
                retry_info_bytes.clone().into(),
                MetadataMap::new(),
            ))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let mut gateway_sequence = Sequence::new();
    let tablet_address_for_update = tablet_address.clone();
    let fallback_called = Arc::new(AtomicBool::new(false));
    let fallback_called_clone = Arc::clone(&fallback_called);

    mock_gateway
        .expect_execute_sql()
        .times(1)
        .in_sequence(&mut gateway_sequence)
        .returning(move |request| {
            // Cold-start response providing recipe and range
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    mock_gateway
        .expect_execute_sql()
        .times(1)
        .in_sequence(&mut gateway_sequence)
        .returning(move |_| {
            fallback_called_clone.store(true, Ordering::SeqCst);
            // Fallback execution when tablet is on cooldown
            Ok(Response::new(mock_v1::ResultSet::default()))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    assert!(
        !fallback_called.load(Ordering::SeqCst),
        "gateway fallback must not be invoked during initial cold-start query"
    );

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must not be cooling down initially"
    );
    assert!(
        !router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry should have no score for tablet address before failure"
    );

    // Second execution targets tablet directly and fails with ResourceExhausted
    let result = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await;
    assert!(
        result.is_err(),
        "unary execute_sql to overloaded tablet must return an error"
    );
    assert!(
        tablet_called.load(Ordering::SeqCst),
        "mock tablet must have received direct unary execute_sql call"
    );

    // Verify tablet was placed on cooldown and latency penalty was recorded
    assert!(
        router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must be on active cooldown after ResourceExhausted error"
    );
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded error penalty for tablet address after failure"
    );

    // Third execution: since tablet is on cooldown, router falls back to gateway
    let fallback_result = database_client
        .execute_sql(statement.into_request(), RequestOptions::default(), None)
        .await;
    assert!(
        fallback_result.is_ok(),
        "subsequent execute_sql must succeed via fallback when tablet is cooling down"
    );
    assert!(
        fallback_called.load(Ordering::SeqCst),
        "gateway must have received the fallback query execution"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_unavailable_places_endpoint_on_cooldown() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::unavailable("tablet node restarting"))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must not be cooling down initially"
    );

    // Direct execution to tablet fails with Unavailable (using NeverRetry to avoid retry backoff)
    let mut options = RequestOptions::default();
    options.set_retry_policy(NeverRetry);
    let result = database_client
        .execute_sql(statement.into_request(), options, None)
        .await;
    assert!(
        result.is_err(),
        "unary execute_sql to unavailable tablet must return an error"
    );
    assert!(
        tablet_called.load(Ordering::SeqCst),
        "mock tablet must have received direct unary execute_sql call"
    );

    // Verify tablet was placed on cooldown and latency penalty was recorded
    assert!(
        router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must be on active cooldown after Unavailable error"
    );
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded error penalty for tablet address after Unavailable failure"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_gateway_fallback_never_placed_on_cooldown() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();

    let gateway_called = Arc::new(AtomicBool::new(false));
    let gateway_called_clone = Arc::clone(&gateway_called);

    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |_| {
            gateway_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::resource_exhausted("gateway overloaded"))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query executed against gateway fails with ResourceExhausted
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let result = database_client
        .execute_sql(statement.into_request(), RequestOptions::default(), None)
        .await;
    assert!(
        result.is_err(),
        "query to overloaded gateway must return an error"
    );
    assert!(
        gateway_called.load(Ordering::SeqCst),
        "mock gateway must have received the query"
    );

    // Verify gateway fallback was never placed on cooldown
    assert!(
        router.cooldown_tracker().is_empty(),
        "cooldown tracker must remain completely empty after gateway fallback error"
    );
    assert!(
        router.latency_registry().is_empty(),
        "latency registry must remain empty after gateway fallback error"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_non_retryable_error_does_not_place_endpoint_on_cooldown()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::invalid_argument(
                "invalid query syntax in tablet",
            ))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must not be cooling down initially"
    );

    // Direct execution to tablet fails with non-retryable InvalidArgument
    let result = database_client
        .execute_sql(statement.into_request(), RequestOptions::default(), None)
        .await;
    assert!(
        result.is_err(),
        "unary execute_sql with invalid argument must return an error"
    );
    assert!(
        tablet_called.load(Ordering::SeqCst),
        "mock tablet must have received direct unary execute_sql call"
    );

    // Verify non-retryable error did NOT trigger cooldown or latency error penalty
    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must NOT be cooling down after non-retryable InvalidArgument error"
    );
    assert!(
        router.cooldown_tracker().is_empty(),
        "cooldown tracker must remain empty after non-retryable error"
    );
    assert!(
        !router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must NOT have recorded error penalty for non-retryable error"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_begin_transaction_records_latency_and_repairs_cooldown()
-> anyhow::Result<()> {
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet_leader = create_base_mock();
    let leader_begin_called = Arc::new(AtomicBool::new(false));
    let leader_begin_called_clone = Arc::clone(&leader_begin_called);

    mock_tablet_leader
        .expect_begin_transaction()
        .times(1)
        .returning(move |_| {
            leader_begin_called_clone.store(true, Ordering::SeqCst);
            Ok(Response::new(mock_v1::Transaction {
                id: b"tx-feedback-leader-123".to_vec(),
                ..Default::default()
            }))
        });
    let (tablet_leader_address, _tablet_leader_server) =
        start("127.0.0.1:0", mock_tablet_leader).await?;

    let mock_tablet_follower = create_base_mock();
    let (tablet_follower_address, _tablet_follower_server) =
        start("127.0.0.1:0", mock_tablet_follower).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(
        10102,
        8002,
        &tablet_leader_address,
        &tablet_follower_address,
    );
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8002,
        split_id: 8002,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_leader_address, client_config)
        .await?;

    assert!(
        !router.latency_registry().has_score(
            Some(router.database_scope()),
            8002,
            &tablet_leader_address
        ),
        "latency registry should have no score for tablet leader prior to execution"
    );

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(101i64)
        .build();

    let begin_request = BeginTransactionRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_options(TransactionOptions::default().set_read_write(ReadWrite::default()))
        .set_mutation_key(mutation.build_proto());

    let response = database_client
        .begin_transaction(begin_request, RequestOptions::default(), None)
        .await?;

    assert!(
        leader_begin_called.load(Ordering::SeqCst),
        "explicit begin transaction with mutation key must route directly to leader tablet"
    );
    assert_eq!(
        response.id.as_ref(),
        b"tx-feedback-leader-123",
        "returned transaction ID must match mock response"
    );
    assert!(
        router.latency_registry().has_score(
            Some(router.database_scope()),
            8002,
            &tablet_leader_address
        ),
        "successful begin_transaction must record latency score for routing group 8002"
    );

    let cost = router.latency_registry().selection_cost(
        Some(router.database_scope()),
        8002,
        0,
        &tablet_leader_address,
    );
    assert!(
        cost > 0.0,
        "selection cost must be positive after successful RPC"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn unary_rpc_feedback_direct_affinity_zero_group_uid_handles_cooldown_and_fallback()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let mut tablet_sequence = Sequence::new();

    mock_tablet
        .expect_execute_sql()
        .times(1)
        .in_sequence(&mut tablet_sequence)
        .returning(|_| Ok(Response::new(mock_v1::ResultSet::default())));

    mock_tablet
        .expect_execute_sql()
        .times(1)
        .in_sequence(&mut tablet_sequence)
        .returning(|_| {
            Err(TonicStatus::resource_exhausted(
                "tablet node overloaded on affinity request",
            ))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let fallback_called = Arc::new(AtomicBool::new(false));
    let fallback_called_clone = Arc::clone(&fallback_called);

    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |_| {
            fallback_called_clone.store(true, Ordering::SeqCst);
            Ok(Response::new(mock_v1::ResultSet::default()))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let transaction_id = b"tx-affinity-feedback-zero-group";
    router.record_transaction_affinity(transaction_id, &tablet_address);

    // Call 1: Direct affinity execution succeeds with group_uid == 0.
    // Verifies that success repairs cooldown and does NOT record any score in latency registry under group 0.
    let execute_request_1 = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default().set_id(Bytes::copy_from_slice(transaction_id)),
        );

    let result_1 = database_client
        .execute_sql(execute_request_1, RequestOptions::default(), None)
        .await;
    assert!(
        result_1.is_ok(),
        "direct affinity execute_sql with group_uid 0 must succeed"
    );
    assert!(
        router.latency_registry().is_empty(),
        "success with group_uid 0 must not record latency score under group 0"
    );
    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must not be cooling down after successful RPC"
    );

    // Call 2: Direct affinity execution fails with ResourceExhausted (group_uid == 0).
    // Verifies that error places affinity endpoint on cooldown, but does NOT record error penalty in latency registry.
    let execute_request_2 = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default().set_id(Bytes::copy_from_slice(transaction_id)),
        );

    let result_2 = database_client
        .execute_sql(execute_request_2, RequestOptions::default(), None)
        .await;
    assert!(
        result_2.is_err(),
        "direct affinity execute_sql to overloaded tablet must return an error"
    );
    assert!(
        router.cooldown_tracker().is_cooling_down(&tablet_address),
        "affinity tablet must be placed on cooldown after ResourceExhausted error"
    );
    assert!(
        router.latency_registry().is_empty(),
        "error with group_uid 0 must not record error penalty in latency registry"
    );
    assert!(
        !fallback_called.load(Ordering::SeqCst),
        "gateway fallback must not be invoked prior to post-cooldown request"
    );

    // Call 3: Subsequent request in the same transaction falls back to gateway because affinity endpoint is on cooldown.
    let execute_request_3 = ExecuteSqlRequest::default()
        .set_session(
            "projects/test-project/instances/test-instance/databases/test-db/sessions/session-1",
        )
        .set_sql("SELECT 1")
        .set_transaction(
            TransactionSelector::default().set_id(Bytes::copy_from_slice(transaction_id)),
        );

    let result_3 = database_client
        .execute_sql(execute_request_3, RequestOptions::default(), None)
        .await;
    assert!(
        result_3.is_ok(),
        "subsequent query must succeed via gateway fallback when affinity endpoint is cooling down"
    );
    assert!(
        fallback_called.load(Ordering::SeqCst),
        "gateway fallback must have received the post-cooldown execution"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn replay_protected_write_only_transaction_routes_commit_to_affinity_tablet_and_clears()
-> anyhow::Result<()> {
    use mock_v1::commit_request::Transaction as CommitTransaction;

    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let tablet_begin_received = Arc::new(AtomicBool::new(false));
    let tablet_begin_received_clone = Arc::clone(&tablet_begin_received);
    let transaction_id = Bytes::from_static(b"tx-write-only-affinity-1");
    let transaction_id_for_begin = transaction_id.clone();
    mock_tablet.expect_begin_transaction().returning(move |_| {
        tablet_begin_received_clone.store(true, Ordering::SeqCst);
        Ok(Response::new(mock_v1::Transaction {
            id: transaction_id_for_begin.to_vec(),
            ..Default::default()
        }))
    });

    let tablet_commit_received = Arc::new(AtomicBool::new(false));
    let tablet_commit_received_clone = Arc::clone(&tablet_commit_received);
    let expected_transaction_id = transaction_id.clone();
    mock_tablet.expect_commit().returning(move |request| {
        tablet_commit_received_clone.store(true, Ordering::SeqCst);
        assert_eq!(
            request.get_ref().transaction,
            Some(CommitTransaction::TransactionId(
                expected_transaction_id.to_vec(),
            )),
            "commit request must carry the transaction id returned by begin_transaction"
        );
        Ok(Response::new(mock_v1::CommitResponse {
            commit_timestamp: Some(Timestamp {
                seconds: 1700000008,
                nanos: 0,
            }),
            ..Default::default()
        }))
    });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(10200, 8002, &tablet_address, &tablet_address);
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8002,
        split_id: 8002,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present when location-aware routing is enabled");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert_eq!(
        router.affinity_count(),
        0,
        "location router affinity count must be 0 before transaction begins"
    );

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(200i64)
        .set("Name")
        .to("Grace")
        .build();

    let transaction = database_client.write_only_transaction().build();
    let response = transaction.write(vec![mutation]).await?;

    assert!(
        tablet_begin_received.load(Ordering::SeqCst),
        "begin_transaction must route to the tablet for the mutation key"
    );
    assert!(
        tablet_commit_received.load(Ordering::SeqCst),
        "commit must route to the tablet via recorded location router transaction affinity"
    );
    assert_eq!(
        response
            .commit_timestamp
            .as_ref()
            .map(|timestamp| timestamp.seconds()),
        Some(1700000008),
        "commit response timestamp must match mock"
    );
    assert_eq!(
        router.get_transaction_affinity(&transaction_id),
        None,
        "location router must clear transaction affinity after successful commit"
    );
    assert_eq!(
        router.affinity_count(),
        0,
        "location router affinity count must return to 0 after commit"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn replay_protected_write_only_transaction_preserves_affinity_across_precommit_token_retry()
-> anyhow::Result<()> {
    use mock_v1::MultiplexedSessionPrecommitToken;
    use mock_v1::commit_request::Transaction as CommitTransaction;
    use mock_v1::commit_response::MultiplexedSessionRetry;

    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let transaction_id = Bytes::from_static(b"tx-write-only-precommit-token");
    let transaction_id_for_begin = transaction_id.clone();
    mock_tablet.expect_begin_transaction().returning(move |_| {
        Ok(Response::new(mock_v1::Transaction {
            id: transaction_id_for_begin.to_vec(),
            ..Default::default()
        }))
    });

    let commit_invocation_count = Arc::new(AtomicUsize::new(0));
    let commit_invocation_count_clone = Arc::clone(&commit_invocation_count);
    let expected_transaction_id = transaction_id.clone();
    mock_tablet
        .expect_commit()
        .times(2)
        .returning(move |request| {
            let invocation = commit_invocation_count_clone.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                request.get_ref().transaction,
                Some(CommitTransaction::TransactionId(
                    expected_transaction_id.to_vec(),
                )),
                "commit request must carry the transaction id returned by begin_transaction"
            );
            if invocation == 0 {
                Ok(Response::new(mock_v1::CommitResponse {
                    multiplexed_session_retry: Some(MultiplexedSessionRetry::PrecommitToken(
                        MultiplexedSessionPrecommitToken {
                            precommit_token: vec![101, 102],
                            seq_num: 1,
                        },
                    )),
                    ..Default::default()
                }))
            } else {
                Ok(Response::new(mock_v1::CommitResponse {
                    commit_timestamp: Some(Timestamp {
                        seconds: 1700000010,
                        nanos: 0,
                    }),
                    ..Default::default()
                }))
            }
        });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(10201, 8003, &tablet_address, &tablet_address);
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8003,
        split_id: 8003,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present when location-aware routing is enabled");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(201i64)
        .set("Name")
        .to("Henry")
        .build();

    let transaction = database_client.write_only_transaction().build();
    let response = transaction.write(vec![mutation]).await?;

    assert_eq!(
        commit_invocation_count.load(Ordering::SeqCst),
        2,
        "commit must be executed twice on tablet due to precommit_token retry"
    );
    assert_eq!(
        response
            .commit_timestamp
            .as_ref()
            .map(|timestamp| timestamp.seconds()),
        Some(1700000010),
        "final commit response timestamp must match mock"
    );
    assert_eq!(
        router.get_transaction_affinity(&transaction_id),
        None,
        "location router must clear transaction affinity after final commit completion"
    );
    assert_eq!(
        router.affinity_count(),
        0,
        "location router affinity count must return to 0 after final commit completion"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn replay_protected_write_only_transaction_clears_affinity_on_subsequent_precommit_token_failure()
-> anyhow::Result<()> {
    use mock_v1::MultiplexedSessionPrecommitToken;
    use mock_v1::commit_request::Transaction as CommitTransaction;
    use mock_v1::commit_response::MultiplexedSessionRetry;

    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet = create_base_mock();
    let transaction_id = Bytes::from_static(b"tx-write-only-subsequent-precommit-token");
    let transaction_id_for_begin = transaction_id.clone();
    mock_tablet.expect_begin_transaction().returning(move |_| {
        Ok(Response::new(mock_v1::Transaction {
            id: transaction_id_for_begin.to_vec(),
            ..Default::default()
        }))
    });

    let mut sequence = Sequence::new();
    let expected_transaction_id = transaction_id.clone();
    let expected_transaction_id_retry = transaction_id.clone();

    // First commit attempt returns precommit token 1
    mock_tablet
        .expect_commit()
        .once()
        .in_sequence(&mut sequence)
        .returning(move |request| {
            assert_eq!(
                request.get_ref().transaction,
                Some(CommitTransaction::TransactionId(
                    expected_transaction_id.to_vec(),
                )),
                "commit request must carry the transaction id returned by begin_transaction"
            );
            Ok(Response::new(mock_v1::CommitResponse {
                multiplexed_session_retry: Some(MultiplexedSessionRetry::PrecommitToken(
                    MultiplexedSessionPrecommitToken {
                        precommit_token: vec![101, 102],
                        seq_num: 1,
                    },
                )),
                ..Default::default()
            }))
        });

    // Second commit attempt (retry) unexpectedly returns another precommit token 2
    mock_tablet
        .expect_commit()
        .once()
        .in_sequence(&mut sequence)
        .returning(move |request| {
            assert_eq!(
                request.get_ref().transaction,
                Some(CommitTransaction::TransactionId(
                    expected_transaction_id_retry.to_vec(),
                )),
                "retry commit request must carry the transaction id returned by begin_transaction"
            );
            assert!(
                request.get_ref().mutations.is_empty(),
                "retry commit must have empty mutations"
            );
            assert_eq!(
                request.get_ref().precommit_token,
                Some(MultiplexedSessionPrecommitToken {
                    precommit_token: vec![101, 102],
                    seq_num: 1,
                }),
                "retry commit must carry precommit token 1"
            );
            Ok(Response::new(mock_v1::CommitResponse {
                multiplexed_session_retry: Some(MultiplexedSessionRetry::PrecommitToken(
                    MultiplexedSessionPrecommitToken {
                        precommit_token: vec![103, 104],
                        seq_num: 2,
                    },
                )),
                ..Default::default()
            }))
        });
    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(10201, 8003, &tablet_address, &tablet_address);
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8003,
        split_id: 8003,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present when location-aware routing is enabled");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let mutation = Mutation::new_insert_builder("Singers")
        .set("SingerId")
        .to(201i64)
        .set("Name")
        .to("Henry")
        .build();

    let transaction = database_client.write_only_transaction().build();
    let error = transaction.write(vec![mutation]).await.expect_err(
        "commit must fail when receiving an unexpected subsequent precommit token on retry",
    );

    assert!(
        error
            .to_string()
            .contains("received an unexpected subsequent precommit token"),
        "Error message must indicate unexpected subsequent precommit token: {error}"
    );

    assert_eq!(
        router.get_transaction_affinity(&transaction_id),
        None,
        "location router must clear transaction affinity even when commit retry fails"
    );
    assert_eq!(
        router.affinity_count(),
        0,
        "location router affinity count must return to 0 after failed commit retry"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn replay_protected_read_write_transaction_clears_affinity_on_subsequent_precommit_token_failure()
-> anyhow::Result<()> {
    use mock_v1::MultiplexedSessionPrecommitToken;
    use mock_v1::commit_request::Transaction as CommitTransaction;
    use mock_v1::commit_response::MultiplexedSessionRetry;

    let mut mock_gateway = create_base_mock();
    let transaction_id = b"tx-read-write-subsequent-precommit-token";

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| single_row_streaming_response_with_transaction(transaction_id));

    let mut sequence = Sequence::new();
    let expected_transaction_id = transaction_id.to_vec();
    let expected_transaction_id_retry = transaction_id.to_vec();

    // First commit attempt returns precommit token 1
    mock_gateway
        .expect_commit()
        .once()
        .in_sequence(&mut sequence)
        .returning(move |request| {
            assert_eq!(
                request.get_ref().transaction,
                Some(CommitTransaction::TransactionId(
                    expected_transaction_id.clone(),
                )),
                "commit request must carry the transaction id returned by inline begin"
            );
            Ok(Response::new(mock_v1::CommitResponse {
                multiplexed_session_retry: Some(MultiplexedSessionRetry::PrecommitToken(
                    MultiplexedSessionPrecommitToken {
                        precommit_token: vec![101, 102],
                        seq_num: 1,
                    },
                )),
                ..Default::default()
            }))
        });

    // Second commit attempt (retry) unexpectedly returns another precommit token 2
    mock_gateway
        .expect_commit()
        .once()
        .in_sequence(&mut sequence)
        .returning(move |request| {
            assert_eq!(
                request.get_ref().transaction,
                Some(CommitTransaction::TransactionId(
                    expected_transaction_id_retry.clone(),
                )),
                "retry commit request must carry the transaction id returned by inline begin"
            );
            assert!(
                request.get_ref().mutations.is_empty(),
                "retry commit must have empty mutations"
            );
            assert_eq!(
                request.get_ref().precommit_token,
                Some(MultiplexedSessionPrecommitToken {
                    precommit_token: vec![101, 102],
                    seq_num: 1,
                }),
                "retry commit must carry precommit token 1"
            );
            Ok(Response::new(mock_v1::CommitResponse {
                multiplexed_session_retry: Some(MultiplexedSessionRetry::PrecommitToken(
                    MultiplexedSessionPrecommitToken {
                        precommit_token: vec![103, 104],
                        seq_num: 2,
                    },
                )),
                ..Default::default()
            }))
        });
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let router = database_client
        .location_router()
        .expect("location router must be present when location-aware routing is enabled");

    let affinity_verified_inside_runner = Arc::new(AtomicBool::new(false));
    let affinity_verified_inside_runner_clone = Arc::clone(&affinity_verified_inside_runner);
    let router_clone = Arc::clone(router);
    let gateway_address_clone = gateway_address.clone();

    let runner = database_client.read_write_transaction().build();

    let error = runner
        .run(|transaction: ReadWriteTransaction| {
            let router_clone = Arc::clone(&router_clone);
            let gateway_address_clone = gateway_address_clone.clone();
            let affinity_verified = Arc::clone(&affinity_verified_inside_runner_clone);
            async move {
                let mut result_set = transaction.execute_query("SELECT 1").await?;
                let row = result_set.next().await;
                assert!(row.is_some(), "result set should yield a row");

                assert_eq!(
                    router_clone.get_transaction_affinity(transaction_id),
                    Some(Arc::from(gateway_address_clone.as_str())),
                    "affinity must be recorded during inline begin query execution"
                );
                affinity_verified.store(true, Ordering::SeqCst);
                Ok(())
            }
        })
        .await
        .expect_err(
            "commit must fail when receiving an unexpected subsequent precommit token on retry",
        );

    assert!(
        affinity_verified_inside_runner.load(Ordering::SeqCst),
        "affinity must be verified inside the transaction closure"
    );

    assert!(
        error
            .to_string()
            .contains("received an unexpected subsequent precommit token"),
        "Error message must indicate unexpected subsequent precommit token: {error}"
    );

    assert_eq!(
        router.get_transaction_affinity(transaction_id),
        None,
        "location router must clear transaction affinity even when commit retry fails"
    );
    assert_eq!(
        router.affinity_count(),
        0,
        "location router affinity count must return to 0 after failed commit retry"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_feedback_success_records_latency_and_repairs_cooldown() -> anyhow::Result<()>
{
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicUsize::new(0));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(3)
        .returning(move |_| {
            tablet_called_clone.fetch_add(1, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(1);
            let partial_result_set = sample_int64_partial_result_set("SingerId", "42", None);
            sender
                .try_send(Ok(partial_result_set))
                .expect("should send streaming sql partial result set");
            Ok(Response::from(receiver))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // Record an expired failure in cooldown tracker (30s in the past so cooldown is over, but failure tier is 1)
    let past = Instant::now() - Duration::from_secs(30);
    router
        .cooldown_tracker()
        .record_failure_at(&tablet_address, past);
    assert!(
        !router.cooldown_tracker().is_empty(),
        "cooldown tracker should contain entry for tablet address before repair"
    );

    assert!(
        !router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry should have no score for tablet address before direct streaming execution"
    );

    // Execute 3 successful direct streaming SQL RPCs to the tablet and consume streams to EOF
    for _ in 0..3 {
        let mut stream = database_client
            .execute_streaming_sql(
                statement.clone().into_request(),
                RequestOptions::default(),
                None,
            )
            .send()
            .await?;
        while let Some(message) = stream.next_message().await {
            let _ = message?;
        }
    }

    assert_eq!(
        tablet_called.load(Ordering::SeqCst),
        3,
        "mock tablet must have received 3 direct streaming execute_streaming_sql calls"
    );

    // Verify latency was recorded
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded latency score for tablet address after successful streaming execution"
    );
    let cost = router.latency_registry().get_selection_cost(
        Some(router.database_scope()),
        9001,
        0,
        &tablet_address,
    );
    assert!(
        cost > 0.0,
        "selection cost for tablet address must be greater than zero after latency recording"
    );

    // Verify that 3 consecutive successes repaired the failure tier and pruned the entry
    assert!(
        router.cooldown_tracker().is_empty(),
        "cooldown tracker must be empty after 3 successful streaming RPCs repaired failure tier of expired entry"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_feedback_resource_exhausted_places_endpoint_on_cooldown_and_penalizes_latency()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::resource_exhausted("tablet overloaded"))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let fallback_called = Arc::new(AtomicBool::new(false));
    let fallback_called_clone = Arc::clone(&fallback_called);

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    mock_gateway
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            fallback_called_clone.store(true, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(1);
            let partial_result_set = sample_int64_partial_result_set("SingerId", "42", None);
            sender
                .try_send(Ok(partial_result_set))
                .expect("should send streaming sql fallback result set");
            Ok(Response::from(receiver))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must not be on cooldown initially"
    );

    // Direct streaming execution to tablet fails with ResourceExhausted
    let stream_result = database_client
        .execute_streaming_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .send()
        .await;

    assert!(
        stream_result.is_err(),
        "execute_streaming_sql to overloaded tablet must return an error"
    );
    assert!(
        tablet_called.load(Ordering::SeqCst),
        "mock tablet must have received direct streaming execute_streaming_sql call"
    );

    // Verify tablet was placed on cooldown and latency penalty was recorded
    assert!(
        router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must be on active cooldown after ResourceExhausted error"
    );
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded error penalty for tablet address"
    );

    // Subsequent streaming execution falls back to gateway because tablet is on cooldown
    let mut fallback_stream = database_client
        .execute_streaming_sql(statement.into_request(), RequestOptions::default(), None)
        .send()
        .await?;
    while let Some(message) = fallback_stream.next_message().await {
        let _ = message?;
    }

    assert!(
        fallback_called.load(Ordering::SeqCst),
        "gateway fallback must have received the streaming execution while tablet is on cooldown"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_feedback_unavailable_places_endpoint_on_cooldown() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::unavailable("tablet node restarting"))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must not be cooling down initially"
    );

    // Direct streaming execution to tablet fails with Unavailable
    let stream_result = database_client
        .execute_streaming_sql(statement.into_request(), RequestOptions::default(), None)
        .send()
        .await;

    assert!(
        stream_result.is_err(),
        "streaming SQL to unavailable tablet must return an error"
    );
    assert!(
        tablet_called.load(Ordering::SeqCst),
        "mock tablet must have received direct streaming execute_streaming_sql call"
    );

    // Verify tablet was placed on cooldown and latency penalty was recorded
    assert!(
        router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet address must be on active cooldown after Unavailable error"
    );
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded error penalty for tablet address"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_tracks_active_request_guard_during_stream_and_releases_on_drop()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let (resume_sender, resume_receiver) = mpsc::channel::<()>(1);
    let resume_receiver = Arc::new(tokio::sync::Mutex::new(resume_receiver));
    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    let resume_receiver_clone = Arc::clone(&resume_receiver);
    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(2);
            let partial_result_set = sample_int64_partial_result_set("SingerId", "42", None);
            sender
                .try_send(Ok(partial_result_set))
                .expect("should send first chunk");
            let resume_receiver = Arc::clone(&resume_receiver_clone);
            tokio::spawn(async move {
                let mut guard = resume_receiver.lock().await;
                let _ = guard.recv().await;
                drop(sender);
            });
            Ok(Response::from(receiver))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    // Cold-start query populates recipe and range cache via gateway
    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    // Pre-warm tablet connection in cache
    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let connection = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert_eq!(
        connection.active_request_count(),
        0,
        "active requests on direct connection must be 0 prior to streaming RPC"
    );

    // Start streaming RPC
    let mut stream = database_client
        .execute_streaming_sql(statement.into_request(), RequestOptions::default(), None)
        .send()
        .await?;

    // Read first message
    let first_message = stream.next_message().await;
    assert!(
        first_message.is_some(),
        "first message from stream must be received"
    );

    // While stream is alive, active request count on connection must be 1
    assert_eq!(
        connection.active_request_count(),
        1,
        "active request count on direct connection must be 1 while stream is open"
    );

    // Drop the stream before completing
    drop(stream);
    let _ = resume_sender.send(()).await;

    // After dropping stream, active request count must immediately return to 0
    assert_eq!(
        connection.active_request_count(),
        0,
        "active request count on direct connection must return to 0 after stream is dropped"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_read_feedback_success_records_latency_and_repairs_cooldown() -> anyhow::Result<()>
{
    let mock_gateway = create_base_mock();
    let (gateway_address, _gateway_server) = start("127.0.0.1:0", mock_gateway).await?;

    let mut mock_tablet_leader = create_base_mock();
    let leader_called = Arc::new(AtomicUsize::new(0));
    let leader_called_clone = Arc::clone(&leader_called);

    mock_tablet_leader
        .expect_streaming_read()
        .times(3)
        .returning(move |_| {
            leader_called_clone.fetch_add(1, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(1);
            let partial_result_set = sample_int64_partial_result_set("SingerId", "42", None);
            sender
                .try_send(Ok(partial_result_set))
                .expect("should send streaming read partial result set");
            Ok(Response::from(receiver))
        });
    let (tablet_leader_address, _tablet_leader_server) =
        start("127.0.0.1:0", mock_tablet_leader).await?;

    let mock_tablet_follower = create_base_mock();
    let (tablet_follower_address, _tablet_follower_server) =
        start("127.0.0.1:0", mock_tablet_follower).await?;

    let spanner = Spanner::builder()
        .with_endpoint(gateway_address.clone())
        .with_instance_type(InstanceType::Omni)
        .with_credentials(Anonymous::new().build())
        .build()
        .await?;

    let database_client = spanner
        .database_client("projects/test-project/instances/test-instance/databases/test-db")
        .with_location_aware_routing(true)
        .build()
        .await?;

    let mut update = sample_model_cache_update(
        10103,
        8003,
        &tablet_leader_address,
        &tablet_follower_address,
    );
    update.range = vec![ModelRange {
        start_key: Bytes::from_static(b""),
        limit_key: Bytes::from_static(b""),
        group_uid: 8003,
        split_id: 8003,
        generation: Bytes::from_static(b"gen_1"),
        _unknown_fields: Default::default(),
    }];
    update.key_recipes = Some(RecipeList {
        schema_generation: Bytes::from_static(b"schema_v1"),
        recipe: vec![KeyRecipe {
            target: Some(Target::TableName("Singers".to_string())),
            part: vec![
                Part {
                    tag: 100,
                    order: Order::Unspecified,
                    null_order: NullOrder::Unspecified,
                    r#type: None,
                    struct_identifiers: vec![],
                    value_type: None,
                    _unknown_fields: Default::default(),
                },
                Part {
                    tag: 0,
                    order: Order::Ascending,
                    null_order: NullOrder::NullsFirst,
                    r#type: Some(Type {
                        code: TypeCode::Int64,
                        ..Default::default()
                    }),
                    struct_identifiers: vec![],
                    value_type: Some(ValueType::Identifier("SingerId".to_string())),
                    _unknown_fields: Default::default(),
                },
            ],
            _unknown_fields: Default::default(),
        }],
        _unknown_fields: Default::default(),
    });
    database_client.observe_cache_update(Some(update));

    let router = database_client
        .location_router()
        .expect("location router must be present");
    let client_config = database_client
        .cache_updater()
        .expect("cache updater present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_leader_address, client_config)
        .await?;

    // Record an expired failure in cooldown tracker (30s in the past so cooldown is over, but failure tier is 1)
    let past = Instant::now() - Duration::from_secs(30);
    router
        .cooldown_tracker()
        .record_failure_at(&tablet_leader_address, past);
    assert!(
        !router.cooldown_tracker().is_empty(),
        "cooldown tracker should contain entry for tablet leader address before repair"
    );

    let read_request = ReadRequest::builder("Singers", vec!["SingerId"])
        .with_keys(KeySet::from(key![42i64]))
        .build();

    // Execute 3 direct streaming reads to the tablet leader and consume streams to EOF
    for _ in 0..3 {
        let mut stream = database_client
            .streaming_read(
                read_request.clone().into_request(),
                RequestOptions::default(),
                None,
            )
            .send()
            .await?;
        while let Some(message) = stream.next_message().await {
            let _ = message?;
        }
    }

    assert_eq!(
        leader_called.load(Ordering::SeqCst),
        3,
        "mock tablet leader must have received 3 direct streaming_read calls"
    );

    // Verify latency was recorded for group 8003
    assert!(
        router.latency_registry().has_score(
            Some(router.database_scope()),
            8003,
            &tablet_leader_address
        ),
        "latency registry must have recorded latency score for tablet leader address after successful streaming read execution"
    );

    // Verify that 3 consecutive successes repaired the failure tier and pruned the entry
    assert!(
        router.cooldown_tracker().is_empty(),
        "cooldown tracker must be empty after 3 successful streaming read RPCs repaired failure tier of expired entry"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_midstream_error_places_endpoint_on_cooldown_and_penalizes_latency()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(2);
            let partial_result_set = sample_int64_partial_result_set("SingerId", "42", None);
            sender
                .try_send(Ok(partial_result_set))
                .expect("should send first chunk");
            sender
                .try_send(Err(TonicStatus::unavailable(
                    "tablet replica crashed mid-stream",
                )))
                .expect("should send mid-stream error");
            Ok(Response::from(receiver))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let connection = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    assert!(
        !router.cooldown_tracker().is_cooling_down(&tablet_address),
        "tablet should not be on cooldown initially"
    );

    let mut stream = database_client
        .execute_streaming_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .send()
        .await?;

    // Initial message succeeds: first response latency is recorded
    let first_message = stream.next_message().await;
    assert!(
        first_message.is_some(),
        "first streaming chunk should be received"
    );
    let _ = first_message.expect("first chunk must exist")?;

    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded first-response latency after first chunk"
    );
    assert_eq!(
        connection.active_request_count(),
        1,
        "active request count must be 1 while stream is active"
    );

    // Second message returns mid-stream UNAVAILABLE error
    let second_message = stream.next_message().await;
    assert!(
        second_message.is_some(),
        "second message should return mid-stream error"
    );
    let error = second_message
        .expect("second chunk must exist")
        .expect_err("second chunk must be an error");
    assert_eq!(
        extract_status_code_from_error(&error),
        Some(Code::Unavailable),
        "error must be UNAVAILABLE"
    );

    // Verify mid-stream error placed endpoint on cooldown and recorded routing feedback
    assert!(
        router.cooldown_tracker().is_cooling_down(&tablet_address),
        "cooldown tracker must have placed tablet address on cooldown after mid-stream UNAVAILABLE error"
    );
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded first-response score for tablet address"
    );
    assert_eq!(
        connection.active_request_count(),
        0,
        "active request count must drop to 0 after error releases lifetime guard"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_early_client_drop_records_latency_and_repairs_cooldown() -> anyhow::Result<()>
{
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicUsize::new(0));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(3)
        .returning(move |_| {
            tablet_called_clone.fetch_add(1, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(3);
            for id in 1..=3 {
                let partial_result_set =
                    sample_int64_partial_result_set("SingerId", &id.to_string(), None);
                sender
                    .try_send(Ok(partial_result_set))
                    .expect("should send chunk");
            }
            Ok(Response::from(receiver))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let connection = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // Record an expired failure (30s in the past) in cooldown tracker to simulate recovery state
    let past = Instant::now() - Duration::from_secs(30);
    router
        .cooldown_tracker()
        .record_failure_at(&tablet_address, past);
    assert!(
        !router.cooldown_tracker().is_empty(),
        "cooldown tracker should contain entry for tablet address before early drop"
    );

    // Execute 3 streaming RPCs, consuming only the first chunk and dropping each stream early
    for _ in 0..3 {
        let mut stream = database_client
            .execute_streaming_sql(
                statement.clone().into_request(),
                RequestOptions::default(),
                None,
            )
            .send()
            .await?;

        // Consume ONLY the first chunk
        let first_message = stream.next_message().await;
        assert!(first_message.is_some(), "first chunk should be received");
        let _ = first_message.expect("first chunk must exist")?;

        assert_eq!(
            connection.active_request_count(),
            1,
            "active request count must be 1 while stream is retained"
        );

        // Client drops the stream early before reading to EOF
        drop(stream);

        assert_eq!(
            connection.active_request_count(),
            0,
            "active request count must drop to 0 after dropping stream"
        );
    }

    assert_eq!(
        tablet_called.load(Ordering::SeqCst),
        3,
        "mock tablet must have received 3 streaming calls"
    );

    // Verify first-response latency was recorded
    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded latency score for tablet address despite early drop"
    );

    // Verify that 3 successful first responses repaired failure tier in cooldown tracker
    assert!(
        router.cooldown_tracker().is_empty(),
        "cooldown tracker must have pruned repaired entry on 3 successful first responses despite early drop"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn streaming_rpc_error_with_retry_delay_hint_applies_server_cooldown_floor()
-> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    let retry_info_bytes = encode_test_retry_info(2, 0);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            Err(TonicStatus::with_details_and_metadata(
                TonicCode::ResourceExhausted,
                "tablet overloaded with resource exhaustion",
                retry_info_bytes.clone().into(),
                MetadataMap::new(),
            ))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let _ = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    let result = database_client
        .execute_streaming_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .send()
        .await;

    assert!(result.is_err(), "execute_streaming_sql must return error");

    // The 2-second retry delay plus progressive floor/jitter means cooldown is at least 2 seconds
    let now = Instant::now();
    assert!(
        router
            .cooldown_tracker()
            .is_cooling_down_at(&tablet_address, now + Duration::from_millis(1500)),
        "tablet address must be on active cooldown at +1.5s respecting the 2s server retry hint"
    );
    assert!(
        !router
            .cooldown_tracker()
            .is_cooling_down_at(&tablet_address, now + Duration::from_secs(4)),
        "tablet address cooldown must expire after the server retry hint window has passed"
    );

    Ok(())
}

#[tokio_test_no_panics]
async fn result_set_streaming_records_routing_feedback_and_releases_guard() -> anyhow::Result<()> {
    let mut mock_gateway = create_base_mock();
    let mut mock_tablet = create_base_mock();

    let tablet_called = Arc::new(AtomicBool::new(false));
    let tablet_called_clone = Arc::clone(&tablet_called);

    mock_tablet
        .expect_execute_streaming_sql()
        .times(1)
        .returning(move |_| {
            tablet_called_clone.store(true, Ordering::SeqCst);
            let (sender, receiver) = mpsc::channel(1);
            let partial_result_set = sample_int64_partial_result_set("SingerId", "42", None);
            sender
                .try_send(Ok(partial_result_set))
                .expect("should send streaming sql partial result set");
            drop(sender);
            Ok(Response::from(receiver))
        });

    let (tablet_address, _tablet_server) = start("127.0.0.1:0", mock_tablet).await?;

    let tablet_address_for_update = tablet_address.clone();
    mock_gateway
        .expect_execute_sql()
        .times(1)
        .returning(move |request| {
            let operation_uid = request
                .get_ref()
                .routing_hint
                .as_ref()
                .map(|hint| hint.operation_uid)
                .unwrap_or(1);

            let cache_update = sample_query_mock_cache_update(
                5555,
                operation_uid,
                9001,
                &tablet_address_for_update,
            );
            Ok(Response::new(mock_v1::ResultSet {
                cache_update: Some(cache_update),
                ..Default::default()
            }))
        });

    let (database_client, _spanner, _gateway_server) =
        setup_mock_database_client(mock_gateway).await?;

    let router = database_client
        .location_router()
        .expect("location router must be present");

    let statement = Statement::builder("SELECT * FROM Users WHERE account_id = @account_id")
        .add_param("account_id", 42i64)
        .build();
    let _ = database_client
        .execute_sql(
            statement.clone().into_request(),
            RequestOptions::default(),
            None,
        )
        .await?;

    let client_config = database_client
        .cache_updater()
        .expect("cache updater must be present")
        .client_config();
    let connection = router
        .connection_cache()
        .get(&tablet_address, client_config)
        .await?;

    // Execute via SingleUseReadOnlyTransaction returning ResultSet
    let transaction = database_client.single_use().build();
    let mut result_set = transaction.execute_query(statement).await?;

    let row = result_set.next().await;
    assert!(row.is_some(), "result set should yield a row");
    let row = row.expect("row must exist")?;
    assert_eq!(row.raw_values().len(), 1, "row must have 1 column");

    assert!(
        router
            .latency_registry()
            .has_score(Some(router.database_scope()), 9001, &tablet_address),
        "latency registry must have recorded latency score for tablet address through ResultSet"
    );

    // Drop result set and allow background drain task to finish
    drop(result_set);
    tokio::task::yield_now().await;

    assert_eq!(
        connection.active_request_count(),
        0,
        "active request count must drop to 0 after dropping ResultSet"
    );

    Ok(())
}
