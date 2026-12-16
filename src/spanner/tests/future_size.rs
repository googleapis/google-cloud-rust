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

//! Future-size regression tests for `google-cloud-spanner`.
//!
//! Coroutine sizes can vary slightly across `rustc` releases and target architectures, so the
//! byte limits below include ~1.5-2x headroom above current sizes to catch large regressions
//! without flaking on routine toolchain updates.

use google_cloud_spanner::batch::{
    BatchDml, BatchReadOnlyTransaction, BatchWriteResponseStream, BatchWriteTransaction, Partition,
};
use google_cloud_spanner::builder::{
    BatchReadOnlyTransactionBuilder, DatabaseClientBuilder, MultiUseReadOnlyTransactionBuilder,
    SpannerBuilder,
};
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::model::PartitionOptions;
use google_cloud_spanner::mutation::{Mutation, MutationGroup};
use google_cloud_spanner::read::ReadRequest;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::{
    MultiUseReadOnlyTransaction, PartitionedDmlTransaction, ReadWriteTransaction,
    SingleUseReadOnlyTransaction, TransactionRunner, WriteOnlyTransaction,
};
use std::future::Future;
use std::mem::size_of;

fn assert_future_size<Args, Fut>(name: &str, max_bytes: usize, _: impl FnOnce(Args) -> Fut)
where
    Fut: Future + Send,
{
    let actual_bytes = size_of::<Fut>();
    assert!(
        actual_bytes <= max_bytes,
        "{name} future grew to {actual_bytes} bytes (limit: {max_bytes} bytes); \
         consider boxing any newly added large await or moving large state behind Box/Arc"
    );
}

#[test]
fn public_future_sizes_stay_bounded() {
    assert_future_size("SpannerBuilder::build", 2048, |builder: SpannerBuilder| {
        builder.build()
    });
    assert_future_size(
        "DatabaseClientBuilder::build",
        1024,
        |builder: DatabaseClientBuilder| builder.build(),
    );
    assert_future_size(
        "SingleUseReadOnlyTransaction::execute_query",
        1024,
        |(transaction, statement): (&'static SingleUseReadOnlyTransaction, Statement)| {
            transaction.execute_query(statement)
        },
    );
    assert_future_size(
        "SingleUseReadOnlyTransaction::execute_read",
        1024,
        |(transaction, read): (&'static SingleUseReadOnlyTransaction, ReadRequest)| {
            transaction.execute_read(read)
        },
    );
    assert_future_size(
        "MultiUseReadOnlyTransactionBuilder::build",
        1536,
        |builder: MultiUseReadOnlyTransactionBuilder| builder.build(),
    );
    assert_future_size(
        "MultiUseReadOnlyTransaction::execute_query",
        1024,
        |(transaction, statement): (&'static MultiUseReadOnlyTransaction, Statement)| {
            transaction.execute_query(statement)
        },
    );
    assert_future_size(
        "MultiUseReadOnlyTransaction::execute_read",
        1024,
        |(transaction, read): (&'static MultiUseReadOnlyTransaction, ReadRequest)| {
            transaction.execute_read(read)
        },
    );
    assert_future_size(
        "ResultSet::next",
        1024,
        |result_set: &'static mut ResultSet| result_set.next(),
    );
    assert_future_size(
        "ResultSet::next_as",
        1024,
        |result_set: &'static mut ResultSet| result_set.next_as::<(i64, String)>(),
    );
    assert_future_size(
        "ReadWriteTransaction::execute_query",
        1024,
        |(transaction, statement): (&'static ReadWriteTransaction, Statement)| {
            transaction.execute_query(statement)
        },
    );
    assert_future_size(
        "ReadWriteTransaction::execute_read",
        1024,
        |(transaction, read): (&'static ReadWriteTransaction, ReadRequest)| {
            transaction.execute_read(read)
        },
    );
    assert_future_size(
        "ReadWriteTransaction::execute_update",
        1024,
        |(transaction, statement): (&'static ReadWriteTransaction, Statement)| {
            transaction.execute_update(statement)
        },
    );
    assert_future_size(
        "ReadWriteTransaction::execute_batch_update",
        1024,
        |(transaction, batch): (&'static ReadWriteTransaction, BatchDml)| {
            transaction.execute_batch_update(batch)
        },
    );
    assert_future_size(
        "TransactionRunner::run (empty closure)",
        1024,
        |runner: TransactionRunner| runner.run(async move |_transaction| Ok(())),
    );
    assert_future_size(
        "TransactionRunner::run (query + next + update)",
        2048,
        |runner: TransactionRunner| {
            runner.run(async move |transaction| {
                let mut result_set = transaction.execute_query("SELECT 1").await?;
                let _ = result_set.next().await.transpose()?;
                let _ = transaction.execute_update("UPDATE T SET x = 1").await?;
                Ok(())
            })
        },
    );
    assert_future_size(
        "WriteOnlyTransaction::write",
        1024,
        |(transaction, mutations): (WriteOnlyTransaction, Vec<Mutation>)| {
            transaction.write(mutations)
        },
    );
    assert_future_size(
        "WriteOnlyTransaction::write_at_least_once",
        1024,
        |(transaction, mutations): (WriteOnlyTransaction, Vec<Mutation>)| {
            transaction.write_at_least_once(mutations)
        },
    );
    assert_future_size(
        "PartitionedDmlTransaction::execute_update",
        1024,
        |(transaction, statement): (PartitionedDmlTransaction, Statement)| {
            transaction.execute_update(statement)
        },
    );
    assert_future_size(
        "BatchReadOnlyTransactionBuilder::build",
        1536,
        |builder: BatchReadOnlyTransactionBuilder| builder.build(),
    );
    assert_future_size(
        "BatchReadOnlyTransaction::partition_query",
        1024,
        |(transaction, statement): (&'static BatchReadOnlyTransaction, Statement)| {
            transaction.partition_query(statement, PartitionOptions::default())
        },
    );
    assert_future_size(
        "BatchReadOnlyTransaction::partition_read",
        1024,
        |(transaction, read): (&'static BatchReadOnlyTransaction, ReadRequest)| {
            transaction.partition_read(read, PartitionOptions::default())
        },
    );
    assert_future_size(
        "Partition::execute",
        1024,
        |(partition, client): (&'static Partition, &'static DatabaseClient)| {
            partition.execute(client)
        },
    );
    assert_future_size(
        "BatchWriteTransaction::execute_streaming",
        1024,
        |(transaction, groups): (BatchWriteTransaction, Vec<MutationGroup>)| {
            transaction.execute_streaming(groups)
        },
    );
    assert_future_size(
        "BatchWriteResponseStream::next",
        1024,
        |stream: &'static mut BatchWriteResponseStream| stream.next(),
    );
}
