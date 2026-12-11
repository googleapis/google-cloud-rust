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

// [START spanner_postgresql_dml_getting_started_update]
use anyhow::Context;
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::statement::Statement;

/// Atomically transfers `200000` of `MarketingBudget` from Album `(2, 2)` to
/// Album `(1, 1)` using PostgreSQL DML (`$1` bound as `"p1"`) inside a
/// read-write transaction.
///
/// `TransactionRunner::run` automatically retries the closure on `ABORTED`
/// contention errors, keeping the read-modify-write atomic.
///
/// # Preconditions
/// PostgreSQL `albums` rows `(1, 1)` and `(2, 2)` must exist with non-NULL
/// `marketingbudget` values (populated by `insert_data`, `pg_add_column`, and
/// `update_data`), and Album `(2, 2)` must have `marketingbudget >= 200000`.
///
/// # Errors
/// Returns an error if the transaction or validation fails:
/// * RPC error (downcast to `google_cloud_gax::error::Error` and inspect
///   `.status()`): `Code::NotFound` if the database is missing;
///   `Code::InvalidArgument` if `albums` or `marketingbudget` is missing.
/// * Application error: Album `(2, 2)` or `(1, 1)` is missing, has a `NULL`
///   `marketingbudget`, or Album `(2, 2)` has less than `200000`. Recovery:
///   run `insert_data`, `pg_add_column`, and `update_data` first.
pub async fn sample(client: &DatabaseClient) -> anyhow::Result<()> {
    let runner = client.read_write_transaction().build();

    let outcome = runner
        .run(async |transaction| {
            // Transfer marketing budget from one album to another. We do it in a transaction to
            // ensure that the transfer is atomic. All validation runs before any DML write.
            let select_statement1 = Statement::builder(
                r#"SELECT MarketingBudget as "MarketingBudget"
                 FROM Albums
                 WHERE SingerId = 2 AND AlbumId = 2"#,
            )
            .build();
            let mut result_set1 = transaction.execute_query(select_statement1).await?;
            let Some(row) = result_set1.next().await.transpose()? else {
                return Ok(Err(anyhow::anyhow!(
                    "Album (SingerId=2, AlbumId=2) not found"
                )));
            };
            let Some(mut album2_budget): Option<i64> = row.get("MarketingBudget")? else {
                return Ok(Err(anyhow::anyhow!(
                    "column MarketingBudget is NULL for SingerId=2, AlbumId=2"
                )));
            };

            let transfer = 200000i64;
            if album2_budget < transfer {
                return Ok(Err(anyhow::anyhow!(
                    "insufficient MarketingBudget for SingerId=2, AlbumId=2: have {album2_budget}, need {transfer}"
                )));
            }

            let select_statement2 = Statement::builder(
                r#"SELECT MarketingBudget as "MarketingBudget"
                 FROM Albums
                 WHERE SingerId = 1 AND AlbumId = 1"#,
            )
            .build();
            let mut result_set2 = transaction.execute_query(select_statement2).await?;
            let Some(row) = result_set2.next().await.transpose()? else {
                return Ok(Err(anyhow::anyhow!(
                    "Album (SingerId=1, AlbumId=1) not found"
                )));
            };
            let Some(mut album1_budget): Option<i64> = row.get("MarketingBudget")? else {
                return Ok(Err(anyhow::anyhow!(
                    "column MarketingBudget is NULL for SingerId=1, AlbumId=1"
                )));
            };

            album1_budget += transfer;
            album2_budget -= transfer;

            let update_statement1 = Statement::builder(
                r#"UPDATE Albums
                 SET MarketingBudget = $1
                 WHERE SingerId = 1 AND AlbumId = 1"#,
            )
            .add_param("p1", album1_budget)
            .build();
            transaction.execute_update(update_statement1).await?;

            let update_statement2 = Statement::builder(
                r#"UPDATE Albums
                 SET MarketingBudget = $1
                 WHERE SingerId = 2 AND AlbumId = 2"#,
            )
            .add_param("p1", album2_budget)
            .build();
            transaction.execute_update(update_statement2).await?;

            Ok(Ok(()))
        })
        .await
        .context("read_write_transaction (pg_dml_update)")?;

    outcome.result
}
// [END spanner_postgresql_dml_getting_started_update]
