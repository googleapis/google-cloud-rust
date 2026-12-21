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
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::statement::Statement;

/// Transfers marketing budget between two albums in one atomic PostgreSQL DML
/// read-write transaction (`$1` maps to `"p1"` in `add_param`).
///
/// `TransactionRunner::run` commits on `Ok`, rolls back on `Err`, and retries
/// the closure on `ABORTED`. Unlike mutations, DML changes are visible to later
/// reads in the same transaction.
///
/// # Errors
/// Returns an error if either album row is missing, has insufficient budget, or
/// has a `NULL` `MarketingBudget` (which fails decoding as `i64` with
/// `RowError::TypeConversion` and rolls back the transaction).
pub async fn sample(client: &DatabaseClient) -> anyhow::Result<()> {
    enum TransferOutcome {
        Transferred,
        MissingAlbum { singer_id: i64, album_id: i64 },
        InsufficientBudget { have: i64, need: i64 },
    }

    let runner = client.read_write_transaction().build();

    let outcome = runner
        .run(async |transaction| {
            // Transfer marketing budget from one album to another. We do it in a transaction to
            // ensure that the transfer is atomic. Returning Ok(...) still commits, so early
            // validation returns are only safe before any write.
            let select_statement1 = Statement::builder(
                r#"SELECT MarketingBudget as "MarketingBudget"
                 FROM Albums
                 WHERE SingerId = 2 AND AlbumId = 2"#,
            )
            .build();
            let mut result_set1 = transaction.execute_query(select_statement1).await?;
            let Some(row) = result_set1.next().await.transpose()? else {
                return Ok(TransferOutcome::MissingAlbum {
                    singer_id: 2,
                    album_id: 2,
                });
            };
            // Decode as i64 so a NULL budget returns Err and rolls back the transaction.
            let mut album2_budget: i64 = row.get("MarketingBudget")?;

            let transfer = 200000i64;
            if album2_budget < transfer {
                return Ok(TransferOutcome::InsufficientBudget {
                    have: album2_budget,
                    need: transfer,
                });
            }

            let select_statement2 = Statement::builder(
                r#"SELECT MarketingBudget as "MarketingBudget"
                 FROM Albums
                 WHERE SingerId = 1 AND AlbumId = 1"#,
            )
            .build();
            let mut result_set2 = transaction.execute_query(select_statement2).await?;
            let Some(row) = result_set2.next().await.transpose()? else {
                return Ok(TransferOutcome::MissingAlbum {
                    singer_id: 1,
                    album_id: 1,
                });
            };
            let mut album1_budget: i64 = row.get("MarketingBudget")?;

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

            Ok(TransferOutcome::Transferred)
        })
        .await?;

    match outcome.result {
        TransferOutcome::Transferred => Ok(()),
        TransferOutcome::MissingAlbum {
            singer_id,
            album_id,
        } => anyhow::bail!("Album (SingerId={singer_id}, AlbumId={album_id}) not found"),
        TransferOutcome::InsufficientBudget { have, need } => {
            anyhow::bail!("insufficient MarketingBudget: have {have}, need {need}")
        }
    }
}
// [END spanner_postgresql_dml_getting_started_update]
