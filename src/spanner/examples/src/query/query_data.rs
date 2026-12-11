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

// [START spanner_query_data]
use anyhow::Context;
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::statement::Statement;

/// Queries all rows from `Albums` using a single-use read-only transaction.
///
/// # Preconditions
/// The `Albums` table must exist (created by `create_database`) with non-NULL
/// `AlbumTitle` values (populated by `insert_data`).
///
/// # Errors
/// Returns an error if the query fails (downcast to
/// `google_cloud_gax::error::Error` and inspect `.status()`) or row decoding
/// fails (inspect via `google_cloud_spanner::error::RowError::extract`):
/// * `Code::NotFound` - Database does not exist; run `create_database` first.
/// * `Code::InvalidArgument` - `Albums` table or columns missing; check schema.
pub async fn sample(client: &DatabaseClient) -> anyhow::Result<()> {
    let statement = Statement::builder("SELECT SingerId, AlbumId, AlbumTitle FROM Albums").build();
    let transaction = client.single_use().build();
    let mut result_set = transaction
        .execute_query(statement)
        .await
        .context("execute_query (Albums)")?;

    println!("Listing albums:");
    while let Some(row) = result_set
        .next()
        .await
        .transpose()
        .context("result_set.next (Albums)")?
    {
        let singer_id: i64 = row.get("SingerId")?;
        let album_id: i64 = row.get("AlbumId")?;
        let album_title: String = row.get("AlbumTitle")?;
        println!("SingerId: {singer_id}, AlbumId: {album_id}, AlbumTitle: {album_title}");
    }
    println!("Done listing albums.");
    Ok(())
}
// [END spanner_query_data]
