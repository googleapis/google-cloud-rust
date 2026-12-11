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

// [START spanner_create_storing_index]
use anyhow::Context;
use google_cloud_lro::Poller;
use google_cloud_spanner_admin_database_v1::client::DatabaseAdmin;

/// Creates the `AlbumsByAlbumTitle2` storing index on `Albums(AlbumTitle)`
/// storing `MarketingBudget` and waits for the DDL operation to finish.
///
/// # Arguments
/// * `database_name` - Full database resource name
///   (`projects/{project}/instances/{instance}/databases/{database}`).
///
/// # Preconditions
/// The `Albums` table must include `MarketingBudget` (added by `add_column`),
/// and `AlbumsByAlbumTitle2` must not already exist.
///
/// # Errors
/// Returns an error if the DDL LRO fails (downcast
/// to `google_cloud_gax::error::Error` and inspect `.status()`):
/// * `Code::NotFound` - Database does not exist; run `create_database` first.
/// * `Code::FailedPrecondition` / `Code::InvalidArgument` - `MarketingBudget`
///   column missing (`add_column` not run) or index already exists.
pub async fn sample(admin_client: &DatabaseAdmin, database_name: &str) -> anyhow::Result<()> {
    let statements =
        vec!["CREATE INDEX AlbumsByAlbumTitle2 ON Albums(AlbumTitle) STORING (MarketingBudget)"];

    admin_client
        .update_database_ddl()
        .set_database(database_name)
        .set_statements(statements)
        .poller()
        .until_done()
        .await
        .context("update_database_ddl (create AlbumsByAlbumTitle2)")?;

    println!("Added AlbumsByAlbumTitle2 index");
    Ok(())
}
// [END spanner_create_storing_index]
