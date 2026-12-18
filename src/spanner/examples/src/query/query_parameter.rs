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

// [START spanner_query_with_parameter]
use anyhow::Context;
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::statement::Statement;

/// Queries `Singers` where `LastName = @lastName` using a parameterized
/// GoogleSQL statement in a single-use read-only transaction.
///
/// Parameterized queries prevent SQL injection and allow Spanner to reuse
/// cached query execution plans.
///
/// # Preconditions
/// The `Singers` table must exist (created by `create_database`) with non-NULL
/// `FirstName` and `LastName` values (populated by `dml_insert`).
///
/// # Errors
/// Returns an error if the query fails (downcast to
/// `google_cloud_gax::error::Error` and inspect `.status()`) or row decoding
/// fails (inspect via `google_cloud_spanner::error::RowError::extract`):
/// * `Code::NotFound` - Database does not exist; run `create_database` first.
/// * `Code::InvalidArgument` - Missing table/columns or unbound parameter.
pub async fn sample(client: &DatabaseClient) -> anyhow::Result<()> {
    let statement = Statement::builder(
        "SELECT SingerId, FirstName, LastName \
         FROM Singers \
         WHERE LastName = @lastName",
    )
    .add_param("lastName", "Garcia")
    .build();

    let transaction = client.single_use().build();
    let mut result_set = transaction
        .execute_query(statement)
        .await
        .context("execute_query (query_parameter)")?;

    while let Some(row) = result_set
        .next()
        .await
        .transpose()
        .context("result_set.next (query_parameter)")?
    {
        let singer_id: i64 = row.get("SingerId")?;
        let first_name: String = row.get("FirstName")?;
        let last_name: String = row.get("LastName")?;
        println!("{singer_id} {first_name} {last_name}");
    }
    Ok(())
}
// [END spanner_query_with_parameter]
