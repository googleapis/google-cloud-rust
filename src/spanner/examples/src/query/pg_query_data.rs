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

// [START spanner_postgresql_query_data]
use anyhow::Context;
use google_cloud_spanner::client::DatabaseClient;
use google_cloud_spanner::statement::Statement;

/// Queries all rows from `Singers` on a PostgreSQL-dialect database using a
/// single-use read-only transaction.
///
/// Quoted aliases (`AS "SingerId"`) preserve mixed-case column names in the
/// result set; without quotes, PostgreSQL folds column names to lowercase.
///
/// # Preconditions
/// The PostgreSQL `singers` table must exist (created by `pg_create_database`)
/// with non-NULL `firstname` and `lastname` values (populated by `insert_data`).
///
/// # Errors
/// Returns an error if the query fails (downcast to
/// `google_cloud_gax::error::Error` and inspect `.status()`) or row decoding
/// fails (inspect via `google_cloud_spanner::error::RowError::extract`):
/// * `Code::NotFound` - Database does not exist; run `pg_create_database` first.
/// * `Code::InvalidArgument` - `singers` table or columns missing; check schema.
pub async fn sample(client: &DatabaseClient) -> anyhow::Result<()> {
    let statement = Statement::builder(
        r#"SELECT singerid AS "SingerId", firstname as "FirstName", lastname as "LastName"
         FROM Singers"#,
    )
    .build();

    let transaction = client.single_use().build();
    let mut result_set = transaction
        .execute_query(statement)
        .await
        .context("execute_query (PostgreSQL Singers)")?;

    while let Some(row) = result_set
        .next()
        .await
        .transpose()
        .context("result_set.next (PostgreSQL Singers)")?
    {
        let singer_id: i64 = row.get("SingerId")?;
        let first_name: String = row.get("FirstName")?;
        let last_name: String = row.get("LastName")?;
        println!("{singer_id} {first_name} {last_name}");
    }
    Ok(())
}
// [END spanner_postgresql_query_data]
