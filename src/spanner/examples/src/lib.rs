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

//! Getting Started samples for Google Cloud Spanner.
//!
//! # Shared Conventions
//!
//! * **Resource names and IDs.** `instance_name` uses the form
//!   `projects/{project}/instances/{instance}`, and `database_name` uses
//!   `projects/{project}/instances/{instance}/databases/{database}`. A
//!   `database_id` must be 2 to 30 lowercase letters, digits, underscores, or
//!   hyphens, start with a lowercase letter, and end with a lowercase letter or
//!   digit.
//! * **Client lifecycle.** Create one
//!   [`Spanner`](google_cloud_spanner::client::Spanner), one
//!   [`DatabaseClient`](google_cloud_spanner::client::DatabaseClient) per
//!   database, and one
//!   [`DatabaseAdmin`](google_cloud_spanner_admin_database_v1::client::DatabaseAdmin)
//!   at startup and reuse them across tasks. `database_client(...).build()`
//!   eagerly sends a `CreateSession` RPC, so build `DatabaseAdmin` via
//!   `client.database_admin_builder().build().await?` first when creating a new
//!   database. `Spanner::builder()` uses `SPANNER_EMULATOR_HOST` automatically
//!   when set.
//! * **Reads, writes, and transactions.**
//!   * `single_use()` runs each read or query at its own independent timestamp.
//!   * `read_only_transaction()` shares one lock-free point-in-time snapshot
//!     across multiple reads. `.build()` defaults to
//!     `BeginTransactionOption::InlineBegin` (no RPC until the first read). Set
//!     `BeginTransactionOption::ExplicitBegin` to run initial reads in parallel
//!     or to continue using the transaction if the first read fails.
//!   * `write_only_transaction()` sends atomic mutations (no reads).
//!   * `read_write_transaction()` (`TransactionRunner::run`) commits when the
//!     closure returns `Ok`, rolls back on `Err`, and retries automatically on
//!     `Code::Aborted`. Because `Ok` always commits, return early with `Ok`
//!     only before any write, and avoid side effects that should not repeat
//!     inside the closure. Unlike mutations, DML changes are visible to later
//!     reads in the same transaction.
//! * **Query parameters and identifiers.** In GoogleSQL, parameter names passed
//!   to `add_param` omit the `@` prefix (`"lastName"`, not `"@lastName"`). In
//!   PostgreSQL, positional placeholders `$1`, `$2`, ... map to `"p1"`, `"p2"`,
//!   and so on. `row.get` matches column names case-sensitively; in PostgreSQL,
//!   unquoted identifiers fold to lowercase unless given double-quoted aliases.
//!
//! # Error Inspection and Common Status Codes
//!
//! Each sample returns `anyhow::Result`. Because `RowError` is stored as the
//! source of [`google_cloud_spanner::Error`] (re-exported from
//! `google_cloud_gax`), calling `err.downcast_ref::<RowError>()` directly on an
//! `anyhow::Error` returns `None` at runtime. Downcast to
//! `google_cloud_spanner::Error` first, inspect `.status()` against
//! `google_cloud_gax::error::rpc::Code`, and call `RowError::extract`:
//!
//! ```no_run
//! use google_cloud_gax::error::rpc::Code;
//! use google_cloud_spanner::error::RowError;
//!
//! fn inspect(err: &anyhow::Error) {
//!     if let Some(spanner_err) = err.downcast_ref::<google_cloud_spanner::Error>() {
//!         if spanner_err.status().map(|s| s.code) == Some(Code::NotFound) {
//!             // Handle missing resource.
//!         }
//!         if let Some(_row_err) = RowError::extract(spanner_err) {
//!             // Handle column lookup or type conversion failure.
//!         }
//!     }
//! }
//! ```
//!
//! Common RPC status codes across samples (sample-specific errors are noted on
//! the individual functions):
//!
//! * `Code::NotFound` - Missing instance or database; missing table, column, or
//!   index in Read API calls and DDL (`update_database_ddl`); or missing target
//!   row in `Mutation::new_update_builder`.
//! * `Code::InvalidArgument` - Invalid resource name, `database_id`, or SQL;
//!   missing table or column in SQL (`execute_query` or `execute_update`); or
//!   unbound query parameter.
//! * `Code::FailedPrecondition` - Duplicate column or index in DDL
//!   (`update_database_ddl`).
//! * `Code::AlreadyExists` - Database already exists, or an `INSERT` targets an
//!   existing primary key.

pub mod client;
pub mod database;
pub mod dml;
pub mod mutation;
pub mod query;
pub mod quickstart;
pub mod read;
