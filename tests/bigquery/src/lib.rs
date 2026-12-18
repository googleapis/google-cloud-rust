// Copyright 2025 Google LLC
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

mod dataset;
mod job;
mod query;
mod reads;
mod writes;

pub use dataset::dataset_admin;
pub use job::{
    job_service, job_service_poller, job_service_poller_error, job_service_poller_heavy,
};
pub use query::{
    QUERY_FORMATS, QueryResultsFormat, query_client, query_client_collation,
    query_client_datatypes, query_client_job, query_client_metadata, query_client_multi_page,
    query_client_nested_types, query_client_numeric_limits, query_client_polled_large_result,
    query_client_spilled_result,
};
pub use reads::read_rows;
pub use reads::run_reads;
pub use writes::run_writes;

pub use bigquery_samples::{INSTANCE_LABEL, random_id_suffix};
