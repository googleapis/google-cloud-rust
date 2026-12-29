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

mod arrow;
#[cfg(google_cloud_unstable_bigquery_json_write)]
mod json;
mod proto;

/// The data format accepted by a writer.
///
/// This trait is sealed and cannot be implemented for types outside this crate.
pub trait DataFormat: sealed::DataFormat {
    /// The representation of rows for this data format.
    type Rows;
}

#[cfg(google_cloud_unstable_bigquery_json_write)]
pub(crate) type RequestError = Vec<crate::model::RowError>;
#[cfg(not(google_cloud_unstable_bigquery_json_write))]
pub(crate) type RequestError = std::convert::Infallible;

pub(crate) mod sealed {
    use super::RequestError;
    use crate::model::AppendRowsRequest;

    pub trait DataFormat {
        fn format_name(&self) -> &'static str;

        fn make_request(
            &self,
            write_stream: &str,
            rows: Self::Rows,
        ) -> Result<AppendRowsRequest, RequestError>
        where
            Self: super::DataFormat;
    }
}

pub use arrow::Arrow;
#[cfg(google_cloud_unstable_bigquery_json_write)]
pub use json::Json;
pub(crate) use proto::Proto;
