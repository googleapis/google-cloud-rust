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

#[cfg(google_cloud_unstable_bigquery_json_write)]
pub use super::schema::SchemaError;
use crate::Error;
use crate::model::{RowError, StorageError};
use google_cloud_gax::error::rpc::Status;

/// Represents an error that can occur when appending rows.
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum AppendError {
    /// The underlying RPC failed.
    #[non_exhaustive]
    #[error("the operation failed. RPC error: {source}")]
    Rpc {
        /// The error returned by the service for the request.
        #[from]
        #[source]
        source: Error,
    },

    /// Certain rows have errors.
    #[non_exhaustive]
    #[error(
        "there was an error for the following rows. No rows in the batch were appended. You can remove the bad rows and retry the request. Status: {status:?}, Rows: {row_errors:?}"
    )]
    RowErrors {
        /// The status returned by the service for the request.
        status: Status,
        /// The row-level errors reported by the service.
        row_errors: Vec<RowError>,
    },

    /// Certain rows could not be encoded before sending the request.
    ///
    /// No rows in the batch were sent to the service.
    #[cfg(google_cloud_unstable_bigquery_json_write)]
    #[non_exhaustive]
    #[error("cannot encode rows. No rows in the batch were sent. Rows: {row_errors:?}")]
    InvalidRows {
        /// The row-level encoding errors.
        row_errors: Vec<RowError>,
    },

    /// The `AppendRows` stream closed unexpectedly.
    #[error(
        "the `AppendRows` stream closed unexpectedly and the client library could not recover."
    )]
    UnexpectedEndOfStream,
}

pub(crate) type AppendResult<T> = std::result::Result<T, AppendError>;

/// Represents an error that can occur when committing a pending write stream.
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum CommitError {
    /// The underlying RPC failed.
    #[non_exhaustive]
    #[error("the operation failed. RPC error: {source}")]
    Rpc {
        /// The error returned by the service for the request.
        #[from]
        #[source]
        source: Error,
    },

    /// The stream could not be committed.
    #[non_exhaustive]
    #[error(
        "the service failed to commit the stream. No rows in the stream were committed. Stream errors: {stream_errors:?}"
    )]
    FailedTransaction {
        /// The stream-level errors reported by the service.
        stream_errors: Vec<StorageError>,
    },
}

/// Represents an error that can occur when building a writer.
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum WriterBuilderError {
    /// The targeted write stream was a different stream type than expected.
    #[non_exhaustive]
    #[error("stream type mismatch: requested {expected}, but matched resource yields {actual}")]
    TypeMismatch {
        /// The expected stream type.
        expected: String,
        /// The actual stream type returned by the service.
        actual: String,
    },

    /// The destination table's schema is not supported by the writer.
    #[cfg(google_cloud_unstable_bigquery_json_write)]
    #[non_exhaustive]
    #[error("unsupported table schema: {source}")]
    UnsupportedSchema {
        /// The underlying schema conversion error.
        #[source]
        source: SchemaError,
    },

    /// The underlying RPC failed.
    #[non_exhaustive]
    #[error("the operation failed. RPC error: {source}")]
    Rpc {
        /// The error returned by the service for the request.
        #[from]
        #[source]
        source: Error,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::storage_error::StorageErrorCode;
    use google_cloud_gax::error::rpc::{Code, Status};
    use static_assertions::assert_impl_all;

    assert_impl_all!(AppendError: std::fmt::Debug, std::error::Error, Send, Sync);
    assert_impl_all!(
        WriterBuilderError: std::fmt::Debug,
        std::error::Error,
        Send,
        Sync
    );

    #[test]
    fn append_error_rpc_debug() {
        let e = AppendError::Rpc {
            source: Error::service(
                Status::default()
                    .set_code(Code::FailedPrecondition)
                    .set_message("inner fail"),
            ),
        };
        let fmt = format!("{e}");
        assert!(fmt.contains("operation failed."), "{fmt}");
        assert!(fmt.contains("inner fail"), "{fmt}");
    }

    #[test]
    fn commit_error_display() {
        let e = CommitError::Rpc {
            source: Error::service(
                Status::default()
                    .set_code(Code::Unavailable)
                    .set_message("inner fail"),
            ),
        };
        let fmt = format!("{e}");
        assert!(fmt.contains("operation failed."), "{fmt}");
        assert!(fmt.contains("inner fail"), "{fmt}");

        let e = CommitError::FailedTransaction {
            stream_errors: vec![
                StorageError::new()
                    .set_code(StorageErrorCode::InvalidStreamState)
                    .set_entity("projects/p/datasets/d/tables/t/streams/s")
                    .set_error_message("stream not finalized"),
            ],
        };
        let fmt = format!("{e}");
        assert!(fmt.contains("failed to commit the stream"), "{fmt}");
        assert!(fmt.contains("stream not finalized"), "{fmt}");
    }

    #[cfg(google_cloud_unstable_bigquery_json_write)]
    mod json_tests {
        use super::*;
        use crate::model::row_error::RowErrorCode;
        use crate::model::table_field_schema::Type as FieldType;
        use crate::model::{TableFieldSchema, TableSchema};
        use crate::write::schema::table_schema_to_descriptor;

        #[test]
        fn append_error_invalid_rows_display() {
            let e = AppendError::InvalidRows {
                row_errors: vec![
                    RowError::new()
                        .set_index(2)
                        .set_code(RowErrorCode::FieldsError)
                        .set_message("unknown field 'extra'"),
                ],
            };
            let fmt = format!("{e}");
            assert!(fmt.contains("cannot encode rows"), "{fmt}");
            assert!(fmt.contains("unknown field 'extra'"), "{fmt}");
            assert!(std::error::Error::source(&e).is_none());
        }

        #[test]
        fn writer_builder_error_unsupported_schema_display() {
            let schema = TableSchema::new().set_fields([TableFieldSchema::new()
                .set_name("bad name")
                .set_type(FieldType::String)]);
            let schema_err =
                table_schema_to_descriptor(&schema).expect_err("invalid column name should fail");
            assert!(std::error::Error::source(&schema_err).is_none());

            let err = WriterBuilderError::UnsupportedSchema { source: schema_err };
            let fmt = format!("{err}");
            assert!(fmt.contains("unsupported table schema"), "{fmt}");
            assert!(fmt.contains("bad name"), "{fmt}");
            let source = std::error::Error::source(&err).expect("source should be set");
            assert!(source.is::<SchemaError>());
        }
    }
}
