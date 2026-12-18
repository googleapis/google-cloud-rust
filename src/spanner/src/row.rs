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

use std::error::Error as _;
use std::fmt::{Debug, Display};
use std::mem::replace;

use crate::Error;
use crate::Result;
use crate::from_row::FromRow;
use crate::from_value::ConvertError;
use crate::from_value::FromValue;
use crate::result_set_metadata::ResultSetMetadata;
use crate::types::Type;
use crate::types::TypeCode;
use crate::value::Value;

/// A row in a query result.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub(crate) values: Vec<Value>,
    pub(crate) metadata: ResultSetMetadata,
}

pub(crate) mod sealed {
    use super::Row;

    /// A sealed trait to prevent external implementation and hide internal
    /// row indexing mechanics of [`super::ColumnIndex`].
    pub trait ColumnIndex {
        /// Returns the index of the column in the given row, if it exists.
        fn index(&self, row: &Row) -> Option<usize>;
    }

    impl ColumnIndex for usize {
        fn index(&self, _row: &Row) -> Option<usize> {
            Some(*self)
        }
    }

    impl ColumnIndex for &str {
        fn index(&self, row: &Row) -> Option<usize> {
            row.metadata
                .column_names
                .iter()
                .position(|name| name == *self)
        }
    }

    impl ColumnIndex for String {
        fn index(&self, row: &Row) -> Option<usize> {
            self.as_str().index(row)
        }
    }

    impl<T: ?Sized + ColumnIndex> ColumnIndex for &T {
        fn index(&self, row: &Row) -> Option<usize> {
            (**self).index(row)
        }
    }
}

/// A trait for types that can be used to index into a [`Row`].
///
/// # Example
/// ```
/// # use google_cloud_spanner::result::{ColumnIndex, Row};
/// fn print_column_value<I: ColumnIndex>(row: &Row, index: I) -> Result<(), google_cloud_spanner::Error> {
///     let value: String = row.get(index)?;
///     println!("Value: {value}");
///     Ok(())
/// }
/// ```
///
/// This trait is sealed and cannot be implemented for types outside of this crate.
pub trait ColumnIndex: sealed::ColumnIndex + Debug + Display {}

impl ColumnIndex for usize {}
impl ColumnIndex for &str {}
impl ColumnIndex for String {}
impl<T: ?Sized + ColumnIndex> ColumnIndex for &T {}

/// Errors that can occur when getting a value from a [`Row`].
#[derive(thiserror::Error, Clone, Debug)]
#[non_exhaustive]
pub enum RowError {
    /// The requested column name was not found in the row.
    #[error("Could not find column: '{0}'")]
    ColumnNotFound(String),
    /// The requested column index was out of range.
    #[error("Column index out of range: {index} (expected < {len})")]
    #[non_exhaustive]
    IndexOutOfRange {
        /// The index that was requested.
        index: usize,
        /// The total number of columns in the row.
        len: usize,
    },
    /// Failed to convert the column value to the requested type.
    #[error("Type conversion error for column '{column}' (type {type_code:?}): {source}")]
    #[non_exhaustive]
    TypeConversion {
        /// The column identifier (name or index).
        column: String,
        /// The Spanner type code of the column.
        type_code: TypeCode,
        /// The underlying conversion error.
        #[source]
        source: ConvertError,
    },
}

impl RowError {
    /// Creates a [`RowError::ColumnNotFound`] with the requested column name.
    ///
    /// # Example
    /// ```
    /// use google_cloud_spanner::error::RowError;
    ///
    /// let error = RowError::column_not_found("user_id");
    /// assert_eq!(error.to_string(), "Could not find column: 'user_id'");
    /// ```
    pub fn column_not_found(column: impl Into<String>) -> Self {
        Self::ColumnNotFound(column.into())
    }

    /// Creates a [`RowError::IndexOutOfRange`] with the requested index and total column count.
    ///
    /// # Example
    /// ```
    /// use google_cloud_spanner::error::RowError;
    ///
    /// let error = RowError::index_out_of_range(5, 3);
    /// assert_eq!(error.to_string(), "Column index out of range: 5 (expected < 3)");
    /// ```
    pub fn index_out_of_range(index: usize, len: usize) -> Self {
        Self::IndexOutOfRange { index, len }
    }

    /// Creates a [`RowError::TypeConversion`] with the column identifier, type code, and source error.
    ///
    /// # Example
    /// ```
    /// use google_cloud_spanner::error::{ConvertError, RowError};
    /// use google_cloud_spanner::types::TypeCode;
    ///
    /// let source = ConvertError::type_mismatch(TypeCode::Int64, TypeCode::String);
    /// let error = RowError::type_conversion("age", TypeCode::String, source);
    /// assert_eq!(
    ///     error.to_string(),
    ///     "Type conversion error for column 'age' (type String): type mismatch, expected Int64, got String"
    /// );
    /// ```
    pub fn type_conversion(
        column: impl Into<String>,
        type_code: TypeCode,
        source: ConvertError,
    ) -> Self {
        Self::TypeConversion {
            column: column.into(),
            type_code,
            source,
        }
    }

    /// Extracts a `RowError` from a [`google_cloud_spanner::Error`][Error], if present.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::error::RowError;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn example(client: Spanner) -> Result<(), google_cloud_spanner::Error> {
    /// let db_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let transaction = db_client.single_use().build();
    /// let mut result_set = transaction
    ///     .execute_query(Statement::builder("SELECT 42 AS id").build())
    ///     .await?;
    ///
    /// if let Some(row) = result_set.next().await {
    ///     let result: Result<i64, _> = row?.get("nonexistent_column");
    ///     if let Err(error) = result {
    ///         if let Some(row_error) = RowError::extract(&error) {
    ///             match row_error {
    ///                 RowError::ColumnNotFound(column) => println!("Column not found: {column}"),
    ///                 RowError::IndexOutOfRange { index, len, .. } => {
    ///                     println!("Index {index} out of range (length {len})");
    ///                 }
    ///                 RowError::TypeConversion { column, type_code, source, .. } => {
    ///                     println!("Conversion error for {column} ({type_code:?}): {source}");
    ///                 }
    ///                 _ => {}
    ///             }
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Row operations return [`Error`] with a source of [`RowError`] when a column lookup
    /// fails, an index is out of bounds, or type conversion fails. This method traverses
    /// the error chain to extract the underlying [`RowError`].
    pub fn extract(err: &Error) -> Option<&Self> {
        let mut current = err.source();
        while let Some(source) = current {
            if let Some(row_error) = source.downcast_ref::<Self>() {
                return Some(row_error);
            }
            current = source.source();
        }
        None
    }
}

impl Row {
    /// Returns the raw values of the row.
    pub fn raw_values(&self) -> &[Value] {
        &self.values
    }

    /// Returns true if the value at the specified column name or index is null.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn test_doc() -> anyhow::Result<()> {
    /// let client = Spanner::builder().build().await?;
    /// let db_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let transaction = db_client.single_use().build();
    /// let mut result_set = transaction.execute_query(Statement::builder("SELECT NULL AS Age").build()).await?;
    ///
    /// if let Some(row) = result_set.next().await {
    ///     let is_null = row?.is_null("Age")?;
    ///     println!("Is null: {}", is_null);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Arguments
    ///
    /// * `index` - The column name (string) or index (zero-based integer).
    ///
    /// # Returns
    ///
    /// * `Ok(bool)` if the value is null or not.
    /// * `Err(Error)` if the column name or index is invalid.
    pub fn is_null(&self, index: impl ColumnIndex) -> Result<bool> {
        let column_index = self.validate_column_index(&index)?;
        Ok(self.values[column_index].is_null())
    }

    /// Retrieves a value from the row by column name or zero-based index.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn test_doc() -> anyhow::Result<()> {
    /// let client = Spanner::builder().build().await?;
    /// let db_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let transaction = db_client.single_use().build();
    /// let mut result_set = transaction.execute_query(Statement::builder("SELECT 42 AS Age").build()).await?;
    ///
    /// if let Some(row) = result_set.next().await {
    ///     let age: i64 = row?.get("Age")?;
    ///     println!("Age: {}", age);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Arguments
    ///
    /// * `index` - The column name (string) or index (zero-based integer).
    ///
    /// # Returns
    ///
    /// * `Ok(T)` if the value was successfully retrieved and converted to type `T`.
    /// * `Err(Error)` if:
    ///     * The column name or index is invalid. The underlying [`RowError`] can be extracted using [`RowError::extract`].
    ///     * The column value is incompatible with type `T` or conversion fails. The underlying [`RowError::TypeConversion`]
    ///       can be extracted using [`RowError::extract`], and the inner [`ConvertError`][crate::error::ConvertError]
    ///       can also be extracted using [`ConvertError::extract`][crate::error::ConvertError::extract].
    pub fn get<T: FromValue>(&self, index: impl ColumnIndex) -> Result<T> {
        let (column_index, value) = self.get_value(index)?;
        let column_type = Self::column_type(&self.metadata.column_types, column_index)?;
        T::from_value(value, column_type)
            .map_err(|error| self.type_conversion_error(column_index, column_type, error))
    }

    /// Takes ownership of a value from the row by column name or zero-based index,
    /// replacing the column in the row with a null value.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn example(client: Spanner) -> Result<(), google_cloud_spanner::Error> {
    /// let database_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let transaction = database_client.single_use().build();
    /// let mut result_set = transaction
    ///     .execute_query(Statement::builder("SELECT 'hello' AS greeting").build())
    ///     .await?;
    ///
    /// if let Some(row) = result_set.next().await {
    ///     let mut row = row?;
    ///     let greeting: String = row.take("greeting")?;
    ///     assert_eq!(greeting, "hello");
    ///
    ///     // Subsequent reads treat the column as null:
    ///     assert!(row.is_null("greeting")?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This method avoids cloning heap-allocated types such as [`String`], [`Vec<T>`],
    /// [`serde_json::Value`], and [`Value`].
    ///
    /// # Note
    ///
    /// If the SQL query contains duplicate column names, indexing by column name
    /// resolves to the first matching column. Once taken, that column becomes null,
    /// and subsequent calls with the same column name will still resolve to that first
    /// (now null) column. To take subsequent duplicate columns, index by column position.
    ///
    /// If type conversion fails, the column value in the row has already been
    /// replaced with `NULL` and cannot be recovered.
    ///
    /// # Arguments
    ///
    /// * `index` - The column name (string) or index (zero-based integer).
    ///
    /// # Returns
    ///
    /// * `Ok(T)` if the value was successfully taken and converted to type `T`.
    /// * `Err(Error)` if:
    ///     * The column name or index is invalid. The underlying [`RowError`] can be extracted using [`RowError::extract`].
    ///     * The column value is incompatible with type `T` or conversion fails. The underlying [`RowError::TypeConversion`]
    ///       can be extracted using [`RowError::extract`], and the inner [`ConvertError`][crate::error::ConvertError]
    ///       can also be extracted using [`ConvertError::extract`][crate::error::ConvertError::extract].
    pub fn take<T: FromValue>(&mut self, index: impl ColumnIndex) -> Result<T> {
        let column_index = self.validate_column_index(&index)?;
        let column_type = Self::column_type(&self.metadata.column_types, column_index)?;
        let value = replace(&mut self.values[column_index], Value::null());
        T::from_owned_value(value, column_type)
            .map_err(|error| self.type_conversion_error(column_index, column_type, error))
    }

    /// Consumes the row and returns its raw values.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn example(client: Spanner) -> Result<(), google_cloud_spanner::Error> {
    /// let database_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let transaction = database_client.single_use().build();
    /// let mut result_set = transaction
    ///     .execute_query(Statement::builder("SELECT 1 AS a, 'b' AS b").build())
    ///     .await?;
    ///
    /// if let Some(row) = result_set.next().await {
    ///     let values = row?.into_values();
    ///     assert_eq!(values.len(), 2);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Returns
    ///
    /// Returns a [`Vec<Value>`] containing the row's values in ordinal column order.
    pub fn into_values(self) -> Vec<Value> {
        self.values
    }

    /// Converts this row into a typed record implementing [`FromRow`].
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn example(client: Spanner) -> Result<(), google_cloud_spanner::Error> {
    /// let database_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let transaction = database_client.single_use().build();
    /// let mut result_set = transaction
    ///     .execute_query(Statement::builder("SELECT 'user-1', 42").build())
    ///     .await?;
    ///
    /// if let Some(row) = result_set.next().await {
    ///     let (id, age): (String, i64) = row?.into_record()?;
    ///     println!("User: {id}, age: {age}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This is equivalent to calling `T::from_row(self)`.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// * A required column name or positional index is missing from the row.
    /// * A column value cannot be converted into the target field type.
    /// * A column is `NULL` but the target field is not an [`Option`].
    pub fn into_record<T: FromRow>(self) -> Result<T> {
        T::from_row(self)
    }

    fn get_value(&self, index: impl ColumnIndex) -> Result<(usize, &Value)> {
        let column_index = self.validate_column_index(&index)?;
        let value = &self.values[column_index];
        Ok((column_index, value))
    }

    fn validate_column_index(&self, index: &impl ColumnIndex) -> Result<usize> {
        let column_index = index
            .index(self)
            .ok_or_else(|| Error::deser(RowError::column_not_found(index.to_string())))?;
        let total_columns = self.values.len();
        if column_index >= total_columns {
            return Err(Error::deser(RowError::index_out_of_range(
                column_index,
                total_columns,
            )));
        }
        Ok(column_index)
    }

    fn column_type(column_types: &[Type], column_index: usize) -> Result<&Type> {
        column_types.get(column_index).ok_or_else(|| {
            Error::deser(RowError::index_out_of_range(
                column_index,
                column_types.len(),
            ))
        })
    }

    #[cold]
    #[inline(never)]
    fn type_conversion_error(
        &self,
        column_index: usize,
        column_type: &Type,
        error: ConvertError,
    ) -> Error {
        let column = self.column_identifier(column_index);
        Error::deser(RowError::type_conversion(column, column_type.code(), error))
    }

    fn column_identifier(&self, column_index: usize) -> String {
        self.metadata
            .column_names
            .get(column_index)
            .filter(|name| !name.is_empty())
            .cloned()
            .unwrap_or_else(|| column_index.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::from_value::ConvertError;
    use crate::to_value::ToValue;
    use crate::types;
    use crate::value::Date;
    use base64::Engine;
    use base64::prelude::BASE64_STANDARD;
    use bytes::Bytes;
    use rust_decimal::Decimal;
    use serde_json::{Value as JsonValue, json};
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use uuid::Uuid;
    use wkt::Timestamp;

    fn empty_row() -> Row {
        Row {
            values: Vec::new(),
            metadata: ResultSetMetadata::new(None),
        }
    }

    #[test]
    fn auto_traits() {
        static_assertions::assert_impl_all!(Row: Clone, Debug, PartialEq, Send, Sync);
        static_assertions::assert_impl_all!(RowError: Clone, Debug, Send, Sync);
        static_assertions::assert_impl_all!(usize: ColumnIndex, Display);
        static_assertions::assert_impl_all!(&str: ColumnIndex, Display);
        static_assertions::assert_impl_all!(String: ColumnIndex, Display);
        static_assertions::assert_impl_all!(&usize: ColumnIndex, Display);
        static_assertions::assert_impl_all!(&&str: ColumnIndex, Display);
        static_assertions::assert_impl_all!(&String: ColumnIndex, Display);
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_get() {
        let names = vec![
            "col_string".to_string(),
            "col_int64".to_string(),
            "col_float64".to_string(),
            "col_bool".to_string(),
            "col_bytes".to_string(),
            "col_numeric".to_string(),
            "col_date".to_string(),
            "col_timestamp".to_string(),
            "col_float32".to_string(),
            "col_json".to_string(),
            "col_uuid".to_string(),
            "col_interval".to_string(),
        ];

        let types = vec![
            types::string(),
            types::int64(),
            types::float64(),
            types::bool(),
            types::bytes(),
            types::numeric(),
            types::date(),
            types::timestamp(),
            types::float32(),
            types::json(),
            types::uuid(),
            types::interval(),
        ];

        let decimal = Decimal::from_str_exact("123.456").expect("valid decimal");
        let date = Date::new().set_year(2023).set_month(10).set_day(27);
        let timestamp = Timestamp::clamp(1_698_400_800, 0);

        let values = vec![
            "hello".to_string().to_value(),
            42_i64.to_value(),
            42.5_f64.to_value(),
            true.to_value(),
            vec![1_u8, 2, 3].to_value(),
            decimal.to_value(),
            date.clone().to_value(),
            timestamp.to_value(),
            1.23_f32.to_value(),
            "{\"key\":\"value\"}".to_string().to_value(),
            "123e4567-e89b-12d3-a456-426614174000"
                .to_string()
                .to_value(),
            "P1Y2M3D".to_string().to_value(),
        ];

        let row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(names),
                column_types: Arc::new(types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Test getting by valid index
        assert_eq!(
            row.get::<String>(0).expect("string at 0"),
            "hello",
            "expected string at index 0"
        );
        assert_eq!(
            row.get::<i64>(1).expect("int64 at 1"),
            42,
            "expected int64 at index 1"
        );
        assert_eq!(
            row.get::<f64>(2).expect("float64 at 2"),
            42.5,
            "expected float64 at index 2"
        );
        assert!(
            row.get::<bool>(3).expect("bool at 3"),
            "expected bool value at index 3 to be true"
        );
        assert_eq!(
            row.get::<Vec<u8>>(4).expect("bytes at 4"),
            vec![1_u8, 2, 3],
            "expected bytes at index 4"
        );
        assert_eq!(
            row.get::<Bytes>(4).expect("Bytes at 4"),
            Bytes::from_static(&[1, 2, 3]),
            "expected Bytes at index 4"
        );
        assert_eq!(
            row.get::<Decimal>(5).expect("decimal at 5"),
            decimal,
            "expected numeric at index 5"
        );
        assert_eq!(
            row.get::<String>(5).expect("numeric as string at 5"),
            "123.456",
            "expected numeric as string at index 5"
        );
        assert_eq!(
            row.get::<Date>(6).expect("date at 6"),
            date,
            "expected date at index 6"
        );
        assert_eq!(
            row.get::<String>(6).expect("date as string at 6"),
            "2023-10-27",
            "expected date as string at index 6"
        );
        assert_eq!(
            row.get::<Timestamp>(7).expect("timestamp at 7"),
            timestamp,
            "expected timestamp at index 7"
        );
        assert_eq!(
            row.get::<String>(7).expect("timestamp as string at 7"),
            "2023-10-27T10:00:00.000000000Z",
            "expected timestamp as string at index 7"
        );
        assert_eq!(
            row.get::<f32>(8).expect("float32 at 8"),
            1.23_f32,
            "expected float32 at index 8"
        );
        assert_eq!(
            row.get::<String>(9).expect("json at 9"),
            "{\"key\":\"value\"}",
            "expected json at index 9"
        );
        assert_eq!(
            row.get::<String>(10).expect("uuid at 10"),
            "123e4567-e89b-12d3-a456-426614174000",
            "expected uuid at index 10"
        );
        assert_eq!(
            row.get::<Uuid>(10).expect("Uuid at 10"),
            Uuid::parse_str("123e4567-e89b-12d3-a456-426614174000").expect("valid uuid"),
            "expected Uuid at index 10"
        );
        assert_eq!(
            row.get::<String>(11).expect("interval at 11"),
            "P1Y2M3D",
            "expected interval at index 11"
        );

        // Test getting by valid name
        assert_eq!(
            row.get::<String>("col_string").expect("col_string by name"),
            "hello",
            "expected col_string by name"
        );
        assert_eq!(
            row.get::<i64>("col_int64").expect("col_int64 by name"),
            42,
            "expected col_int64 by name"
        );
        assert_eq!(
            row.get::<f64>("col_float64").expect("col_float64 by name"),
            42.5,
            "expected col_float64 by name"
        );
        assert!(
            row.get::<bool>("col_bool").expect("col_bool by name"),
            "expected col_bool to be true"
        );
        assert_eq!(
            row.get::<Vec<u8>>("col_bytes").expect("col_bytes by name"),
            vec![1_u8, 2, 3],
            "expected col_bytes by name"
        );
        assert_eq!(
            row.get::<Bytes>("col_bytes")
                .expect("col_bytes by name as Bytes"),
            Bytes::from_static(&[1, 2, 3]),
            "expected col_bytes by name as Bytes"
        );
        assert_eq!(
            row.get::<Decimal>("col_numeric")
                .expect("col_numeric by name"),
            decimal,
            "expected col_numeric by name"
        );
        assert_eq!(
            row.get::<String>("col_numeric")
                .expect("col_numeric as string"),
            "123.456",
            "expected col_numeric as string by name"
        );
        assert_eq!(
            row.get::<Date>("col_date").expect("col_date by name"),
            date,
            "expected col_date by name"
        );
        assert_eq!(
            row.get::<String>("col_date")
                .expect("col_date as string by name"),
            "2023-10-27",
            "expected col_date as string by name"
        );
        assert_eq!(
            row.get::<Timestamp>("col_timestamp")
                .expect("col_timestamp by name"),
            timestamp,
            "expected col_timestamp by name"
        );
        assert_eq!(
            row.get::<String>("col_timestamp")
                .expect("col_timestamp as string by name"),
            "2023-10-27T10:00:00.000000000Z",
            "expected col_timestamp as string by name"
        );
        assert_eq!(
            row.get::<f32>("col_float32").expect("col_float32 by name"),
            1.23_f32,
            "expected col_float32 by name"
        );
        assert_eq!(
            row.get::<String>("col_json").expect("col_json by name"),
            "{\"key\":\"value\"}",
            "expected col_json by name"
        );
        assert_eq!(
            row.get::<String>("col_uuid").expect("col_uuid by name"),
            "123e4567-e89b-12d3-a456-426614174000",
            "expected col_uuid by name"
        );
        assert_eq!(
            row.get::<Uuid>("col_uuid")
                .expect("col_uuid by name as Uuid"),
            Uuid::parse_str("123e4567-e89b-12d3-a456-426614174000").expect("valid uuid"),
            "expected col_uuid by name as Uuid"
        );
        assert_eq!(
            row.get::<String>("col_interval")
                .expect("col_interval by name"),
            "P1Y2M3D",
            "expected col_interval by name"
        );

        // Test getting by invalid index
        assert!(
            row.get::<String>(12).is_err(),
            "expected out of range index 12 to return an error"
        );

        // Test getting by invalid name
        assert!(
            row.get::<String>("col_invalid").is_err(),
            "expected non-existent column name to return an error"
        );

        // Test getting mismatched type
        assert!(
            row.get::<i64>(0).is_err(),
            "expected string-to-int conversion error at index 0"
        );
        assert!(
            row.get::<bool>(1).is_err(),
            "expected int-to-bool conversion error at index 1"
        );

        let err_int_as_string = row
            .get::<String>(1)
            .expect_err("reading INT64 column as String must fail with TypeConversion error");
        let convert_err = ConvertError::extract(&err_int_as_string)
            .expect("should extract ConvertError::TypeMismatch");
        assert_eq!(
            convert_err.to_string(),
            "type mismatch, expected String, got Int64",
            "expected TypeMismatch when reading INT64 column as String"
        );

        // Test getting with reference index types (&usize, &&str, &String) and owned String
        assert_eq!(row.get::<String>(&0).expect("get &0"), "hello");
        assert_eq!(
            row.get::<String>(&"col_string").expect("get &col_string"),
            "hello"
        );
        let column_name = "col_string".to_string();
        assert_eq!(
            row.get::<String>(&column_name).expect("get &column_name"),
            "hello"
        );
        assert_eq!(
            row.get::<String>(column_name)
                .expect("get owned column_name"),
            "hello"
        );
    }

    #[test]
    fn row_take_f32_from_float64_succeeds_and_nulls_slot() {
        let column_names = vec![
            "col_float64_a".to_string(),
            "col_float64_b".to_string(),
            "col_float64_inf".to_string(),
            "col_float64_neginf".to_string(),
            "col_float64_nan".to_string(),
        ];
        let column_types = vec![
            types::float64(),
            types::float64(),
            types::float64(),
            types::float64(),
            types::float64(),
        ];
        let values = vec![
            42.5_f64.to_value(),
            100.25_f64.to_value(),
            f64::INFINITY.to_value(),
            f64::NEG_INFINITY.to_value(),
            f64::NAN.to_value(),
        ];
        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Finite values via get and take by index and name
        assert_eq!(
            row.get::<f32>(0)
                .expect("get f32 from FLOAT64 column by index must succeed"),
            42.5_f32,
            "expected get f32 value by index to match 42.5"
        );
        assert_eq!(
            row.get::<f32>("col_float64_a")
                .expect("get f32 from FLOAT64 column by name must succeed"),
            42.5_f32,
            "expected get f32 value by name to match 42.5"
        );

        let taken_by_index = row
            .take::<f32>(0)
            .expect("take f32 from FLOAT64 column by index must succeed");
        assert_eq!(
            taken_by_index, 42.5_f32,
            "expected taken f32 value by index to match 42.5"
        );
        assert!(
            row.is_null(0).expect("is_null after take by index"),
            "column at index 0 must be null after take"
        );

        let taken_by_name = row
            .take::<f32>("col_float64_b")
            .expect("take f32 from FLOAT64 column by name must succeed");
        assert_eq!(
            taken_by_name, 100.25_f32,
            "expected taken f32 value by name to match 100.25"
        );
        assert!(
            row.is_null("col_float64_b")
                .expect("is_null after take by name"),
            "column 'col_float64_b' must be null after take"
        );

        // Non-finite values via get and take
        assert_eq!(
            row.get::<f32>("col_float64_inf")
                .expect("get f32 Infinity from FLOAT64"),
            f32::INFINITY,
            "expected Infinity from FLOAT64 column"
        );
        let taken_infinity = row
            .take::<f32>("col_float64_inf")
            .expect("take f32 Infinity from FLOAT64");
        assert_eq!(
            taken_infinity,
            f32::INFINITY,
            "expected taken Infinity from FLOAT64 column"
        );
        assert!(
            row.is_null("col_float64_inf")
                .expect("is_null after take infinity"),
            "column 'col_float64_inf' must be null after take"
        );

        assert_eq!(
            row.get::<f32>("col_float64_neginf")
                .expect("get f32 -Infinity from FLOAT64"),
            f32::NEG_INFINITY,
            "expected -Infinity from FLOAT64 column"
        );
        let taken_negative_infinity = row
            .take::<f32>("col_float64_neginf")
            .expect("take f32 -Infinity from FLOAT64");
        assert_eq!(
            taken_negative_infinity,
            f32::NEG_INFINITY,
            "expected taken -Infinity from FLOAT64 column"
        );
        assert!(
            row.is_null("col_float64_neginf")
                .expect("is_null after take negative infinity"),
            "column 'col_float64_neginf' must be null after take"
        );

        assert!(
            row.get::<f32>("col_float64_nan")
                .expect("get f32 NaN from FLOAT64")
                .is_nan(),
            "expected NaN from FLOAT64 column"
        );
        let taken_nan = row
            .take::<f32>("col_float64_nan")
            .expect("take f32 NaN from FLOAT64");
        assert!(taken_nan.is_nan(), "expected taken NaN from FLOAT64 column");
        assert!(
            row.is_null("col_float64_nan")
                .expect("is_null after take nan"),
            "column 'col_float64_nan' must be null after take"
        );
    }

    #[test]
    fn row_get_and_take_f32_overflow_returns_type_conversion_error() {
        let column_names = vec![
            "overflow_float64".to_string(),
            "negative_overflow_float64".to_string(),
        ];
        let column_types = vec![types::float64(), types::float64()];
        let values = vec![1e300_f64.to_value(), (-1e300_f64).to_value()];
        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Positive overflow
        let get_error = row
            .get::<f32>("overflow_float64")
            .expect_err("reading 1e300 as f32 must fail");
        let convert_error_get = ConvertError::extract(&get_error)
            .expect("should extract ConvertError from RowError::TypeConversion");
        assert!(
            convert_error_get.to_string().contains("exceeds f32 range"),
            "expected 'exceeds f32 range' in error message, got: {convert_error_get}"
        );

        let take_error = row
            .take::<f32>("overflow_float64")
            .expect_err("taking 1e300 as f32 must fail");
        let convert_error_take = ConvertError::extract(&take_error)
            .expect("should extract ConvertError from RowError::TypeConversion");
        assert!(
            convert_error_take.to_string().contains("exceeds f32 range"),
            "expected 'exceeds f32 range' in error message, got: {convert_error_take}"
        );

        // Negative overflow
        let negative_get_error = row
            .get::<f32>("negative_overflow_float64")
            .expect_err("reading -1e300 as f32 must fail");
        let convert_error_negative_get = ConvertError::extract(&negative_get_error)
            .expect("should extract ConvertError from RowError::TypeConversion");
        assert!(
            convert_error_negative_get
                .to_string()
                .contains("exceeds f32 range"),
            "expected 'exceeds f32 range' in error message, got: {convert_error_negative_get}"
        );

        let negative_take_error = row
            .take::<f32>("negative_overflow_float64")
            .expect_err("taking -1e300 as f32 must fail");
        let convert_error_negative_take = ConvertError::extract(&negative_take_error)
            .expect("should extract ConvertError from RowError::TypeConversion");
        assert!(
            convert_error_negative_take
                .to_string()
                .contains("exceeds f32 range"),
            "expected 'exceeds f32 range' in error message, got: {convert_error_negative_take}"
        );
    }

    #[test]
    fn row_get_and_take_f32_null_and_option() {
        let column_names = vec!["col_null".to_string(), "col_value".to_string()];
        let column_types = vec![types::float64(), types::float64()];
        let values = vec![Value::null(), 42.5_f64.to_value()];
        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Non-optional f32 on NULL column returns TypeConversion wrapping NotNull
        let get_null_error = row
            .get::<f32>("col_null")
            .expect_err("reading NULL as f32 must fail");
        let row_error_get_null =
            RowError::extract(&get_null_error).expect("error chain must contain RowError");
        assert!(
            matches!(row_error_get_null, RowError::TypeConversion { column, .. } if column == "col_null"),
            "expected TypeConversion on column 'col_null', got: {row_error_get_null:?}"
        );
        let convert_error_get_null =
            ConvertError::extract(&get_null_error).expect("error chain must contain ConvertError");
        assert!(
            matches!(convert_error_get_null, ConvertError::NotNull),
            "expected ConvertError::NotNull, got: {convert_error_get_null:?}"
        );

        let take_null_error = row
            .take::<f32>("col_null")
            .expect_err("taking NULL as f32 must fail");
        let row_error_take_null =
            RowError::extract(&take_null_error).expect("error chain must contain RowError");
        assert!(
            matches!(row_error_take_null, RowError::TypeConversion { column, .. } if column == "col_null"),
            "expected TypeConversion on taking column 'col_null', got: {row_error_take_null:?}"
        );
        let convert_error_take_null =
            ConvertError::extract(&take_null_error).expect("error chain must contain ConvertError");
        assert!(
            matches!(convert_error_take_null, ConvertError::NotNull),
            "expected ConvertError::NotNull, got: {convert_error_take_null:?}"
        );

        // Option<f32> on NULL returns Ok(None)
        let get_optional_null = row
            .get::<Option<f32>>("col_null")
            .expect("reading NULL as Option<f32> must succeed");
        assert_eq!(
            get_optional_null, None,
            "expected None for NULL Option<f32>"
        );

        let take_optional_null = row
            .take::<Option<f32>>("col_null")
            .expect("taking NULL as Option<f32> must succeed");
        assert_eq!(
            take_optional_null, None,
            "expected None for taken NULL Option<f32>"
        );

        // Option<f32> on 42.5 returns Ok(Some(42.5))
        let get_optional_value = row
            .get::<Option<f32>>("col_value")
            .expect("reading 42.5 as Option<f32> must succeed");
        assert_eq!(
            get_optional_value,
            Some(42.5_f32),
            "expected Some(42.5) for Option<f32>"
        );

        let take_optional_value = row
            .take::<Option<f32>>("col_value")
            .expect("taking 42.5 as Option<f32> must succeed");
        assert_eq!(
            take_optional_value,
            Some(42.5_f32),
            "expected Some(42.5) for taken Option<f32>"
        );
        assert!(
            row.is_null("col_value").expect("is_null after take"),
            "column 'col_value' must be null after take"
        );
    }

    #[test]
    fn row_get_and_take_f32_vec_from_float64_array() {
        let column_names = vec!["valid_array".to_string(), "overflow_array".to_string()];
        let column_types = vec![
            types::array(types::float64()),
            types::array(types::float64()),
        ];
        let values = vec![
            vec![1.5_f64, 2.5_f64].to_value(),
            vec![1.0_f64, 1e300_f64].to_value(),
        ];
        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Happy path get & take
        let get_vector = row
            .get::<Vec<f32>>("valid_array")
            .expect("reading Vec<f32> from ARRAY<FLOAT64> must succeed");
        assert_eq!(
            get_vector,
            vec![1.5_f32, 2.5_f32],
            "expected matching Vec<f32> elements"
        );

        let take_vector = row
            .take::<Vec<f32>>("valid_array")
            .expect("taking Vec<f32> from ARRAY<FLOAT64> must succeed");
        assert_eq!(
            take_vector,
            vec![1.5_f32, 2.5_f32],
            "expected matching taken Vec<f32> elements"
        );
        assert!(
            row.is_null("valid_array").expect("is_null after take"),
            "column 'valid_array' must be null after take"
        );

        // Overflow path get & take
        let get_overflow_error = row
            .get::<Vec<f32>>("overflow_array")
            .expect_err("reading overflowing ARRAY<FLOAT64> as Vec<f32> must fail");
        let row_error_get_overflow =
            RowError::extract(&get_overflow_error).expect("error chain must contain RowError");
        assert!(
            matches!(row_error_get_overflow, RowError::TypeConversion { column, .. } if column == "overflow_array"),
            "expected TypeConversion error on column 'overflow_array', got: {row_error_get_overflow:?}"
        );

        let take_overflow_error = row
            .take::<Vec<f32>>("overflow_array")
            .expect_err("taking overflowing ARRAY<FLOAT64> as Vec<f32> must fail");
        let row_error_take_overflow =
            RowError::extract(&take_overflow_error).expect("error chain must contain RowError");
        assert!(
            matches!(row_error_take_overflow, RowError::TypeConversion { column, .. } if column == "overflow_array"),
            "expected TypeConversion error on taking column 'overflow_array', got: {row_error_take_overflow:?}"
        );
    }

    #[test]
    fn row_get_enum() {
        let column_names = vec!["col_enum".to_string()];
        let column_types = vec![types::proto_enum("customer.Priority")];
        let values = vec![3_i64.to_value()];
        let row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Getting by index as i64 and i32
        assert_eq!(
            row.get::<i64>(0)
                .expect("expected i64 value 3 from enum column by index"),
            3,
            "expected i64 value 3 from enum column by index"
        );
        assert_eq!(
            row.get::<i32>(0)
                .expect("expected i32 value 3 from enum column by index"),
            3,
            "expected i32 value 3 from enum column by index"
        );

        // Getting by name as i64 and i32
        assert_eq!(
            row.get::<i64>("col_enum")
                .expect("expected i64 value 3 from enum column by name"),
            3,
            "expected i64 value 3 from enum column by name"
        );
        assert_eq!(
            row.get::<i32>("col_enum")
                .expect("expected i32 value 3 from enum column by name"),
            3,
            "expected i32 value 3 from enum column by name"
        );

        // Getting as String should fail with TypeConversion
        let string_error = row
            .get::<String>("col_enum")
            .expect_err("reading ENUM column as String must fail");
        let convert_error = ConvertError::extract(&string_error)
            .expect("should extract ConvertError from string_error");
        assert_eq!(
            convert_error.to_string(),
            "type mismatch, expected String, got Enum",
            "expected TypeMismatch when reading ENUM column as String"
        );

        // Null ENUM column decoding as Option<i64> and Option<i32>
        let null_row = Row {
            values: vec![Value::null()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_enum".to_string()]),
                column_types: Arc::new(vec![types::proto_enum("customer.Priority")]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        assert_eq!(
            null_row
                .get::<Option<i64>>("col_enum")
                .expect("expected None for null enum column as Option<i64>"),
            None,
            "expected None for null enum column as Option<i64>"
        );
        assert_eq!(
            null_row
                .get::<Option<i32>>("col_enum")
                .expect("expected None for null enum column as Option<i32>"),
            None,
            "expected None for null enum column as Option<i32>"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_is_null() {
        let names = vec!["non_null_col".to_string(), "null_col".to_string()];
        let types = vec![types::string(), types::string()];
        let values = vec!["hello".to_string().to_value(), Value::null()];
        let row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(names),
                column_types: Arc::new(types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        assert!(
            !row.is_null("non_null_col").expect("valid column name"),
            "expected non_null_col to not be null"
        );
        assert!(
            row.is_null("null_col").expect("valid column name"),
            "expected null_col to be null"
        );
        assert!(
            !row.is_null(0).expect("valid column index"),
            "expected index 0 to not be null"
        );
        assert!(
            row.is_null(1).expect("valid column index"),
            "expected index 1 to be null"
        );

        // Test checking null with reference index types (&usize, &&str, &String) and owned String
        assert!(
            !row.is_null(&0).expect("valid &usize"),
            "expected &0 to not be null"
        );
        assert!(
            !row.is_null(&"non_null_col").expect("valid &str"),
            "expected &\"non_null_col\" to not be null"
        );
        let non_null_name = "non_null_col".to_string();
        assert!(
            !row.is_null(&non_null_name).expect("valid &String"),
            "expected &String to not be null"
        );
        assert!(
            !row.is_null(non_null_name).expect("valid owned String"),
            "expected owned String to not be null"
        );
    }

    #[test]
    fn row_error_extract_and_derives() {
        let metadata = ResultSetMetadata {
            column_names: Arc::new(vec!["col0".to_string()]),
            column_types: Arc::new(vec![types::string()]),
            undeclared_parameters: Arc::new(BTreeMap::new()),
        };
        let row = Row {
            values: vec!["val0".to_value()],
            metadata,
        };

        let err_missing = row
            .get::<String>("nonexistent")
            .expect_err("column not found");
        let extracted_missing = RowError::extract(&err_missing).expect("should extract RowError");
        let cloned_missing = extracted_missing.clone();
        assert_eq!(
            cloned_missing.to_string(),
            extracted_missing.to_string(),
            "expected cloned RowError display to match original"
        );
        assert_eq!(
            extracted_missing.to_string(),
            "Could not find column: 'nonexistent'",
            "expected 'Could not find column: \\'nonexistent\\'' display string"
        );
        assert_eq!(
            extracted_missing.to_string(),
            RowError::column_not_found("nonexistent").to_string(),
            "expected ColumnNotFound display to match constructor"
        );

        let error_out_of_range = row.get::<String>(5).expect_err("index out of range");
        let extracted_out_of_range =
            RowError::extract(&error_out_of_range).expect("should extract RowError");
        assert_eq!(
            extracted_out_of_range.to_string(),
            "Column index out of range: 5 (expected < 1)",
            "expected 'Column index out of range: 5 (expected < 1)' display string"
        );
        assert_eq!(
            extracted_out_of_range.to_string(),
            RowError::index_out_of_range(5, 1).to_string(),
            "expected IndexOutOfRange display to match constructor"
        );

        let unrelated_error = Error::deser(ConvertError::NotNull);
        assert!(
            RowError::extract(&unrelated_error).is_none(),
            "expected None when extracting RowError from an unrelated error source"
        );

        use google_cloud_rpc::model::Status;
        let no_source_error = Error::service(Status::default().into());
        assert!(
            RowError::extract(&no_source_error).is_none(),
            "expected None when error has no source"
        );
    }

    #[test]
    fn row_get_err_on_invalid_column_name() {
        let row = empty_row();
        let error = row
            .get::<String>("col_invalid")
            .expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    fn row_get_err_on_invalid_column_name_owned_string() {
        let row = empty_row();
        let error = row
            .get::<String>("col_invalid".to_string())
            .expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_get_err_on_invalid_column_name_reference() {
        let row = empty_row();
        let error = row
            .get::<String>(&"col_invalid")
            .expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_get_err_on_invalid_column_name_ref_string() {
        let row = empty_row();
        let invalid_column = "col_invalid".to_string();
        let error = row
            .get::<String>(&invalid_column)
            .expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    fn row_get_err_on_invalid_column_index_empty_row() {
        let row = empty_row();
        let error = row.get::<String>(0).expect_err("column index out of range");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(0, 0).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    fn row_get_err_on_invalid_column_index_non_empty_row() {
        let row = Row {
            values: vec!["a".to_string().to_value(), "b".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string(), "col_b".to_string()]),
                column_types: Arc::new(vec![types::string(), types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row.get::<String>(5).expect_err("column index out of range");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(5, 2).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_get_err_on_invalid_column_index_reference() {
        let row = Row {
            values: vec!["a".to_string().to_value(), "b".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string(), "col_b".to_string()]),
                column_types: Arc::new(vec![types::string(), types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .get::<String>(&5)
            .expect_err("column index out of range");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(5, 2).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    fn row_get_err_on_type_mismatch_by_name() {
        let row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_string".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .get::<i64>("col_string")
            .expect_err("expected type mismatch");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column 'col_string' (type String): type mismatch, expected Int64, got String",
            "expected type conversion error message"
        );
    }

    #[test]
    fn row_get_err_on_type_mismatch_by_index() {
        let row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_string".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row.get::<i64>(0).expect_err("expected type mismatch");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column 'col_string' (type String): type mismatch, expected Int64, got String",
            "expected type conversion error message"
        );
    }

    #[test]
    fn row_get_err_on_type_mismatch_for_unnamed_column() {
        let row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row.get::<i64>(0).expect_err("expected type mismatch");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column '0' (type String): type mismatch, expected Int64, got String",
            "expected type conversion error message"
        );
    }

    #[test]
    fn row_get_err_on_kind_mismatch() {
        let row = Row {
            values: vec![true.to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_int".to_string()]),
                column_types: Arc::new(vec![types::int64()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .get::<i64>("col_int")
            .expect_err("expected kind mismatch");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column 'col_int' (type Int64): expected String, got Bool",
            "expected kind mismatch error message"
        );
    }

    #[test]
    fn row_get_err_on_null_value() {
        let row = Row {
            values: vec![Value::null()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["null_col".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .get::<String>("null_col")
            .expect_err("expected error on null value");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column 'null_col' (type String): expected non-null value, got null",
            "expected null error message"
        );
    }

    #[test]
    fn row_type_conversion_error() {
        let row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_string".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let error = row
            .get::<i64>("col_string")
            .expect_err("reading string column as i64 should fail");
        let extracted_row_error =
            RowError::extract(&error).expect("should extract RowError::TypeConversion");
        let cloned_row_error = extracted_row_error.clone();
        assert_eq!(
            cloned_row_error.to_string(),
            extracted_row_error.to_string(),
            "expected cloned RowError display to match original"
        );
        assert_eq!(
            extracted_row_error.to_string(),
            "Type conversion error for column 'col_string' (type String): type mismatch, expected Int64, got String",
            "expected formatted display string"
        );

        let extracted_convert_error =
            ConvertError::extract(&error).expect("should extract inner ConvertError");
        assert_eq!(
            extracted_convert_error.to_string(),
            "type mismatch, expected Int64, got String",
            "expected inner TypeMismatch error"
        );

        // Test with unnamed column fallback to index string
        let unnamed_row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let unnamed_error = unnamed_row
            .get::<i64>(0)
            .expect_err("reading unnamed string column as i64 should fail");
        let extracted_unnamed =
            RowError::extract(&unnamed_error).expect("should extract RowError for unnamed column");
        assert_eq!(
            extracted_unnamed.to_string(),
            "Type conversion error for column '0' (type String): type mismatch, expected Int64, got String",
            "expected formatted display string with column index '0'"
        );

        // Test with empty column_names slice entirely
        let empty_names_row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec![]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let empty_names_error = empty_names_row
            .get::<i64>(0)
            .expect_err("reading from row with empty column_names slice should fail");
        let extracted_empty_names = RowError::extract(&empty_names_error)
            .expect("should extract RowError for row with empty column_names");
        assert_eq!(
            extracted_empty_names.to_string(),
            "Type conversion error for column '0' (type String): type mismatch, expected Int64, got String",
            "expected formatted display string with column index '0' for empty column_names"
        );
    }

    #[test]
    fn row_get_mismatched_metadata_types_length() {
        let row = Row {
            values: vec!["a".to_string().to_value(), "b".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string(), "col_b".to_string()]),
                column_types: Arc::new(vec![types::string()]), // length 1 < values length 2
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .get::<String>(1)
            .expect_err("expected error when metadata column_types is shorter than values");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(1, 1).to_string(),
            "expected IndexOutOfRange for column_types"
        );
    }

    #[test]
    fn generic_column_index_helper() {
        fn fetch_value<I: ColumnIndex>(row: &Row, index: I) -> Result<String> {
            row.get(index)
        }

        let metadata = ResultSetMetadata {
            column_names: Arc::new(vec!["username".to_string()]),
            column_types: Arc::new(vec![types::string()]),
            undeclared_parameters: Arc::new(BTreeMap::new()),
        };
        let row = Row {
            values: vec!["alice".to_value()],
            metadata,
        };

        let by_name = fetch_value(&row, "username").expect("fetch by string slice");
        assert_eq!(by_name, "alice", "expected value fetched by name");

        let by_string = fetch_value(&row, "username".to_string()).expect("fetch by String");
        assert_eq!(by_string, "alice", "expected value fetched by owned String");

        let owned_username = "username".to_string();
        let by_borrowed_string = fetch_value(&row, &owned_username).expect("fetch by &String");
        assert_eq!(
            by_borrowed_string, "alice",
            "expected value fetched by &String"
        );

        let by_index = fetch_value(&row, 0_usize).expect("fetch by usize");
        assert_eq!(by_index, "alice", "expected value fetched by index");
    }

    #[test]
    fn row_is_null_err_on_invalid_column_name() {
        let row = empty_row();
        let error = row.is_null("col_invalid").expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    fn row_is_null_err_on_invalid_column_name_owned_string() {
        let row = empty_row();
        let error = row
            .is_null("col_invalid".to_string())
            .expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_is_null_err_on_invalid_column_name_reference() {
        let row = empty_row();
        let error = row.is_null(&"col_invalid").expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_is_null_err_on_invalid_column_name_ref_string() {
        let row = empty_row();
        let invalid_column = "col_invalid".to_string();
        let error = row.is_null(&invalid_column).expect_err("column not found");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert!(
            matches!(row_error, RowError::ColumnNotFound(col) if col == "col_invalid"),
            "expected ColumnNotFound error"
        );
    }

    #[test]
    fn row_is_null_err_on_invalid_column_index_empty_row() {
        let row = empty_row();
        let error = row.is_null(0).expect_err("column index out of range");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(0, 0).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    fn row_is_null_err_on_invalid_column_index_non_empty_row() {
        let row = Row {
            values: vec!["a".to_string().to_value(), "b".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string(), "col_b".to_string()]),
                column_types: Arc::new(vec![types::string(), types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row.is_null(5).expect_err("column index out of range");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(5, 2).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn row_is_null_err_on_invalid_column_index_reference() {
        let row = Row {
            values: vec!["a".to_string().to_value(), "b".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string(), "col_b".to_string()]),
                column_types: Arc::new(vec![types::string(), types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row.is_null(&5).expect_err("column index out of range");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(5, 2).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    fn row_take_success() {
        let mut row = Row {
            values: vec![
                "test_string".to_string().to_value(),
                42_i64.to_value(),
                vec!["x".to_string()].to_value(),
                Value::null(),
            ],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec![
                    "col_string".to_string(),
                    "col_int".to_string(),
                    "col_vec".to_string(),
                    "col_null".to_string(),
                ]),
                column_types: Arc::new(vec![
                    types::string(),
                    types::int64(),
                    types::array(types::string()),
                    types::string(),
                ]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Take by index
        let string_value: String = row.take(0).expect("take index 0");
        assert_eq!(string_value, "test_string", "expected 'test_string'");

        // Take array column
        let vector_value: Vec<String> = row.take("col_vec").expect("take col_vec");
        assert_eq!(vector_value, vec!["x".to_string()], "expected ['x']");

        // Take nullable null column
        let optional_null: Option<String> = row.take("col_null").expect("take col_null");
        assert_eq!(optional_null, None, "expected None for null column");

        // Take nullable present column
        let optional_present: Option<i64> = row.take("col_int").expect("take col_int");
        assert_eq!(optional_present, Some(42), "expected Some(42)");
    }

    #[test]
    fn row_take_subsequent_reads_null() {
        let mut row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["text".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let taken: String = row.take("text").expect("take text");
        assert_eq!(taken, "hello", "expected 'hello'");

        // Column is now null
        assert!(
            row.is_null("text").expect("is_null should succeed"),
            "taken column must be null"
        );

        // Reading or taking as Option returns None
        let optional_get: Option<String> = row.get("text").expect("get Option must succeed");
        assert_eq!(optional_get, None, "expected None for taken column");

        let optional_take: Option<String> = row.take("text").expect("take Option must succeed");
        assert_eq!(optional_take, None, "expected None for taken column");

        // Reading or taking again as non-nullable fails with NotNull
        let error_get = row
            .get::<String>("text")
            .expect_err("get non-nullable on taken column must fail");
        let convert_error_get =
            ConvertError::extract(&error_get).expect("should extract ConvertError");
        assert!(
            matches!(convert_error_get, ConvertError::NotNull),
            "expected NotNull error"
        );

        let error_take = row
            .take::<String>("text")
            .expect_err("take non-nullable on taken column must fail");
        let convert_error_take =
            ConvertError::extract(&error_take).expect("should extract ConvertError");
        assert!(
            matches!(convert_error_take, ConvertError::NotNull),
            "expected NotNull error"
        );
    }

    #[test]
    fn row_take_invalid_column() {
        let mut row = Row {
            values: vec!["a".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let error_not_found = row
            .take::<String>("nonexistent")
            .expect_err("taking nonexistent column must fail");
        let row_error_not_found =
            RowError::extract(&error_not_found).expect("should extract RowError");
        assert!(
            matches!(row_error_not_found, RowError::ColumnNotFound(column) if column == "nonexistent"),
            "expected ColumnNotFound error"
        );

        let error_out_of_range = row
            .take::<String>(5)
            .expect_err("taking out of range index must fail");
        let row_error_out_of_range =
            RowError::extract(&error_out_of_range).expect("should extract RowError");
        assert_eq!(
            row_error_out_of_range.to_string(),
            RowError::index_out_of_range(5, 1).to_string(),
            "expected IndexOutOfRange error"
        );
    }

    #[test]
    fn row_take_missing_column_type_metadata() {
        let mut row = Row {
            values: vec!["a".to_string().to_value(), "b".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["col_a".to_string(), "col_b".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let error = row
            .take::<String>(1)
            .expect_err("taking column with missing metadata type must fail");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            RowError::index_out_of_range(1, 1).to_string(),
            "expected IndexOutOfRange for column_types"
        );
        // Column value must not be replaced with null if validation fails beforehand:
        assert_eq!(
            row.values[1],
            "b".to_string().to_value(),
            "column value must not be replaced with null if metadata validation fails"
        );
    }

    #[test]
    fn row_into_values() {
        let row = Row {
            values: vec!["val1".to_string().to_value(), 100_i64.to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["c1".to_string(), "c2".to_string()]),
                column_types: Arc::new(vec![types::string(), types::int64()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let values = row.into_values();
        assert_eq!(values.len(), 2, "expected 2 values");
        assert_eq!(
            values[0],
            "val1".to_string().to_value(),
            "expected matching first value"
        );
        assert_eq!(
            values[1],
            100_i64.to_value(),
            "expected matching second value"
        );
    }

    #[test]
    fn row_take_err_on_type_mismatch() {
        let mut row = Row {
            values: vec!["not_an_int".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["text".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .take::<i64>("text")
            .expect_err("expected type mismatch on take");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column 'text' (type String): type mismatch, expected Int64, got String",
            "expected type conversion error message"
        );
    }

    #[test]
    fn row_take_type_mismatch_replaces_with_null() {
        let mut row = Row {
            values: vec!["not_an_int".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["text".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let error = row
            .take::<i64>("text")
            .expect_err("taking string as i64 must fail");
        assert!(
            error.is_deserialization(),
            "expected deserialization error on type mismatch"
        );
        assert!(
            row.values[0].is_null(),
            "column value must be replaced with null when take consumes it even if conversion fails"
        );
    }

    #[test]
    fn row_take_owned_string_index() {
        let mut row = Row {
            values: vec!["hello".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["text".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let result: String = row
            .take(String::from("text"))
            .expect("should take column using owned String");
        assert_eq!(result, "hello", "expected column value");
    }

    #[test]
    fn row_into_values_empty() {
        let row = empty_row();
        let values = row.into_values();
        assert!(values.is_empty(), "expected empty values vector");
    }

    #[test]
    fn row_take_err_on_null_for_non_nullable() {
        let mut row = Row {
            values: vec![Value::null()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["null_col".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };
        let error = row
            .take::<String>("null_col")
            .expect_err("taking null as non-nullable String must fail");
        let row_error = RowError::extract(&error).expect("should extract RowError");
        assert_eq!(
            row_error.to_string(),
            "Type conversion error for column 'null_col' (type String): expected non-null value, got null",
            "expected null error message"
        );
    }

    #[test]
    fn row_take_bytes() {
        let mut row = Row {
            values: vec![b"hello bytes".to_vec().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["bytes_col".to_string()]),
                column_types: Arc::new(vec![types::bytes()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let bytes: Vec<u8> = row
            .take("bytes_col")
            .expect("taking bytes column should succeed");
        assert_eq!(bytes, b"hello bytes", "expected matching bytes");
        assert!(
            row.is_null("bytes_col").expect("is_null"),
            "column must be null after take"
        );
    }

    #[test]
    fn row_take_json() {
        let mut row = Row {
            values: vec![r#"{"key":"value"}"#.to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["json_col".to_string()]),
                column_types: Arc::new(vec![types::json()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let json: JsonValue = row
            .take("json_col")
            .expect("taking json column should succeed");
        assert_eq!(json, json!({"key": "value"}), "expected matching json");
        assert!(
            row.is_null("json_col").expect("is_null"),
            "column must be null after take"
        );
    }

    #[test]
    fn row_take_raw_value() {
        let mut row = Row {
            values: vec!["raw string".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["raw_col".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let raw_value: Value = row.take("raw_col").expect("take raw value");
        assert_eq!(
            raw_value,
            "raw string".to_string().to_value(),
            "expected matching raw Value"
        );
        assert!(
            row.is_null("raw_col").expect("is_null"),
            "column must be null after take"
        );
    }

    #[test]
    fn turbofish_single_generic_argument() {
        let mut row = Row {
            values: vec![
                "sample".to_string().to_value(),
                100_i64.to_value(),
                Value::null(),
            ],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec![
                    "col_string".to_string(),
                    "col_int".to_string(),
                    "col_null".to_string(),
                ]),
                column_types: Arc::new(vec![types::string(), types::int64(), types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Turbofish specifying only the target return type T (without dummy index parameter)
        assert_eq!(
            row.get::<String>("col_string").expect("get col_string"),
            "sample",
            "expected string value via turbofish by name"
        );
        assert_eq!(
            row.get::<i64>(1).expect("get col_int"),
            100,
            "expected int64 value via turbofish by index"
        );

        assert!(
            row.is_null("col_null").expect("is_null"),
            "expected is_null by name to return true"
        );
        assert!(
            row.is_null(2).expect("is_null"),
            "expected is_null by index to return true"
        );

        // Turbofish on take
        let taken_string = row.take::<String>("col_string").expect("take col_string");
        assert_eq!(taken_string, "sample", "expected taken string value");
        assert!(
            row.is_null("col_string").expect("is_null"),
            "column must be null after take"
        );

        let taken_int64 = row.take::<i64>(1).expect("take col_int");
        assert_eq!(taken_int64, 100, "expected taken int64 value");
        assert!(
            row.is_null("col_int").expect("is_null"),
            "column must be null after take"
        );
    }

    #[test]
    fn proto_and_proto_enum_columns() {
        let proto_payload = b"test-proto-address";
        let proto_base64 = BASE64_STANDARD.encode(proto_payload);

        let mut row = Row {
            values: vec![
                Value::from(proto_base64.clone()),
                Value::from("3"),
                Value::null(),
                Value::null(),
                Value::from(vec![Value::from(proto_base64.clone())]),
                Value::from(vec![Value::from("1"), Value::from("2")]),
                Value::from(vec![Value::from(proto_base64), Value::null()]),
                Value::from(vec![Value::from("1"), Value::null()]),
            ],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec![
                    "address".to_string(),
                    "status".to_string(),
                    "null_address".to_string(),
                    "null_status".to_string(),
                    "address_list".to_string(),
                    "status_list".to_string(),
                    "nullable_address_list".to_string(),
                    "nullable_status_list".to_string(),
                ]),
                column_types: Arc::new(vec![
                    types::proto("examples.shipping.Address"),
                    types::proto_enum("examples.shipping.OrderStatus"),
                    types::proto("examples.shipping.Address"),
                    types::proto_enum("examples.shipping.OrderStatus"),
                    types::array(types::proto("examples.shipping.Address")),
                    types::array(types::proto_enum("examples.shipping.OrderStatus")),
                    types::array(types::proto("examples.shipping.Address")),
                    types::array(types::proto_enum("examples.shipping.OrderStatus")),
                ]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Get single values
        assert_eq!(
            row.get::<Vec<u8>>("address").expect("get proto address"),
            proto_payload,
            "expected proto payload bytes"
        );
        assert_eq!(
            row.get::<i64>("status").expect("get enum status as i64"),
            3_i64,
            "expected enum status 3 as i64"
        );
        assert_eq!(
            row.get::<i32>("status").expect("get enum status as i32"),
            3_i32,
            "expected enum status 3 as i32"
        );

        // Null columns
        assert!(
            row.is_null("null_address").expect("is_null null_address"),
            "expected null_address to be null"
        );
        assert_eq!(
            row.get::<Option<Vec<u8>>>("null_address")
                .expect("get null_address"),
            None,
            "expected None for null proto column"
        );
        assert!(
            row.is_null("null_status").expect("is_null null_status"),
            "expected null_status to be null"
        );
        assert_eq!(
            row.get::<Option<i64>>("null_status")
                .expect("get null_status"),
            None,
            "expected None for null enum column"
        );

        // Arrays
        assert_eq!(
            row.get::<Vec<Vec<u8>>>("address_list")
                .expect("get address_list"),
            vec![proto_payload.to_vec()],
            "expected array of proto bytes"
        );
        assert_eq!(
            row.get::<Vec<i64>>("status_list").expect("get status_list"),
            vec![1_i64, 2_i64],
            "expected array of enum integers"
        );
        assert_eq!(
            row.get::<Vec<Option<Vec<u8>>>>("nullable_address_list")
                .expect("get nullable_address_list"),
            vec![Some(proto_payload.to_vec()), None],
            "expected nullable array of proto bytes"
        );
        assert_eq!(
            row.get::<Vec<Option<i64>>>("nullable_status_list")
                .expect("get nullable_status_list"),
            vec![Some(1_i64), None],
            "expected nullable array of enum integers"
        );

        // Take single values
        let taken_address = row.take::<Vec<u8>>("address").expect("take address");
        assert_eq!(taken_address, proto_payload, "expected taken proto payload");
        assert!(
            row.is_null("address").expect("is_null address"),
            "address column must be null after take"
        );

        let taken_status = row.take::<i64>("status").expect("take status");
        assert_eq!(taken_status, 3_i64, "expected taken enum status");
        assert!(
            row.is_null("status").expect("is_null status"),
            "status column must be null after take"
        );

        // Take array values
        let taken_address_list = row
            .take::<Vec<Vec<u8>>>("address_list")
            .expect("take address_list");
        assert_eq!(
            taken_address_list,
            vec![proto_payload.to_vec()],
            "expected taken address list"
        );
        assert!(
            row.is_null("address_list").expect("is_null address_list"),
            "address_list column must be null after take"
        );

        let taken_status_list = row
            .take::<Vec<i64>>("status_list")
            .expect("take status_list");
        assert_eq!(
            taken_status_list,
            vec![1_i64, 2_i64],
            "expected taken status list"
        );
        assert!(
            row.is_null("status_list").expect("is_null status_list"),
            "status_list column must be null after take"
        );
    }

    #[test]
    fn row_get_and_take_bytes_and_uuid() {
        let raw_bytes = b"sample binary payload";
        let uuid_string = "123e4567-e89b-12d3-a456-426614174000";
        let expected_uuid = Uuid::parse_str(uuid_string).expect("valid uuid string");

        let mut row = Row {
            values: vec![
                Bytes::from_static(raw_bytes).to_value(),
                expected_uuid.to_value(),
                Value::null(),
                Value::null(),
            ],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec![
                    "col_bytes".to_string(),
                    "col_uuid".to_string(),
                    "col_null_bytes".to_string(),
                    "col_null_uuid".to_string(),
                ]),
                column_types: Arc::new(vec![
                    types::bytes(),
                    types::uuid(),
                    types::bytes(),
                    types::uuid(),
                ]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // row.get
        let bytes_value: Bytes = row.get("col_bytes").expect("get col_bytes as Bytes");
        assert_eq!(
            bytes_value,
            Bytes::from_static(raw_bytes),
            "expected matching Bytes value"
        );

        let uuid_value: Uuid = row.get("col_uuid").expect("get col_uuid as Uuid");
        assert_eq!(uuid_value, expected_uuid, "expected matching Uuid value");

        let optional_bytes: Option<Bytes> = row
            .get("col_null_bytes")
            .expect("get col_null_bytes as Option<Bytes>");
        assert_eq!(optional_bytes, None, "expected None for null Bytes column");

        let optional_uuid: Option<Uuid> = row
            .get("col_null_uuid")
            .expect("get col_null_uuid as Option<Uuid>");
        assert_eq!(optional_uuid, None, "expected None for null Uuid column");

        // row.take
        let taken_bytes: Bytes = row.take("col_bytes").expect("take col_bytes as Bytes");
        assert_eq!(
            taken_bytes,
            Bytes::from_static(raw_bytes),
            "expected matching taken Bytes value"
        );
        assert!(
            row.is_null("col_bytes").expect("is_null"),
            "column col_bytes must be null after take"
        );

        let taken_uuid: Uuid = row.take("col_uuid").expect("take col_uuid as Uuid");
        assert_eq!(
            taken_uuid, expected_uuid,
            "expected matching taken Uuid value"
        );
        assert!(
            row.is_null("col_uuid").expect("is_null"),
            "column col_uuid must be null after take"
        );
    }

    #[test]
    fn row_get_decimal_scientific_notation() {
        let column_names = vec!["col_numeric_sci".to_string()];
        let column_types = vec![types::numeric()];
        let values = vec!["1.5e3".to_string().to_value()];
        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let expected_decimal = Decimal::from_str_exact("1500").expect("valid decimal");
        assert_eq!(
            row.get::<Decimal>(0).expect("get decimal by index"),
            expected_decimal,
            "expected decimal from scientific notation by index"
        );
        assert_eq!(
            row.get::<Decimal>("col_numeric_sci")
                .expect("get decimal by name"),
            expected_decimal,
            "expected decimal from scientific notation by name"
        );
        assert_eq!(
            row.get::<Option<Decimal>>("col_numeric_sci")
                .expect("get optional decimal"),
            Some(expected_decimal),
            "expected optional decimal from scientific notation"
        );
        assert_eq!(
            row.take::<Decimal>("col_numeric_sci")
                .expect("take decimal"),
            expected_decimal,
            "expected take decimal from scientific notation"
        );
        assert!(
            row.is_null("col_numeric_sci").expect("is_null"),
            "column must be null after take"
        );
        assert_eq!(
            row.get::<Option<Decimal>>("col_numeric_sci")
                .expect("get optional decimal after take"),
            None,
            "column must be None after take"
        );
    }

    #[test]
    fn row_into_record() -> Result<()> {
        let row = Row {
            values: vec!["alice".to_string().to_value(), 42_i64.to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["name".to_string(), "age".to_string()]),
                column_types: Arc::new(vec![types::string(), types::int64()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let (name, age): (String, i64) = row.into_record()?;
        assert_eq!(name, "alice", "expected matching name from into_record");
        assert_eq!(age, 42, "expected matching age from into_record");
        Ok(())
    }

    #[test]
    fn row_into_record_turbofish() -> Result<()> {
        let row = Row {
            values: vec!["bob".to_string().to_value(), 30_i64.to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["name".to_string(), "age".to_string()]),
                column_types: Arc::new(vec![types::string(), types::int64()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let record = row.into_record::<(String, i64)>()?;
        assert_eq!(
            record.0, "bob",
            "expected matching name from into_record turbofish"
        );
        assert_eq!(
            record.1, 30,
            "expected matching age from into_record turbofish"
        );
        Ok(())
    }

    #[test]
    fn row_into_record_f32_from_float64() -> Result<()> {
        let row = Row {
            values: vec![
                42.5_f64.to_value(),
                Value::null(),
                vec![1.5_f64, 2.5_f64].to_value(),
            ],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec![
                    "float_col".to_string(),
                    "null_col".to_string(),
                    "array_col".to_string(),
                ]),
                column_types: Arc::new(vec![
                    types::float64(),
                    types::float64(),
                    types::array(types::float64()),
                ]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let (parsed_float, parsed_optional, parsed_vector): (f32, Option<f32>, Vec<f32>) =
            row.into_record()?;
        assert_eq!(
            parsed_float, 42.5_f32,
            "expected matching f32 value from into_record on FLOAT64 column"
        );
        assert_eq!(
            parsed_optional, None,
            "expected None for Option<f32> from NULL FLOAT64"
        );
        assert_eq!(
            parsed_vector,
            vec![1.5_f32, 2.5_f32],
            "expected matching Vec<f32> from ARRAY<FLOAT64>"
        );
        Ok(())
    }

    #[test]
    fn row_into_record_f32_overflow_from_float64() {
        let row = Row {
            values: vec![1e300_f64.to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["float_col".to_string()]),
                column_types: Arc::new(vec![types::float64()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let error = row
            .into_record::<(f32,)>()
            .expect_err("into_record must fail when f32 overflows FLOAT64 range");
        let row_error = RowError::extract(&error).expect("error chain must contain a RowError");
        assert!(
            matches!(row_error, RowError::TypeConversion { column, .. } if column == "float_col"),
            "expected RowError::TypeConversion on column 'float_col', got: {row_error:?}"
        );
        let convert_error =
            ConvertError::extract(&error).expect("error chain must contain ConvertError");
        assert!(
            convert_error.to_string().contains("exceeds f32 range"),
            "expected 'exceeds f32 range' in error, got: {convert_error}"
        );
    }

    #[test]
    fn row_into_record_error() {
        let row = Row {
            values: vec!["not-a-number".to_string().to_value()],
            metadata: ResultSetMetadata {
                column_names: Arc::new(vec!["age".to_string()]),
                column_types: Arc::new(vec![types::string()]),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        let error = row
            .into_record::<(i64,)>()
            .expect_err("into_record must fail when type conversion fails");
        let row_error = RowError::extract(&error).expect("error chain must contain a RowError");
        match row_error {
            RowError::TypeConversion { column, .. } => {
                assert_eq!(column, "age", "expected conversion error on column 'age'");
            }
            other => panic!("expected RowError::TypeConversion, got: {other:?}"),
        }
    }

    #[test]
    fn row_get_string_from_numeric() -> Result<()> {
        let max_spanner_numeric = "99999999999999999999999999999.999999999";
        let pg_extreme_numeric = "12345678901234567890123456789012345678901234567890.123456789";

        let column_names = vec![
            "col_numeric".to_string(),
            "col_pg_numeric_nan".to_string(),
            "col_pg_numeric_extreme".to_string(),
            "col_null_numeric".to_string(),
        ];
        let column_types = vec![
            types::numeric(),
            types::pg_numeric(),
            types::pg_numeric(),
            types::numeric(),
        ];
        let values = vec![
            max_spanner_numeric.to_value(),
            "NaN".to_value(),
            pg_extreme_numeric.to_value(),
            Value::default(),
        ];

        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Borrowed get by name and index
        assert_eq!(
            row.get::<String>("col_numeric")?,
            max_spanner_numeric,
            "expected 38-digit NUMERIC string by name"
        );
        assert_eq!(
            row.get::<String>(0)?,
            max_spanner_numeric,
            "expected 38-digit NUMERIC string by index"
        );

        assert_eq!(
            row.get::<String>("col_pg_numeric_nan")?,
            "NaN",
            "expected PG_NUMERIC NaN by name"
        );
        assert_eq!(
            row.get::<String>(1)?,
            "NaN",
            "expected PG_NUMERIC NaN by index"
        );

        assert_eq!(
            row.get::<String>("col_pg_numeric_extreme")?,
            pg_extreme_numeric,
            "expected extreme PG_NUMERIC by name"
        );
        assert_eq!(
            row.get::<String>(2)?,
            pg_extreme_numeric,
            "expected extreme PG_NUMERIC by index"
        );

        assert_eq!(
            row.get::<Option<String>>("col_null_numeric")?,
            None,
            "expected None for null numeric column by name"
        );
        assert_eq!(
            row.get::<Option<String>>(3)?,
            None,
            "expected None for null numeric column by index"
        );

        // Non-optional get rejects null column
        let null_error = row
            .get::<String>("col_null_numeric")
            .expect_err("non-optional get must fail on null column");
        let row_error = RowError::extract(&null_error).expect("should extract RowError");
        assert!(
            matches!(
                row_error,
                RowError::TypeConversion {
                    column: _,
                    type_code: _,
                    source,
                } if matches!(source, ConvertError::NotNull)
            ),
            "expected RowError::TypeConversion wrapping ConvertError::NotNull, got {row_error:?}"
        );

        // Verify is_null is false before take
        assert!(
            !row.is_null("col_pg_numeric_nan")?,
            "column must not be null before take"
        );
        assert!(
            !row.is_null(1)?,
            "column must not be null before take by index"
        );

        // Owned take by name and index
        let taken_nan = row.take::<String>("col_pg_numeric_nan")?;
        assert_eq!(taken_nan, "NaN", "expected taken NaN string");
        assert!(
            row.is_null("col_pg_numeric_nan")?,
            "column must be null after take"
        );
        assert_eq!(
            row.get::<Option<String>>("col_pg_numeric_nan")?,
            None,
            "column must be None after take"
        );
        Ok(())
    }

    #[test]
    fn row_get_string_from_interval() -> Result<()> {
        let column_names = vec!["col_interval".to_string(), "col_null_interval".to_string()];
        let column_types = vec![types::interval(), types::interval()];
        let values = vec!["P1Y2M3D".to_value(), Value::default()];

        let mut row = Row {
            values,
            metadata: ResultSetMetadata {
                column_names: Arc::new(column_names),
                column_types: Arc::new(column_types),
                undeclared_parameters: Arc::new(BTreeMap::new()),
            },
        };

        // Borrowed get by name and index
        assert_eq!(
            row.get::<String>("col_interval")?,
            "P1Y2M3D",
            "expected INTERVAL string by name"
        );
        assert_eq!(
            row.get::<String>(0)?,
            "P1Y2M3D",
            "expected INTERVAL string by index"
        );

        assert_eq!(
            row.get::<Option<String>>("col_null_interval")?,
            None,
            "expected None for null interval column by name"
        );
        assert_eq!(
            row.get::<Option<String>>(1)?,
            None,
            "expected None for null interval column by index"
        );

        // Non-optional get rejects null interval column
        let null_error = row
            .get::<String>("col_null_interval")
            .expect_err("non-optional get must fail on null interval column");
        let row_error = RowError::extract(&null_error).expect("should extract RowError");
        assert!(
            matches!(
                row_error,
                RowError::TypeConversion {
                    column: _,
                    type_code: _,
                    source,
                } if matches!(source, ConvertError::NotNull)
            ),
            "expected RowError::TypeConversion wrapping ConvertError::NotNull, got {row_error:?}"
        );

        // Verify is_null is false before take
        assert!(
            !row.is_null("col_interval")?,
            "column must not be null before take"
        );
        assert!(
            !row.is_null(0)?,
            "column must not be null before take by index"
        );

        // Owned take by name and index
        let taken_interval = row.take::<String>("col_interval")?;
        assert_eq!(taken_interval, "P1Y2M3D", "expected taken INTERVAL string");
        assert!(
            row.is_null("col_interval")?,
            "column must be null after take"
        );
        assert_eq!(
            row.get::<Option<String>>("col_interval")?,
            None,
            "column must be None after take"
        );
        Ok(())
    }
}
