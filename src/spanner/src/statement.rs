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

use crate::model::DirectedReadOptions;
use crate::model::execute_sql_request::QueryMode;
use crate::model::execute_sql_request::QueryOptions;
use crate::model::request_options::Priority;
use crate::types::Type;
use crate::value::Value;

use google_cloud_gax::backoff_policy::BackoffPolicyArg;
use google_cloud_gax::options::RequestOptions as GaxRequestOptions;
use google_cloud_gax::retry_policy::RetryPolicyArg;
use std::collections::BTreeMap;
use std::time::Duration;

/// A builder for [Statement].
///
/// # Example
/// ```
/// # use google_cloud_spanner::statement::Statement;
/// let stmt = Statement::builder("SELECT * FROM users WHERE id = @id")
///     .add_param("id", &42)
///     .build();
/// ```
#[derive(Clone, Debug)]
pub struct StatementBuilder {
    sql: String,
    params: BTreeMap<String, Value>,
    param_types: BTreeMap<String, Type>,
    request_options: Option<crate::model::RequestOptions>,
    directed_read_options: Option<DirectedReadOptions>,
    query_options: Option<QueryOptions>,
    query_mode: Option<QueryMode>,
    last_statement: bool,
    gax_options: GaxRequestOptions,
}

impl StatementBuilder {
    pub(crate) fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: BTreeMap::new(),
            param_types: BTreeMap::new(),
            request_options: None,
            directed_read_options: None,
            query_options: None,
            query_mode: None,
            last_statement: false,
            gax_options: GaxRequestOptions::default(),
        }
    }

    /// Adds a parameter value to this Statement.
    ///
    /// The parameter value is sent without an explicit type code to Spanner. This allows Spanner
    /// to automatically infer the correct data type from the SQL string of the statement.
    /// It is recommended to use untyped parameter values, unless you explicitly want Spanner to
    /// verify that the type of the parameter value is exactly the same as the type that would
    /// otherwise be inferred from the SQL string.
    pub fn add_param<T: Into<Value>>(mut self, name: impl Into<String>, value: T) -> Self {
        self.params.insert(name.into(), value.into());
        self
    }

    /// Adds a typed parameter value to this Statement.
    ///
    /// The parameter value is sent with an explicit type code to Spanner. The type code must
    /// correspond with the expression in the SQL string that the query parameter is bound to.
    pub fn add_typed_param<T: Into<Value>>(
        mut self,
        name: impl Into<String>,
        value: T,
        param_type: Type,
    ) -> Self {
        let name = name.into();
        self.params.insert(name.clone(), value.into());
        self.param_types.insert(name, param_type);
        self
    }

    /// Sets the request tag to use for this statement.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::statement::Statement;
    /// let statement = Statement::builder("SELECT * FROM users")
    ///     .set_request_tag("my-tag")
    ///     .build();
    /// ```
    ///
    /// See also: [Troubleshooting with tags](https://docs.cloud.google.com/spanner/docs/introspection/troubleshooting-with-tags)
    pub fn set_request_tag(mut self, tag: impl Into<String>) -> Self {
        self.request_options
            .get_or_insert_with(crate::model::RequestOptions::default)
            .request_tag = tag.into();
        self
    }

    /// Sets the RPC priority to use for this statement.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::statement::Statement;
    /// # use google_cloud_spanner::model::request_options::Priority;
    /// let statement = Statement::builder("SELECT * FROM users")
    ///     .set_priority(Priority::Low)
    ///     .build();
    /// ```
    pub fn set_priority(mut self, priority: Priority) -> Self {
        self.request_options
            .get_or_insert_with(crate::model::RequestOptions::default)
            .priority = priority;
        self
    }

    /// Sets the directed read options for this statement.
    ///
    /// ```
    /// # use google_cloud_spanner::statement::Statement;
    /// # use google_cloud_spanner::model::DirectedReadOptions;
    /// let dro = DirectedReadOptions::default();
    /// let stmt = Statement::builder("SELECT * FROM users")
    ///     .set_directed_read_options(dro)
    ///     .build();
    /// ```
    ///
    /// DirectedReadOptions can only be specified for a read-only transaction,
    /// otherwise Spanner returns an INVALID_ARGUMENT error.
    pub fn set_directed_read_options(mut self, options: DirectedReadOptions) -> Self {
        self.directed_read_options = Some(options);
        self
    }

    /// Sets the query options to use for this statement.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::statement::Statement;
    /// # use google_cloud_spanner::model::execute_sql_request::QueryOptions;
    /// let options = QueryOptions::default()
    ///     .set_optimizer_version("latest");
    /// let statement = Statement::builder("SELECT * FROM users")
    ///     .set_query_options(options)
    ///     .build();
    /// ```
    pub fn set_query_options(mut self, options: QueryOptions) -> Self {
        self.query_options = Some(options);
        self
    }

    /// Sets the query mode to use for this statement.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::statement::Statement;
    /// # use google_cloud_spanner::model::execute_sql_request::QueryMode;
    /// let statement = Statement::builder("SELECT * FROM users")
    ///     .set_query_mode(QueryMode::Plan)
    ///     .build();
    /// ```
    pub fn set_query_mode(mut self, mode: QueryMode) -> Self {
        self.query_mode = Some(mode);
        self
    }

    /// Sets the per-attempt timeout for this statement.
    pub fn with_attempt_timeout(mut self, timeout: Duration) -> Self {
        self.gax_options.set_attempt_timeout(timeout);
        self
    }

    /// Sets whether this statement is the last statement in a read/write transaction.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn run_tx(client: Spanner) -> Result<(), google_cloud_spanner::Error> {
    /// let db_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let runner = db_client.read_write_transaction().build();
    ///
    /// let result = runner.run(async |transaction| {
    ///     let statement = Statement::builder("UPDATE MyTable SET MyColumn = 'MyValue' WHERE Id = 1")
    ///         .set_last_statement(true)
    ///         .build();
    ///     transaction.execute_update(statement).await?;
    ///     Ok(42)
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// If true, indicates that this is the last statement in a transaction, which allows
    /// Spanner to optimize execution.
    pub fn set_last_statement(mut self, last_statement: bool) -> Self {
        self.last_statement = last_statement;
        self
    }

    /// Sets the retry policy for this statement.
    pub fn with_retry_policy(mut self, policy: impl Into<RetryPolicyArg>) -> Self {
        self.gax_options.set_retry_policy(policy);
        self
    }

    /// Sets the backoff policy for this statement.
    pub fn with_backoff_policy(mut self, policy: impl Into<BackoffPolicyArg>) -> Self {
        self.gax_options.set_backoff_policy(policy);
        self
    }

    /// Builds and returns the finalized Statement object.
    pub fn build(self) -> Statement {
        Statement {
            sql: self.sql,
            params: self.params,
            param_types: self.param_types,
            request_options: self.request_options,
            directed_read_options: self.directed_read_options,
            query_options: self.query_options,
            query_mode: self.query_mode,
            last_statement: self.last_statement,
            gax_options: self.gax_options,
        }
    }
}

/// A SQL statement for execution on Spanner.
///
/// # Example
/// ```
/// # use google_cloud_spanner::client::Spanner;
/// # use google_cloud_spanner::statement::Statement;
/// # async fn test_doc() -> Result<(), google_cloud_spanner::Error> {
/// let client = Spanner::builder().build().await.unwrap();
/// let db = client.database_client("projects/p/instances/i/databases/d").build().await.unwrap();
///
/// let tx = db.single_use().build();
/// let stmt = Statement::builder("SELECT * FROM users WHERE id = @id")
///     .add_param("id", &42)
///     .build();
/// let mut rs = tx.execute_query(stmt).await?;
///
/// while let Some(row) = rs.next().await {
///     let row = row?;
///     // process row
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Statement {
    pub(crate) sql: String,
    pub(crate) params: BTreeMap<String, Value>,
    pub(crate) param_types: BTreeMap<String, Type>,
    pub(crate) request_options: Option<crate::model::RequestOptions>,
    pub(crate) directed_read_options: Option<DirectedReadOptions>,
    pub(crate) query_options: Option<QueryOptions>,
    pub(crate) query_mode: Option<QueryMode>,
    pub(crate) last_statement: bool,
    pub(crate) gax_options: GaxRequestOptions,
}

impl Statement {
    /// Creates a new statement builder.
    pub fn builder(sql: impl Into<String>) -> StatementBuilder {
        StatementBuilder::new(sql)
    }

    /// Returns the SQL query string of this statement.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub(crate) fn gax_options(&self) -> &GaxRequestOptions {
        &self.gax_options
    }

    /// Sets the query mode to use for this statement.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::statement::Statement;
    /// # use google_cloud_spanner::model::execute_sql_request::QueryMode;
    /// # use google_cloud_spanner::transaction::SingleUseReadOnlyTransaction;
    /// # async fn test_doc(tx: SingleUseReadOnlyTransaction) -> Result<(), google_cloud_spanner::Error> {
    /// let statement = Statement::builder("SELECT * FROM users WHERE id = @id")
    ///     .add_param("id", &42)
    ///     .build();
    /// let mut query_plan = tx.execute_query(statement.clone().set_query_mode(QueryMode::Plan)).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This method consumes the statement and returns a new one with the specified mode.
    pub fn set_query_mode(mut self, mode: QueryMode) -> Self {
        self.query_mode = Some(mode);
        self
    }

    /// Sets whether this statement is the last statement in a read/write transaction.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::Spanner;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn run_tx(client: Spanner) -> Result<(), google_cloud_spanner::Error> {
    /// let db_client = client.database_client("projects/p/instances/i/databases/d").build().await?;
    /// let runner = db_client.read_write_transaction().build();
    ///
    /// let result = runner.run(async |transaction| {
    ///     let statement = Statement::builder("UPDATE MyTable SET MyColumn = 'MyValue' WHERE Id = 1")
    ///         .build()
    ///         .set_last_statement(true);
    ///     transaction.execute_update(statement).await?;
    ///     Ok(42)
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// If true, indicates that this is the last statement in a transaction, which allows
    /// Spanner to optimize execution.
    pub fn set_last_statement(mut self, last_statement: bool) -> Self {
        self.last_statement = last_statement;
        self
    }

    fn into_parts(
        self,
    ) -> (
        String,
        Option<wkt::Struct>,
        std::collections::HashMap<String, crate::model::Type>,
    ) {
        let params: Option<wkt::Struct> = if self.params.is_empty() {
            None
        } else {
            Some(
                self.params
                    .into_iter()
                    .map(|(k, v)| (k, v.into_serde_value()))
                    .collect(),
            )
        };
        let param_types: std::collections::HashMap<String, crate::model::Type> = self
            .param_types
            .into_iter()
            .map(|(k, v)| (k, v.0))
            .collect();
        (self.sql, params, param_types)
    }

    pub(crate) fn into_request(self) -> crate::model::ExecuteSqlRequest {
        let request_options = self.request_options.clone();
        let directed_read_options = self.directed_read_options.clone();
        let query_options = self.query_options.clone();
        let query_mode = self.query_mode.clone();
        let last_statement = self.last_statement;
        let (sql, params, param_types) = self.into_parts();
        crate::model::ExecuteSqlRequest::default()
            .set_sql(sql)
            .set_or_clear_params(params)
            .set_param_types(param_types)
            .set_or_clear_request_options(request_options)
            .set_or_clear_directed_read_options(directed_read_options)
            .set_or_clear_query_options(query_options)
            .set_query_mode(query_mode.unwrap_or_default())
            .set_last_statement(last_statement)
    }

    pub(crate) fn into_batch_statement(self) -> crate::model::execute_batch_dml_request::Statement {
        let (sql, params, param_types) = self.into_parts();
        crate::model::execute_batch_dml_request::Statement::default()
            .set_sql(sql)
            .set_or_clear_params(params)
            .set_param_types(param_types)
    }

    pub(crate) fn into_partition_query_request(self) -> crate::model::PartitionQueryRequest {
        let (sql, params, param_types) = self.into_parts();
        crate::model::PartitionQueryRequest::default()
            .set_sql(sql)
            .set_or_clear_params(params)
            .set_param_types(param_types)
    }
}

impl From<StatementBuilder> for Statement {
    fn from(builder: StatementBuilder) -> Self {
        builder.build()
    }
}

impl From<String> for Statement {
    fn from(sql: String) -> Self {
        Statement::builder(sql).build()
    }
}

impl From<&str> for Statement {
    fn from(sql: &str) -> Self {
        Statement::builder(sql).build()
    }
}

#[cfg(test)]
impl Statement {
    /// Returns a new `Statement` with the given `GaxRequestOptions`.
    pub(crate) fn with_gax_options(mut self, options: GaxRequestOptions) -> Self {
        self.gax_options = options;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TypeCode;
    use crate::to_value::ToValue;
    use crate::types;
    use anyhow::Context;
    use serde_json::Value as JsonValue;

    #[test]
    fn statement_non_finite_float_params() {
        let statement = Statement::builder(
            "SELECT @nan, @inf, @neg_inf, @f32_nan, @f32_inf, @f32_neginf, @f64_array, @f32_array",
        )
        .add_param("nan", f64::NAN)
        .add_param("inf", f64::INFINITY)
        .add_param("neg_inf", f64::NEG_INFINITY)
        .add_param("f32_nan", f32::NAN)
        .add_param("f32_inf", f32::INFINITY)
        .add_param("f32_neginf", f32::NEG_INFINITY)
        .add_param(
            "f64_array",
            vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY],
        )
        .add_param(
            "f32_array",
            vec![f32::NAN, f32::INFINITY, f32::NEG_INFINITY],
        )
        .build();

        let (_, params, _) = statement.into_parts();
        let params = params.expect("params should be present");

        assert_eq!(
            params.get("nan"),
            Some(&JsonValue::String("NaN".to_string())),
            "nan parameter must be serialized as 'NaN'"
        );
        assert_eq!(
            params.get("inf"),
            Some(&JsonValue::String("Infinity".to_string())),
            "inf parameter must be serialized as 'Infinity'"
        );
        assert_eq!(
            params.get("neg_inf"),
            Some(&JsonValue::String("-Infinity".to_string())),
            "neg_inf parameter must be serialized as '-Infinity'"
        );
        assert_eq!(
            params.get("f32_nan"),
            Some(&JsonValue::String("NaN".to_string())),
            "f32_nan parameter must be serialized as 'NaN'"
        );
        assert_eq!(
            params.get("f32_inf"),
            Some(&JsonValue::String("Infinity".to_string())),
            "f32_inf parameter must be serialized as 'Infinity'"
        );
        assert_eq!(
            params.get("f32_neginf"),
            Some(&JsonValue::String("-Infinity".to_string())),
            "f32_neginf parameter must be serialized as '-Infinity'"
        );
        assert_eq!(
            params.get("f64_array"),
            Some(&JsonValue::Array(vec![
                JsonValue::String("NaN".to_string()),
                JsonValue::String("Infinity".to_string()),
                JsonValue::String("-Infinity".to_string()),
            ])),
            "f64_array parameter must serialize elements as strings"
        );
        assert_eq!(
            params.get("f32_array"),
            Some(&JsonValue::Array(vec![
                JsonValue::String("NaN".to_string()),
                JsonValue::String("Infinity".to_string()),
                JsonValue::String("-Infinity".to_string()),
            ])),
            "f32_array parameter must serialize elements as strings"
        );
    }

    #[test]
    fn statement_typed_non_finite_float_params() {
        let statement = Statement::builder("SELECT @nan, @f32_nan, @f64_array, @f32_array")
            .add_typed_param("nan", f64::NAN, types::float64())
            .add_typed_param("f32_nan", f32::NAN, types::float32())
            .add_typed_param(
                "f64_array",
                vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY],
                types::array(types::float64()),
            )
            .add_typed_param(
                "f32_array",
                vec![f32::NAN, f32::INFINITY, f32::NEG_INFINITY],
                types::array(types::float32()),
            )
            .build();

        let (_, params, param_types) = statement.into_parts();
        let params = params.expect("params should be present");

        assert_eq!(
            params.get("nan"),
            Some(&JsonValue::String("NaN".to_string())),
            "typed nan parameter must be serialized as 'NaN'"
        );
        assert_eq!(
            params.get("f32_nan"),
            Some(&JsonValue::String("NaN".to_string())),
            "typed f32_nan parameter must be serialized as 'NaN'"
        );
        assert_eq!(
            params.get("f64_array"),
            Some(&JsonValue::Array(vec![
                JsonValue::String("NaN".to_string()),
                JsonValue::String("Infinity".to_string()),
                JsonValue::String("-Infinity".to_string()),
            ])),
            "typed f64_array parameter elements must be serialized as strings"
        );
        assert_eq!(
            params.get("f32_array"),
            Some(&JsonValue::Array(vec![
                JsonValue::String("NaN".to_string()),
                JsonValue::String("Infinity".to_string()),
                JsonValue::String("-Infinity".to_string()),
            ])),
            "typed f32_array parameter elements must be serialized as strings"
        );

        assert_eq!(
            param_types.get("nan").map(|type_info| &type_info.code),
            Some(&TypeCode::Float64),
            "typed nan parameter must preserve Float64 type code"
        );
        assert_eq!(
            param_types.get("f32_nan").map(|type_info| &type_info.code),
            Some(&TypeCode::Float32),
            "typed f32_nan parameter must preserve Float32 type code"
        );
        assert_eq!(
            param_types
                .get("f64_array")
                .map(|type_info| &type_info.code),
            Some(&TypeCode::Array),
            "typed f64_array parameter must preserve Array type code"
        );
        assert_eq!(
            param_types
                .get("f64_array")
                .and_then(|type_info| type_info.array_element_type.as_ref())
                .map(|element_type| &element_type.code),
            Some(&TypeCode::Float64),
            "typed f64_array parameter element must preserve Float64 type code"
        );
        assert_eq!(
            param_types
                .get("f32_array")
                .map(|type_info| &type_info.code),
            Some(&TypeCode::Array),
            "typed f32_array parameter must preserve Array type code"
        );
        assert_eq!(
            param_types
                .get("f32_array")
                .and_then(|type_info| type_info.array_element_type.as_ref())
                .map(|element_type| &element_type.code),
            Some(&TypeCode::Float32),
            "typed f32_array parameter element must preserve Float32 type code"
        );
    }

    #[test]
    fn test_auto_traits() {
        static_assertions::assert_impl_all!(Statement: Clone, std::fmt::Debug, Send, Sync);
        static_assertions::assert_impl_all!(StatementBuilder: Clone, std::fmt::Debug, Send, Sync);
    }

    #[test]
    fn test_untyped_param() {
        let stmt = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param("age", 21)
            .build();

        assert_eq!(stmt.sql, "SELECT * FROM users WHERE age > @age");
        assert_eq!(stmt.param_types.len(), 0);
        assert_eq!(stmt.params.len(), 1);
        assert_eq!(stmt.request_options, None);

        let val = stmt.params.get("age").expect("age parameter should exist");
        assert_eq!(val.as_str(), Some("21"));
    }

    #[test]
    fn test_param_direct_types() {
        let id_str = "user-123";
        let id_string = String::from("user-456");
        let age_i64 = 42i64;
        let active_bool = true;

        let stmt = Statement::builder(
            "SELECT * FROM users WHERE id = @id AND age = @age AND active = @active",
        )
        .add_param("id", id_str)
        .add_param("id2", id_string)
        .add_param("age", age_i64)
        .add_param("active", active_bool)
        .build();

        assert_eq!(
            stmt.params.get("id").expect("id param").as_str(),
            Some("user-123")
        );
        assert_eq!(
            stmt.params.get("id2").expect("id2 param").as_str(),
            Some("user-456")
        );
        assert_eq!(
            stmt.params.get("age").expect("age param").as_str(),
            Some("42")
        );
        assert_eq!(
            stmt.params.get("active").expect("active param").as_bool(),
            Some(true)
        );
    }

    #[test]
    #[allow(clippy::needless_borrows_for_generic_args)]
    fn test_param_borrowed_types() {
        use crate::types;
        let id_str = "user-123";
        let id_string = String::from("user-456");
        let age_i64 = 42i64;
        let active_bool = true;

        let stmt = Statement::builder(
            "SELECT * FROM users WHERE id = @id AND age = @age AND active = @active",
        )
        .add_param("id", &id_str)
        .add_param("id2", &id_string)
        .add_param("age", &age_i64)
        .add_param("active", &active_bool)
        .add_typed_param("role", &"admin", types::string())
        .build();

        assert_eq!(
            stmt.params.get("id").expect("id param").as_str(),
            Some("user-123")
        );
        assert_eq!(
            stmt.params.get("id2").expect("id2 param").as_str(),
            Some("user-456")
        );
        assert_eq!(
            stmt.params.get("age").expect("age param").as_str(),
            Some("42")
        );
        assert_eq!(
            stmt.params.get("active").expect("active param").as_bool(),
            Some(true)
        );
        assert_eq!(
            stmt.params.get("role").expect("role param").as_str(),
            Some("admin")
        );
    }

    #[test]
    fn test_param_owned_value() {
        let value = 21i32.to_value();
        let stmt = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param("age", value)
            .build();

        assert_eq!(stmt.param_types.len(), 0);
        assert_eq!(stmt.params.len(), 1);
        assert_eq!(
            stmt.params
                .get("age")
                .expect("parameter 'age' should be present")
                .as_str(),
            Some("21")
        );
    }

    #[test]
    fn test_typed_param_owned_value() {
        use crate::types;
        let value = "user-123".to_value();
        let stmt = Statement::builder("SELECT * FROM users WHERE id = @id")
            .add_typed_param("id", value, types::string())
            .build();

        assert_eq!(stmt.param_types.len(), 1);
        assert_eq!(
            stmt.param_types
                .get("id")
                .expect("parameter type for 'id' should be present"),
            &types::string()
        );
        assert_eq!(stmt.params.len(), 1);
        assert_eq!(
            stmt.params
                .get("id")
                .expect("parameter 'id' should be present")
                .as_str(),
            Some("user-123")
        );
    }

    #[test]
    fn test_param_turbofished_ref_none() {
        let stmt_ref_turbofished = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param::<&Option<i64>>("age", &None)
            .build();
        let stmt_owned_none = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param::<Option<i64>>("age", None)
            .build();
        assert_eq!(stmt_ref_turbofished.params, stmt_owned_none.params);
    }

    #[test]
    fn test_param_untyped_null() {
        let stmt_null = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param("age", Value::null())
            .build();
        let stmt_unit_none = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param("age", None::<()>)
            .build();
        let stmt_value_none = Statement::builder("SELECT * FROM users WHERE age > @age")
            .add_param("age", None::<Value>)
            .build();
        assert_eq!(stmt_null.params, stmt_unit_none.params);
        assert_eq!(stmt_null.params, stmt_value_none.params);
    }

    #[test]
    fn test_typed_param() {
        use crate::types;
        let stmt = Statement::builder("SELECT * FROM users WHERE id = @id")
            .add_typed_param("id", "user-123", types::string())
            .build();

        assert_eq!(stmt.param_types.len(), 1);
        assert_eq!(
            stmt.param_types.get("id").expect("param type should exist"),
            &types::string()
        );

        assert_eq!(stmt.params.len(), 1);
        let val = stmt.params.get("id").expect("id parameter should exist");
        assert_eq!(val.as_str(), Some("user-123"));
    }

    #[test]
    fn test_multiple_params() {
        use crate::types;
        let stmt = Statement::builder("SELECT * FROM users WHERE age > @age AND role = @role")
            .add_param("age", 21)
            .add_typed_param("role", "admin", types::string())
            .build();

        assert_eq!(stmt.params.len(), 2);
        assert_eq!(stmt.param_types.len(), 1);
    }

    #[test]
    fn test_from_string_conversions() {
        let stmt_str: Statement = "SELECT 1".into();
        let stmt_string: Statement = "SELECT 1".to_string().into();
        assert_eq!(stmt_str.sql, "SELECT 1");
        assert_eq!(stmt_string.sql, "SELECT 1");
        assert!(stmt_str.params.is_empty());
        assert!(stmt_string.params.is_empty());
        assert!(stmt_str.param_types.is_empty());
        assert!(stmt_string.param_types.is_empty());
        assert!(stmt_str.request_options.is_none());
        assert!(stmt_string.request_options.is_none());
    }

    #[test]
    fn test_from_builder_conversion() {
        use crate::types;
        let builder = Statement::builder("SELECT * FROM users WHERE age > @age AND role = @role")
            .add_param("age", 21)
            .add_typed_param("role", "admin", types::string());

        let stmt: Statement = builder.into();
        assert_eq!(
            stmt.sql,
            "SELECT * FROM users WHERE age > @age AND role = @role"
        );
        assert_eq!(stmt.params.len(), 2);
        assert_eq!(stmt.param_types.len(), 1);
    }

    #[test]
    fn test_into_request() {
        use crate::types;
        let stmt = Statement::builder("SELECT * FROM users WHERE age > @age AND role = @role")
            .add_param("age", 21)
            .add_typed_param("role", "admin", types::string())
            .build();

        let req = stmt.into_request();

        let params = req
            .params
            .expect("ExecuteSqlRequest parameters should be set after into_request conversion");
        assert_eq!(params.len(), 2);
        assert!(params.contains_key("age"));
        assert!(params.contains_key("role"));

        let param_types = req.param_types;
        assert_eq!(param_types.len(), 1);
        assert!(param_types.contains_key("role"));
    }

    #[test]
    fn with_request_tag() {
        let stmt = Statement::builder("SELECT * FROM users")
            .set_request_tag("tag1")
            .build();
        assert_eq!(
            stmt.request_options
                .expect("request options missing")
                .request_tag,
            "tag1"
        );
    }

    #[test]
    fn with_priority() {
        let stmt = Statement::builder("SELECT * FROM users")
            .set_priority(Priority::High)
            .build();
        assert_eq!(
            stmt.request_options
                .expect("request options missing")
                .priority,
            Priority::High
        );
    }

    #[test]
    fn with_directed_read_options() {
        let dro = DirectedReadOptions::default();
        let stmt = Statement::builder("SELECT * FROM users")
            .set_directed_read_options(dro.clone())
            .build();
        assert_eq!(stmt.directed_read_options, Some(dro));
    }

    #[test]
    fn with_query_options() -> anyhow::Result<()> {
        let query_options = QueryOptions::default().set_optimizer_version("1");
        let stmt = Statement::builder("SELECT * FROM users")
            .set_query_options(query_options.clone())
            .build();
        assert_eq!(
            stmt.query_options
                .as_ref()
                .context("query options missing")?
                .optimizer_version,
            "1"
        );

        let req = stmt.into_request();
        assert_eq!(
            req.query_options
                .context("query options missing in request")?
                .optimizer_version,
            "1"
        );
        Ok(())
    }

    #[test]
    fn with_query_mode() -> anyhow::Result<()> {
        let stmt = Statement::builder("SELECT * FROM users")
            .set_query_mode(QueryMode::Plan)
            .build();
        assert_eq!(stmt.query_mode, Some(QueryMode::Plan));

        let req = stmt.into_request();
        assert_eq!(req.query_mode, QueryMode::Plan);
        Ok(())
    }

    #[test]
    fn statement_with_query_mode() -> anyhow::Result<()> {
        let stmt = Statement::builder("SELECT * FROM users").build();
        assert_eq!(stmt.query_mode, None);

        let stmt = stmt.set_query_mode(QueryMode::Profile);
        assert_eq!(stmt.query_mode, Some(QueryMode::Profile));

        let req = stmt.into_request();
        assert_eq!(req.query_mode, QueryMode::Profile);
        Ok(())
    }

    #[test]
    fn with_gax_options() -> anyhow::Result<()> {
        use google_cloud_gax::exponential_backoff::ExponentialBackoff;
        use google_cloud_gax::retry_policy::NeverRetry;
        use std::time::Duration;

        let stmt = Statement::builder("SELECT * FROM users")
            .with_attempt_timeout(Duration::from_secs(10))
            .with_retry_policy(NeverRetry)
            .with_backoff_policy(ExponentialBackoff::default())
            .build();

        assert_eq!(
            stmt.gax_options.attempt_timeout(),
            &Some(Duration::from_secs(10))
        );
        assert!(stmt.gax_options.retry_policy().is_some());
        assert!(stmt.gax_options.backoff_policy().is_some());

        Ok(())
    }

    #[test]
    fn set_last_statement() -> anyhow::Result<()> {
        let stmt = Statement::builder("SELECT * FROM users").build();
        assert!(!stmt.last_statement);

        let req = stmt.into_request();
        assert!(!req.last_statement);

        let stmt = Statement::builder("SELECT * FROM users")
            .set_last_statement(true)
            .build();
        assert!(stmt.last_statement);

        let req = stmt.into_request();
        assert!(req.last_statement);

        let stmt = Statement::builder("SELECT * FROM users")
            .build()
            .set_last_statement(true);
        assert!(stmt.last_statement);

        let req = stmt.into_request();
        assert!(req.last_statement);

        Ok(())
    }

    #[test]
    fn typed_proto_and_proto_enum_params() -> anyhow::Result<()> {
        let address_payload = b"test-shipping-address";
        let statement = Statement::builder(
            "SELECT * FROM Orders WHERE Address = @addr AND Status = @status AND History = @history AND NullAddress = @null_address AND NullStatus = @null_status",
        )
        .add_typed_param(
            "addr",
            address_payload.to_vec(),
            types::proto("examples.shipping.Address"),
        )
        .add_typed_param(
            "status",
            2_i64,
            types::proto_enum("examples.shipping.OrderStatus"),
        )
        .add_typed_param(
            "history",
            vec![address_payload.to_vec()],
            types::array(types::proto("examples.shipping.Address")),
        )
        .add_typed_param(
            "status_history",
            vec![1_i64, 2_i64],
            types::array(types::proto_enum("examples.shipping.OrderStatus")),
        )
        .add_typed_param(
            "null_address",
            Option::<Vec<u8>>::None,
            types::proto("examples.shipping.Address"),
        )
        .add_typed_param(
            "null_status",
            Option::<i64>::None,
            types::proto_enum("examples.shipping.OrderStatus"),
        )
        .build();

        let request = statement.into_request();
        let param_types = request.param_types;
        let params = request.params.expect("request params must be present");

        assert_eq!(
            params.get("null_address"),
            Some(&JsonValue::Null),
            "expected null JSON value for null_address parameter"
        );
        assert_eq!(
            params.get("null_status"),
            Some(&JsonValue::Null),
            "expected null JSON value for null_status parameter"
        );

        let addr_type = param_types
            .get("addr")
            .expect("param_types must contain addr");
        assert_eq!(
            addr_type.code,
            TypeCode::Proto,
            "expected TypeCode::Proto for addr param"
        );
        assert_eq!(
            addr_type.proto_type_fqn, "examples.shipping.Address",
            "expected proto_type_fqn on addr param"
        );

        let status_type = param_types
            .get("status")
            .expect("param_types must contain status");
        assert_eq!(
            status_type.code,
            TypeCode::Enum,
            "expected TypeCode::Enum for status param"
        );
        assert_eq!(
            status_type.proto_type_fqn, "examples.shipping.OrderStatus",
            "expected proto_type_fqn on status param"
        );

        let null_addr_type = param_types
            .get("null_address")
            .expect("param_types must contain null_address");
        assert_eq!(
            null_addr_type.code,
            TypeCode::Proto,
            "expected TypeCode::Proto for null_address param"
        );
        assert_eq!(
            null_addr_type.proto_type_fqn, "examples.shipping.Address",
            "expected proto_type_fqn on null_address param"
        );

        let null_status_type = param_types
            .get("null_status")
            .expect("param_types must contain null_status");
        assert_eq!(
            null_status_type.code,
            TypeCode::Enum,
            "expected TypeCode::Enum for null_status param"
        );
        assert_eq!(
            null_status_type.proto_type_fqn, "examples.shipping.OrderStatus",
            "expected proto_type_fqn on null_status param"
        );

        let history_type = param_types
            .get("history")
            .expect("param_types must contain history");
        assert_eq!(
            history_type.code,
            TypeCode::Array,
            "expected TypeCode::Array for history param"
        );
        let element_type = history_type
            .array_element_type
            .as_ref()
            .expect("array param must have element type");
        assert_eq!(
            element_type.code,
            TypeCode::Proto,
            "expected element TypeCode::Proto for history param"
        );
        assert_eq!(
            element_type.proto_type_fqn, "examples.shipping.Address",
            "expected element proto_type_fqn on history param"
        );

        let status_history_type = param_types
            .get("status_history")
            .expect("param_types must contain status_history");
        assert_eq!(
            status_history_type.code,
            TypeCode::Array,
            "expected TypeCode::Array for status_history param"
        );
        let status_element_type = status_history_type
            .array_element_type
            .as_ref()
            .expect("array param must have element type");
        assert_eq!(
            status_element_type.code,
            TypeCode::Enum,
            "expected element TypeCode::Enum for status_history param"
        );
        assert_eq!(
            status_element_type.proto_type_fqn, "examples.shipping.OrderStatus",
            "expected element proto_type_fqn on status_history param"
        );

        Ok(())
    }
}
