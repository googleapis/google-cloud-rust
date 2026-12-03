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

//! Encodes JSON arrays for `REPEATED` columns into [`prost_reflect::Value::List`].

use super::value::ValueEncoder;
use super::{Column, JsonVisitor, deserialize_json};
use prost_reflect::Value;
use serde::de::{self, DeserializeSeed, Deserializer, SeqAccess};

/// Encodes a JSON array (or `null`) for a `REPEATED` [`Column`] into a
/// [`Value::List`].
///
/// Follows BigQuery `ARRAY` semantics:
/// - Both `null` and `[]` return `Ok(None)` so the proto field stays unset
///   (zero wire bytes, which BigQuery stores as an empty array).
/// - `null` elements inside an array are rejected because BigQuery `ARRAY`s
///   cannot contain `NULL`.
///
/// Elements are delegated to [`ValueEncoder`], so `[]` and `null` return
/// `Ok(None)` without validating the column's element type.
#[derive(Debug)]
pub(super) struct RepeatedEncoder<'a>(&'a Column);

impl<'a> RepeatedEncoder<'a> {
    pub(super) fn new(column: &'a Column) -> Self {
        debug_assert!(
            column.proto.is_list(),
            "RepeatedEncoder requires a REPEATED column"
        );
        Self(column)
    }
}

impl<'de> DeserializeSeed<'de> for RepeatedEncoder<'_> {
    type Value = Option<Value>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserialize_json(deserializer, self)
    }
}

impl<'de> JsonVisitor<'de> for RepeatedEncoder<'_> {
    type Value = Option<Value>;

    fn unexpected<E: de::Error>(self) -> E {
        de::Error::custom(format!(
            "invalid value for field '{}': expected ARRAY<{}>",
            self.0.proto.name(),
            self.0.sql_type_name()
        ))
    }

    fn visit_null<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::new();
        while let Some(element) = seq.next_element_seed(ValueEncoder(self.0))? {
            match element {
                Some(value) => values.push(value),
                None => {
                    return Err(de::Error::custom(format!(
                        "invalid value for field '{}': ARRAY<{}> cannot contain null",
                        self.0.proto.name(),
                        self.0.sql_type_name()
                    )));
                }
            }
        }
        if values.is_empty() {
            Ok(None)
        } else {
            Ok(Some(Value::List(values)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::ColumnMap;
    use super::*;
    use crate::model::table_field_schema::{Mode, Type};
    use crate::model::{TableFieldSchema, TableSchema};
    use crate::write::schema::{build_message_descriptor, table_schema_to_descriptor};
    use anyhow::Context;
    use test_case::test_case;

    fn encode(
        r#type: Type,
        json: &str,
    ) -> anyhow::Result<Result<Option<Value>, serde_json::Error>> {
        let schema = TableSchema::new().set_fields([TableFieldSchema::new()
            .set_name("col")
            .set_type(r#type)
            .set_mode(Mode::Repeated)]);
        let proto = table_schema_to_descriptor(&schema)?;
        let root = build_message_descriptor(proto)?;
        let map = ColumnMap::new(&root, &schema.fields);
        let col = map.get("col").context("column present")?;
        let mut de = serde_json::Deserializer::from_str(json);
        Ok(RepeatedEncoder::new(col)
            .deserialize(&mut de)
            .and_then(|v| de.end().map(|()| v)))
    }

    #[test]
    fn encodes_arrays_and_empty_forms() -> anyhow::Result<()> {
        for (r#type, json, want) in [
            (
                Type::Int64,
                r#"[1, "2", -3]"#,
                Some(vec![Value::I64(1), Value::I64(2), Value::I64(-3)]),
            ),
            (
                Type::String,
                r#"["a", 42, true]"#,
                Some(vec![
                    Value::String("a".into()),
                    Value::String("42".into()),
                    Value::String("true".into()),
                ]),
            ),
            (Type::Int64, "[]", None),
            (Type::Int64, "null", None),
        ] {
            assert_eq!(encode(r#type, json)??, want.map(Value::List), "{json}");
        }
        Ok(())
    }

    // Null elements.
    #[test_case(
        Type::Double,
        "[1.5, null]",
        "invalid value for field 'col': ARRAY<FLOAT64> cannot contain null"
    )]
    #[test_case(
        Type::String,
        r#"["a", null]"#,
        "invalid value for field 'col': ARRAY<STRING> cannot contain null"
    )]
    // Non-array values.
    #[test_case(
        Type::Double,
        "123.45",
        "invalid value for field 'col': expected ARRAY<FLOAT64>"
    )]
    #[test_case(
        Type::Int64,
        r#"{"k": "secret_pii"}"#,
        "invalid value for field 'col': expected ARRAY<INT64>"
    )]
    // Element errors propagated from ValueEncoder.
    #[test_case(Type::Int64, "[[1]]", "invalid value for field 'col': expected INT64")]
    #[test_case(
        Type::String,
        r#"["a", {"k": "secret_pii"}]"#,
        "invalid value for field 'col': expected STRING"
    )]
    #[test_case(
        Type::Timestamp,
        r#"["2026-01-01"]"#,
        "unsupported type 'TIMESTAMP' for field 'col'"
    )]
    fn rejects_invalid_values(r#type: Type, json: &str, want: &str) -> anyhow::Result<()> {
        let err = encode(r#type, json)?.expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        let want = if err.line() == 0 {
            want.to_owned()
        } else {
            format!("{want} at line {} column {}", err.line(), err.column())
        };
        assert_eq!(err.to_string(), want, "{json}");
        Ok(())
    }

    #[test_case(Type::String, r#"["secret_pii","#)]
    #[test_case(Type::String, r#"["a", ["secret_pii","#)]
    #[test_case(Type::Int64, r#"[1, ["secret_pii","#)]
    fn rejects_malformed_json(r#type: Type, json: &str) -> anyhow::Result<()> {
        let err = encode(r#type, json)?.expect_err(json);
        assert!(!err.is_data(), "{json}: {err}");
        assert!(!err.to_string().contains("secret_pii"), "{json}: {err}");
        Ok(())
    }
}
