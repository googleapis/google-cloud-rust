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

//! Encodes JSON rows into [`ProtoRows`][crate::model::ProtoRows].
//!
//! [`BatchEncoder`][batch::BatchEncoder] encodes a batch of rows,
//! [`RowEncoder`][row::RowEncoder] decodes one JSON object using [`ColumnMap`],
//! [`RepeatedEncoder`][repeated::RepeatedEncoder] decodes `REPEATED` arrays,
//! and [`ValueEncoder`][value::ValueEncoder] converts individual column values.

mod batch;
mod repeated;
mod row;
mod timestamp;
mod value;

use crate::model::TableFieldSchema;
use crate::model::table_field_schema::Type;
use prost_reflect::{FieldDescriptor, MessageDescriptor};
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use std::collections::HashMap;
use std::fmt;

/// Pairs a column's protobuf [`FieldDescriptor`] with its BigQuery SQL [`Type`].
#[derive(Debug)]
struct Column {
    proto: FieldDescriptor,
    r#type: Type,
}

impl Column {
    /// Returns the BigQuery SQL name of this column's type for error messages
    /// (the element type inside `ARRAY<...>` for `REPEATED` columns).
    fn sql_type_name(&self) -> &str {
        match self.r#type {
            // The Storage Write proto enum calls SQL `FLOAT64` `DOUBLE`.
            Type::Double => "FLOAT64",
            _ => self.r#type.name().unwrap_or("UNKNOWN"),
        }
    }
}

/// Case-insensitive lookup map from JSON object keys to BigQuery columns.
///
/// Stores each [`Column`] once in `columns`, with `by_exact` handling keys that
/// match the table schema's exact casing and `by_lower` handling case-insensitive
/// fallback lookups.
#[derive(Debug)]
struct ColumnMap {
    columns: Vec<Column>,
    by_exact: HashMap<String, usize>,
    by_lower: HashMap<String, usize>,
}

impl ColumnMap {
    /// Builds a [`ColumnMap`] from a record `descriptor` and its validated `fields`.
    fn new(descriptor: &MessageDescriptor, fields: &[TableFieldSchema]) -> Self {
        let mut columns = Vec::with_capacity(fields.len());
        let mut by_exact = HashMap::with_capacity(fields.len());
        let mut by_lower = HashMap::with_capacity(fields.len());
        for (index, field) in fields.iter().enumerate() {
            let proto = descriptor
                .get_field_by_name(&field.name)
                .expect("descriptor built from schema contains every field");
            by_exact.insert(field.name.clone(), index);
            by_lower.insert(field.name.to_ascii_lowercase(), index);
            columns.push(Column {
                proto,
                r#type: field.r#type.clone(),
            });
        }
        Self {
            columns,
            by_exact,
            by_lower,
        }
    }

    /// Looks up a column by JSON object key, checking exact schema casing first
    /// and falling back to ASCII-lowercased matching.
    fn get(&self, key: &str) -> Option<&Column> {
        let &index = self.by_exact.get(key).or_else(|| {
            if key.bytes().any(|b| b.is_ascii_uppercase()) {
                self.by_lower.get(&key.to_ascii_lowercase())
            } else {
                self.by_lower.get(key)
            }
        })?;
        self.columns.get(index)
    }
}

/// Safe `serde_json` token visitor that never quotes customer values on type
/// mismatches and drains rejected containers so malformed JSON still surfaces
/// as a syntax/EOF error.
trait JsonVisitor<'de>: Sized {
    type Value;

    /// Error returned when a JSON token kind is not accepted by this visitor.
    fn unexpected<E: de::Error>(self) -> E;

    fn visit_null<E: de::Error>(self) -> Result<Self::Value, E> {
        Err(self.unexpected())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Err(self.unexpected())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Err(self.unexpected())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Err(self.unexpected())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Err(self.unexpected())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Err(self.unexpected())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Err(self.unexpected())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map
            .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
            .is_some()
        {}
        Err(self.unexpected())
    }
}

/// Deserializes a JSON value with [`JsonVisitor`], overriding every
/// `serde_json::Deserializer::deserialize_any` callback so `serde`'s default
/// error messages never quote customer input values.
fn deserialize_json<'de, D, V>(deserializer: D, visitor: V) -> Result<V::Value, D::Error>
where
    D: Deserializer<'de>,
    V: JsonVisitor<'de>,
{
    struct Adapter<V>(V);

    impl<'de, V: JsonVisitor<'de>> Visitor<'de> for Adapter<V> {
        type Value = V::Value;

        // Unreachable for `serde_json::Deserializer::deserialize_any` because
        // every callback is overridden below.
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON value")
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            self.0.visit_null()
        }

        fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
            self.0.visit_bool(v)
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            self.0.visit_i64(v)
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            self.0.visit_u64(v)
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            self.0.visit_f64(v)
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            self.0.visit_str(v)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            self.0.visit_seq(seq)
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            self.0.visit_map(map)
        }
    }

    deserializer.deserialize_any(Adapter(visitor))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TableSchema;
    use crate::write::schema::{build_message_descriptor, table_schema_to_descriptor};
    use prost_reflect::Kind;
    use static_assertions::assert_impl_all;

    assert_impl_all!(ColumnMap: std::fmt::Debug, Send, Sync);

    #[test]
    fn column_map_matches_keys_ignoring_ascii_case() {
        let col =
            |name: &str, r#type: Type| TableFieldSchema::new().set_name(name).set_type(r#type);
        let schema = TableSchema::new().set_fields([
            col("user_id", Type::String),
            col("UserId", Type::Int64),
            col("CreatedAt", Type::Timestamp),
        ]);
        let proto = table_schema_to_descriptor(&schema).expect("valid schema");
        let root = build_message_descriptor(proto).expect("valid descriptor");
        let map = ColumnMap::new(&root, &schema.fields);

        let want_user_id = (1, "user_id", Kind::String, &Type::String);
        let want_userid = (2, "UserId", Kind::Int64, &Type::Int64);
        let want_created_at = (3, "CreatedAt", Kind::Int64, &Type::Timestamp);
        for (key, want) in [
            ("user_id", &want_user_id),
            ("USER_ID", &want_user_id),
            ("userid", &want_userid),
            ("UserId", &want_userid),
            ("USERID", &want_userid),
            ("createdat", &want_created_at),
            ("createdAt", &want_created_at),
            ("CREATEDAT", &want_created_at),
        ] {
            let c = map.get(key).expect(key);
            assert_eq!(
                &(c.proto.number(), c.proto.name(), c.proto.kind(), &c.r#type),
                want
            );
        }

        for key in ["", "missing", "CAFÉ", "user_\u{0130}d", "\u{212A}"] {
            assert!(map.get(key).is_none(), "unexpected match for {key:?}");
        }
    }

    #[test]
    fn empty_schema() {
        let proto = table_schema_to_descriptor(&TableSchema::new()).expect("empty schema");
        let root = build_message_descriptor(proto).expect("valid descriptor");
        let map = ColumnMap::new(&root, &[]);
        assert!(map.get("").is_none());
        assert!(map.get("id").is_none());
    }

    #[test]
    fn json_visitor_rejects_tokens_without_leaking_values() {
        struct RejectAll;

        impl<'de> JsonVisitor<'de> for RejectAll {
            type Value = ();

            fn unexpected<E: de::Error>(self) -> E {
                de::Error::custom("rejected")
            }
        }

        for json in [
            "null",
            "true",
            "false",
            "12345",
            "-12345",
            "123.45",
            r#""secret_pii""#,
            r#"["secret_pii"]"#,
            r#"{"k": "secret_pii"}"#,
        ] {
            let mut de = serde_json::Deserializer::from_str(json);
            let err = deserialize_json(&mut de, RejectAll).expect_err(json);
            assert!(err.is_data(), "{json}: {err}");
            let msg = err.to_string();
            assert!(msg.starts_with("rejected"), "{json}: {msg}");
            for forbidden in ["secret_pii", "12345", "123.45", "true", "false"] {
                assert!(!msg.contains(forbidden), "{json}: {msg}");
            }
        }

        for bad_json in [r#"["secret_pii","#, r#"{"secret_pii": [1,"#] {
            let mut de = serde_json::Deserializer::from_str(bad_json);
            let err = deserialize_json(&mut de, RejectAll).expect_err(bad_json);
            assert!(!err.is_data(), "{bad_json}: {err}");
            assert!(!err.to_string().contains("secret_pii"), "{bad_json}: {err}");
        }
    }
}
