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

#[cfg(google_cloud_unstable_bigquery_json_write)]
pub(super) use batch::BatchEncoder;

use crate::model::TableFieldSchema;
use crate::model::table_field_schema::Type;
use prost_reflect::{FieldDescriptor, MessageDescriptor};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

/// Schema metadata for a column or nested `STRUCT`/`RANGE` field.
#[derive(Debug)]
struct Column {
    /// Dotted BigQuery path used in error messages (for example, `"user.address.city"`).
    path: String,
    proto: FieldDescriptor,
    r#type: Type,
    /// Nested fields for `STRUCT` and `RANGE` columns (`None` for other types).
    /// Boxed so other columns stay small instead of reserving space for a
    /// [`ColumnMap`].
    fields: Option<Box<ColumnMap>>,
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

    /// Formats a value-mismatch error without quoting customer input values.
    fn invalid_value<E: de::Error>(&self) -> E {
        de::Error::custom(format!(
            "invalid value for field '{}': expected {}",
            self.path,
            self.sql_type_name()
        ))
    }
}

/// Case-insensitive lookup map from JSON object keys to BigQuery columns for a
/// row, nested `STRUCT`, or `RANGE`.
///
/// Stores each [`Column`] once in `columns`, with `by_exact` handling keys that
/// match the table schema's exact casing and `by_lower` handling case-insensitive
/// fallback lookups.
#[derive(Debug)]
struct ColumnMap {
    /// Protobuf message descriptor for constructing rows, nested `STRUCT`s,
    /// or `RANGE`s.
    descriptor: MessageDescriptor,
    columns: Vec<Column>,
    by_exact: HashMap<String, usize>,
    by_lower: HashMap<String, usize>,
}

impl ColumnMap {
    /// Builds a [`ColumnMap`] from a validated schema's `fields` and the
    /// protobuf `descriptor` generated from them.
    fn new(descriptor: MessageDescriptor, fields: &[TableFieldSchema]) -> Self {
        Self::with_prefix(descriptor, fields, None)
    }

    fn with_prefix(
        descriptor: MessageDescriptor,
        fields: &[TableFieldSchema],
        prefix: Option<&str>,
    ) -> Self {
        let mut columns = Vec::with_capacity(fields.len());
        let mut by_exact = HashMap::with_capacity(fields.len());
        let mut by_lower = HashMap::with_capacity(fields.len());
        for (index, field) in fields.iter().enumerate() {
            let proto = descriptor
                .get_field_by_name(&field.name)
                .expect("descriptor built from schema contains every field");
            let path = match prefix {
                None => field.name.clone(),
                Some(prefix) => format!("{prefix}.{}", field.name),
            };
            let nested = match field.r#type {
                Type::Struct => Some(Self::nested(&proto, &field.fields, &path)),
                Type::Range => {
                    // `TableFieldSchema` leaves `fields` empty for `RANGE`;
                    // match the descriptor's `start` and `end` bounds.
                    let element_type = &field
                        .range_element_type
                        .as_ref()
                        .expect("validated RANGE field has a range_element_type")
                        .r#type;
                    let bounds = ["start", "end"].map(|name| {
                        TableFieldSchema::new()
                            .set_name(name)
                            .set_type(element_type.clone())
                    });
                    Some(Self::nested(&proto, &bounds, &path))
                }
                _ => None,
            };
            by_exact.insert(field.name.clone(), index);
            by_lower.insert(field.name.to_ascii_lowercase(), index);
            columns.push(Column {
                path,
                proto,
                r#type: field.r#type.clone(),
                fields: nested,
            });
        }
        Self {
            descriptor,
            columns,
            by_exact,
            by_lower,
        }
    }

    fn nested(proto: &FieldDescriptor, fields: &[TableFieldSchema], path: &str) -> Box<Self> {
        let descriptor = proto
            .kind()
            .as_message()
            .expect("message field built from schema has a message descriptor")
            .clone();
        Box::new(Self::with_prefix(descriptor, fields, Some(path)))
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

    /// `first_key` has already been read from `map` by [`deserialize_json`]
    /// (`None` for `{}`). When `Some`, call `map.next_value()` for its value
    /// before calling `map.next_key()` again.
    fn visit_map<A: MapAccess<'de>>(
        self,
        first_key: Option<Cow<'de, str>>,
        mut map: A,
    ) -> Result<Self::Value, A::Error> {
        if first_key.is_some() {
            map.next_value::<de::IgnoredAny>()?;
            while map
                .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
                .is_some()
            {}
        }
        Err(self.unexpected())
    }
}

/// Deserializes a JSON value with [`JsonVisitor`].
///
/// Overrides every `serde_json::Deserializer::deserialize_any` callback so
/// errors never quote customer values. Also unwraps `serde_json`'s
/// `arbitrary_precision` number maps into [`JsonVisitor::visit_f64`]
/// (rejecting overflowing numbers with [`JsonVisitor::unexpected`]).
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

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            match map.next_key::<FirstKey<'de>>()? {
                None => self.0.visit_map(None, map),
                Some(FirstKey::Field(key)) => self.0.visit_map(Some(key), map),
                Some(FirstKey::ArbitraryPrecisionNumber) => {
                    let raw: String = map.next_value()?;
                    match raw.parse::<f64>() {
                        Ok(v) if v.is_finite() => self.0.visit_f64(v),
                        _ => Err(self.0.unexpected()),
                    }
                }
            }
        }
    }

    deserializer.deserialize_any(Adapter(visitor))
}

/// Borrows unescaped JSON object keys from the input slice and allocates only
/// when `serde_json` unescapes escape sequences.
#[derive(serde::Deserialize)]
#[serde(transparent)]
struct ObjectKey<'a>(#[serde(borrow)] Cow<'a, str>);

/// Distinguishes a real JSON object from a `serde_json/arbitrary_precision`
/// number map (`{"$serde_json::private::Number": "..."}`) on its first key.
enum FirstKey<'de> {
    ArbitraryPrecisionNumber,
    Field(Cow<'de, str>),
}

impl<'de> Deserialize<'de> for FirstKey<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // `serde_json` supports newtype map keys (like `struct Key(String)`),
        // so real JSON keys call `visit_newtype_struct`. Its synthetic
        // `arbitrary_precision` number key does not, so it falls through to
        // `visit_str` with `"$serde_json::private::Number"`.
        //
        // This ensures a real object `{"$serde_json::private::Number": ...}`
        // is still treated as `Field`, not as a number.
        deserializer.deserialize_newtype_struct("FirstKey", FirstKeyVisitor)
    }
}

struct FirstKeyVisitor;

impl<'de> Visitor<'de> for FirstKeyVisitor {
    type Value = FirstKey<'de>;

    // Unreachable for `serde_json::Deserializer` map keys.
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object key")
    }

    // Real JSON object keys land here and are borrowed via `ObjectKey`.
    fn visit_newtype_struct<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        let ObjectKey(key) = ObjectKey::deserialize(deserializer)?;
        Ok(FirstKey::Field(key))
    }

    // `arbitrary_precision` number keys land here (plus keys from any other
    // deserializer that forwards `deserialize_newtype_struct`).
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        if v == "$serde_json::private::Number" {
            return Ok(FirstKey::ArbitraryPrecisionNumber);
        }
        Ok(FirstKey::Field(Cow::Owned(v.to_owned())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TableSchema;
    use crate::model::table_field_schema::{FieldElementType, Mode};
    use crate::write::schema::{build_message_descriptor, table_schema_to_descriptor};
    use anyhow::Context;
    use prost_reflect::Kind;
    use static_assertions::assert_impl_all;
    use test_case::test_case;

    assert_impl_all!(ColumnMap: std::fmt::Debug, Send, Sync);

    fn col(name: &str, r#type: Type) -> TableFieldSchema {
        TableFieldSchema::new().set_name(name).set_type(r#type)
    }

    struct RejectAll;

    impl<'de> JsonVisitor<'de> for RejectAll {
        type Value = ();

        fn unexpected<E: de::Error>(self) -> E {
            de::Error::custom("rejected")
        }
    }

    #[test]
    fn column_map_matches_keys_ignoring_ascii_case() {
        let schema = TableSchema::new().set_fields([
            col("user_id", Type::String),
            col("UserId", Type::Int64),
            col("CreatedAt", Type::Timestamp),
        ]);
        let proto = table_schema_to_descriptor(&schema).expect("valid schema");
        let root = build_message_descriptor(proto).expect("valid descriptor");
        let map = ColumnMap::new(root, &schema.fields);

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
            assert_eq!(c.path, c.proto.name());
            assert!(c.fields.is_none());
        }

        for key in ["", "missing", "CAFÉ", "user_\u{0130}d", "\u{212A}"] {
            assert!(map.get(key).is_none(), "unexpected match for {key:?}");
        }
    }

    #[test]
    fn column_map_builds_nested_paths() -> anyhow::Result<()> {
        let schema = TableSchema::new().set_fields([
            col("User", Type::Struct).set_fields([
                col("Address", Type::Struct).set_fields([col("City", Type::String)]),
                col("Window", Type::Range)
                    .set_range_element_type(FieldElementType::new().set_type(Type::Date)),
            ]),
            col("Items", Type::Struct)
                .set_mode(Mode::Repeated)
                .set_fields([col("Id", Type::Int64)]),
            col("Raw", Type::Struct).set_fields([col("V", Type::Int64)]),
            col("Ts", Type::Struct).set_fields([col("V", Type::Timestamp)]),
        ]);
        let proto = table_schema_to_descriptor(&schema)?;
        let root = build_message_descriptor(proto)?;
        let map = ColumnMap::new(root, &schema.fields);

        let user = map.get("user").context("User")?;
        let user_fields = user.fields.as_deref().context("User fields")?;
        assert_eq!(user.path, "User");
        assert_eq!(
            user.proto.kind().as_message(),
            Some(&user_fields.descriptor)
        );
        assert!(user_fields.get("Items").is_none());

        let city = user_fields
            .get("address")
            .and_then(|c| c.fields.as_deref())
            .and_then(|m| m.get("CITY"))
            .context("User.Address.City")?;
        assert_eq!(city.path, "User.Address.City");
        assert!(city.fields.is_none());

        let window = user_fields.get("window").context("User.Window")?;
        let window_fields = window.fields.as_deref().context("User.Window fields")?;
        assert_eq!(window.path, "User.Window");
        assert_eq!(
            window.proto.kind().as_message(),
            Some(&window_fields.descriptor)
        );
        assert_eq!(window_fields.columns.len(), 2);
        let start = window_fields.get("START").context("User.Window.start")?;
        let end = window_fields.get("end").context("User.Window.end")?;
        assert_eq!(
            (start.path.as_str(), &start.r#type),
            ("User.Window.start", &Type::Date)
        );
        assert_eq!(
            (end.path.as_str(), &end.r#type),
            ("User.Window.end", &Type::Date)
        );
        assert!(start.fields.is_none(), "{start:?}");
        assert!(end.fields.is_none(), "{end:?}");

        let item_id = map
            .get("items")
            .and_then(|c| c.fields.as_deref())
            .and_then(|m| m.get("id"))
            .context("Items.Id")?;
        assert_eq!(item_id.path, "Items.Id");

        // Two `STRUCT` columns sharing a deduplicated descriptor still keep
        // separate SQL types and paths.
        let raw_fields = map
            .get("Raw")
            .and_then(|c| c.fields.as_deref())
            .context("Raw fields")?;
        let ts_fields = map
            .get("Ts")
            .and_then(|c| c.fields.as_deref())
            .context("Ts fields")?;
        assert_eq!(raw_fields.descriptor, ts_fields.descriptor);
        let raw_v = raw_fields.get("V").context("Raw.V")?;
        let ts_v = ts_fields.get("v").context("Ts.V")?;
        assert_eq!(raw_v.proto, ts_v.proto);
        assert_eq!(
            (raw_v.path.as_str(), &raw_v.r#type),
            ("Raw.V", &Type::Int64)
        );
        assert_eq!(
            (ts_v.path.as_str(), &ts_v.r#type),
            ("Ts.V", &Type::Timestamp)
        );
        Ok(())
    }

    #[test]
    fn empty_schema() {
        let proto = table_schema_to_descriptor(&TableSchema::new()).expect("empty schema");
        let root = build_message_descriptor(proto).expect("valid descriptor");
        let map = ColumnMap::new(root, &[]);
        assert!(map.get("").is_none());
        assert!(map.get("id").is_none());
    }

    #[test_case("null")]
    #[test_case("true")]
    #[test_case("false")]
    #[test_case("12345")]
    #[test_case("-12345")]
    #[test_case("123.45")]
    #[test_case(r#""secret_pii""#)]
    #[test_case(r#"["secret_pii"]"#)]
    #[test_case("{}")]
    #[test_case(r#"{"k": "secret_pii"}"#)]
    #[test_case(r#"{"a": 1, "b": "secret_pii"}"#)]
    fn json_visitor_rejects_tokens_without_leaking_values(json: &str) {
        let mut de = serde_json::Deserializer::from_str(json);
        let err = deserialize_json(&mut de, RejectAll).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        let msg = err.to_string();
        assert!(msg.starts_with("rejected"), "{json}: {msg}");
        for forbidden in ["secret_pii", "12345", "123.45", "true", "false"] {
            assert!(!msg.contains(forbidden), "{json}: {msg}");
        }
    }

    #[test_case(r#"["secret_pii","#)]
    #[test_case(r#"{"secret_pii": [1,"#)]
    #[test_case(r#"{"a": 1, "b": 2, "secret_pii": [1,"#)]
    #[test_case(r#"{"$serde_json::private::Number": ["secret_pii","#)]
    fn json_visitor_rejects_malformed_containers(bad_json: &str) {
        let mut de = serde_json::Deserializer::from_str(bad_json);
        let err = deserialize_json(&mut de, RejectAll).expect_err(bad_json);
        assert!(!err.is_data(), "{bad_json}: {err}");
        assert!(!err.to_string().contains("secret_pii"), "{bad_json}: {err}");
    }
}
