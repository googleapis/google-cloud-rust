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

//! Encodes JSON row and `STRUCT` objects into [`prost_reflect::DynamicMessage`]s.

use super::repeated::RepeatedEncoder;
use super::value::ValueEncoder;
use super::{Column, ColumnMap, JsonVisitor, deserialize_json};
use crate::model::table_field_schema::Type;
use prost_reflect::{DynamicMessage, Value};
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess};
use std::borrow::Cow;
use std::collections::HashSet;

/// Borrows unescaped JSON object keys from the input slice and allocates only
/// when `serde_json` unescapes escape sequences.
#[derive(Debug, serde::Deserialize)]
struct ObjectKey<'a>(#[serde(borrow)] Cow<'a, str>);

/// Encodes a single JSON row object into a [`DynamicMessage`].
#[derive(Debug)]
pub(super) struct RowEncoder<'a> {
    pub(super) columns: &'a ColumnMap,
}

impl<'de> DeserializeSeed<'de> for RowEncoder<'_> {
    type Value = DynamicMessage;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserialize_json(deserializer, self)
    }
}

impl<'de> JsonVisitor<'de> for RowEncoder<'_> {
    type Value = DynamicMessage;

    fn unexpected<E: de::Error>(self) -> E {
        de::Error::custom("expected a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        encode_object(self.columns, None, map)
    }
}

/// Encodes a JSON object (or `null`) for a `STRUCT` [`Column`] into an
/// optional [`Value::Message`].
#[derive(Debug)]
pub(super) struct StructEncoder<'a>(&'a Column);

impl<'a> StructEncoder<'a> {
    pub(super) fn new(column: &'a Column) -> Self {
        debug_assert!(
            column.r#type == Type::Struct && column.fields.is_some(),
            "StructEncoder requires a STRUCT column with nested fields"
        );
        Self(column)
    }
}

impl<'de> DeserializeSeed<'de> for StructEncoder<'_> {
    type Value = Option<Value>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserialize_json(deserializer, self)
    }
}

impl<'de> JsonVisitor<'de> for StructEncoder<'_> {
    type Value = Option<Value>;

    fn unexpected<E: de::Error>(self) -> E {
        self.0.invalid_value()
    }

    fn visit_null<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        let fields = self
            .0
            .fields
            .as_deref()
            .expect("STRUCT column built from schema has nested fields");
        let msg = encode_object(fields, Some(&self.0.path), map)?;
        Ok(Some(Value::Message(msg)))
    }
}

/// Encodes the entries of an already-opened JSON object (root row or nested
/// `STRUCT`) into a [`DynamicMessage`].
///
/// `prefix` is the parent column's dotted path (`None` for the root row) and is
/// used only when formatting unknown-field errors; known fields already carry
/// their full dotted `column.path`.
fn encode_object<'de, A: MapAccess<'de>>(
    columns: &ColumnMap,
    prefix: Option<&str>,
    mut map: A,
) -> Result<DynamicMessage, A::Error> {
    let mut message = DynamicMessage::new(columns.descriptor.clone());
    // Track seen fields separately because `null` and `[]` leave fields unset on `message`.
    let mut seen_fields = HashSet::new();
    while let Some(ObjectKey(key)) = map.next_key()? {
        let Some(column) = columns.get(&key) else {
            // Drain the value first so malformed JSON inside it still
            // fails as a syntax/EOF error rather than an unknown field.
            map.next_value::<de::IgnoredAny>()?;
            let msg = match prefix {
                None => format!("unknown field '{key}'"),
                Some(prefix) => format!("unknown field '{prefix}.{key}'"),
            };
            return Err(de::Error::custom(msg));
        };
        if !seen_fields.insert(column.proto.number()) {
            map.next_value::<de::IgnoredAny>()?;
            return Err(de::Error::custom(format!(
                "duplicate field '{}'",
                column.path
            )));
        }
        let value = if column.proto.is_list() {
            map.next_value_seed(RepeatedEncoder::new(column))?
        } else {
            map.next_value_seed(ValueEncoder(column))?
        };
        if let Some(value) = value {
            message.set_field(&column.proto, value);
        }
    }
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::table_field_schema::Mode;
    use crate::model::{TableFieldSchema, TableSchema};
    use crate::write::schema::{build_message_descriptor, table_schema_to_descriptor};
    use prost::Message;
    use prost_reflect::ReflectMessage;
    use static_assertions::assert_impl_all;
    use test_case::test_case;

    assert_impl_all!(RowEncoder<'static>: std::fmt::Debug, Send, Sync);

    fn col(name: &str, r#type: Type) -> TableFieldSchema {
        TableFieldSchema::new().set_name(name).set_type(r#type)
    }

    fn struct_col<const N: usize>(name: &str, fields: [TableFieldSchema; N]) -> TableFieldSchema {
        col(name, Type::Struct).set_fields(fields)
    }

    fn struct_fields() -> [TableFieldSchema; 1] {
        [struct_col(
            "User",
            [
                col("Name", Type::String),
                struct_col("Addr", [col("Zip", Type::Int64)]),
                struct_col("Items", [col("Id", Type::Int64)]).set_mode(Mode::Repeated),
            ],
        )]
    }

    fn take_message(msg: &mut DynamicMessage, name: &str) -> anyhow::Result<DynamicMessage> {
        match msg.take_field_by_name(name) {
            Some(Value::Message(inner)) => Ok(inner),
            other => anyhow::bail!("expected message for '{name}', got {other:?}"),
        }
    }

    fn encode(
        fields: &[TableFieldSchema],
        row: &str,
    ) -> anyhow::Result<Result<DynamicMessage, serde_json::Error>> {
        let schema = TableSchema::new().set_fields(fields.to_vec());
        let proto = table_schema_to_descriptor(&schema)?;
        let descriptor = build_message_descriptor(proto)?;
        let columns = ColumnMap::new(descriptor, &schema.fields);
        let mut de = serde_json::Deserializer::from_str(row);
        Ok(RowEncoder { columns: &columns }
            .deserialize(&mut de)
            .and_then(|msg| de.end().map(|()| msg)))
    }

    #[test]
    fn empty_object_leaves_all_fields_unset() -> anyhow::Result<()> {
        for fields in [&[][..], &[col("active", Type::Bool)][..]] {
            for row in ["{}", "  { }  "] {
                let msg = encode(fields, row)??;
                assert!(msg.fields().next().is_none(), "{row}: {msg:?}");
            }
        }
        Ok(())
    }

    #[test]
    fn encodes_flat_rows_and_preserves_presence() -> anyhow::Result<()> {
        let fields = [
            col("active", Type::Bool).set_mode(Mode::Required),
            col("CreatedDate", Type::Date),
            col("span", Type::Interval),
            col("omitted_req", Type::Bool).set_mode(Mode::Required),
        ];

        let mut row0 = encode(
            &fields,
            r#"{"active": false, "createddate": "", "span": null}"#,
        )??;
        assert_eq!(row0.take_field_by_name("active"), Some(Value::Bool(false)));
        assert_eq!(
            row0.take_field_by_name("CreatedDate"),
            Some(Value::String(String::new()))
        );
        assert_eq!(row0.take_field_by_name("span"), None);
        assert_eq!(row0.take_field_by_name("omitted_req"), None);

        let mut row1 = encode(
            &fields,
            r#"{"\u0061ctive": "TRUE", "CreatedDate": "2026-11-23", "span": "1-2 3 4:5:6"}"#,
        )??;
        assert_eq!(row1.take_field_by_name("active"), Some(Value::Bool(true)));
        assert_eq!(
            row1.take_field_by_name("CreatedDate"),
            Some(Value::String("2026-11-23".to_owned()))
        );
        assert_eq!(
            row1.take_field_by_name("span"),
            Some(Value::String("1-2 3 4:5:6".to_owned()))
        );
        assert_eq!(row1.take_field_by_name("omitted_req"), None);
        Ok(())
    }

    #[test]
    fn encodes_repeated_columns() -> anyhow::Result<()> {
        let fields = [
            col("nums", Type::Int64).set_mode(Mode::Repeated),
            col("Tags", Type::String).set_mode(Mode::Repeated),
            col("empty", Type::Bool).set_mode(Mode::Repeated),
        ];

        let msg = encode(&fields, r#"{"nums": [0, "2"], "tags": ["", 3]}"#)??;
        let roundtrip = DynamicMessage::decode(msg.descriptor(), msg.encode_to_vec().as_slice())?;
        assert_eq!(
            roundtrip.get_field_by_name("nums").as_deref(),
            Some(&Value::List(vec![Value::I64(0), Value::I64(2)]))
        );
        assert_eq!(
            roundtrip.get_field_by_name("Tags").as_deref(),
            Some(&Value::List(vec![
                Value::String(String::new()),
                Value::String("3".into()),
            ]))
        );
        assert!(!roundtrip.has_field_by_name("empty"));

        for row in ["{}", r#"{"empty": []}"#, r#"{"nums": null}"#] {
            assert!(encode(&fields, row)??.encode_to_vec().is_empty(), "{row}");
        }
        Ok(())
    }

    #[test]
    fn rejects_invalid_rows_and_fields_without_leaking_values() -> anyhow::Result<()> {
        let fields = [
            col("active", Type::Bool),
            col("tags", Type::Bool).set_mode(Mode::Repeated),
        ];

        for (row, want_prefix) in [
            (r#"{"unknown": "secret_pii"}"#, "unknown field 'unknown'"),
            (
                r#"{"active": true, "unknown": {"nested": "secret_pii"}}"#,
                "unknown field 'unknown'",
            ),
            (
                r#"{"active": "secret_pii"}"#,
                "invalid value for field 'active': expected BOOL",
            ),
            (
                r#"{"tags": "secret_pii"}"#,
                "invalid value for field 'tags': expected ARRAY<BOOL>",
            ),
            ("null", "expected a JSON object"),
            ("true", "expected a JSON object"),
            ("false", "expected a JSON object"),
            ("12345", "expected a JSON object"),
            ("-12345", "expected a JSON object"),
            ("123.45", "expected a JSON object"),
            (r#""secret_pii""#, "expected a JSON object"),
            (r#"["secret_pii"]"#, "expected a JSON object"),
        ] {
            let err = encode(&fields, row)?.expect_err(row);
            assert!(err.is_data(), "{row}: {err}");
            let msg = err.to_string();
            assert!(msg.starts_with(want_prefix), "{row}: {msg}");
            assert!(!msg.contains("secret_pii"), "{row}: {msg}");
            assert!(!msg.contains("12345"), "{row}: {msg}");
        }

        for bad_json in [
            "",
            "   ",
            "{",
            r#"{"active": true"#,
            "{1: true}",
            r#"{"active": t}"#,
            r#"{"unknown": ["secret_pii","#,
            r#"{"active": true, "ACTIVE": ["secret_pii","#,
            r#"{"tags": [true, ["secret_pii","#,
            r#"["secret_pii","#,
            r#"{} trailing"#,
        ] {
            let err = encode(&fields, bad_json)?.expect_err(bad_json);
            assert!(!err.is_data(), "{bad_json}: {err}");
            assert!(!err.to_string().contains("secret_pii"), "{bad_json}: {err}");
        }
        Ok(())
    }

    #[test_case(r#"{"Date": "2026-11-23", "Date": "2026-11-24"}"#, "Date")]
    #[test_case(r#"{"date": "2026-11-23", "DATE": "pii"}"#, "Date")]
    #[test_case(r#"{"flag": null, "FLAG": true}"#, "flag")]
    #[test_case(r#"{"flag": false, "Date": "", "FLAG": {"k": "pii"}}"#, "flag")]
    #[test_case(r#"{"tags": [], "TAGS": ["pii"]}"#, "tags")]
    fn rejects_duplicate_fields(row: &str, want_field: &str) -> anyhow::Result<()> {
        let fields = [
            col("flag", Type::Bool),
            col("Date", Type::Date),
            col("tags", Type::Bool).set_mode(Mode::Repeated),
        ];
        let err = encode(&fields, row)?.expect_err(row);
        assert!(err.is_data(), "{row}: {err}");
        let msg = err.to_string();
        assert!(
            msg.starts_with(&format!("duplicate field '{want_field}'")),
            "{row}: {msg}"
        );
        assert!(!msg.contains("pii"), "{row}: {msg}");
        Ok(())
    }

    #[test]
    fn encodes_nested_and_repeated_structs() -> anyhow::Result<()> {
        let fields = struct_fields();
        let msg = encode(
            &fields,
            r#"{
                "user": {
                    "\u006eame": "alice",
                    "ADDR": {"zip": "10001"},
                    "items": [{}, {"id": 0}, {"ID": "7"}]
                }
            }"#,
        )??;
        let mut decoded = DynamicMessage::decode(msg.descriptor(), msg.encode_to_vec().as_slice())?;
        let mut user = take_message(&mut decoded, "User")?;
        assert_eq!(
            user.take_field_by_name("Name"),
            Some(Value::String("alice".into()))
        );
        assert_eq!(
            take_message(&mut user, "Addr")?.take_field_by_name("Zip"),
            Some(Value::I64(10001))
        );

        let Some(Value::List(mut items)) = user.take_field_by_name("Items") else {
            anyhow::bail!("expected Items list");
        };
        let [
            Value::Message(item0),
            Value::Message(item1),
            Value::Message(item2),
        ] = items.as_mut_slice()
        else {
            anyhow::bail!("expected 3 message items, got {items:?}");
        };
        assert!(item0.fields().next().is_none(), "{item0:?}");
        assert_eq!(item1.take_field_by_name("Id"), Some(Value::I64(0)));
        assert_eq!(item2.take_field_by_name("Id"), Some(Value::I64(7)));

        // Omitted/`null` STRUCT emits zero bytes; `{}` emits a present empty submessage.
        // Tags: `User` = 0x0a, `Addr` = 0x12, `Items` = 0x1a, `Id` = 0x08.
        for (row, want) in [
            ("{}", &b""[..]),
            (r#"{"User": null}"#, b""),
            (r#"{"User": {}}"#, b"\x0a\x00"),
            (r#"{"User": {"Addr": null, "Items": []}}"#, b"\x0a\x00"),
            (r#"{"User": {"Items": null}}"#, b"\x0a\x00"),
            (r#"{"User": {"Addr": {}}}"#, b"\x0a\x02\x12\x00"),
            (
                r#"{"User": {"Items": [{}, {"id": 0}]}}"#,
                b"\x0a\x06\x1a\x00\x1a\x02\x08\x00",
            ),
        ] {
            assert_eq!(encode(&fields, row)??.encode_to_vec(), want, "{row}");
        }
        Ok(())
    }

    #[test]
    fn encodes_shared_descriptor_structs_with_distinct_sql_types() -> anyhow::Result<()> {
        let fields = [
            struct_col("Raw", [col("V", Type::Int64)]),
            struct_col("Ts", [col("V", Type::Timestamp)]),
        ];
        let msg = encode(
            &fields,
            r#"{"raw": {"v": 42}, "ts": {"v": "2026-10-30T12:00:00Z"}}"#,
        )??;
        let mut decoded = DynamicMessage::decode(msg.descriptor(), msg.encode_to_vec().as_slice())?;
        assert_eq!(
            take_message(&mut decoded, "Raw")?.take_field_by_name("V"),
            Some(Value::I64(42))
        );
        assert_eq!(
            take_message(&mut decoded, "Ts")?.take_field_by_name("V"),
            Some(Value::I64(1_793_361_600_000_000))
        );
        Ok(())
    }

    #[test]
    fn rejects_nested_struct_errors() -> anyhow::Result<()> {
        let fields = struct_fields();
        for (row, want) in [
            (
                r#"{"user": {"addr": {"extra": "secret_pii"}}}"#,
                "unknown field 'User.Addr.extra'",
            ),
            (
                r#"{"user": {"name": "a", "NAME": "secret_pii"}}"#,
                "duplicate field 'User.Name'",
            ),
            (
                r#"{"user": {"addr": {"zip": "secret_pii"}}}"#,
                "invalid value for field 'User.Addr.Zip': expected INT64",
            ),
            (
                r#"{"user": {"name": "secret_pii\uD800"}}"#,
                "invalid string escape for field 'User.Name'",
            ),
            (
                r#"{"user": {"addr": 1.5}}"#,
                "invalid value for field 'User.Addr': expected STRUCT",
            ),
            (
                r#"{"user": {"items": {"id": 1}}}"#,
                "invalid value for field 'User.Items': expected ARRAY<STRUCT>",
            ),
            (
                r#"{"user": {"items": [{}, null]}}"#,
                "invalid value for field 'User.Items': ARRAY<STRUCT> cannot contain null",
            ),
            (
                r#"{"user": {"items": ["secret_pii"]}}"#,
                "invalid value for field 'User.Items': expected STRUCT",
            ),
            (
                r#"{"user": {"items": [{"id": "secret_pii"}]}}"#,
                "invalid value for field 'User.Items.Id': expected INT64",
            ),
        ] {
            let err = encode(&fields, row)?.expect_err(row);
            assert!(err.is_data(), "{row}: {err}");
            let want = format!("{want} at line {} column {}", err.line(), err.column());
            assert_eq!(err.to_string(), want, "{row}");
        }

        for bad_json in [
            r#"{"user": ["secret_pii","#,
            r#"{"user": {"addr": {"zip": 1"#,
        ] {
            let err = encode(&fields, bad_json)?.expect_err(bad_json);
            assert!(!err.is_data(), "{bad_json}: {err}");
            assert!(!err.to_string().contains("secret_pii"), "{bad_json}: {err}");
        }
        Ok(())
    }
}
