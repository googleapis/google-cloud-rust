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

//! Encodes JSON row, `STRUCT`, and `RANGE` objects into
//! [`prost_reflect::DynamicMessage`]s.

use super::repeated::RepeatedEncoder;
use super::value::ValueEncoder;
use super::{Column, ColumnMap, JsonVisitor, ObjectKey, deserialize_json};
use crate::model::table_field_schema::Type;
use prost_reflect::{DynamicMessage, Value};
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess};
use std::borrow::Cow;
use std::collections::HashSet;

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

    fn visit_map<A: MapAccess<'de>>(
        self,
        first_key: Option<Cow<'de, str>>,
        map: A,
    ) -> Result<Self::Value, A::Error> {
        encode_object(self.columns, None, first_key, map)
    }
}

/// Encodes a JSON object (or `null`) for a `STRUCT` or `RANGE` [`Column`] into
/// an optional [`Value::Message`].
#[derive(Debug)]
pub(super) struct MessageEncoder<'a> {
    column: &'a Column,
    fields: &'a ColumnMap,
}

impl<'a> MessageEncoder<'a> {
    pub(super) fn new(column: &'a Column) -> Self {
        debug_assert!(
            matches!(column.r#type, Type::Struct | Type::Range),
            "MessageEncoder requires a STRUCT or RANGE column"
        );
        let fields = column
            .fields
            .as_deref()
            .expect("message column built from schema has nested fields");
        Self { column, fields }
    }
}

impl<'de> DeserializeSeed<'de> for MessageEncoder<'_> {
    type Value = Option<Value>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserialize_json(deserializer, self)
    }
}

impl<'de> JsonVisitor<'de> for MessageEncoder<'_> {
    type Value = Option<Value>;

    fn unexpected<E: de::Error>(self) -> E {
        self.column.invalid_value()
    }

    fn visit_null<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        first_key: Option<Cow<'de, str>>,
        map: A,
    ) -> Result<Self::Value, A::Error> {
        let msg = encode_object(self.fields, Some(&self.column.path), first_key, map)?;
        Ok(Some(Value::Message(msg)))
    }
}

/// Encodes the entries of an already-opened JSON object (root row, nested
/// `STRUCT`, or `RANGE`) into a [`DynamicMessage`].
///
/// `prefix` is the parent column's dotted path (`None` for the root row) and is
/// used only when formatting unknown-field errors; known fields already carry
/// their full dotted `column.path`. `first_key` is the first key already read
/// from `map` (`None` for `{}`), leaving `map` positioned at that key's value
/// when `Some`.
fn encode_object<'de, A: MapAccess<'de>>(
    columns: &ColumnMap,
    prefix: Option<&str>,
    first_key: Option<Cow<'de, str>>,
    mut map: A,
) -> Result<DynamicMessage, A::Error> {
    let mut message = DynamicMessage::new(columns.descriptor.clone());
    // Track seen fields separately because `null` and `[]` leave fields unset on `message`.
    let mut seen_fields = HashSet::new();
    let mut next_key = first_key;
    while let Some(key) = next_key {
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
        next_key = map.next_key()?.map(|ObjectKey(k)| k);
    }
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::table_field_schema::{FieldElementType, Mode};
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

    fn range_col(name: &str, element: Type) -> TableFieldSchema {
        col(name, Type::Range).set_range_element_type(FieldElementType::new().set_type(element))
    }

    fn range_fields() -> [TableFieldSchema; 4] {
        [
            range_col("Dates", Type::Date),
            range_col("Dt", Type::Datetime),
            range_col("Ts", Type::Timestamp),
            struct_col(
                "Event",
                [range_col("Windows", Type::Date).set_mode(Mode::Repeated)],
            ),
        ]
    }

    fn take_message(msg: &mut DynamicMessage, name: &str) -> anyhow::Result<DynamicMessage> {
        match msg.take_field_by_name(name) {
            Some(Value::Message(inner)) => Ok(inner),
            other => anyhow::bail!("expected message for '{name}', got {other:?}"),
        }
    }

    #[track_caller]
    fn assert_bounds(msg: &mut DynamicMessage, start: Option<Value>, end: Option<Value>) {
        assert_eq!(
            (
                msg.take_field_by_name("start"),
                msg.take_field_by_name("end"),
            ),
            (start, end),
        );
        assert!(msg.fields().next().is_none(), "{msg:?}");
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
            col("score", Type::Double),
            col("CreatedDate", Type::Date),
            col("span", Type::Interval),
            col("omitted_req", Type::Bool).set_mode(Mode::Required),
        ];

        let mut row0 = encode(
            &fields,
            r#"{"active": false, "score": 12.5, "createddate": "", "span": null}"#,
        )??;
        assert_eq!(row0.take_field_by_name("active"), Some(Value::Bool(false)));
        assert_eq!(row0.take_field_by_name("score"), Some(Value::F64(12.5)));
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
        assert_eq!(row1.take_field_by_name("score"), None);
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
                r#"{"$serde_json::private::Number": "secret_pii"}"#,
                "unknown field '$serde_json::private::Number'",
            ),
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
        Ok(())
    }

    #[test_case("{}", false)]
    #[test_case(r#"{"User": null}"#, false)]
    #[test_case(r#"{"User": {}}"#, true)]
    #[test_case(r#"{"User": {"Addr": null, "Items": []}}"#, true)]
    #[test_case(r#"{"User": {"Items": null}}"#, true)]
    fn preserves_struct_presence(row: &str, want: bool) -> anyhow::Result<()> {
        let msg = encode(&struct_fields(), row)??;
        let mut decoded = DynamicMessage::decode(msg.descriptor(), msg.encode_to_vec().as_slice())?;
        assert_eq!(decoded.has_field_by_name("User"), want, "{row}");
        if want {
            assert!(
                take_message(&mut decoded, "User")?
                    .fields()
                    .next()
                    .is_none(),
                "{row}"
            );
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

    #[test_case(
        r#"{"user": {"addr": {"extra": "secret_pii"}}}"#,
        "unknown field 'User.Addr.extra'"
    )]
    #[test_case(
        r#"{"user": {"name": "a", "NAME": "secret_pii"}}"#,
        "duplicate field 'User.Name'"
    )]
    #[test_case(
        r#"{"user": {"addr": {"zip": "secret_pii"}}}"#,
        "invalid value for field 'User.Addr.Zip': expected INT64"
    )]
    #[test_case(
        r#"{"user": {"name": "secret_pii\uD800"}}"#,
        "invalid string escape for field 'User.Name'"
    )]
    #[test_case(
        r#"{"user": {"addr": 1.5}}"#,
        "invalid value for field 'User.Addr': expected STRUCT"
    )]
    #[test_case(
        r#"{"user": {"items": {"id": 1}}}"#,
        "invalid value for field 'User.Items': expected ARRAY<STRUCT>"
    )]
    #[test_case(
        r#"{"user": {"items": [{}, null]}}"#,
        "invalid value for field 'User.Items': ARRAY<STRUCT> cannot contain null"
    )]
    #[test_case(
        r#"{"user": {"items": ["secret_pii"]}}"#,
        "invalid value for field 'User.Items': expected STRUCT"
    )]
    #[test_case(
        r#"{"user": {"items": [{"id": "secret_pii"}]}}"#,
        "invalid value for field 'User.Items.Id': expected INT64"
    )]
    fn rejects_nested_struct_errors(row: &str, want: &str) -> anyhow::Result<()> {
        let err = encode(&struct_fields(), row)?.expect_err(row);
        assert!(err.is_data(), "{row}: {err}");
        let want = format!("{want} at line {} column {}", err.line(), err.column());
        assert_eq!(err.to_string(), want, "{row}");
        Ok(())
    }

    #[test_case(r#"{"user": ["secret_pii","#)]
    #[test_case(r#"{"user": {"addr": {"zip": 1"#)]
    fn rejects_malformed_json_inside_structs(row: &str) -> anyhow::Result<()> {
        let err = encode(&struct_fields(), row)?.expect_err(row);
        assert!(!err.is_data(), "{row}: {err}");
        assert!(!err.to_string().contains("secret_pii"), "{row}: {err}");
        Ok(())
    }

    #[test]
    fn encodes_ranges() -> anyhow::Result<()> {
        // `ts.start = 0` checks proto2 keeps zero bounds set.
        let msg = encode(
            &range_fields(),
            r#"{
                "dates": {"\u0073tart": "2026-01-01", "END": "2026-01-02"},
                "DT": {"start": "2026-01-01T12:00:00", "end": "2026-01-02T12:00:00"},
                "ts": {"start": 0, "end": "2026-10-30T12:00:00Z"},
                "event": {"windows": [{}, {"start": "2026-02-01"}, {"end": "2026-02-02"}]}
            }"#,
        )??;
        let mut decoded = DynamicMessage::decode(msg.descriptor(), msg.encode_to_vec().as_slice())?;

        assert_bounds(
            &mut take_message(&mut decoded, "Dates")?,
            Some(Value::String("2026-01-01".into())),
            Some(Value::String("2026-01-02".into())),
        );
        assert_bounds(
            &mut take_message(&mut decoded, "Dt")?,
            Some(Value::String("2026-01-01T12:00:00".into())),
            Some(Value::String("2026-01-02T12:00:00".into())),
        );
        assert_bounds(
            &mut take_message(&mut decoded, "Ts")?,
            Some(Value::I64(0)),
            Some(Value::I64(1_793_361_600_000_000)),
        );

        let mut event = take_message(&mut decoded, "Event")?;
        let mut windows = match event.take_field_by_name("Windows") {
            Some(Value::List(windows)) => windows,
            other => anyhow::bail!("expected Windows list, got {other:?}"),
        };
        let [Value::Message(w0), Value::Message(w1), Value::Message(w2)] = windows.as_mut_slice()
        else {
            anyhow::bail!("expected 3 range items, got {windows:?}");
        };
        assert_bounds(w0, None, None);
        assert_bounds(w1, Some(Value::String("2026-02-01".into())), None);
        assert_bounds(w2, None, Some(Value::String("2026-02-02".into())));
        Ok(())
    }

    #[test_case("{}", false)]
    #[test_case(r#"{"Dates": null}"#, false)]
    #[test_case(r#"{"Dates": {}}"#, true)]
    #[test_case(r#"{"Dates": {"start": null, "end": null}}"#, true)]
    fn preserves_range_presence(row: &str, want: bool) -> anyhow::Result<()> {
        let msg = encode(&range_fields(), row)??;
        let mut decoded = DynamicMessage::decode(msg.descriptor(), msg.encode_to_vec().as_slice())?;
        if want {
            assert_bounds(&mut take_message(&mut decoded, "Dates")?, None, None);
        } else {
            assert_eq!(decoded.take_field_by_name("Dates"), None, "{row}");
        }
        Ok(())
    }

    #[test_case(
        r#"{"dates": "[2026-01-01, 2026-01-02)"}"#,
        "invalid value for field 'Dates': expected RANGE"
    )]
    #[test_case(r#"{"dates": {"extra": "secret_pii"}}"#, "unknown field 'Dates.extra'")]
    #[test_case(
        r#"{"dates": {"start": 123}}"#,
        "invalid value for field 'Dates.start': expected DATE"
    )]
    #[test_case(
        r#"{"dt": {"end": true}}"#,
        "invalid value for field 'Dt.end': expected DATETIME"
    )]
    #[test_case(
        r#"{"ts": {"start": "secret_pii"}}"#,
        "invalid value for field 'Ts.start': expected TIMESTAMP"
    )]
    #[test_case(
        r#"{"event": {"windows": [{}, null]}}"#,
        "invalid value for field 'Event.Windows': ARRAY<RANGE> cannot contain null"
    )]
    fn rejects_range_errors(row: &str, want: &str) -> anyhow::Result<()> {
        let err = encode(&range_fields(), row)?.expect_err(row);
        assert!(err.is_data(), "{row}: {err}");
        let want = format!("{want} at line {} column {}", err.line(), err.column());
        assert_eq!(err.to_string(), want, "{row}");
        Ok(())
    }
}
