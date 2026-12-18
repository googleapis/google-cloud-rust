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

//! Encodes individual column JSON values into [`prost_reflect::Value`]s.

use super::row::MessageEncoder;
use super::timestamp::parse_timestamp;
use super::{Column, JsonVisitor, deserialize_json};
use crate::model::table_field_schema::Type;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use prost_reflect::Value;
use serde::de::{self, DeserializeSeed, Deserializer};
use serde_json::value::RawValue;

fn parse_f64(s: &str) -> Option<f64> {
    let f = s.parse::<f64>().ok()?;
    // Reject decimal strings that overflow `f64` (such as `"1e309"`), while
    // allowing `[+-]?(inf|infinity|nan)` spellings.
    if f.is_infinite() && s.bytes().any(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(f)
}

fn is_all_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

// Checks whether `s` is a valid JSON number: optional `-`, integer (`0` or no
// leading zeros), optional `.digits`, and optional `e`/`E` with optional `+`/`-`
// and digits. Rejects whitespace, leading `+`, `.5`/`1.`, and `NaN`/`Infinity`.
fn is_json_number(s: &str) -> bool {
    let (number, exp) = match s.split_once(['e', 'E']) {
        Some((n, e)) => (n, Some(e)),
        None => (s, None),
    };
    let number = number.strip_prefix('-').unwrap_or(number);
    let (int, frac) = match number.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (number, None),
    };
    (int == "0" || (!int.starts_with('0') && is_all_digits(int)))
        && frac.is_none_or(is_all_digits)
        && exp.is_none_or(|e| is_all_digits(e.strip_prefix(['+', '-']).unwrap_or(e)))
}

/// Encodes a single JSON value for a [`Column`] into a [`prost_reflect::Value`],
/// returning `Ok(None)` when the JSON token is `null`.
///
/// Type mismatches report only the field path and expected BigQuery type, never
/// quoting input values via `serde`'s default errors.
#[derive(Debug)]
pub(super) struct ValueEncoder<'a>(pub(super) &'a Column);

impl ValueEncoder<'_> {
    fn invalid_value<E: de::Error>(self) -> E {
        self.0.invalid_value()
    }

    fn unescape_string<E: de::Error>(&self, raw: &str) -> Result<String, E> {
        serde_json::from_str(raw).map_err(|_| {
            de::Error::custom(format!("invalid string escape for field '{}'", self.0.path))
        })
    }

    // Reads the raw JSON token so numbers keep their exact text.
    fn encode_string<'de, D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Option<Value>, D::Error> {
        let raw: &'de RawValue = serde::Deserialize::deserialize(deserializer)?;
        let raw = raw.get();
        if raw == "null" {
            return Ok(None);
        }
        if raw.starts_with('"') {
            return Ok(Some(Value::String(self.unescape_string(raw)?)));
        }
        if raw.starts_with(['[', '{']) {
            return Err(self.invalid_value());
        }
        // Remaining valid JSON tokens are booleans and numbers.
        Ok(Some(Value::String(raw.to_owned())))
    }

    // Reads the raw JSON token so arbitrary-precision numbers keep their exact text.
    fn encode_numeric<'de, D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Option<Value>, D::Error> {
        let raw: &'de RawValue = serde::Deserialize::deserialize(deserializer)?;
        let raw = raw.get();
        if raw == "null" {
            return Ok(None);
        }
        if raw.starts_with('"') {
            let s = self.unescape_string(raw)?;
            if !is_json_number(&s) {
                return Err(self.invalid_value());
            }
            return Ok(Some(Value::String(s)));
        }
        if raw.starts_with(|c: char| c == '-' || c.is_ascii_digit()) {
            return Ok(Some(Value::String(raw.to_owned())));
        }
        Err(self.invalid_value())
    }

    // Encodes a BigQuery `JSON` column value:
    // - `null` leaves the field unset (SQL NULL).
    // - A string is unescaped and must contain valid JSON.
    // - Any other value (object, array, number, boolean) is sent as-is.
    fn encode_json<'de, D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Option<Value>, D::Error> {
        let raw: &'de RawValue = serde::Deserialize::deserialize(deserializer)?;
        let raw = raw.get();
        if raw == "null" {
            return Ok(None);
        }
        if raw.starts_with('"') {
            let s = self.unescape_string(raw)?;
            if serde_json::from_str::<de::IgnoredAny>(&s).is_err() {
                return Err(self.invalid_value());
            }
            return Ok(Some(Value::String(s)));
        }
        Ok(Some(Value::String(raw.to_owned())))
    }
}

impl<'de> DeserializeSeed<'de> for ValueEncoder<'_> {
    type Value = Option<Value>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        match self.0.r#type {
            Type::String => self.encode_string(deserializer),
            Type::Numeric | Type::Bignumeric => self.encode_numeric(deserializer),
            Type::Json => self.encode_json(deserializer),
            Type::Struct | Type::Range => MessageEncoder::new(self.0).deserialize(deserializer),
            Type::Bool
            | Type::Int64
            | Type::Double
            | Type::Bytes
            | Type::Date
            | Type::Datetime
            | Type::Time
            | Type::Timestamp
            | Type::Geography
            | Type::Interval => deserialize_json(deserializer, self),
            _ => Err(de::Error::custom(format!(
                "unsupported type '{}' for field '{}'",
                self.0.r#type, self.0.path
            ))),
        }
    }
}

impl<'de> JsonVisitor<'de> for ValueEncoder<'_> {
    type Value = Option<Value>;

    fn unexpected<E: de::Error>(self) -> E {
        self.invalid_value()
    }

    fn visit_null<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
        if self.0.r#type == Type::Bool {
            return Ok(Some(Value::Bool(v)));
        }
        Err(self.invalid_value())
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        match self.0.r#type {
            Type::Bool if v.eq_ignore_ascii_case("true") => Ok(Some(Value::Bool(true))),
            Type::Bool if v.eq_ignore_ascii_case("false") => Ok(Some(Value::Bool(false))),
            Type::Int64 => match v.parse::<i64>() {
                Ok(n) => Ok(Some(Value::I64(n))),
                Err(_) => Err(self.invalid_value()),
            },
            Type::Double => match parse_f64(v) {
                Some(f) => Ok(Some(Value::F64(f))),
                None => Err(self.invalid_value()),
            },
            Type::Bytes => match BASE64_STANDARD.decode(v) {
                Ok(b) => Ok(Some(Value::Bytes(Bytes::from(b)))),
                Err(_) => Err(self.invalid_value()),
            },
            Type::Timestamp => match parse_timestamp(v) {
                Some(micros) => Ok(Some(Value::I64(micros))),
                None => Err(self.invalid_value()),
            },
            Type::Date | Type::Datetime | Type::Time | Type::Geography | Type::Interval => {
                Ok(Some(Value::String(v.to_owned())))
            }
            _ => Err(self.invalid_value()),
        }
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
        match self.0.r#type {
            Type::Int64 | Type::Timestamp => Ok(Some(Value::I64(v))),
            Type::Double => Ok(Some(Value::F64(v as f64))),
            _ => Err(self.invalid_value()),
        }
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
        match self.0.r#type {
            Type::Int64 | Type::Timestamp => match i64::try_from(v) {
                Ok(n) => Ok(Some(Value::I64(n))),
                Err(_) => Err(self.invalid_value()),
            },
            Type::Double => Ok(Some(Value::F64(v as f64))),
            _ => Err(self.invalid_value()),
        }
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
        match self.0.r#type {
            Type::Double if v.is_finite() => Ok(Some(Value::F64(v))),
            _ => Err(self.invalid_value()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::ColumnMap;
    use super::*;
    use crate::model::{TableFieldSchema, TableSchema};
    use crate::write::schema::{build_message_descriptor, table_schema_to_descriptor};
    use anyhow::Context;
    use test_case::test_case;

    fn column_map(name: &str, r#type: Type) -> anyhow::Result<ColumnMap> {
        let schema = TableSchema::new()
            .set_fields([TableFieldSchema::new().set_name(name).set_type(r#type)]);
        let proto = table_schema_to_descriptor(&schema)?;
        let root = build_message_descriptor(proto)?;
        Ok(ColumnMap::new(root, &schema.fields))
    }

    fn encode(col: &Column, json: &str) -> Result<Option<Value>, serde_json::Error> {
        let mut de = serde_json::Deserializer::from_str(json);
        let v = ValueEncoder(col).deserialize(&mut de)?;
        de.end()?;
        Ok(v)
    }

    #[test]
    fn bool_values() -> anyhow::Result<()> {
        let map = column_map("flag", Type::Bool)?;
        let col = map.get("flag").context("column present")?;
        for (json, want) in [
            ("true", Some(Value::Bool(true))),
            ("false", Some(Value::Bool(false))),
            (r#""true""#, Some(Value::Bool(true))),
            (r#""false""#, Some(Value::Bool(false))),
            (r#""TRUE""#, Some(Value::Bool(true))),
            (r#""False""#, Some(Value::Bool(false))),
            (r#""\u0074rue""#, Some(Value::Bool(true))),
            ("null", None),
        ] {
            let got = encode(col, json).context(json)?;
            assert_eq!(got, want, "{json}");
        }
        Ok(())
    }

    #[test]
    fn bool_rejects_invalid_values() -> anyhow::Result<()> {
        let map = column_map("flag", Type::Bool)?;
        let col = map.get("flag").context("column present")?;
        for json in [
            r#""secret_pii""#,
            r#""fal\u017fe""#,
            r#""0""#,
            "1",
            "-1",
            "1.5",
            r#"["secret_pii"]"#,
            r#"{"secret_pii": true}"#,
        ] {
            let err = encode(col, json).expect_err(json);
            assert!(err.is_data(), "{json}: {err}");
            let msg = err.to_string();
            assert!(
                msg.starts_with("invalid value for field 'flag': expected BOOL"),
                "{json}: {msg}"
            );
            assert!(!msg.contains("secret_pii"), "{msg}");
        }

        for bad_syntax in ["{bad}", "[1,"] {
            let err = encode(col, bad_syntax).expect_err(bad_syntax);
            assert!(!err.is_data(), "{bad_syntax}: {err}");
        }
        Ok(())
    }

    #[test]
    fn unsupported_type() -> anyhow::Result<()> {
        // Every `Type` accepted by `table_schema_to_descriptor` is supported,
        // so construct a `Column` directly to cover the fallback arm.
        let map = column_map("u", Type::Int64)?;
        let base = map.get("u").context("column present")?;
        let col = Column {
            path: base.path.clone(),
            proto: base.proto.clone(),
            r#type: Type::Unspecified,
            fields: None,
        };
        let err = encode(&col, "{}").expect_err("unsupported type should fail");
        assert!(err.is_data(), "{err}");
        assert_eq!(
            err.to_string(),
            "unsupported type 'TYPE_UNSPECIFIED' for field 'u'"
        );
        Ok(())
    }

    #[test_case("0", Some(0))]
    #[test_case("9223372036854775807", Some(i64::MAX))]
    #[test_case("-9223372036854775808", Some(i64::MIN))]
    #[test_case(r#""42""#, Some(42))]
    #[test_case(r#""\u00342""#, Some(42))]
    #[test_case(r#""9223372036854775807""#, Some(i64::MAX))]
    #[test_case(r#""-9223372036854775808""#, Some(i64::MIN))]
    #[test_case("null", None)]
    fn int64_values(json: &str, want: Option<i64>) -> anyhow::Result<()> {
        let map = column_map("n", Type::Int64)?;
        let col = map.get("n").context("column present")?;
        assert_eq!(encode(col, json)?, want.map(Value::I64));
        Ok(())
    }

    #[test_case("9223372036854775808")]
    #[test_case("18446744073709551616")]
    #[test_case("-9223372036854775809")]
    #[test_case("-0")]
    #[test_case("1.0")]
    #[test_case("1e3")]
    #[test_case("true")]
    #[test_case(r#""""#)]
    #[test_case(r#"" 42 ""#)]
    #[test_case(r#""9223372036854775808""#)]
    #[test_case(r#""-9223372036854775809""#)]
    #[test_case(r#""1e3""#)]
    #[test_case(r#""secret_pii""#)]
    #[test_case(r#"["secret_pii"]"#)]
    #[test_case(r#"{"k": "secret_pii"}"#)]
    fn int64_rejects_invalid_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("n", Type::Int64)?;
        let col = map.get("n").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        let msg = err.to_string();
        assert!(
            msg.starts_with("invalid value for field 'n': expected INT64 at line 1 column "),
            "{json}: {msg}"
        );
        assert!(!msg.contains("secret_pii"), "{msg}");
        Ok(())
    }

    #[test_case("0", Some(0.0))]
    #[test_case("-1", Some(-1.0))]
    #[test_case("-0", Some(-0.0))]
    #[test_case("-0.0", Some(-0.0))]
    #[test_case("12.5", Some(12.5))]
    #[test_case("1e3", Some(1000.0))]
    #[test_case("1e-400", Some(0.0))]
    #[test_case("-1e-400", Some(-0.0))]
    #[test_case("18446744073709551616", Some(18446744073709551616.0))]
    #[test_case("-9223372036854775809", Some(i64::MIN as f64))]
    #[test_case(r#""1.5""#, Some(1.5))]
    #[test_case(r#""Infinity""#, Some(f64::INFINITY))]
    #[test_case(r#""-inf""#, Some(f64::NEG_INFINITY))]
    #[test_case("null", None)]
    fn float64_values(json: &str, want: Option<f64>) -> anyhow::Result<()> {
        let map = column_map("x", Type::Double)?;
        let col = map.get("x").context("column present")?;
        let got = match encode(col, json)? {
            Some(Value::F64(v)) => Some(v.to_bits()),
            None => None,
            other => anyhow::bail!("unexpected value: {other:?}"),
        };
        assert_eq!(got, want.map(f64::to_bits), "{json}");
        Ok(())
    }

    #[test_case(r#""NaN""#)]
    #[test_case(r#""-nan""#)]
    fn float64_nan_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("x", Type::Double)?;
        let col = map.get("x").context("column present")?;
        let Some(Value::F64(v)) = encode(col, json)? else {
            anyhow::bail!("expected F64 for {json}");
        };
        assert!(v.is_nan(), "{json}: {v}");
        Ok(())
    }

    #[test_case("true")]
    #[test_case(r#""1e309""#)]
    #[test_case(r#""-1e309""#)]
    #[test_case(r#""secret_pii""#)]
    #[test_case(r#"["secret_pii"]"#)]
    #[test_case(r#"{"k": "secret_pii"}"#)]
    #[test_case(r#"{"$serde_json::private::Number": "12.5"}"#)]
    fn float64_rejects_invalid_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("x", Type::Double)?;
        let col = map.get("x").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        let msg = err.to_string();
        assert!(
            msg.starts_with("invalid value for field 'x': expected FLOAT64 at line 1 column "),
            "{json}: {msg}"
        );
        assert!(!msg.contains("secret_pii"), "{msg}");
        Ok(())
    }

    #[test_case("1e309")]
    #[test_case("-1e309")]
    fn float64_rejects_overflowing_numbers(json: &str) -> anyhow::Result<()> {
        let map = column_map("x", Type::Double)?;
        let col = map.get("x").context("column present")?;
        let err = encode(col, json).expect_err(json);
        // Without `arbitrary_precision`, `serde_json` rejects `f64` overflow as
        // a syntax error; with `arbitrary_precision`, `deserialize_json`
        // rejects it as a data error.
        let loc = format!("at line {} column {}", err.line(), err.column());
        let want_data = format!("invalid value for field 'x': expected FLOAT64 {loc}");
        let want_syntax = format!("number out of range {loc}");
        let msg = err.to_string();
        assert!(
            (err.is_data() && msg == want_data) || (err.is_syntax() && msg == want_syntax),
            "{json}: {msg}"
        );
        Ok(())
    }

    #[test_case(r#""hello""#, Some("hello"))]
    #[test_case(r#""""#, Some(""))]
    #[test_case(r#""a\u002db""#, Some("a-b"))]
    #[test_case("true", Some("true"))]
    #[test_case("18446744073709551616", Some("18446744073709551616"))]
    #[test_case("-1.50", Some("-1.50"))]
    #[test_case("1e309", Some("1e309"))]
    #[test_case("null", None)]
    fn string_values(json: &str, want: Option<&str>) -> anyhow::Result<()> {
        let map = column_map("s", Type::String)?;
        let col = map.get("s").context("column present")?;
        assert_eq!(
            encode(col, json)?,
            want.map(|s| Value::String(s.to_owned()))
        );
        Ok(())
    }

    #[test_case(r#"["secret_pii"]"#)]
    #[test_case(r#"{"k": "secret_pii"}"#)]
    fn string_rejects_invalid_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("s", Type::String)?;
        let col = map.get("s").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        assert_eq!(
            err.to_string(),
            "invalid value for field 's': expected STRING",
            "{json}"
        );
        Ok(())
    }

    #[test]
    fn string_rejects_invalid_unicode_escape() -> anyhow::Result<()> {
        let map = column_map("s", Type::String)?;
        let col = map.get("s").context("column present")?;
        let err = encode(col, r#""secret_pii\uD800""#).expect_err("invalid escape should fail");
        assert!(err.is_data(), "{err}");
        assert_eq!(err.to_string(), "invalid string escape for field 's'");
        Ok(())
    }

    #[test]
    fn string_rejects_malformed_json() -> anyhow::Result<()> {
        let map = column_map("s", Type::String)?;
        let col = map.get("s").context("column present")?;
        let err = encode(col, "[1,").expect_err("malformed JSON should fail");
        assert!(!err.is_data(), "{err}");
        Ok(())
    }

    #[test_case(r#""AQIDBA==""#, Some(b"\x01\x02\x03\x04".as_slice()))]
    #[test_case(r#""+//+""#, Some(b"\xfb\xff\xfe".as_slice()))]
    #[test_case(r#""\u0041QIDBA==""#, Some(b"\x01\x02\x03\x04".as_slice()))]
    #[test_case(r#""""#, Some(b"".as_slice()))]
    #[test_case("null", None)]
    fn bytes_values(json: &str, want: Option<&[u8]>) -> anyhow::Result<()> {
        let map = column_map("b", Type::Bytes)?;
        let col = map.get("b").context("column present")?;
        assert_eq!(
            encode(col, json)?,
            want.map(|b| Value::Bytes(Bytes::copy_from_slice(b))),
            "{json}"
        );
        Ok(())
    }

    // Invalid base64 strings (characters, missing padding, URL-safe, trailing bits).
    #[test_case(r#""not base64!""#)]
    #[test_case(r#""AQIDBA""#)]
    #[test_case(r#""-__-""#)]
    #[test_case(r#""AB==""#)]
    // Non-string JSON tokens.
    #[test_case("true")]
    #[test_case("12345")]
    #[test_case("-12345")]
    #[test_case("123.45")]
    fn bytes_rejects_invalid_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("b", Type::Bytes)?;
        let col = map.get("b").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        let want = format!(
            "invalid value for field 'b': expected BYTES at line {} column {}",
            err.line(),
            err.column()
        );
        assert_eq!(err.to_string(), want, "{json}");
        Ok(())
    }

    #[test_case("0", true)]
    #[test_case("42", true)]
    #[test_case("-12.34", true)]
    #[test_case("1e3", true)]
    #[test_case("-0.5e-9", true)]
    #[test_case("1E+400", true)]
    #[test_case("", false)]
    #[test_case("1 ", false)]
    #[test_case("+1", false)]
    #[test_case(".5", false)]
    #[test_case("1.", false)]
    #[test_case("01", false)]
    #[test_case("1e+", false)]
    #[test_case("1.2.3", false)]
    #[test_case("1e1.5", false)]
    fn json_number_syntax(input: &str, want: bool) {
        assert_eq!(is_json_number(input), want, "{input:?}");
    }

    #[test_case(Type::Numeric, "-123.4500", Some("-123.4500"))]
    #[test_case(
        Type::Bignumeric,
        "578960446186580977117854925043439539266.34992332820282019728792003956564819967",
        Some("578960446186580977117854925043439539266.34992332820282019728792003956564819967")
    )]
    #[test_case(Type::Bignumeric, r#""1E+400""#, Some("1E+400"))]
    #[test_case(Type::Numeric, r#""\u00342""#, Some("42"))]
    #[test_case(Type::Numeric, "null", None)]
    fn numeric_values(r#type: Type, json: &str, want: Option<&str>) -> anyhow::Result<()> {
        let map = column_map("n", r#type)?;
        let col = map.get("n").context("column present")?;
        assert_eq!(
            encode(col, json)?,
            want.map(|s| Value::String(s.to_owned())),
            "{json}"
        );
        Ok(())
    }

    #[test_case(Type::Bignumeric, r#""secret_pii""#, "BIGNUMERIC")]
    #[test_case(Type::Numeric, r#""null""#, "NUMERIC")]
    #[test_case(Type::Numeric, "true", "NUMERIC")]
    #[test_case(Type::Numeric, r#"{"k": "secret_pii"}"#, "NUMERIC")]
    fn numeric_rejects_invalid_values(
        r#type: Type,
        json: &str,
        want_type: &str,
    ) -> anyhow::Result<()> {
        let map = column_map("n", r#type)?;
        let col = map.get("n").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        assert_eq!(
            err.to_string(),
            format!("invalid value for field 'n': expected {want_type}"),
            "{json}"
        );
        Ok(())
    }

    #[test]
    fn numeric_rejects_invalid_unicode_escape() -> anyhow::Result<()> {
        let map = column_map("n", Type::Numeric)?;
        let col = map.get("n").context("column present")?;
        let err = encode(col, r#""secret_pii\uD800""#).expect_err("invalid escape should fail");
        assert!(err.is_data(), "{err}");
        assert_eq!(err.to_string(), "invalid string escape for field 'n'");
        Ok(())
    }

    #[test_case(
        r#"{"a": 1, "b": [true, null]}"#,
        Some(r#"{"a": 1, "b": [true, null]}"#)
    )]
    #[test_case(r#"[1, "two", null]"#, Some(r#"[1, "two", null]"#))]
    #[test_case("true", Some("true"))]
    #[test_case("1e400", Some("1e400"))]
    #[test_case(r#""{\"n\": 1e400}""#, Some(r#"{"n": 1e400}"#))]
    #[test_case(r#""\"hello\"""#, Some(r#""hello""#))]
    #[test_case(r#""null""#, Some("null"))]
    #[test_case(r#""\u007b\u007d""#, Some("{}"))]
    #[test_case("null", None)]
    fn json_values(json: &str, want: Option<&str>) -> anyhow::Result<()> {
        let map = column_map("j", Type::Json)?;
        let col = map.get("j").context("column present")?;
        assert_eq!(
            encode(col, json)?,
            want.map(|s| Value::String(s.to_owned())),
            "{json}"
        );
        Ok(())
    }

    #[test_case(r#""secret_pii""#)]
    #[test_case(r#""""#)]
    #[test_case(r#""{\"a\": 1} extra""#)]
    #[test_case(r#""{\"a\":""#)]
    fn json_rejects_invalid_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("j", Type::Json)?;
        let col = map.get("j").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        assert_eq!(
            err.to_string(),
            "invalid value for field 'j': expected JSON",
            "{json}"
        );
        Ok(())
    }

    #[test]
    fn json_rejects_invalid_unicode_escape() -> anyhow::Result<()> {
        let map = column_map("j", Type::Json)?;
        let col = map.get("j").context("column present")?;
        let err = encode(col, r#""secret_pii\uD800""#).expect_err("invalid escape should fail");
        assert!(err.is_data(), "{err}");
        assert_eq!(err.to_string(), "invalid string escape for field 'j'");
        Ok(())
    }

    #[test_case("0", Some(0))]
    #[test_case("-1", Some(-1))]
    #[test_case(r#""1793361600123456""#, Some(1_793_361_600_123_456))]
    #[test_case(r#""2026-10-30T12:00:00.123456Z""#, Some(1_793_361_600_123_456))]
    #[test_case(r#""2026-10-30\u002012:00:00 UTC""#, Some(1_793_361_600_000_000))]
    #[test_case("null", None)]
    fn timestamp_values(json: &str, want: Option<i64>) -> anyhow::Result<()> {
        let map = column_map("ts", Type::Timestamp)?;
        let col = map.get("ts").context("column present")?;
        assert_eq!(encode(col, json)?, want.map(Value::I64), "{json}");
        Ok(())
    }

    #[test_case("9223372036854775808")]
    #[test_case("1.5")]
    #[test_case("true")]
    #[test_case(r#""secret_pii""#)]
    #[test_case(r#"{"k": "secret_pii"}"#)]
    fn timestamp_rejects_invalid_values(json: &str) -> anyhow::Result<()> {
        let map = column_map("ts", Type::Timestamp)?;
        let col = map.get("ts").context("column present")?;
        let err = encode(col, json).expect_err(json);
        assert!(err.is_data(), "{json}: {err}");
        let want = format!(
            "invalid value for field 'ts': expected TIMESTAMP at line {} column {}",
            err.line(),
            err.column()
        );
        assert_eq!(err.to_string(), want, "{json}");
        Ok(())
    }

    #[test_case(Type::Date, r#""2026-11-19""#, Some("2026-11-19"))]
    #[test_case(
        Type::Datetime,
        r#""2026-11-19 12:34:56""#,
        Some("2026-11-19 12:34:56")
    )]
    #[test_case(Type::Time, r#""12:34:56.789""#, Some("12:34:56.789"))]
    #[test_case(Type::Geography, r#""POINT(1 2)""#, Some("POINT(1 2)"))]
    #[test_case(Type::Interval, r#""1-2 3 4:5:6""#, Some("1-2 3 4:5:6"))]
    #[test_case(Type::Date, r#""""#, Some(""))]
    #[test_case(Type::Date, r#""2026\u002d11\u002d19""#, Some("2026-11-19"))]
    #[test_case(Type::Date, "null", None)]
    fn passthrough_string_values(
        r#type: Type,
        json: &str,
        want: Option<&str>,
    ) -> anyhow::Result<()> {
        let map = column_map("col", r#type)?;
        let col = map.get("col").context("column present")?;
        assert_eq!(
            encode(col, json)?,
            want.map(|s| Value::String(s.to_owned()))
        );
        Ok(())
    }

    #[test_case(Type::Date, "true", "DATE")]
    #[test_case(Type::Date, "false", "DATE")]
    #[test_case(Type::Datetime, "0", "DATETIME")]
    #[test_case(Type::Time, "-1", "TIME")]
    #[test_case(Type::Geography, "1.5", "GEOGRAPHY")]
    #[test_case(Type::Interval, r#"["secret_pii"]"#, "INTERVAL")]
    #[test_case(Type::Date, r#"{"secret_pii": 1}"#, "DATE")]
    fn passthrough_string_rejects_non_strings(
        r#type: Type,
        json: &str,
        want_type: &str,
    ) -> anyhow::Result<()> {
        let map = column_map("col", r#type)?;
        let col = map.get("col").context("column present")?;
        let err = encode(col, json).expect_err("non-string should fail");
        assert!(err.is_data(), "{err}");
        let msg = err.to_string();
        assert!(
            msg.starts_with(&format!(
                "invalid value for field 'col': expected {want_type}"
            )),
            "{msg}"
        );
        assert!(!msg.contains("secret_pii"), "{msg}");
        Ok(())
    }
}
