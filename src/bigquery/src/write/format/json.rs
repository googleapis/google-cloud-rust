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

use crate::model::append_rows_request::ProtoData;
use crate::model::{AppendRowsRequest, ProtoSchema, TableSchema};
use crate::write::JsonRows;
use crate::write::json::BatchEncoder;
use crate::write::schema::{SchemaError, build_message_descriptor, table_schema_to_descriptor};

/// Represents the JSON data format for a writer.
///
/// Each row in [`JsonRows`] is encoded against the destination table's schema
/// into protobuf bytes before sending to BigQuery.
#[derive(Debug)]
pub struct Json {
    schema: ProtoSchema,
    encoder: BatchEncoder,
}

impl Json {
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) fn from_table_schema(schema: &TableSchema) -> Result<Self, SchemaError> {
        let descriptor = table_schema_to_descriptor(schema)?;
        let message_descriptor = build_message_descriptor(descriptor.clone())?;
        let encoder = BatchEncoder::new(message_descriptor, &schema.fields);
        Ok(Self {
            schema: ProtoSchema::new().set_proto_descriptor(descriptor),
            encoder,
        })
    }
}

impl super::DataFormat for Json {
    type Rows = JsonRows;
}

impl super::sealed::DataFormat for Json {
    fn format_name(&self) -> &'static str {
        "json"
    }

    fn make_request(
        &self,
        write_stream: &str,
        rows: JsonRows,
    ) -> Result<AppendRowsRequest, super::RequestError> {
        let proto_rows = self.encoder.encode_rows(&rows.rows)?;
        Ok(AppendRowsRequest::new()
            .set_write_stream(write_stream)
            .set_proto_rows(
                ProtoData::new()
                    .set_writer_schema(self.schema.clone())
                    .set_rows(proto_rows),
            ))
    }
}

#[cfg(test)]
mod tests {
    use super::super::sealed::DataFormat;
    use super::*;
    use crate::model::TableFieldSchema;
    use crate::model::row_error::RowErrorCode;
    use crate::model::table_field_schema::Type;
    use crate::write::test::write_stream;
    use anyhow::Context;
    use prost_reflect::{DynamicMessage, Value};
    use static_assertions::assert_impl_all;

    assert_impl_all!(Json: std::fmt::Debug, Send, Sync);

    fn table_schema() -> TableSchema {
        TableSchema::new().set_fields([
            TableFieldSchema::new().set_name("id").set_type(Type::Int64),
            TableFieldSchema::new()
                .set_name("name")
                .set_type(Type::String),
        ])
    }

    #[test]
    fn format_name() -> anyhow::Result<()> {
        let f = Json::from_table_schema(&table_schema())?;
        assert_eq!(f.format_name(), "json");
        assert!(format!("{f:?}").contains("Json"));
        Ok(())
    }

    #[test]
    fn from_table_schema_rejects_unsupported_schema() {
        let schema = TableSchema::new().set_fields([TableFieldSchema::new()
            .set_name("bad name")
            .set_type(Type::String)]);
        let err = Json::from_table_schema(&schema).expect_err("invalid column name should fail");
        assert!(err.to_string().contains("bad name"), "{err}");
    }

    #[test]
    fn request() -> anyhow::Result<()> {
        let f = Json::from_table_schema(&table_schema())?;

        let rows = JsonRows::new([r#"{"id": 1, "NAME": "alice"}"#]);
        let req = f
            .make_request(&write_stream(), rows)
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        assert_eq!(req.write_stream, write_stream());

        let data = req.proto_rows().context("proto rows should be set")?;
        let writer_schema = data
            .writer_schema
            .as_ref()
            .context("schema should be set")?;
        let descriptor = writer_schema
            .proto_descriptor
            .clone()
            .context("descriptor should be set")?;
        let root = build_message_descriptor(descriptor)?;

        let proto_rows = data.rows.as_ref().context("rows should be set")?;
        assert_eq!(proto_rows.serialized_rows.len(), 1);
        let mut row = DynamicMessage::decode(root, proto_rows.serialized_rows[0].clone())?;
        assert_eq!(row.take_field_by_name("id"), Some(Value::I64(1)));
        assert_eq!(
            row.take_field_by_name("name"),
            Some(Value::String("alice".to_string()))
        );

        let empty = f
            .make_request(&write_stream(), JsonRows::default())
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        assert_eq!(empty.write_stream, write_stream());
        let empty_data = empty
            .proto_rows()
            .context("empty proto rows should be set")?;
        assert_eq!(empty_data.writer_schema.as_ref(), Some(writer_schema));
        let empty_rows = empty_data
            .rows
            .as_ref()
            .context("empty rows should be set")?;
        assert!(empty_rows.serialized_rows.is_empty());
        Ok(())
    }

    #[test]
    fn request_rejects_invalid_rows() -> anyhow::Result<()> {
        let f = Json::from_table_schema(&table_schema())?;
        let rows = JsonRows::new([r#"{"id": 1}"#, r#"{"id": "bad"}"#]);

        let errs = f
            .make_request(&write_stream(), rows)
            .expect_err("invalid rows should fail");
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].index, 1);
        assert_eq!(errs[0].code, RowErrorCode::FieldsError);
        Ok(())
    }
}
