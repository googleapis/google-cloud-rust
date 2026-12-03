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

use crate::RequestOptions;
use crate::client::Read as ReadClient;
use crate::error::RowError;
use crate::model::{
    ReadRowsResponse, read_rows_response::Rows,
    read_rows_response::Schema as ReadRowsResponseSchema,
};
use crate::query::arrow::{ArrowStreamDecoder, RecordBatchSource};
use arrow::record_batch::RecordBatch;
use google_cloud_gax::streaming::ResponseStream;

/// Reads and decodes Arrow [`RecordBatch`]es from a single Storage Read API stream.
#[derive(Debug)]
pub(crate) struct SingleStreamReader {
    stream: ResponseStream<ReadRowsResponse>,
    decoder: ArrowStreamDecoder,
    schema_loaded: bool,
}

impl SingleStreamReader {
    pub(crate) async fn open(
        read_client: &ReadClient,
        stream_name: String,
        session_schema: Option<&bytes::Bytes>,
        options: RequestOptions,
    ) -> Result<Self, RowError> {
        let mut decoder = ArrowStreamDecoder::new();
        let mut schema_loaded = false;
        if let Some(schema_bytes) = session_schema
            && !schema_bytes.is_empty()
        {
            decoder.set_schema_bytes(schema_bytes.clone())?;
            schema_loaded = true;
        }

        let stream = read_client
            .read_rows()
            .with_options(options)
            .set_read_stream(stream_name)
            .set_offset(0)
            .send()
            .await?;

        Ok(Self {
            stream,
            decoder,
            schema_loaded,
        })
    }
}

impl RecordBatchSource for SingleStreamReader {
    async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>, RowError> {
        while let Some(response) = self.stream.next().await.transpose()? {
            if !self.schema_loaded
                && let Some(ReadRowsResponseSchema::ArrowSchema(arrow_schema)) = response.schema
                && !arrow_schema.serialized_schema.is_empty()
            {
                self.decoder
                    .set_schema_bytes(arrow_schema.serialized_schema)?;
                self.schema_loaded = true;
            }

            if let Some(Rows::ArrowRecordBatch(batch)) = response.rows
                && let Some(record_batch) =
                    self.decoder.decode_batch(batch.serialized_record_batch)?
                && record_batch.num_rows() > 0
            {
                return Ok(Some(record_batch));
            }
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ArrowRecordBatch;
    use crate::query::storage_reader::tests::{TestResult, encode_int64_schema_and_batch};
    use crate::query::tests::MockRead;
    use arrow::array::Int64Array;
    use tokio::sync::mpsc;

    #[test]
    fn test_single_stream_reader_is_send() {
        fn assert_send<T: Send>(_: T) {}

        static_assertions::assert_impl_all!(SingleStreamReader: Send);

        let _check_futures =
            |read_client: &ReadClient, single: &mut SingleStreamReader, options: RequestOptions| {
                assert_send(SingleStreamReader::open(
                    read_client,
                    String::new(),
                    None,
                    options,
                ));
                assert_send(single.next_record_batch());
            };
    }

    #[tokio::test]
    async fn test_single_stream_reader_uses_session_schema_and_options() -> TestResult {
        let (schema_bytes, batch_bytes) = encode_int64_schema_and_batch(vec![10, 20])?;

        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(ReadRowsResponse::default().set_rows(
            Rows::ArrowRecordBatch(Box::new(
                ArrowRecordBatch::default().set_serialized_record_batch(batch_bytes),
            )),
        )))
        .await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |req, opts| {
                assert_eq!(req.read_stream, "sessions/s1/streams/0");
                assert_eq!(req.offset, 0);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                Ok(ResponseStream::from(rx))
            });

        let read_client = crate::client::Read::from_stub(mock_read);
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");

        let mut reader = SingleStreamReader::open(
            &read_client,
            "sessions/s1/streams/0".to_string(),
            Some(&schema_bytes),
            options,
        )
        .await?;

        let batch = reader
            .next_record_batch()
            .await?
            .expect("should yield batch");
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column")
                .values(),
            &[10, 20]
        );
        assert!(reader.next_record_batch().await?.is_none());
        Ok(())
    }
}
