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
    read_rows_response::Rows, read_rows_response::Schema as ReadRowsResponseSchema,
};
use crate::query::arrow::{ArrowStreamDecoder, RecordBatchSource};
use crate::read::Reader;
use arrow::record_batch::RecordBatch;

/// Reads and decodes Arrow [`RecordBatch`]es from a single Storage Read API stream.
#[derive(Debug)]
pub(crate) struct SingleStreamReader {
    reader: Reader,
    decoder: ArrowStreamDecoder,
    pending_buf: arrow::buffer::Buffer,
    schema_loaded: bool,
}

impl SingleStreamReader {
    pub(crate) fn open(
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

        let reader = read_client
            .read_rows()
            .with_options(options)
            .set_read_stream(stream_name)
            .set_offset(0)
            .into_reader();

        Ok(Self {
            reader,
            decoder,
            pending_buf: arrow::buffer::Buffer::from(bytes::Bytes::new()),
            schema_loaded,
        })
    }
}

impl RecordBatchSource for SingleStreamReader {
    async fn next_record_batch(&mut self) -> Result<Option<RecordBatch>, RowError> {
        loop {
            while !self.pending_buf.is_empty() {
                if let Some(record_batch) = self.decoder.decode_buffer(&mut self.pending_buf)?
                    && record_batch.num_rows() > 0
                {
                    return Ok(Some(record_batch));
                }
            }

            let Some(response) = self.reader.next().await.transpose()? else {
                self.decoder.finish()?;
                return Ok(None);
            };

            if !self.schema_loaded {
                match response.schema {
                    Some(ReadRowsResponseSchema::ArrowSchema(arrow_schema))
                        if !arrow_schema.serialized_schema.is_empty() =>
                    {
                        self.decoder
                            .set_schema_bytes(arrow_schema.serialized_schema)?;
                        self.schema_loaded = true;
                    }
                    Some(ReadRowsResponseSchema::ArrowSchema(_)) | None => {}
                    Some(_) => {
                        return Err(RowError::InvalidRowFormat(
                            "unexpected non-Arrow schema in ReadRowsResponse".into(),
                        ));
                    }
                }
            }

            match response.rows {
                Some(Rows::ArrowRecordBatch(batch)) => {
                    self.pending_buf = arrow::buffer::Buffer::from(batch.serialized_record_batch);
                }
                None => {}
                Some(_) => {
                    return Err(RowError::InvalidRowFormat(
                        "unexpected non-Arrow rows in ReadRowsResponse".into(),
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ArrowRecordBatch, ReadRowsResponse};
    use crate::query::storage_reader::tests::{
        TestResult, arrow_batch_response, arrow_schema_response, encode_int64_schema_and_batch,
    };
    use crate::query::tests::MockRead;
    use arrow::array::Int64Array;
    use google_cloud_gax::error::Error as GaxError;
    use google_cloud_gax::error::rpc::{Code, Status};
    use google_cloud_gax::streaming::ResponseStream;
    use tokio::sync::mpsc;

    #[test]
    fn test_single_stream_reader_is_send() {
        fn assert_send<T: Send>(_: T) {}

        static_assertions::assert_impl_all!(SingleStreamReader: Send);

        let _check_futures = |single: &mut SingleStreamReader| {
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
        )?;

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

    #[tokio::test(start_paused = true)]
    async fn test_single_stream_reader_reconnects_on_transient_errors() -> TestResult {
        let (schema_bytes, batch1_bytes) = encode_int64_schema_and_batch(vec![10, 20])?;
        let (_, batch2_bytes) = encode_int64_schema_and_batch(vec![30, 40])?;

        let mut seq = mockall::Sequence::new();
        let mut mock_read = MockRead::new();

        // Attempt 1: transient failure on initial connect.
        mock_read
            .expect_read_rows()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|req, opts| {
                assert_eq!(req.read_stream, "sessions/s1/streams/0");
                assert_eq!(req.offset, 0);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                Err(GaxError::service(
                    Status::default()
                        .set_code(Code::Unavailable)
                        .set_message("connect unavailable"),
                ))
            });

        // Attempt 2: yields schema + first batch (2 rows), then transient mid-stream error.
        let schema1 = schema_bytes.clone();
        mock_read
            .expect_read_rows()
            .times(1)
            .in_sequence(&mut seq)
            .return_once(move |req, opts| {
                assert_eq!(req.offset, 0);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                let (tx, rx) = mpsc::channel(3);
                tx.try_send(Ok(arrow_schema_response(schema1)))
                    .expect("channel has capacity");
                tx.try_send(Ok(arrow_batch_response(batch1_bytes).set_row_count(2)))
                    .expect("channel has capacity");
                tx.try_send(Err(GaxError::service(
                    Status::default()
                        .set_code(Code::Unavailable)
                        .set_message("mid-stream disconnect"),
                )))
                .expect("channel has capacity");
                Ok(ResponseStream::from(rx))
            });

        // Attempt 3: reconnects at offset = 2, receives repeated schema + second batch.
        mock_read
            .expect_read_rows()
            .times(1)
            .in_sequence(&mut seq)
            .return_once(move |req, opts| {
                assert_eq!(req.offset, 2);
                assert_eq!(opts.quota_project().as_deref(), Some("quota-proj"));
                let (tx, rx) = mpsc::channel(2);
                tx.try_send(Ok(arrow_schema_response(schema_bytes)))
                    .expect("channel has capacity");
                tx.try_send(Ok(arrow_batch_response(batch2_bytes).set_row_count(2)))
                    .expect("channel has capacity");
                Ok(ResponseStream::from(rx))
            });

        let read_client = crate::client::Read::from_stub(mock_read);
        let mut options = RequestOptions::default();
        options.set_quota_project("quota-proj");

        let mut reader = SingleStreamReader::open(
            &read_client,
            "sessions/s1/streams/0".to_string(),
            None,
            options,
        )?;

        let mut got = Vec::new();
        while let Some(batch) = reader.next_record_batch().await? {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column");
            got.extend_from_slice(col.values());
        }
        assert_eq!(got, vec![10, 20, 30, 40]);
        Ok(())
    }

    #[tokio::test]
    async fn test_single_stream_reader_drains_multiple_batches_in_one_response() -> TestResult {
        let (schema_bytes, batch1_bytes) = encode_int64_schema_and_batch(vec![1, 2])?;
        let (_, batch2_bytes) = encode_int64_schema_and_batch(vec![3, 4])?;
        let mut combined = Vec::with_capacity(batch1_bytes.len() + batch2_bytes.len());
        combined.extend_from_slice(&batch1_bytes);
        combined.extend_from_slice(&batch2_bytes);

        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(arrow_batch_response(bytes::Bytes::from(combined))))
            .await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let read_client = crate::client::Read::from_stub(mock_read);
        let mut reader = SingleStreamReader::open(
            &read_client,
            "sessions/s1/streams/0".to_string(),
            Some(&schema_bytes),
            RequestOptions::default(),
        )?;

        let mut got = Vec::new();
        while let Some(batch) = reader.next_record_batch().await? {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array column");
            got.extend_from_slice(col.values());
        }
        assert_eq!(got, vec![1, 2, 3, 4]);
        Ok(())
    }

    #[tokio::test]
    async fn test_single_stream_reader_rejects_truncated_ipc_frame_at_eof() -> TestResult {
        let (schema_bytes, batch_bytes) = encode_int64_schema_and_batch(vec![1, 2])?;
        let truncated = batch_bytes.slice(..batch_bytes.len() - 10);

        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(arrow_batch_response(truncated))).await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let read_client = crate::client::Read::from_stub(mock_read);
        let mut reader = SingleStreamReader::open(
            &read_client,
            "sessions/s1/streams/0".to_string(),
            Some(&schema_bytes),
            RequestOptions::default(),
        )?;

        let err = reader
            .next_record_batch()
            .await
            .expect_err("truncated final IPC frame must fail");
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn test_single_stream_reader_rejects_non_arrow_payload() -> TestResult {
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(
            ReadRowsResponse::default().set_rows(Rows::AvroRows(Box::default()))
        ))
        .await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let read_client = crate::client::Read::from_stub(mock_read);
        let mut reader = SingleStreamReader::open(
            &read_client,
            "sessions/s1/streams/0".to_string(),
            None,
            RequestOptions::default(),
        )?;
        let err = reader
            .next_record_batch()
            .await
            .expect_err("non-Arrow rows must fail");
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");

        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(ReadRowsResponse::default()
            .set_schema(ReadRowsResponseSchema::AvroSchema(Box::default()))))
            .await?;
        drop(tx);

        let mut mock_read = MockRead::new();
        mock_read
            .expect_read_rows()
            .times(1)
            .return_once(move |_, _| Ok(ResponseStream::from(rx)));

        let read_client = crate::client::Read::from_stub(mock_read);
        let mut reader = SingleStreamReader::open(
            &read_client,
            "sessions/s1/streams/0".to_string(),
            None,
            RequestOptions::default(),
        )?;
        let err = reader
            .next_record_batch()
            .await
            .expect_err("non-Arrow schema must fail");
        assert!(matches!(err, RowError::InvalidRowFormat(_)), "{err:?}");
        Ok(())
    }
}
