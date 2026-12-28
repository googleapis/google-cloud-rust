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

use super::super::append_future::AppendFuture;
use super::super::dispatcher::Dispatcher;
#[cfg(google_cloud_unstable_bigquery_json_write)]
use super::super::error::AppendError;
use super::super::format::RequestError;
use crate::model::AppendRowsRequest;
use std::sync::Arc;
use tokio::sync::oneshot;

/// A request builder for appending rows to the default stream.
#[derive(Clone, Debug)]
pub struct Append {
    inner: Arc<Dispatcher>,
    req: Result<AppendRowsRequest, RequestError>,
}

impl Append {
    pub(crate) fn new(
        inner: Arc<Dispatcher>,
        req: Result<AppendRowsRequest, RequestError>,
    ) -> Self {
        Self { inner, req }
    }

    /// Append rows to the stream.
    ///
    /// Applications are encouraged to queue up requests and await their
    /// responses independently.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_bigquery::write::format::Arrow;
    /// # use google_cloud_bigquery::write::DefaultWriter;
    /// # async fn sample(writer: DefaultWriter<Arrow>) -> anyhow::Result<()> {
    /// let f1 = writer.append(rows()).send();
    /// let f2 = writer.append(rows()).send();
    ///
    /// let resp1 = f1.await?;
    /// let resp2 = f2.await?;
    /// # Ok(()) }
    ///
    /// use google_cloud_bigquery::model::ArrowRecordBatch;
    /// fn rows() -> ArrowRecordBatch {
    ///   todo!("Define your rows...")
    /// }
    /// ```
    pub fn send(self) -> AppendFuture {
        let req = match self.req {
            Ok(req) => req,
            #[cfg(google_cloud_unstable_bigquery_json_write)]
            Err(row_errors) => {
                return AppendFuture::from_future(async move {
                    Err(AppendError::InvalidRows { row_errors })
                });
            }
            #[cfg(not(google_cloud_unstable_bigquery_json_write))]
            Err(never) => match never {},
        };
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let res = self.inner.send(req).await;
            let _ = tx.send(res);
        });
        AppendFuture::new(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use crate::error::AppendError;
    use crate::google::cloud::bigquery::storage::v1;
    use crate::google::cloud::bigquery::storage::v1::append_rows_response::{
        AppendResult, Response,
    };
    use crate::model::TableSchema;
    #[cfg(google_cloud_unstable_bigquery_json_write)]
    use crate::model::{RowError, row_error::RowErrorCode};
    use crate::write::test::*;
    use static_assertions::assert_impl_all;
    use tokio::sync::mpsc;

    assert_impl_all!(Append: Clone, std::fmt::Debug, Send, Sync);
    assert_impl_all!(AppendFuture: std::future::Future, std::fmt::Debug, Send);

    #[tokio::test]
    async fn success() -> anyhow::Result<()> {
        let (req_tx, mut req_rx) = mpsc::unbounded_channel();
        let dispatcher = test_dispatcher(req_tx).await?;
        let req = AppendRowsRequest::new().set_write_stream(write_stream());

        let builder = Append::new(dispatcher, Ok(req));
        let handle = tokio::spawn(async move { builder.send().await });

        // Receive and verify the request
        let write = req_rx.recv().await.expect("should receive request");
        assert_eq!(write.req.write_stream, write_stream());

        // Provide a successful response
        let resp = v1::AppendRowsResponse {
            response: Some(Response::AppendResult(AppendResult::default())),
            write_stream: write_stream(),
            updated_schema: Some(v1::TableSchema::default()),
            ..Default::default()
        };
        write
            .resp_tx
            .send(Ok(resp))
            .expect("sending on channel always succeeds");

        let resp = handle.await??;
        assert_eq!(resp.offset, None);
        assert_eq!(resp.updated_schema, Some(TableSchema::default()));
        Ok(())
    }

    #[tokio::test]
    async fn stream_closed() -> anyhow::Result<()> {
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let dispatcher = test_dispatcher(req_tx).await?;
        let req = AppendRowsRequest::new().set_write_stream(write_stream());

        let builder = Append::new(dispatcher, Ok(req));
        let handle = tokio::spawn(async move { builder.send().await });

        // Simulate a stream closure
        drop(req_rx);

        let err = handle.await?.expect_err("should return an error");
        assert!(matches!(err, AppendError::UnexpectedEndOfStream));
        Ok(())
    }

    #[tokio::test]
    async fn rpc_error() -> anyhow::Result<()> {
        let (req_tx, mut req_rx) = mpsc::unbounded_channel();
        let dispatcher = test_dispatcher(req_tx).await?;
        let req = AppendRowsRequest::new().set_write_stream(write_stream());

        let builder = Append::new(dispatcher, Ok(req));
        let handle = tokio::spawn(async move { builder.send().await });

        // Simulate a stream ending in a known error
        let write = req_rx.recv().await.expect("should receive request");
        let append_err: AppendError = Error::io("fail").into();
        write
            .resp_tx
            .send(Err(append_err))
            .expect("sending on channel always succeeds");

        let err = handle.await?.expect_err("should return an error");
        assert!(matches!(err, AppendError::Rpc { source: _ }));
        Ok(())
    }

    #[tokio::test]
    async fn row_errors() -> anyhow::Result<()> {
        let (req_tx, mut req_rx) = mpsc::unbounded_channel();
        let dispatcher = test_dispatcher(req_tx).await?;
        let req = AppendRowsRequest::new().set_write_stream(write_stream());

        let builder = Append::new(dispatcher, Ok(req));
        let handle = tokio::spawn(async move { builder.send().await });

        let write = req_rx.recv().await.expect("should receive request");

        let row_error = v1::RowError {
            index: 42,
            code: v1::row_error::RowErrorCode::FieldsError as i32,
            message: "fail".to_string(),
        };
        let resp = v1::AppendRowsResponse {
            row_errors: vec![row_error],
            write_stream: write_stream(),
            ..Default::default()
        };
        write
            .resp_tx
            .send(Ok(resp))
            .expect("sending on channel always succeeds");

        let err = handle.await?.expect_err("should return an error");
        assert!(matches!(err, AppendError::RowErrors { .. }));
        Ok(())
    }

    #[cfg(google_cloud_unstable_bigquery_json_write)]
    #[tokio::test]
    async fn invalid_rows() -> anyhow::Result<()> {
        let (req_tx, mut req_rx) = mpsc::unbounded_channel();
        let dispatcher = test_dispatcher(req_tx).await?;
        let expected = vec![
            RowError::new()
                .set_index(1)
                .set_code(RowErrorCode::FieldsError)
                .set_message("invalid value for field 'id': expected INT64"),
        ];

        let builder = Append::new(dispatcher, Err(expected.clone()));
        let err = builder.send().await.expect_err("should fail");
        assert!(
            matches!(&err, AppendError::InvalidRows { row_errors } if row_errors == &expected),
            "unexpected error: {err:?}"
        );
        let res = req_rx.try_recv();
        assert!(
            matches!(res, Err(mpsc::error::TryRecvError::Disconnected)),
            "expected no request to be sent, got: {res:?}"
        );
        Ok(())
    }
}
