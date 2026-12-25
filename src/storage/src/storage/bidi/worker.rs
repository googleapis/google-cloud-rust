// Copyright 2025 Google LLC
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

use super::active_read::ActiveRead;
use super::connector::{Connection, Connector};
use super::{Client, TonicStreaming};
use crate::error::ReadError;
use crate::google::storage::v2::{BidiReadObjectRequest, BidiReadObjectResponse, ObjectRangeData};
use gaxi::grpc::tonic::{Result as TonicResult, Status};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc::{Receiver, Sender};

type ReadResult<T> = std::result::Result<T, ReadError>;
type LoopResult<T> = std::result::Result<T, Arc<crate::Error>>;

#[derive(Debug)]
pub struct Worker<C> {
    next_range_id: i64,
    ranges: HashMap<i64, ActiveRead>,
    connector: Connector<C>,
}

impl<C> Worker<C> {
    pub fn new(connector: Connector<C>, request_ranges: Vec<ActiveRead>) -> Self {
        let ranges = HashMap::from_iter(
            request_ranges
                .into_iter()
                .enumerate()
                .map(|(id, r)| (id as i64, r)),
        );
        let next_range_id = ranges.len() as i64;
        Self {
            next_range_id,
            ranges,
            connector,
        }
    }
}

impl<C> Worker<C>
where
    C: Client + Clone + 'static,
    <C as Client>::Stream: TonicStreaming,
{
    pub async fn run(
        mut self,
        initial: BidiReadObjectResponse,
        connection: Connection<C::Stream>,
        mut requests: Receiver<ActiveRead>,
    ) -> LoopResult<()> {
        let mut ranges = Vec::new();
        let (mut rx, mut tx) = (connection.rx, connection.tx);
        // Keep `requests` open until the `ObjectDescriptor` and all readers are
        // dropped, even after an unrecoverable stream error. Exiting early would
        // close the channel and lose the original stream error `e` for later
        // `read_range()` calls, falling back to a generic interruption error.
        let error = match self.handle_response_success(initial).await {
            Err(e) => Some(e),
            Ok(()) => loop {
                tokio::select! {
                    m = rx.next_message() => {
                        match self.handle_response(m).await {
                            // An unrecoverable in the stream or its data, return
                            // the error.
                            Err(e) => break Some(e),
                            // New message on the stream handled successfully,
                            // continue.
                            Ok(None) => {},
                            // The stream reconnected successfully, update the local
                            // variables and continue.
                            Ok(Some(connection)) => {
                                (rx, tx) = (connection.rx, connection.tx);
                            }
                        };
                    },
                    r = requests.recv_many(&mut ranges, 16) => {
                        if r == 0 {
                            break None;
                        };
                        self.insert_ranges(&tx, std::mem::take(&mut ranges)).await;
                    },
                }
            },
        };
        drop(rx);
        drop(tx);
        let Some(e) = error else {
            // The `requests` queue is closed, so there are no more readers.
            return Ok(());
        };
        // Return errors for any future readers.
        while let Some(mut r) = requests.recv().await {
            tracing::debug!("sending error after closed stream: {e:?}");
            r.interrupted(e.clone());
        }
        Err(e)
    }

    pub async fn handle_response(
        &mut self,
        message: TonicResult<Option<BidiReadObjectResponse>>,
    ) -> LoopResult<Option<Connection<C::Stream>>> {
        let response = match message {
            Ok(Some(r)) => r,
            // The server should keep the stream open until `run()` closes the
            // send side. Fail all reads instead of reconnecting, as the default
            // resume policy would retry `OK` closes without a limit or backoff.
            Ok(None) => {
                let error = Arc::new(crate::Error::io(
                    "bidi_read_object stream closed unexpectedly",
                ));
                self.close_readers(error.clone());
                return Err(error);
            }
            Err(status) => return self.reconnect(status).await,
        };
        self.handle_response_success(response).await?;
        Ok(None)
    }

    pub async fn handle_response_success(
        &mut self,
        response: BidiReadObjectResponse,
    ) -> LoopResult<()> {
        if let Err(e) = self.handle_ranges(response.object_data_ranges).await {
            // An error in the response. These are not recoverable.
            let error = Arc::new(e);
            self.close_readers(error.clone());
            return Err(error);
        }
        Ok(())
    }

    async fn handle_ranges(&mut self, data: Vec<ObjectRangeData>) -> crate::Result<()> {
        // The worker owns all ranges. Process frames in order, applying bounded
        // backpressure to the shared stream while a reader's queue is full.
        for response in data {
            self.handle_range_data(response)
                .await
                .map_err(crate::Error::io)?;
        }
        Ok(())
    }

    async fn reconnect(&mut self, status: Status) -> LoopResult<Option<Connection<C::Stream>>> {
        let mut ranges = Vec::new();
        self.ranges.retain(|id, r| match r.as_proto(*id) {
            Some(proto) => {
                ranges.push(proto);
                true
            }
            None => false,
        });
        let (response, _headers, connection) = match self.connector.reconnect(status, ranges).await
        {
            Err(e) => {
                let error = Arc::new(e);
                self.close_readers(error.clone());
                return Err(error);
            }
            Ok(t) => t,
        };
        self.handle_response_success(response).await?;
        Ok(Some(connection))
    }

    fn close_readers(&mut self, error: Arc<crate::Error>) {
        for (_, mut active) in self.ranges.drain() {
            active.interrupted(error.clone());
        }
    }

    async fn insert_ranges(
        &mut self,
        tx: &Sender<BidiReadObjectRequest>,
        readers: Vec<ActiveRead>,
    ) {
        let mut ranges = Vec::new();
        for r in readers {
            let id = self.next_range_id;
            let Some(request) = r.as_proto(id) else {
                continue;
            };
            self.next_range_id += 1;
            self.ranges.insert(id, r);
            ranges.push(request);
        }
        if ranges.is_empty() {
            return;
        }
        let request = BidiReadObjectRequest {
            read_ranges: ranges,
            ..BidiReadObjectRequest::default()
        };
        // If this fails the main loop will reconnect the stream and include the
        // newly inserted range in the initial request to resume all the ranged
        // reads.
        if let Err(e) = tx.send(request).await {
            tracing::error!("error sending read range request: {e:?}");
        }
    }

    async fn handle_range_data(&mut self, response: ObjectRangeData) -> ReadResult<()> {
        let range = response
            .read_range
            .ok_or_else(|| ReadError::InvalidBidiStreamingReadResponse("missing range".into()))?;
        let pending = self.ranges.get_mut(&range.read_id).ok_or_else(|| {
            ReadError::InvalidBidiStreamingReadResponse(
                format!("unknown read id ({})", range.read_id).into(),
            )
        })?;
        // Keep the entry on validation failure so close_readers can propagate the cause.
        pending
            .handle_data(response.checksummed_data, range, response.range_end)
            .await?;
        if response.range_end {
            self.ranges.remove(&range.read_id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::mocks::{MockTestClient, mock_connector, mock_stream};
    use super::super::range_reader::RangeReader;
    use super::super::tests::{proto_range_id, redirect_status};
    use super::*;
    use crate::google::storage::v2::{
        BidiReadHandle, BidiReadObjectSpec, ChecksummedData, Object, ReadRange as ProtoRange,
    };
    use crate::model_ext::ReadRange;
    use crate::read_object::dynamic::ReadObjectResponse as _;
    use crate::storage::bidi::tests::permanent_error;
    use futures::FutureExt as _;
    use gaxi::grpc::tonic::Response as TonicResponse;
    use std::error::Error as _;
    use test_case::test_case;

    #[tokio::test]
    async fn run_immediately_closed() -> anyhow::Result<()> {
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(1);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let connection = Connection::new(request_tx, response_rx);

        let mut mock = MockTestClient::new();
        mock.expect_start().never();

        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let handle = tokio::spawn(worker.run(BidiReadObjectResponse::default(), connection, rx));
        // Closing the stream without an error should not attempt a reconnect.
        drop(response_tx);
        // Wait until the worker gives up on the stream and drops its sender.
        let got = request_rx.recv().await;
        assert!(got.is_none(), "{got:?}");

        // Reads sent after the close should fail instead of ending cleanly.
        let mut reader = start_read(&tx, ReadRange::segment(100, 100)).await;
        assert!(interruption(&mut reader).await.is_io());
        drop(reader);

        // The worker returns the error once the `requests` queue closes.
        drop(tx);
        let err = handle.await?.unwrap_err();
        assert!(err.is_io(), "{err:?}");
        assert!(err.to_string().contains("closed unexpectedly"), "{err}");
        Ok(())
    }

    #[test_case(true)]
    #[test_case(false)]
    #[tokio::test]
    async fn run_bad_response(range_end: bool) -> anyhow::Result<()> {
        let (request_tx, _request_rx) = tokio::sync::mpsc::channel(1);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let connection = Connection::new(request_tx, response_rx);

        // Simulate a response for an unexpected read id.
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![ObjectRangeData {
                read_range: Some(proto_range_id(0, 100, -123)),
                range_end,
                ..ObjectRangeData::default()
            }],
            ..BidiReadObjectResponse::default()
        };
        response_tx.send(Ok(response)).await?;
        let mut mock = MockTestClient::new();
        mock.expect_start().never();

        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let handle = tokio::spawn(worker.run(BidiReadObjectResponse::default(), connection, rx));
        // Wait until the response_tx/response_rx pair is closed, then close the
        // request queue to terminate the worker thread.
        response_tx.closed().await;
        drop(tx);
        let err = handle.await?.unwrap_err();
        assert!(err.is_transport(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::InvalidBidiStreamingReadResponse(_))),
            "{err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn run_reconnect() -> anyhow::Result<()> {
        let (request_tx, _request_rx) = tokio::sync::mpsc::channel(1);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let connection = Connection::new(request_tx, response_rx);

        // Simulate a redirect response.
        response_tx
            .send(Err(redirect_status("redirect-01")))
            .await?;
        let mut mock = MockTestClient::new();
        let (reconnected_tx, reconnected_rx) = tokio::sync::oneshot::channel();
        mock.expect_start().return_once(move |_, _, _, _, _, _| {
            let _ = reconnected_tx.send(());
            Err(permanent_error())
        });

        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let handle = tokio::spawn(worker.run(BidiReadObjectResponse::default(), connection, rx));
        // Wait until the reconnect call is made, then close the
        // request queue to terminate the worker thread.
        reconnected_rx.await?;
        drop(tx);
        let err = handle.await?.unwrap_err();
        assert_eq!(err.status(), permanent_error().status());
        Ok(())
    }

    #[tokio::test]
    async fn run_stop_on_closed_requests() -> anyhow::Result<()> {
        let (request_tx, _request_rx) = tokio::sync::mpsc::channel(1);
        let (_response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let connection = Connection::new(request_tx, response_rx);

        let mut mock = MockTestClient::new();
        mock.expect_start().never();

        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        drop(tx);
        worker
            .run(BidiReadObjectResponse::default(), connection, rx)
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn run_partial_read() -> anyhow::Result<()> {
        let SuccessfulReadSetup {
            join,
            response_tx,
            request,
            mut reader,
            tx,
        } = set_up_successful_read().await;

        // Simulate a response for a partial read.
        let content = bytes::Bytes::from_owner(String::from_iter((0..100).map(|_| 'x')));
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![ObjectRangeData {
                read_range: Some(proto_range_id(100, content.len() as i64, request.read_id)),
                checksummed_data: Some(ChecksummedData {
                    content: content.clone(),
                    ..ChecksummedData::default()
                }),
                ..ObjectRangeData::default()
            }],
            ..BidiReadObjectResponse::default()
        };
        response_tx.send(Ok(response)).await?;

        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref b)) if *b == content), "{got:?}");
        assert!(reader.next().now_or_never().is_none());
        drop(tx);
        // The reader keeps the request queue open even after descriptor drop.
        join.abort();
        assert!(join.await.unwrap_err().is_cancelled());

        // After the background thread ends without explicit completion, the
        // reader surfaces an interruption error instead of silent EOF.
        assert!(interruption(&mut reader).await.is_io());
        drop(reader);
        Ok(())
    }

    #[tokio::test]
    async fn run_closed_with_partial_read() -> anyhow::Result<()> {
        let SuccessfulReadSetup {
            join,
            response_tx,
            request,
            mut reader,
            tx,
        } = set_up_successful_read().await;

        // 1. Send part of the range, then close the stream with `OK`.
        let content = bytes::Bytes::from_owner(String::from_iter((0..50).map(|_| 'x')));
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![ObjectRangeData {
                read_range: Some(proto_range_id(100, content.len() as i64, request.read_id)),
                checksummed_data: Some(ChecksummedData {
                    content: content.clone(),
                    ..ChecksummedData::default()
                }),
                ..ObjectRangeData::default()
            }],
            ..BidiReadObjectResponse::default()
        };
        response_tx.send(Ok(response)).await?;
        drop(response_tx);

        // 2. The read in progress should fail instead of ending early.
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref b)) if *b == content), "{got:?}");
        assert!(interruption(&mut reader).await.is_io());
        drop(reader);

        // 3. Reads sent after the close should fail too.
        let mut reader = start_read(&tx, ReadRange::segment(200, 100)).await;
        assert!(interruption(&mut reader).await.is_io());
        drop(reader);

        // 4. The worker returns the error once the `requests` queue closes.
        drop(tx);
        let err = join.await?.unwrap_err();
        assert!(err.is_io(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn run_full_read() -> anyhow::Result<()> {
        let SuccessfulReadSetup {
            join,
            response_tx,
            request,
            mut reader,
            tx,
        } = set_up_successful_read().await;

        // Simulate a response for a full read.
        let content = bytes::Bytes::from_owner(String::from_iter((0..100).map(|_| 'x')));
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![ObjectRangeData {
                read_range: Some(proto_range_id(100, content.len() as i64, request.read_id)),
                range_end: true,
                checksummed_data: Some(ChecksummedData {
                    content: content.clone(),
                    ..ChecksummedData::default()
                }),
            }],
            ..BidiReadObjectResponse::default()
        };
        response_tx.send(Ok(response)).await?;

        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref b)) if *b == content), "{got:?}");
        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}");
        drop(reader);

        drop(tx);
        join.await??;
        Ok(())
    }

    #[tokio::test]
    async fn run_batched_reads() -> anyhow::Result<()> {
        let MockSetup {
            join,
            tx,
            response_tx,
            mut request_rx,
        } = set_up_mock().await;

        // Send 3 read requests in quick succession. The first one will block
        // until we pull a message from `response_tx`. That will force the second
        // and third requests to be coalesced into a single BidiReadObjectRequest.
        //
        // It is possible that all three reads are collaesced into a single
        // `BidiReadObjectRequest` message.
        let reader1 = start_read(&tx, ReadRange::segment(100, 42)).await;
        let reader2 = start_read(&tx, ReadRange::segment(200, 42)).await;
        let reader3 = start_read(&tx, ReadRange::segment(300, 42)).await;

        // Capture the first request sent to the service.
        let request1 = request_rx.recv().await;

        // Simulate a response to synchronize all the work.
        let content = bytes::Bytes::from_owner(String::from_iter((0..42).map(|_| 'x')));
        let response = BidiReadObjectResponse {
            object_data_ranges: (0..3)
                .map(|i| ObjectRangeData {
                    read_range: Some(proto_range_id(100 + i * 100, content.len() as i64, i)),
                    range_end: true,
                    checksummed_data: Some(ChecksummedData {
                        content: content.clone(),
                        ..ChecksummedData::default()
                    }),
                })
                .collect(),
            ..BidiReadObjectResponse::default()
        };
        response_tx.send(Ok(response)).await?;

        for (i, mut r) in [reader1, reader2, reader3].into_iter().enumerate() {
            let got = r.next().await;
            assert!(
                matches!(got, Some(Ok(ref b)) if *b == content),
                "[{i}] {got:?}"
            );
            let got = r.next().await;
            assert!(got.is_none(), "[{i}] {got:?}");
        }

        // Make sure all the streams are closed.
        drop(tx);
        join.await??;

        // Finally, capture the second request, if any, and then compare both
        // requests against the expected ranges.
        let request2 = request_rx.recv().await;
        let e0 = proto_range_id(100, 42, 0);
        let e1 = proto_range_id(200, 42, 1);
        let e2 = proto_range_id(300, 42, 2);
        match (request1, request2) {
            (Some(r), None) if r.read_ranges.len() == 3 => {
                assert!(r.read_object_spec.is_none(), "{r:?}");
                assert_eq!(r.read_ranges, vec![e0, e1, e2], "{r:?}");
            }
            (Some(r), Some(n)) if n.read_ranges.len() == 2 => {
                assert!(r.read_object_spec.is_none(), "{r:?}");
                assert_eq!(r.read_ranges, vec![e0], "{r:?}");
                assert!(n.read_object_spec.is_none(), "{n:?}");
                assert_eq!(n.read_ranges, vec![e1, e2], "{r:?}");
            }
            (Some(r), None) => {
                panic!("initial request did not have enough messages: {r:?}")
            }
            (Some(r), Some(n)) => {
                panic!("first or second requests have too few messages r={r:?}, n={n:?}")
            }
            (None, n) => {
                panic!("first message is none and second is not {n:?}")
            }
        }

        Ok(())
    }

    struct SuccessfulReadSetup {
        // A handle to the background task, useful to check for errors.
        join: tokio::task::JoinHandle<Result<(), Arc<crate::Error>>>,
        // The sender to create more active reads. Needed to keep the background task running.
        tx: Sender<ActiveRead>,
        // The reader to receive data.
        reader: RangeReader,
        // The sender to simulate the bidi streaming read RPC responses.
        response_tx: Sender<TonicResult<BidiReadObjectResponse>>,
        // The request sent by the background task.
        request: ProtoRange,
    }

    async fn set_up_successful_read() -> SuccessfulReadSetup {
        let MockSetup {
            join,
            tx,
            response_tx,
            mut request_rx,
        } = set_up_mock().await;

        let reader = start_read(&tx, ReadRange::segment(100, 100)).await;
        let request = request_rx
            .recv()
            .await
            .expect("request queue is not closed");
        assert!(request.read_object_spec.is_none(), "{request:?}");
        assert_eq!(request.read_ranges.len(), 1, "{request:?}");
        let request = request.read_ranges.first().unwrap();
        assert_eq!(request.read_offset, 100);
        assert_eq!(request.read_length, 100);

        SuccessfulReadSetup {
            join,
            tx,
            reader,
            response_tx,
            request: *request,
        }
    }

    struct MockSetup {
        // A handle to the background task, useful to check for errors.
        join: tokio::task::JoinHandle<Result<(), Arc<crate::Error>>>,
        // The sender to create more active reads. Needed to keep the background task running.
        tx: Sender<ActiveRead>,
        // The sender to simulate the bidi streaming read RPC responses.
        response_tx: Sender<TonicResult<BidiReadObjectResponse>>,
        // The receiver to catch sent requests.
        request_rx: Receiver<BidiReadObjectRequest>,
    }

    async fn set_up_mock() -> MockSetup {
        let (request_tx, request_rx) = tokio::sync::mpsc::channel(1);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let connection = Connection::new(request_tx, response_rx);

        let mut mock = MockTestClient::new();
        mock.expect_start().never();
        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let join = tokio::spawn(async move {
            worker
                .run(BidiReadObjectResponse::default(), connection, rx)
                .await
        });

        MockSetup {
            join,
            tx,
            response_tx,
            request_rx,
        }
    }

    #[tokio::test]
    async fn run_reconnect_with_pending_reads() -> anyhow::Result<()> {
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(4);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let connection = Connection::new(request_tx, response_rx);

        // Save the receivers sent to the mock connector.
        let receivers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let save = receivers.clone();

        // Prepare for a redirect response
        let mut mock = MockTestClient::new();
        mock.expect_start().return_once(move |_, _, rx, _, _, _| {
            save.lock().expect("never poisoned").push(rx);
            Err(permanent_error())
        });
        // Launch the worker.
        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let worker = tokio::spawn(async move {
            worker
                .run(BidiReadObjectResponse::default(), connection, rx)
                .await
        });

        // Populate a reader.
        let mut reader = start_read(&tx, ReadRange::tail(100)).await;
        let request = request_rx
            .recv()
            .await
            .expect("request queue is not closed");
        assert!(request.read_object_spec.is_none(), "{request:?}");
        let read_id = request
            .read_ranges
            .first()
            .expect("at least one range")
            .read_id;

        // Simulate a redirect.
        response_tx
            .send(Err(redirect_status("redirect-01")))
            .await?;

        // Because the reconnect fails, the reader should get an error:
        assert_eq!(
            interruption(&mut reader).await.status(),
            permanent_error().status()
        );
        drop(reader);

        // At this point the mock has executed and we can fetch the data it
        // captured:
        let mut reconnect_rx = {
            let mut guard = receivers.lock().expect("never poisoned");
            let rx = guard.pop().expect("at least one receiver");
            assert!(guard.is_empty(), "{receivers:?}");
            rx
        };
        // Verify the reconnect request has the right spec and ranges.
        let first = reconnect_rx
            .recv()
            .await
            .expect("non-empty request in reconnect");
        let want = BidiReadObjectSpec {
            // From the mock creation.
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            // From the redirect_error() helper
            read_handle: Some(BidiReadHandle {
                handle: bytes::Bytes::from_static(b"test-handle-redirect"),
            }),
            routing_token: Some("redirect-01".into()),
            ..BidiReadObjectSpec::default()
        };
        assert_eq!(first.read_object_spec, Some(want), "{first:?}");
        assert_eq!(
            first
                .read_ranges
                .first()
                .map(|r| (r.read_id, r.read_offset)),
            Some((read_id, -100)),
            "{first:?}"
        );

        // Wait for the worker to finish.
        drop(tx);
        let err = worker.await?.unwrap_err();
        assert_eq!(err.status(), permanent_error().status());
        Ok(())
    }

    #[tokio::test]
    async fn run_reconnect_with_successful_read() -> anyhow::Result<()> {
        const LEN: i64 = 42;
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(4);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let connection = Connection::new(request_tx, response_rx);

        // Save the receivers sent to the mock connector.
        let receivers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let save = receivers.clone();

        // Prepare for a redirect response
        let (reconnect_tx, reconnect_rx) =
            tokio::sync::mpsc::channel::<TonicResult<BidiReadObjectResponse>>(5);
        let initial = BidiReadObjectResponse {
            metadata: Some(Object {
                generation: 123456,
                ..Object::default()
            }),
            object_data_ranges: vec![ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from_owner(String::from_iter((0..LEN).map(|_| 'x'))),
                    ..ChecksummedData::default()
                }),
                read_range: Some(ProtoRange {
                    read_offset: 100,
                    read_length: LEN,
                    read_id: 0,
                }),
                range_end: true,
            }],
            ..BidiReadObjectResponse::default()
        };
        reconnect_tx.send(Ok(initial)).await?;
        let reconnect_stream = TonicResponse::from(reconnect_rx);

        let mut mock = MockTestClient::new();
        mock.expect_start().return_once(move |_, _, rx, _, _, _| {
            save.lock().expect("never poisoned").push(rx);
            Ok(Ok(reconnect_stream))
        });
        // Launch the worker.
        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let worker = tokio::spawn(async move {
            worker
                .run(BidiReadObjectResponse::default(), connection, rx)
                .await
        });

        // Populate a reader.
        let mut reader = start_read(&tx, ReadRange::offset(100)).await;
        let request = request_rx
            .recv()
            .await
            .expect("request queue is not closed");
        assert!(request.read_object_spec.is_none(), "{request:?}");
        let read_id = request
            .read_ranges
            .first()
            .expect("at least one range")
            .read_id;

        // Simulate a redirect.
        response_tx
            .send(Err(redirect_status("redirect-01")))
            .await?;

        // The reader gets some data
        let got = reader.next().await;
        assert!(
            matches!(got, Some(Ok(ref b)) if b.len() == LEN as usize),
            "{got:?}"
        );

        // At this point the mock has executed and we can fetch the data it
        // captured:
        let mut reconnect_rx = {
            let mut guard = receivers.lock().expect("never poisoned");
            let rx = guard.pop().expect("at least one receiver");
            assert!(guard.is_empty(), "{receivers:?}");
            rx
        };
        // Verify the reconnect request has the right spec and ranges.
        let first = reconnect_rx
            .recv()
            .await
            .expect("non-empty request in reconnect");
        let want = BidiReadObjectSpec {
            // From the mock creation.
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            // From the redirect_error() helper
            read_handle: Some(BidiReadHandle {
                handle: bytes::Bytes::from_static(b"test-handle-redirect"),
            }),
            routing_token: Some("redirect-01".into()),
            ..BidiReadObjectSpec::default()
        };
        assert_eq!(first.read_object_spec, Some(want), "{first:?}");
        assert_eq!(
            first
                .read_ranges
                .first()
                .map(|r| (r.read_id, r.read_offset)),
            Some((read_id, 100)),
            "{first:?}"
        );

        // Wait for the worker to finish. Expect no errors as it is a clean
        // shutdown.
        assert!(reader.next().await.is_none());
        drop(reader);
        drop(tx); // Close the requests
        worker.await??;
        Ok(())
    }

    #[tokio::test]
    async fn run_reconnect_with_error_read() -> anyhow::Result<()> {
        const LEN: i64 = 42;
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(4);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let connection = Connection::new(request_tx, response_rx);

        // Save the receivers sent to the mock connector.
        let receivers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let save = receivers.clone();

        // Prepare for a redirect response
        let (reconnect_tx, reconnect_rx) =
            tokio::sync::mpsc::channel::<TonicResult<BidiReadObjectResponse>>(5);
        let initial = BidiReadObjectResponse {
            metadata: Some(Object {
                generation: 123456,
                ..Object::default()
            }),
            object_data_ranges: vec![ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from_owner(String::from_iter((0..LEN).map(|_| 'x'))),
                    ..ChecksummedData::default()
                }),
                read_range: Some(ProtoRange {
                    read_offset: 100,
                    read_length: LEN,
                    read_id: -123456, // The library never assigns negative IDs
                }),
                range_end: true,
            }],
            ..BidiReadObjectResponse::default()
        };
        reconnect_tx.send(Ok(initial)).await?;
        let reconnect_stream = TonicResponse::from(reconnect_rx);

        let mut mock = MockTestClient::new();
        mock.expect_start().return_once(move |_, _, rx, _, _, _| {
            save.lock().expect("never poisoned").push(rx);
            Ok(Ok(reconnect_stream))
        });
        // Launch the worker.
        let connector = mock_connector(mock);
        let worker = Worker::new(connector, Vec::new());
        let worker = tokio::spawn(async move {
            worker
                .run(BidiReadObjectResponse::default(), connection, rx)
                .await
        });

        // Populate a reader.
        let mut reader = start_read(&tx, ReadRange::offset(100)).await;
        let request = request_rx
            .recv()
            .await
            .expect("request queue is not closed");
        assert!(request.read_object_spec.is_none(), "{request:?}");
        let read_id = request
            .read_ranges
            .first()
            .expect("at least one range")
            .read_id;

        // Simulate a redirect.
        response_tx
            .send(Err(redirect_status("redirect-01")))
            .await?;

        let cause = interruption(&mut reader).await;
        assert!(
            matches!(
                cause.source().and_then(|e| e.downcast_ref::<ReadError>()),
                Some(ReadError::InvalidBidiStreamingReadResponse(_))
            ),
            "{cause:?}"
        );
        drop(reader);

        // At this point the mock has executed and we can fetch the data it
        // captured:
        let mut reconnect_rx = {
            let mut guard = receivers.lock().expect("never poisoned");
            let rx = guard.pop().expect("at least one receiver");
            assert!(guard.is_empty(), "{receivers:?}");
            rx
        };
        // Verify the reconnect request has the right spec and ranges.
        let first = reconnect_rx
            .recv()
            .await
            .expect("non-empty request in reconnect");
        let want = BidiReadObjectSpec {
            // From the mock creation.
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            // From the redirect_error() helper
            read_handle: Some(BidiReadHandle {
                handle: bytes::Bytes::from_static(b"test-handle-redirect"),
            }),
            routing_token: Some("redirect-01".into()),
            ..BidiReadObjectSpec::default()
        };
        assert_eq!(first.read_object_spec, Some(want), "{first:?}");
        assert_eq!(
            first
                .read_ranges
                .first()
                .map(|r| (r.read_id, r.read_offset)),
            Some((read_id, 100)),
            "{first:?}"
        );

        // Wait for the worker to finish. Expect an error result.
        drop(tx); // Close the requests
        let err = worker.await?.unwrap_err();
        assert!(err.is_transport(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::InvalidBidiStreamingReadResponse(_))),
            "{err:?}"
        );
        Ok(())
    }

    fn read_pair(requests: &Sender<ActiveRead>, range: ReadRange) -> (ActiveRead, RangeReader) {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
        let active = ActiveRead::new(tx, terminal_tx, range.0);
        let reader = RangeReader::new(
            rx,
            terminal_rx,
            Arc::default(),
            requests.clone(),
            Default::default(),
        );
        (active, reader)
    }

    async fn start_read(requests: &Sender<ActiveRead>, range: ReadRange) -> RangeReader {
        let (active, reader) = read_pair(requests, range);
        requests.send(active).await.expect("request queue is open");
        reader
    }

    async fn interruption(reader: &mut RangeReader) -> Arc<crate::Error> {
        let err = reader
            .next()
            .await
            .expect("expected an interruption")
            .unwrap_err();
        assert!(err.is_io(), "{err:?}");
        let Some(ReadError::UnrecoverableBidiReadInterrupt(cause)) =
            err.source().and_then(|e| e.downcast_ref::<ReadError>())
        else {
            panic!("expected a bidi interruption: {err:?}");
        };
        assert!(reader.next().await.is_none());
        cause.clone()
    }

    #[test_case(
        ObjectRangeData {
            read_range: Some(proto_range_id(0, 0, 0)),
            range_end: true,
            checksummed_data: None,
        },
        |e| matches!(e, ReadError::ShortRead(10));
        "short_read_on_range_end"
    )]
    #[test_case(
        ObjectRangeData {
            read_range: Some(proto_range_id(0, 10, 0)),
            range_end: true,
            checksummed_data: Some(ChecksummedData {
                content: bytes::Bytes::from_static(b"0123456789"),
                crc32c: Some(0),
            }),
        },
        |e| matches!(e, ReadError::ChecksumMismatch(_));
        "bad_crc32c_on_range_end"
    )]
    #[tokio::test]
    async fn run_range_end_error_in_main_loop_notifies_reader(
        bad_chunk: ObjectRangeData,
        check_inner: fn(&ReadError) -> bool,
    ) -> anyhow::Result<()> {
        let mut setup = set_up_mock().await;
        let mut reader = start_read(&setup.tx, ReadRange::segment(0, 10)).await;
        let req = setup
            .request_rx
            .recv()
            .await
            .expect("expected range request");
        assert_eq!(req.read_ranges.first().map(|r| r.read_id), Some(0));

        setup
            .response_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: vec![bad_chunk],
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        let cause = interruption(&mut reader).await;
        assert!(
            cause
                .source()
                .and_then(|e| e.downcast_ref::<ReadError>())
                .is_some_and(check_inner),
            "{cause:?}"
        );
        drop(reader);

        drop(setup.tx);
        let err = setup.join.await?.expect_err("worker should return error");
        assert!(err.is_io(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn run_bad_crc_followed_by_range_end_in_same_message_notifies_reader()
    -> anyhow::Result<()> {
        let mut setup = set_up_mock().await;
        let mut reader = start_read(&setup.tx, ReadRange::segment(0, 10)).await;
        let req = setup
            .request_rx
            .recv()
            .await
            .expect("expected range request");
        assert_eq!(req.read_ranges.first().map(|r| r.read_id), Some(0));

        let part2 = b"56789";
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![
                ObjectRangeData {
                    read_range: Some(proto_range_id(0, 5, 0)),
                    range_end: false,
                    checksummed_data: Some(ChecksummedData {
                        content: bytes::Bytes::from_static(b"01234"),
                        crc32c: Some(0),
                    }),
                },
                ObjectRangeData {
                    read_range: Some(proto_range_id(5, 5, 0)),
                    range_end: true,
                    checksummed_data: Some(ChecksummedData {
                        content: bytes::Bytes::from_static(part2),
                        crc32c: Some(crc32c::crc32c(part2)),
                    }),
                },
            ],
            ..BidiReadObjectResponse::default()
        };
        setup.response_tx.send(Ok(response)).await?;

        let cause = interruption(&mut reader).await;
        assert!(
            matches!(
                cause.source().and_then(|e| e.downcast_ref::<ReadError>()),
                Some(ReadError::ChecksumMismatch(_))
            ),
            "{cause:?}"
        );
        drop(reader);

        drop(setup.tx);
        let err = setup.join.await?.expect_err("worker should return error");
        assert!(err.is_io(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn dropped_reader_absorbs_late_frames_until_range_end() -> anyhow::Result<()> {
        let (requests, _rx) = tokio::sync::mpsc::channel(1);
        let (active, reader) = read_pair(&requests, ReadRange::head(3));
        let mut worker = Worker::new(mock_connector(MockTestClient::new()), vec![active]);
        let frame = |offset, end| ObjectRangeData {
            read_range: Some(proto_range_id(offset, 1, 0)),
            range_end: end,
            checksummed_data: Some(ChecksummedData {
                content: bytes::Bytes::from_static(b"x"),
                ..Default::default()
            }),
        };
        worker.handle_range_data(frame(0, false)).await?;
        // The second send cannot complete until the full reader drains or drops.
        {
            let send = worker.handle_range_data(frame(1, false));
            tokio::pin!(send);
            assert!(futures::poll!(&mut send).is_pending());
            drop(reader);
            send.await?;
        }
        assert!(worker.ranges.contains_key(&0));
        worker.handle_range_data(frame(2, true)).await?;
        assert!(worker.ranges.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn insert_ranges_skips_dropped_readers() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (requests, _rx) = tokio::sync::mpsc::channel(1);
        let mut worker = Worker::new(mock_connector(MockTestClient::new()), Vec::new());
        let dropped = |offset| read_pair(&requests, ReadRange::segment(offset, 10)).0;
        worker
            .insert_ranges(&tx, vec![dropped(0), dropped(10)])
            .await;
        assert!(
            matches!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "all-dropped batch must not send an empty request"
        );
        assert!(worker.ranges.is_empty());
        assert_eq!(worker.next_range_id, 0);

        let (live, _reader) = read_pair(&requests, ReadRange::segment(30, 15));
        worker
            .insert_ranges(&tx, vec![dropped(20), live, dropped(40)])
            .await;
        let req = rx.try_recv().expect("expected request for live range");
        assert_eq!(req.read_ranges, vec![proto_range_id(30, 15, 0)]);
        assert_eq!(worker.next_range_id, 1);
        assert_eq!(worker.ranges.len(), 1);
        assert!(worker.ranges.contains_key(&0));
    }

    #[tokio::test]
    async fn reconnect_evicts_cancelled_entries_from_ranges_map() -> anyhow::Result<()> {
        let (reconnect_tx, reconnect_rx) =
            tokio::sync::mpsc::channel::<TonicResult<BidiReadObjectResponse>>(4);
        reconnect_tx
            .send(Ok(BidiReadObjectResponse {
                metadata: Some(Object {
                    generation: 123456,
                    ..Object::default()
                }),
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        let captured = Arc::new(std::sync::Mutex::new(None));
        let save = captured.clone();
        let mut mock = MockTestClient::new();
        mock.expect_start().return_once(move |_, _, rx, _, _, _| {
            *save.lock().expect("never poisoned") = Some(rx);
            Ok(Ok(TonicResponse::from(reconnect_rx)))
        });

        let (tx_dropped, rx_dropped) = tokio::sync::mpsc::channel(1);
        let (term_dropped, mut term_rx_dropped) = tokio::sync::oneshot::channel();
        let (tx_live, _rx_live) = tokio::sync::mpsc::channel(1);
        let (term_live, mut term_rx_live) = tokio::sync::oneshot::channel();

        let mut worker = Worker::new(
            mock_connector(mock),
            vec![
                ActiveRead::new(tx_dropped, term_dropped, ReadRange::segment(100, 50).0),
                ActiveRead::new(tx_live, term_live, ReadRange::segment(200, 40).0),
            ],
        );

        // Drop reader 0 while idle before reconnect.
        drop(rx_dropped);
        assert!(matches!(
            term_rx_dropped.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        let conn = worker
            .reconnect(redirect_status("redirect-evict"))
            .await?
            .expect("expected new connection");
        drop(conn);

        // Entry 0 must be evicted from `worker.ranges` (dropping its terminal sender),
        // while live entry 1 remains active and is the only range resent on the wire.
        assert!(matches!(
            term_rx_dropped.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        assert!(matches!(
            term_rx_live.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(worker.ranges.len(), 1);
        assert!(!worker.ranges.contains_key(&0));
        assert!(worker.ranges.contains_key(&1));

        let mut req_rx = captured
            .lock()
            .expect("never poisoned")
            .take()
            .expect("expected captured request stream");
        let first = req_rx.recv().await.expect("expected reconnect request");
        assert_eq!(first.read_ranges, vec![proto_range_id(200, 40, 1)]);
        Ok(())
    }

    #[tokio::test]
    async fn run_empty_range_end_completes_cleanly() -> anyhow::Result<()> {
        let MockSetup {
            join,
            tx,
            response_tx,
            mut request_rx,
        } = set_up_mock().await;

        let mut reader = start_read(&tx, ReadRange::all()).await;
        let req = request_rx.recv().await.expect("expected range request");
        let read_id = req.read_ranges[0].read_id;

        response_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: vec![ObjectRangeData {
                    read_range: Some(proto_range_id(0, 0, read_id)),
                    range_end: true,
                    checksummed_data: None,
                }],
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        // Valid empty completion must yield EOF (`None`), not an error.
        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}");
        drop(reader);

        drop(tx);
        join.await??;
        Ok(())
    }

    #[tokio::test]
    async fn run_reconnect_drops_idle_cancelled_reader() -> anyhow::Result<()> {
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(4);
        let (response_tx, response_rx) = mock_stream();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let connection = Connection::new(request_tx, response_rx);

        let receivers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let save = receivers.clone();

        let (reconnect_tx, reconnect_rx) =
            tokio::sync::mpsc::channel::<TonicResult<BidiReadObjectResponse>>(4);
        let reconnect_initial = BidiReadObjectResponse {
            metadata: Some(Object {
                generation: 123456,
                ..Object::default()
            }),
            object_data_ranges: vec![ObjectRangeData {
                read_range: Some(proto_range_id(200, 4, 1)),
                range_end: true,
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from_static(b"test"),
                    ..ChecksummedData::default()
                }),
            }],
            ..BidiReadObjectResponse::default()
        };
        reconnect_tx.send(Ok(reconnect_initial)).await?;

        let mut mock = MockTestClient::new();
        mock.expect_start().return_once(move |_, _, rx, _, _, _| {
            save.lock().expect("never poisoned").push(rx);
            Ok(Ok(TonicResponse::from(reconnect_rx)))
        });
        let worker = Worker::new(mock_connector(mock), Vec::new());
        let handle = tokio::spawn(worker.run(BidiReadObjectResponse::default(), connection, rx));

        let reader_a = start_read(&tx, ReadRange::segment(100, 50)).await;
        let mut reader_b = start_read(&tx, ReadRange::segment(200, 4)).await;

        // Wait until both ranges have been sent on the first stream.
        let mut sent = 0;
        while sent < 2 {
            let req = request_rx.recv().await.expect("expected range request");
            sent += req.read_ranges.len();
        }

        // Drop reader A while idle (no frames ever arrived for A), then trigger reconnect.
        drop(reader_a);
        response_tx
            .send(Err(redirect_status("redirect-idle-cancel")))
            .await?;

        let got = reader_b.next().await;
        assert!(
            matches!(got, Some(Ok(ref b)) if b.as_ref() == b"test"),
            "{got:?}"
        );
        assert!(reader_b.next().await.is_none());
        drop(reader_b);

        let mut reconnect_rx = receivers
            .lock()
            .expect("never poisoned")
            .pop()
            .expect("expected reconnect receiver");
        let first = reconnect_rx
            .recv()
            .await
            .expect("expected reconnect request");
        assert_eq!(
            first.read_ranges,
            vec![proto_range_id(200, 4, 1)],
            "idle-dropped range A must not be resent on reconnect: {first:?}"
        );

        drop(tx);
        handle.await??;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn run_close_readers_does_not_block_on_full_reader() -> anyhow::Result<()> {
        use std::time::Duration;

        let SuccessfulReadSetup {
            join,
            response_tx,
            request,
            mut reader,
            tx,
        } = set_up_successful_read().await;

        // Fill the 1-slot reader data queue completely.
        let content = bytes::Bytes::from_static(b"chunk");
        response_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: vec![ObjectRangeData {
                    read_range: Some(proto_range_id(100, content.len() as i64, request.read_id)),
                    range_end: false,
                    checksummed_data: Some(ChecksummedData {
                        content: content.clone(),
                        ..ChecksummedData::default()
                    }),
                }],
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        // Fail the stream while `reader`'s data queue is completely full and unconsumed.
        response_tx
            .send(Err(Status::permission_denied("stream failed")))
            .await?;

        // `close_readers` MUST complete immediately without waiting for `reader` to drain,
        // causing `Worker::run` to drop `response_rx` and close `response_tx`.
        tokio::time::timeout(Duration::from_secs(2), response_tx.closed())
            .await
            .expect("worker blocked in close_readers on full reader");

        drop(tx);
        // Draining `reader` yields the queued chunk first, then the terminal error, then None.
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref b)) if *b == content), "{got:?}");
        let cause = interruption(&mut reader).await;
        drop(reader);
        let err = tokio::time::timeout(Duration::from_secs(2), join)
            .await
            .expect("worker should exit after the last reader drops")?
            .unwrap_err();
        assert!(err.status().is_some(), "{err:?}");
        assert_eq!(cause.status(), err.status());

        Ok(())
    }
}
