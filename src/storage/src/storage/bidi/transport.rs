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
use super::range_reader::RangeReader;
use crate::model::Object;
use crate::model_ext::{ReadRange, RequestedRange};
use crate::read_object::ReadObjectResponse;
use crate::stub::ObjectDescriptor;
use crate::{Error, Result};
use http::HeaderMap;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;

const READER_CHANNEL_CAPACITY: usize = 100;

#[derive(Debug)]
pub struct ObjectDescriptorTransport {
    object: Arc<Object>,
    headers: HeaderMap,
    tx: Sender<ActiveRead>,
    checksum: crate::storage::checksum::details::Checksum,
}

impl ObjectDescriptorTransport {
    pub async fn new<T>(
        mut connector: super::connector::Connector<T>,
        ranges: Vec<ReadRange>,
    ) -> Result<(Self, Vec<ReadObjectResponse>)>
    where
        T: super::Client + Clone + Sync,
        <T as super::Client>::Stream: super::TonicStreaming,
    {
        use gaxi::prost::FromProto;

        let (tx, rx) = tokio::sync::mpsc::channel(100);

        // Convert the requested `ReadRange`s to proto format.
        let requested_ranges = ranges.into_iter().map(|r| r.0).collect::<Vec<_>>();
        let proto_ranges = requested_ranges
            .iter()
            .enumerate()
            .map(|(id, r)| r.as_proto(id as i64))
            .collect::<Vec<_>>();

        let checksum = connector.options.checksum.clone();

        // Establish the gRPC connection and extract object metadata.
        let (mut initial, headers, connection) = connector.connect(proto_ranges).await?;
        let object = FromProto::<Object>::cnv(initial.metadata.take().ok_or_else(|| {
            Error::deser("initial response in bidi read must contain object metadata")
        })?)
        .expect("transforming from proto Object never fails");
        let object = Arc::new(object);

        // Construct the initial `ActiveRead`s and their corresponding `ReadObjectResponse` streams.
        let (actives, responses) = requested_ranges
            .into_iter()
            .map(|r| Self::map_range(r, &tx, &object, checksum.clone()))
            .unzip();

        // Spawn the worker task to dispatch any data ranges in the initial response
        // without blocking before returning the readers to the caller.
        let worker = super::worker::Worker::new(connector, actives);
        let _handle = tokio::spawn(worker.run(initial, connection, rx));

        Ok((
            Self {
                object,
                headers,
                tx,
                checksum,
            },
            responses,
        ))
    }

    /// Builds the `ActiveRead`-`ReadObjectResponse` pair corresponding
    /// to the given `RequestedRange`.
    ///
    /// The returned `ActiveRead` needs to be registered with the Worker
    /// either via `Worker::new` or via `ObjectDescriptorTransport.tx.send` (once
    /// the worker is running); otherwise, the corresponding `ReadObjectResponse` will
    /// never receive any bytes.
    fn map_range(
        range: RequestedRange,
        requests: &Sender<ActiveRead>,
        object: &Arc<Object>,
        checksum: crate::storage::checksum::details::Checksum,
    ) -> (ActiveRead, ReadObjectResponse) {
        let (tx, rx) = tokio::sync::mpsc::channel(READER_CHANNEL_CAPACITY);
        let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
        let active = ActiveRead::new(tx, terminal_tx, range);

        // Skip checksums for partial ranged reads.
        // Note: We do not skip checksums for gzip-encoded objects (decompressive transcoding)
        // because gRPC automatic object decompression is not supported by the server.
        // The client receives the raw compressed bytes which match the stored checksum.
        let proto = range.as_proto(0);
        let is_full = proto.read_offset == 0 && proto.read_length == 0;

        let checksum = if is_full {
            checksum
        } else {
            crate::storage::checksum::details::Checksum::default()
        };

        let reader = RangeReader::new(rx, terminal_rx, object.clone(), requests.clone(), checksum);
        (active, ReadObjectResponse::new(Box::new(reader)))
    }
}

impl ObjectDescriptor for ObjectDescriptorTransport {
    fn object(&self) -> Object {
        // self.object is Arc<Object>, calling `.clone()` directly would clone
        // the `Arc<>`. Calling `.as_ref()` returns `&Object` and then we can
        // clone.
        self.object.as_ref().clone()
    }

    async fn read_range(&self, range: ReadRange) -> ReadObjectResponse {
        let (active, response) =
            Self::map_range(range.0, &self.tx, &self.object, self.checksum.clone());
        if self.tx.send(active).await.is_err() {
            // The worker exited unexpectedly; dropping `active` drops both its
            // data and terminal senders so the returned reader yields an
            // interruption error instead of panicking or returning EOF.
            tracing::debug!("worker exited while ObjectDescriptor was still live");
        }
        response
    }

    fn headers(&self) -> HeaderMap {
        self.headers.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::super::connector::Connector;
    use super::super::mocks::{MockTestClient, SharedMockClient, mock_connector};
    use super::*;
    use crate::error::ReadError;
    use crate::google::storage::v2::{
        BidiReadHandle, BidiReadObjectRequest, BidiReadObjectResponse, ChecksummedData,
        Object as ProtoObject, ObjectRangeData, ReadRange as ProtoRange,
    };
    use crate::storage::bidi::tests::{permanent_error, proto_range, proto_range_id};
    use gaxi::grpc::tonic::{Response as TonicResponse, Result as TonicResult, Status};
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc::{Receiver, Sender, channel};

    #[tokio::test]
    async fn success() -> anyhow::Result<()> {
        const LEN: i64 = 42;
        let (connector, test_context) = BidiTestContext::new();

        // Send initial metadata/handshake response
        test_context.connect_tx.send(Ok(base_response())).await?;

        // Create the transport client
        let (transport, _) = ObjectDescriptorTransport::new(connector, Vec::new()).await?;
        let want = Object::new()
            .set_bucket("projects/_/buckets/test-bucket")
            .set_name("test-object")
            .set_generation(123456);
        assert_eq!(transport.object(), want, "{transport:?}");

        // Verify initial client connection request
        let mut connect_rx = test_context.take_receiver();
        let request = connect_rx.recv().await.expect("the initial request");
        assert!(request.read_object_spec.is_some(), "{request:?}");

        // Issue a read_range call
        let mut reader = transport.read_range(ReadRange::segment(100, 200)).await;

        // Verify that transport sent the range request downstream
        let request = connect_rx.recv().await.expect("the read request");
        let range_request = request.read_ranges.first();
        assert_eq!(range_request, Some(&proto_range(100, 200)), "{request:?}");

        // Prepare and transmit simulated server data response
        let content = bytes::Bytes::from_owner(String::from_iter((0..LEN).map(|_| 'x')));
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: content.clone(),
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
        test_context.connect_tx.send(Ok(response)).await?;

        // Read simulated content and confirm stream closure
        let got = reader.next().await.transpose()?;
        assert_eq!(got, Some(content));
        // Because `range_end` is true, the reader should be closed.
        let got = reader.next().await.transpose()?;
        assert!(got.is_none(), "{got:?}");

        Ok(())
    }

    #[tokio::test]
    async fn success_with_ranges() -> anyhow::Result<()> {
        const LEN: i64 = 42;
        let (connector, test_context) = BidiTestContext::new();

        // Send initial metadata/handshake response
        test_context.connect_tx.send(Ok(base_response())).await?;

        let ranges = vec![
            ReadRange::segment(100, LEN as u64),
            ReadRange::segment(200, LEN as u64),
            ReadRange::segment(300, LEN as u64),
        ];
        let (_transport, readers) = ObjectDescriptorTransport::new(connector, ranges).await?;
        assert_eq!(readers.len(), 3);

        // Verify initial client connection requests contain range requests
        let mut connect_rx = test_context.take_receiver();
        let request = connect_rx.recv().await.expect("the initial request");
        assert!(request.read_object_spec.is_some(), "{request:?}");
        assert_eq!(
            request.read_ranges,
            vec![
                proto_range_id(100, LEN, 0),
                proto_range_id(200, LEN, 1),
                proto_range_id(300, LEN, 2),
            ],
            "{request:?}"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn read_range_error() -> anyhow::Result<()> {
        use std::error::Error as _;

        let (connector, test_context) = BidiTestContext::new();

        // Send initial metadata/handshake response
        test_context.connect_tx.send(Ok(base_response())).await?;

        let (transport, _) = ObjectDescriptorTransport::new(connector, Vec::new()).await?;
        let want = Object::new()
            .set_bucket("projects/_/buckets/test-bucket")
            .set_name("test-object")
            .set_generation(123456);
        assert_eq!(transport.object(), want, "{transport:?}");

        let mut existing = transport.read_range(ReadRange::segment(100, 200)).await;

        // Close the mock connection with an unrecoverable error.
        // This should terminate the worker task, and the object descriptor
        // should stop accepting requests.
        test_context
            .connect_tx
            .send(Err(Status::permission_denied("uh-oh")))
            .await?;

        // Wait for the worker to stop the main loop and drop the transport.tx receiver.
        let err = existing.next().await.transpose().unwrap_err();
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(
                source,
                Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.status().is_some()
            ),
            "{err:?}"
        );
        let got = existing.next().await;
        assert!(got.is_none(), "{got:?}");

        // Close the mock I/O stream. From this point the `transport.read_range()`
        // calls should fail.
        drop(test_context.connect_tx);

        // Now we know this call will fail, and we verify we get the correct
        // error.
        let mut reader = transport.read_range(ReadRange::segment(100, 200)).await;
        let err = reader.next().await.transpose().unwrap_err();
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(
                source,
                Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.status().is_some()
            ),
            "{err:?}"
        );
        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}");

        Ok(())
    }

    #[tokio::test]
    async fn read_range_after_unexpected_close() -> anyhow::Result<()> {
        use std::error::Error as _;
        const LEN: i64 = 42;

        let (connector, test_context) = BidiTestContext::new();
        test_context.connect_tx.send(Ok(base_response())).await?;
        let (transport, _) = ObjectDescriptorTransport::new(connector, Vec::new()).await?;
        let mut connect_rx = test_context.take_receiver();
        let request = connect_rx.recv().await.expect("the initial request");
        assert!(request.read_object_spec.is_some(), "{request:?}");

        // 1. Start a read and wait until the worker sends its request.
        let mut existing = transport.read_range(ReadRange::segment(100, 200)).await;
        let request = connect_rx.recv().await.expect("the read request");
        let range_request = request.read_ranges.first();
        assert_eq!(range_request, Some(&proto_range(100, 200)), "{request:?}");

        // 2. Send part of the range, then close the stream with `OK`.
        let content = bytes::Bytes::from_owner(String::from_iter((0..LEN).map(|_| 'x')));
        let response = BidiReadObjectResponse {
            object_data_ranges: vec![ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: content.clone(),
                    ..ChecksummedData::default()
                }),
                read_range: Some(proto_range_id(100, LEN, 0)),
                range_end: false,
            }],
            ..BidiReadObjectResponse::default()
        };
        test_context.connect_tx.send(Ok(response)).await?;
        drop(test_context.connect_tx);

        // 3. The read in progress should fail instead of ending early.
        let got = existing.next().await.transpose()?;
        assert_eq!(got, Some(content));
        let err = existing.next().await.transpose().unwrap_err();
        assert!(err.is_io(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
            "{err:?}"
        );
        let got = existing.next().await;
        assert!(got.is_none(), "{got:?}");

        // 4. Later `read_range()` calls should fail instead of panicking.
        let mut reader = transport.read_range(ReadRange::segment(300, 100)).await;
        let err = reader.next().await.transpose().unwrap_err();
        assert!(err.is_io(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
            "{err:?}"
        );
        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}");

        Ok(())
    }

    #[tokio::test]
    async fn connect_error() -> anyhow::Result<()> {
        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Err(permanent_error()));
        let connector = mock_connector(mock);

        let err = ObjectDescriptorTransport::new(connector, Vec::new())
            .await
            .unwrap_err();
        assert_eq!(err.status(), permanent_error().status(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn deser_error() -> anyhow::Result<()> {
        let (connector, test_context) = BidiTestContext::new();
        let mut initial = base_response();
        initial.metadata = None;
        test_context.connect_tx.send(Ok(initial)).await?;

        let err = ObjectDescriptorTransport::new(connector, Vec::new())
            .await
            .unwrap_err();
        assert!(err.is_deserialization(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn initial_response_many_chunks_does_not_deadlock() -> anyhow::Result<()> {
        use std::time::Duration;

        const CHUNK_COUNT: usize = READER_CHANNEL_CAPACITY + 50;
        let (connector, test_context) = BidiTestContext::new();

        // Build an initial response with more than `READER_CHANNEL_CAPACITY` chunks for a single
        // range so dispatching all chunks before returning the reader overflows the bounded channel.
        let mut initial = base_response();
        initial.object_data_ranges = (0..CHUNK_COUNT)
            .map(|i| ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from(vec![(i % 251) as u8]),
                    ..ChecksummedData::default()
                }),
                read_range: Some(proto_range_id(i as i64, 1, 0)),
                range_end: i + 1 == CHUNK_COUNT,
            })
            .collect();
        test_context.connect_tx.send(Ok(initial)).await?;

        let ranges = vec![ReadRange::segment(0, CHUNK_COUNT as u64)];
        let (_transport, mut readers) = tokio::time::timeout(
            Duration::from_secs(5),
            ObjectDescriptorTransport::new(connector, ranges),
        )
        .await
        .expect("ObjectDescriptorTransport::new deadlocked on initial chunks")?;

        assert_eq!(readers.len(), 1);
        let mut received = Vec::with_capacity(CHUNK_COUNT);
        while let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), readers[0].next())
            .await
            .expect("reader timed out draining initial chunks")
            .transpose()?
        {
            received.extend_from_slice(&chunk);
        }

        let expected: Vec<u8> = (0..CHUNK_COUNT).map(|i| (i % 251) as u8).collect();
        assert_eq!(received, expected);
        Ok(())
    }

    #[tokio::test]
    async fn initial_response_error_notifies_readers() -> anyhow::Result<()> {
        use std::error::Error as _;

        let (connector, test_context) = BidiTestContext::new();
        let mut initial = base_response();
        initial.object_data_ranges = vec![ObjectRangeData {
            read_range: Some(proto_range_id(0, 10, 999)),
            range_end: true,
            ..ObjectRangeData::default()
        }];
        test_context.connect_tx.send(Ok(initial)).await?;

        let (transport, mut readers) =
            ObjectDescriptorTransport::new(connector, vec![ReadRange::segment(0, 10)]).await?;
        assert_eq!(readers.len(), 1);

        let err = readers[0].next().await.transpose().unwrap_err();
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(
                source,
                Some(ReadError::UnrecoverableBidiReadInterrupt(inner))
                    if matches!(
                        inner.source().and_then(|e| e.downcast_ref::<ReadError>()),
                        Some(ReadError::InvalidBidiStreamingReadResponse(_))
                    )
            ),
            "{err:?}"
        );

        let mut later = transport.read_range(ReadRange::segment(0, 10)).await;
        let err = later.next().await.transpose().unwrap_err();
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(
                source,
                Some(ReadError::UnrecoverableBidiReadInterrupt(inner))
                    if matches!(
                        inner.source().and_then(|e| e.downcast_ref::<ReadError>()),
                        Some(ReadError::InvalidBidiStreamingReadResponse(_))
                    )
            ),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn worker_drop_after_partial_delivery_is_error() -> anyhow::Result<()> {
        use std::error::Error as _;
        use std::time::Duration;

        let worker_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let (_transport, mut partial_reader, mut completed_reader, _test_context) = worker_rt
            .block_on(async {
                let (connector, test_context) = BidiTestContext::new();
                let mut initial = base_response();
                initial.object_data_ranges = vec![
                    ObjectRangeData {
                        checksummed_data: Some(ChecksummedData {
                            content: bytes::Bytes::from_static(b"0123"),
                            ..ChecksummedData::default()
                        }),
                        read_range: Some(proto_range_id(0, 4, 0)),
                        range_end: false,
                    },
                    ObjectRangeData {
                        checksummed_data: Some(ChecksummedData {
                            content: bytes::Bytes::from_static(b"abcd"),
                            ..ChecksummedData::default()
                        }),
                        read_range: Some(proto_range_id(10, 4, 1)),
                        range_end: true,
                    },
                ];
                test_context.connect_tx.send(Ok(initial)).await?;

                let (transport, mut readers) = ObjectDescriptorTransport::new(
                    connector,
                    vec![ReadRange::segment(0, 200), ReadRange::segment(10, 4)],
                )
                .await?;
                let mut completed_reader = readers.pop().unwrap();
                let mut partial_reader = readers.pop().unwrap();

                // Read the delivered chunks on the single-threaded worker runtime so we
                // know the worker has processed both frames before shutting it down.
                let got_partial = partial_reader.next().await.transpose()?;
                assert_eq!(got_partial, Some(bytes::Bytes::from_static(b"0123")));
                let got_completed = completed_reader.next().await.transpose()?;
                assert_eq!(got_completed, Some(bytes::Bytes::from_static(b"abcd")));
                tokio::task::yield_now().await;

                anyhow::Ok((transport, partial_reader, completed_reader, test_context))
            })?;

        // Shut down the worker runtime before range 0 completes.
        worker_rt.shutdown_timeout(Duration::from_secs(5));

        let reader_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        reader_rt.block_on(async {
            // Range 0 (4/200 delivered, no range_end) MUST fail instead of silent EOF.
            let err = partial_reader
                .next()
                .await
                .transpose()
                .expect_err("partial range must fail when worker drops before completion");
            assert!(err.is_io(), "{err:?}");
            let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
            assert!(
                matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
                "{err:?}"
            );
            assert!(partial_reader.next().await.is_none());

            // Range 1 (4/4 delivered with range_end: true) MUST still return EOF cleanly.
            let got = completed_reader.next().await.transpose()?;
            assert!(got.is_none(), "{got:?}");

            anyhow::Ok(())
        })
    }

    #[test_case::test_case(false; "worker_already_gone")]
    #[test_case::test_case(true; "reader_already_waiting")]
    #[tokio::test(start_paused = true)]
    async fn handoff_during_worker_shutdown_returns_interruption(
        waiting: bool,
    ) -> anyhow::Result<()> {
        use std::error::Error as _;
        use std::time::Duration;

        let (requests, worker) = channel(1);
        let (active, mut reader) = ObjectDescriptorTransport::map_range(
            ReadRange::head(1).0,
            &requests,
            &Arc::new(Object::new()),
            Default::default(),
        );
        // Split Sender::send at the point where it has reserved capacity. The
        // worker can exit on another thread before the permit publishes the read.
        let permit = requests.reserve().await?;
        let err = {
            let mut next = std::pin::pin!(reader.next());
            if waiting {
                assert!(futures::poll!(&mut next).is_pending());
            }
            drop(worker);
            permit.send(active);
            drop(requests);

            // Only the reader still holds the request queue alive.
            tokio::time::timeout(Duration::from_secs(1), next)
                .await
                .expect("a stranded request must not wait for data")
                .transpose()
                .expect_err("worker did not complete this range")
        };
        assert!(err.is_io());
        assert!(
            matches!(err.source().and_then(|e| e.downcast_ref::<ReadError>()),
            Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io())
        );
        assert!(reader.next().await.is_none());
        Ok(())
    }

    #[test]
    fn worker_drop_before_any_chunk_is_error() -> anyhow::Result<()> {
        use std::error::Error as _;
        use std::time::Duration;

        let worker_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let (transport, mut reader, _test_context) = worker_rt.block_on(async {
            let (connector, test_context) = BidiTestContext::new();
            test_context.connect_tx.send(Ok(base_response())).await?;

            let (transport, mut readers) =
                ObjectDescriptorTransport::new(connector, vec![ReadRange::segment(0, 200)]).await?;
            tokio::task::yield_now().await;

            anyhow::Ok((transport, readers.pop().unwrap(), test_context))
        })?;

        worker_rt.shutdown_timeout(Duration::from_secs(5));

        let reader_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        reader_rt.block_on(async {
            let err = reader
                .next()
                .await
                .transpose()
                .expect_err("range with no chunks delivered must fail when worker drops");
            assert!(err.is_io(), "{err:?}");
            let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
            assert!(
                matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
                "{err:?}"
            );
            assert!(reader.next().await.is_none());

            // Issuing a new read_range after worker shutdown must yield an interruption error
            // instead of panicking or returning EOF.
            let mut later = transport.read_range(ReadRange::segment(0, 10)).await;
            let err = later
                .next()
                .await
                .transpose()
                .expect_err("new range after worker shutdown must fail");
            assert!(err.is_io(), "{err:?}");
            let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
            assert!(
                matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
                "{err:?}"
            );
            assert!(later.next().await.is_none());

            anyhow::Ok(())
        })
    }

    #[test]
    fn worker_drop_while_last_chunk_waiting_to_enqueue_is_error() -> anyhow::Result<()> {
        use std::error::Error as _;
        use std::time::Duration;

        const CHUNK_COUNT: usize = READER_CHANNEL_CAPACITY + 1;
        let worker_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let (_transport, mut reader, _test_context) = worker_rt.block_on(async {
            let (connect_tx, connect_rx) = channel::<TonicResult<BidiReadObjectResponse>>(1);
            let connect_stream = TonicResponse::from(connect_rx);
            let mut mock = MockTestClient::new();
            mock.expect_start()
                .return_once(move |_, _, _rx, _, _, _| Ok(Ok(connect_stream)));
            let connector = mock_connector(mock);

            // Initial response contains the first 100 chunks (filling the bounded queue)
            // plus the 101st final chunk (`range_end: true`) which must park on `send()`.
            let mut initial = base_response();
            initial.object_data_ranges = (0..CHUNK_COUNT)
                .map(|i| ObjectRangeData {
                    checksummed_data: Some(ChecksummedData {
                        content: bytes::Bytes::from(vec![(i % 251) as u8]),
                        ..ChecksummedData::default()
                    }),
                    read_range: Some(proto_range_id(i as i64, 1, 0)),
                    range_end: i + 1 == CHUNK_COUNT,
                })
                .collect();
            connect_tx.send(Ok(initial)).await?;

            let (transport, mut readers) = ObjectDescriptorTransport::new(
                connector,
                vec![ReadRange::segment(0, CHUNK_COUNT as u64)],
            )
            .await?;

            // Drive the single-threaded worker runtime until the worker has queued 100 chunks
            // and is parked waiting on `send()` for the 101st (`range_end: true`) chunk.
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
            // Confirm the worker is indeed parked (not pulling new responses from `connect_rx`):
            connect_tx.try_send(Ok(BidiReadObjectResponse::default()))?;
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert!(
                connect_tx
                    .try_send(Ok(BidiReadObjectResponse::default()))
                    .is_err(),
                "worker should be blocked on send() for the 101st chunk"
            );

            anyhow::Ok((transport, readers.pop().unwrap(), connect_tx))
        })?;

        // Shut down the worker while the 101st (`range_end: true`) chunk is still waiting to enqueue.
        worker_rt.shutdown_timeout(Duration::from_secs(5));

        let reader_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        reader_rt.block_on(async {
            // Drain the 100 buffered chunks.
            let mut received = Vec::with_capacity(READER_CHANNEL_CAPACITY);
            for _ in 0..READER_CHANNEL_CAPACITY {
                let chunk = reader
                    .next()
                    .await
                    .transpose()?
                    .expect("expected all 100 buffered chunks");
                received.extend_from_slice(&chunk);
            }
            let expected: Vec<u8> = (0..READER_CHANNEL_CAPACITY)
                .map(|i| (i % 251) as u8)
                .collect();
            assert_eq!(received, expected);

            // The 101st chunk was never enqueued, so the reader MUST report an interruption error,
            // NOT silent EOF.
            let err =
                reader.next().await.transpose().expect_err(
                    "dropped worker before final chunk enqueued must yield error, not EOF",
                );
            assert!(err.is_io(), "{err:?}");
            let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
            assert!(
                matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
                "{err:?}"
            );
            assert!(reader.next().await.is_none());

            anyhow::Ok(())
        })
    }

    #[tokio::test(start_paused = true)]
    async fn full_reader_blocks_sibling_until_consumed() -> anyhow::Result<()> {
        use std::time::Duration;

        const OVERFLOW_CHUNKS: usize = READER_CHANNEL_CAPACITY + 1;
        let (connector, test_context) = BidiTestContext::new();
        test_context.connect_tx.send(Ok(base_response())).await?;

        let (_transport, mut readers) = ObjectDescriptorTransport::new(
            connector,
            vec![
                ReadRange::segment(0, OVERFLOW_CHUNKS as u64),
                ReadRange::segment(1000, 5),
            ],
        )
        .await?;
        let mut reader_b = readers.pop().unwrap();
        let mut reader_a = readers.pop().unwrap();

        let mut ranges: Vec<ObjectRangeData> = (0..OVERFLOW_CHUNKS)
            .map(|i| ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from(vec![(i % 251) as u8]),
                    ..ChecksummedData::default()
                }),
                read_range: Some(proto_range_id(i as i64, 1, 0)),
                range_end: i + 1 == OVERFLOW_CHUNKS,
            })
            .collect();
        ranges.push(ObjectRangeData {
            checksummed_data: Some(ChecksummedData {
                content: bytes::Bytes::from_static(b"hello"),
                ..ChecksummedData::default()
            }),
            read_range: Some(proto_range_id(1000, 5, 1)),
            range_end: true,
        });
        test_context
            .connect_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: ranges,
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        // Sibling B must be blocked by shared-stream backpressure while A's 100-msg queue is full.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), reader_b.next())
                .await
                .is_err(),
            "sibling B should wait while A's bounded queue is full"
        );

        // Consuming one chunk from A frees a slot for A's 101st chunk and unblocks B.
        let first_a = reader_a.next().await.transpose()?;
        assert_eq!(first_a, Some(bytes::Bytes::from(vec![0u8])));

        let got_b = tokio::time::timeout(Duration::from_secs(2), reader_b.next())
            .await
            .expect("consuming A should unblock B")
            .transpose()?;
        assert_eq!(got_b, Some(bytes::Bytes::from_static(b"hello")));
        assert!(reader_b.next().await.transpose()?.is_none());

        // Drain the rest of A and confirm clean EOF.
        let mut rest_a = Vec::new();
        while let Some(chunk) = reader_a.next().await.transpose()? {
            rest_a.extend_from_slice(&chunk);
        }
        let expected_rest: Vec<u8> = (1..OVERFLOW_CHUNKS).map(|i| (i % 251) as u8).collect();
        assert_eq!(rest_a, expected_rest);

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_full_reader_unblocks_sibling_and_excludes_from_reconnect()
    -> anyhow::Result<()> {
        use crate::storage::bidi::tests::redirect_status;
        use std::time::Duration;

        const OVERFLOW_CHUNKS: usize = READER_CHANNEL_CAPACITY + 1;

        let (stream1_tx, stream1_rx) = channel::<TonicResult<BidiReadObjectResponse>>(8);
        let (stream2_tx, stream2_rx) = channel::<TonicResult<BidiReadObjectResponse>>(8);
        let receivers = Arc::new(Mutex::new(Vec::<Receiver<BidiReadObjectRequest>>::new()));
        let save1 = receivers.clone();
        let save2 = receivers.clone();

        let mut mock = MockTestClient::new();
        let mut seq = mockall::Sequence::new();
        mock.expect_start()
            .once()
            .in_sequence(&mut seq)
            .return_once(move |_, _, rx, _, _, _| {
                save1.lock().expect("never poisoned").push(rx);
                Ok(Ok(TonicResponse::from(stream1_rx)))
            });
        mock.expect_start()
            .once()
            .in_sequence(&mut seq)
            .return_once(move |_, _, rx, _, _, _| {
                save2.lock().expect("never poisoned").push(rx);
                Ok(Ok(TonicResponse::from(stream2_rx)))
            });
        let connector = mock_connector(mock);

        stream1_tx.send(Ok(base_response())).await?;

        let (_transport, mut readers) = ObjectDescriptorTransport::new(
            connector,
            vec![ReadRange::segment(0, 200), ReadRange::segment(1000, 20)],
        )
        .await?;
        let mut reader_b = readers.pop().unwrap();
        let reader_a = readers.pop().unwrap();

        // Fill A's 100-message queue + 1 pending chunk, followed by B's first 5 bytes.
        let mut ranges: Vec<ObjectRangeData> = (0..OVERFLOW_CHUNKS)
            .map(|i| ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from(vec![b'a']),
                    ..ChecksummedData::default()
                }),
                read_range: Some(proto_range_id(i as i64, 1, 0)),
                range_end: false,
            })
            .collect();
        ranges.push(ObjectRangeData {
            checksummed_data: Some(ChecksummedData {
                content: bytes::Bytes::from_static(b"01234"),
                ..ChecksummedData::default()
            }),
            read_range: Some(proto_range_id(1000, 5, 1)),
            range_end: false,
        });
        stream1_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: ranges,
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        // Confirm B is blocked while A is full and alive.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), reader_b.next())
                .await
                .is_err(),
            "sibling B should wait while A is full and alive"
        );

        // Dropping A must unblock B immediately.
        drop(reader_a);
        let chunk1 = tokio::time::timeout(Duration::from_secs(2), reader_b.next())
            .await
            .expect("dropping A should immediately unblock B")
            .transpose()?;
        assert_eq!(chunk1, Some(bytes::Bytes::from_static(b"01234")));

        // Another frame for cancelled A on the same stream must NOT trigger "unknown read id",
        // and B's next frame must be delivered normally.
        stream1_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: vec![
                    ObjectRangeData {
                        checksummed_data: Some(ChecksummedData {
                            content: bytes::Bytes::from_static(b"aaaaa"),
                            ..ChecksummedData::default()
                        }),
                        read_range: Some(proto_range_id(OVERFLOW_CHUNKS as i64, 5, 0)),
                        range_end: false,
                    },
                    ObjectRangeData {
                        checksummed_data: Some(ChecksummedData {
                            content: bytes::Bytes::from_static(b"56789"),
                            ..ChecksummedData::default()
                        }),
                        read_range: Some(proto_range_id(1005, 5, 1)),
                        range_end: false,
                    },
                ],
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        let chunk2 = tokio::time::timeout(Duration::from_secs(2), reader_b.next())
            .await
            .expect("B should receive next chunk after frame for cancelled A")
            .transpose()?;
        assert_eq!(chunk2, Some(bytes::Bytes::from_static(b"56789")));

        // Prepare reconnect response with the remaining 10 bytes for B.
        let mut reconnect_initial = base_response();
        reconnect_initial.object_data_ranges = vec![ObjectRangeData {
            checksummed_data: Some(ChecksummedData {
                content: bytes::Bytes::from_static(b"abcdefghij"),
                ..ChecksummedData::default()
            }),
            read_range: Some(proto_range_id(1010, 10, 1)),
            range_end: true,
        }];
        stream2_tx.send(Ok(reconnect_initial)).await?;

        // Trigger reconnect via redirect status.
        stream1_tx.send(Err(redirect_status("redirect-01"))).await?;

        let chunk3 = tokio::time::timeout(Duration::from_secs(2), reader_b.next())
            .await
            .expect("B should complete after reconnect")
            .transpose()?;
        assert_eq!(chunk3, Some(bytes::Bytes::from_static(b"abcdefghij")));
        assert!(reader_b.next().await.transpose()?.is_none());

        // Inspect the reconnect request: cancelled A MUST NOT be resent, and B's progress
        // must be exact (offset 1010, length 10, read_id 1).
        let mut reconnect_rx = {
            let mut guard = receivers.lock().expect("never poisoned");
            assert_eq!(guard.len(), 2, "expected initial and reconnect streams");
            guard.pop().unwrap()
        };
        let resumed = reconnect_rx
            .recv()
            .await
            .expect("expected reconnect initial request");
        assert_eq!(
            resumed.read_ranges,
            vec![proto_range_id(1010, 10, 1)],
            "cancelled range A must not be resent on reconnect: {resumed:?}"
        );

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn close_readers_notifies_full_reader_without_blocking_worker() -> anyhow::Result<()> {
        use std::error::Error as _;
        use std::time::Duration;

        let (connector, test_context) = BidiTestContext::new();
        test_context.connect_tx.send(Ok(base_response())).await?;

        let (transport, mut readers) =
            ObjectDescriptorTransport::new(connector, vec![ReadRange::segment(0, 200)]).await?;
        let mut reader_a = readers.pop().unwrap();

        // Fill A's 100-message queue completely without draining it.
        let chunks: Vec<ObjectRangeData> = (0..READER_CHANNEL_CAPACITY)
            .map(|i| ObjectRangeData {
                checksummed_data: Some(ChecksummedData {
                    content: bytes::Bytes::from(vec![(i % 251) as u8]),
                    ..ChecksummedData::default()
                }),
                read_range: Some(proto_range_id(i as i64, 1, 0)),
                range_end: false,
            })
            .collect();
        test_context
            .connect_tx
            .send(Ok(BidiReadObjectResponse {
                object_data_ranges: chunks,
                ..BidiReadObjectResponse::default()
            }))
            .await?;

        // Fail the stream with an unrecoverable error while A's 100-message queue is full.
        test_context
            .connect_tx
            .send(Err(Status::permission_denied("stream failed")))
            .await?;

        // `close_readers` must finish immediately without waiting for A's full queue to drain,
        // allowing the worker to drop `connect_rx` and enter the post-failure `requests.recv()` loop.
        tokio::time::timeout(Duration::from_secs(2), test_context.connect_tx.closed())
            .await
            .expect("worker blocked in close_readers on full reader queue");

        // While A is STILL completely full and unconsumed, issuing a new read_range MUST
        // receive the error promptly via the post-failure `requests.recv()` loop.
        let mut later = transport.read_range(ReadRange::segment(500, 10)).await;
        let err = tokio::time::timeout(Duration::from_secs(2), later.next())
            .await
            .expect("post-failure read_range blocked while A's queue was full")
            .transpose()
            .expect_err("later read after stream failure must error");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(
                source,
                Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.status().is_some()
            ),
            "{err:?}"
        );

        // Now drain A: all 100 queued chunks come out first, followed by the terminal error.
        let mut received = Vec::with_capacity(READER_CHANNEL_CAPACITY);
        for _ in 0..READER_CHANNEL_CAPACITY {
            let chunk = reader_a
                .next()
                .await
                .transpose()?
                .expect("expected all 100 queued chunks before terminal error");
            received.extend_from_slice(&chunk);
        }
        let expected: Vec<u8> = (0..READER_CHANNEL_CAPACITY)
            .map(|i| (i % 251) as u8)
            .collect();
        assert_eq!(received, expected);

        let err = reader_a
            .next()
            .await
            .transpose()
            .expect_err("full reader must receive terminal error after draining queued chunks");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(
                source,
                Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.status().is_some()
            ),
            "{err:?}"
        );
        assert!(reader_a.next().await.is_none());

        Ok(())
    }

    fn base_response() -> BidiReadObjectResponse {
        BidiReadObjectResponse {
            metadata: Some(ProtoObject {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                generation: 123456,
                ..ProtoObject::default()
            }),
            read_handle: Some(BidiReadHandle {
                handle: bytes::Bytes::from_static(b"test-read-handle"),
            }),
            ..BidiReadObjectResponse::default()
        }
    }

    struct BidiTestContext {
        connect_tx: Sender<TonicResult<BidiReadObjectResponse>>,
        receivers: Arc<Mutex<Vec<Receiver<BidiReadObjectRequest>>>>,
    }

    impl BidiTestContext {
        fn new() -> (Connector<SharedMockClient>, Self) {
            let (connect_tx, connect_rx) = channel::<TonicResult<BidiReadObjectResponse>>(8);
            let connect_stream = TonicResponse::from(connect_rx);

            // Save the receivers sent to the mock connector.
            let receivers = Arc::new(Mutex::new(Vec::new()));
            let save = receivers.clone();
            let mut mock = MockTestClient::new();
            mock.expect_start().return_once(move |_, _, rx, _, _, _| {
                save.lock().expect("never poisoned").push(rx);
                Ok(Ok(connect_stream))
            });
            let connector = mock_connector(mock);

            (
                connector,
                Self {
                    connect_tx,
                    receivers,
                },
            )
        }

        /// Retrieves the single captured request receiver from the mock setup.
        ///
        /// Call this once the mock connector has executed to fetch the request stream captured by the mock.
        fn take_receiver(&self) -> Receiver<BidiReadObjectRequest> {
            let mut guard = self.receivers.lock().expect("never poisoned");
            let rx = guard.pop().expect("at least one captured receiver");
            assert!(
                guard.is_empty(),
                "expected exactly one active client receiver"
            );
            rx
        }
    }
}
