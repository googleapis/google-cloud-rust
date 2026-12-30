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

use super::coalescing_buffer::CoalescingBuffer;
use super::connector::{Connection, Connector};
use super::replay_buffer::{ReplayBuffer, ReplayChunk};
use super::worker::{UploadIntent, Worker};
use super::{Client, MAX_WRITE_CHUNK_SIZE, TonicStreaming, is_finalized, persisted_size};
use crate::google::storage::v2::BidiWriteObjectResponse;
use crate::google::storage::v2::ObjectChecksums;
use crate::google::storage::v2::{
    BidiWriteObjectRequest, ChecksummedData, bidi_write_object_request::Data,
    bidi_write_object_response::WriteStatus,
};
use crate::model::Object;
use crate::model_ext::{OpenAppendableObjectRequest, ReopenAppendableObjectRequest};
use crate::stub::AppendableObjectWriter;
use crate::{Error, Result};
use bytes::Bytes;
use gaxi::prost::FromProto;
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;

/// Defines the maximum number of queued intents in the foreground-to-worker channel.
///
/// Each write intent carries a coalesced chunk of up to [`MAX_WRITE_CHUNK_SIZE`] (2 MiB).
/// Sizing this queue to 4 slots means there is a total of 8 MiB total in-flight payload.
/// This balances two goals:
/// 1. Pipelining: Keeps the background worker stream continuously saturated without network
///    starvation.
/// 2. Backpressure and Memory Footprint: Bounds queued channel memory to 8 MiB (4 slots × 2 MiB),
///    which combined with the 2 MiB coalescing buffer keeps total foreground in-flight buffer
///    memory predictably capped around 10 MiB before foreground `.append()` calls suspend.
const CHANNEL_BUFFER_SIZE: usize = 4;

/// The payload sent in the opening request of an open-and-append stream.
///
/// It is kept past the opening request to seed the running CRC32C checksum and the worker's
/// replay buffer, so a stream failure before the server acknowledges it is recovered like any
/// other append.
struct InitialPayload {
    data: Bytes,
    crc32c: u32,
}

/// Implements the appendable object write transport over bidirectional gRPC streams.
#[derive(Debug)]
pub struct AppendableObjectWriterTransport {
    tx: Sender<UploadIntent>,
    generation: i64,
    persisted_size: i64,
    write_offset: i64,
    running_crc32c: Option<u32>,
    coalescing_buffer: CoalescingBuffer,
    worker_handle: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl AppendableObjectWriterTransport {
    /// Opens a new appendable object write stream.
    pub async fn new_open<T>(
        mut connector: Connector<T>,
        req: OpenAppendableObjectRequest,
    ) -> Result<Self>
    where
        T: Client + Clone + Sync + Send + 'static,
        <T as Client>::Stream: TonicStreaming,
    {
        let (initial, connection) = connector.connect_open(req).await?;
        Self::start_worker(connector, initial, connection, 0, None)
    }

    /// Creates a new writer for an appendable object and writes the initial chunk of data.
    ///
    /// If `chunk` is empty, this delegates to [`Self::new_open`]. Otherwise, up to
    /// [`MAX_WRITE_CHUNK_SIZE`] bytes are sent in the initial opening request, and any
    /// remaining bytes are queued and appended once the stream connection is established.
    pub async fn new_open_and_append<T>(
        mut connector: Connector<T>,
        req: OpenAppendableObjectRequest,
        chunk: Bytes,
    ) -> Result<Self>
    where
        T: Client + Clone + Sync + Send + 'static,
        <T as Client>::Stream: TonicStreaming,
    {
        if chunk.is_empty() {
            return Self::new_open(connector, req).await;
        }

        let first_chunk_len = std::cmp::min(chunk.len(), MAX_WRITE_CHUNK_SIZE);
        let first_chunk = chunk.slice(0..first_chunk_len);
        let first_chunk_crc = crc32c::crc32c(&first_chunk);

        let (initial, connection) = connector
            .connect_open_and_append(req, Some(first_chunk.clone()))
            .await?;

        let mut transport = Self::start_worker(
            connector,
            initial,
            connection,
            0,
            Some(InitialPayload {
                data: first_chunk,
                crc32c: first_chunk_crc,
            }),
        )?;

        if chunk.len() > MAX_WRITE_CHUNK_SIZE {
            let remaining = chunk.slice(MAX_WRITE_CHUNK_SIZE..);
            transport.append(remaining).await?;
        }

        Ok(transport)
    }

    /// Reopens an existing appendable object write stream.
    pub async fn new_reopen<T>(
        mut connector: Connector<T>,
        req: ReopenAppendableObjectRequest,
    ) -> Result<Self>
    where
        T: Client + Clone + Sync + Send + 'static,
        <T as Client>::Stream: TonicStreaming,
    {
        let generation = req.generation;
        let (initial, connection) = connector.connect_reopen(req).await?;
        Self::start_worker(connector, initial, connection, generation, None)
    }

    fn start_worker<T>(
        connector: Connector<T>,
        initial: BidiWriteObjectResponse,
        connection: Connection<<T as Client>::Stream>,
        generation: i64,
        initial_payload: Option<InitialPayload>,
    ) -> Result<Self>
    where
        T: Client + Clone + Sync + Send + 'static,
        <T as Client>::Stream: TonicStreaming,
    {
        if is_finalized(&initial) {
            return Err(Error::io("object is already finalized"));
        }
        let persisted_size = persisted_size(&initial).unwrap_or(0);
        if persisted_size < 0 {
            return Err(Error::io(format!(
                "server returned negative persisted_size ({persisted_size})"
            )));
        }
        let generation = match initial.write_status.as_ref() {
            Some(WriteStatus::Resource(r)) => r.generation,
            _ => generation,
        };

        // Determine whether we should do a full-object CRC32C checksum
        // calculation. Default is `None`. We will then see if we can establish
        // a valid CRC32C baseline.
        let mut running_crc32c = None;
        if let Some(ref payload) = initial_payload {
            running_crc32c = Some(payload.crc32c);
        } else if persisted_size == 0 {
            // A brand new object or takeover an existing object with 0 bytes written,
            // so we start with a checksum of 0.
            running_crc32c = Some(0);
        } else if let Some(crc) = initial
            .persisted_data_checksums
            .as_ref()
            .and_then(|c| c.crc32c)
        {
            // Takeover an existing object where the server returns the checksum
            // of the persisted data. The running CRC32C checksum will start with
            // this value.
            running_crc32c = Some(crc);
        }
        // If persisted_size > 0 but the server didn't provide a checksum,
        // we can't reliably continue a running checksum, so it remains `None`.

        let initial_len = initial_payload.as_ref().map_or(0, |p| p.data.len() as i64);
        if initial_payload.is_some() && persisted_size > initial_len {
            return Err(Error::io(format!(
                "server persisted_size ({persisted_size}) exceeded \
                 highest sent write offset ({initial_len})"
            )));
        }

        // Seed the replay buffer with the opening payload so that a stream failure before the
        // server acknowledges it is recovered like any other append. Acknowledge the bytes the
        // open response already reports as persisted right away: a reconnect handshake would ack
        // them anyway, but dropping them now keeps the buffer's unpersisted total, and therefore
        // its watermark accounting, accurate and releases their memory early.
        let mut replay_buffer = ReplayBuffer::new();
        if let Some(payload) = initial_payload {
            replay_buffer.push(ReplayChunk::new(0, payload.data, payload.crc32c));
            replay_buffer.ack(persisted_size);
        }

        let (tx, rx) = tokio::sync::mpsc::channel(CHANNEL_BUFFER_SIZE);
        let worker = Worker::with_replay_buffer(connector, replay_buffer)
            .with_persisted_size(persisted_size);
        let worker_handle = Some(tokio::spawn(worker.run(connection, rx)));

        let write_offset = std::cmp::max(persisted_size, initial_len);

        Ok(Self {
            tx,
            generation,
            persisted_size,
            write_offset,
            running_crc32c,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle,
        })
    }

    /// If the background worker task exits early, e.g. due to a gRPC error,
    /// stream disconnection, or panicking, the local `tx` channel closes. This
    /// helper joins the worker handle to recover the original error, or returns
    /// a binding error once the handle has already been consumed.
    async fn extract_worker_error(&mut self) -> Error {
        if let Some(handle) = self.worker_handle.as_mut() {
            let res = handle.await;
            self.worker_handle = None;
            return match res {
                Ok(Err(worker_err)) => worker_err,
                Ok(Ok(())) => Error::io("worker terminated successfully but channel was closed"),
                Err(join_err) => Error::io(format!("worker task error: {join_err}")),
            };
        }
        Error::binding("appendable object writer is no longer active; reopen the object to resume")
    }

    /// Waits for the worker to reply on `receiver`, or recovers the worker error
    /// if the intent channel closes first.
    ///
    /// Watching `self.tx.closed()` prevents a hang when the worker drops its
    /// receiver between `Sender::reserve` and `Permit::send`, which leaves the
    /// queued intent (and its oneshot sender) parked inside the closed channel
    /// while `self.tx` is still alive.
    async fn wait_response(
        &mut self,
        mut receiver: oneshot::Receiver<BidiWriteObjectResponse>,
    ) -> Result<BidiWriteObjectResponse> {
        let response = tokio::select! {
            r = &mut receiver => r.ok(),
            // The worker sends any response before closing the intent channel.
            _ = self.tx.closed() => receiver.try_recv().ok(),
        };
        match response {
            Some(r) => Ok(r),
            None => Err(self.extract_worker_error().await),
        }
    }

    async fn drop_and_join_worker(mut self) -> Result<()> {
        let handle = self.worker_handle.take();

        // Drop the transport to close the mpsc `tx` channel,
        // triggering EOF on the worker's read queue.
        drop(self);

        if let Some(handle) = handle {
            match handle.await {
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
                Err(join_err) => return Err(Error::io(format!("worker task error: {join_err}"))),
            }
        }

        Ok(())
    }

    async fn append_sub_chunk(&mut self, chunk: Bytes) -> Result<()> {
        let length =
            i64::try_from(chunk.len()).map_err(|_| Error::io("chunk length exceeds i64::MAX"))?;
        let next_write_offset = self
            .write_offset
            .checked_add(length)
            .ok_or_else(|| Error::io("write_offset overflow"))?;
        let crc32c = crc32c::crc32c(&chunk);

        let new_running_crc32c = self
            .running_crc32c
            .map(|running| crc32c::crc32c_combine(running, crc32c, chunk.len()));

        let request = BidiWriteObjectRequest {
            write_offset: self.write_offset,
            data: Some(Data::ChecksummedData(ChecksummedData {
                content: chunk,
                crc32c: Some(crc32c),
            })),
            ..BidiWriteObjectRequest::default()
        };

        if self.tx.send(UploadIntent::Append(request)).await.is_err() {
            return Err(self.extract_worker_error().await);
        }

        self.write_offset = next_write_offset;
        self.running_crc32c = new_running_crc32c;

        Ok(())
    }
}

impl AppendableObjectWriter for AppendableObjectWriterTransport {
    async fn append(&mut self, chunk: Bytes) -> Result<()> {
        if self.tx.is_closed() {
            return Err(self.extract_worker_error().await);
        }
        if chunk.is_empty() {
            return Ok(());
        }

        let pending_len = self
            .coalescing_buffer
            .len()
            .checked_add(chunk.len())
            .and_then(|n| i64::try_from(n).ok())
            .ok_or_else(|| Error::io("chunk length exceeds i64::MAX"))?;
        if self.write_offset.checked_add(pending_len).is_none() {
            return Err(Error::io("write_offset overflow"));
        }

        let ready_chunks = self.coalescing_buffer.push(chunk);
        for sub_chunk in ready_chunks {
            self.append_sub_chunk(sub_chunk).await?;
        }

        Ok(())
    }

    async fn flush(&mut self) -> Result<i64> {
        if self.tx.is_closed() {
            return Err(self.extract_worker_error().await);
        }
        if let Some(residual) = self.coalescing_buffer.flush() {
            self.append_sub_chunk(residual).await?;
        }

        let (sender, receiver) = oneshot::channel();
        let request = BidiWriteObjectRequest {
            flush: true,
            state_lookup: true,
            write_offset: self.write_offset,
            ..BidiWriteObjectRequest::default()
        };

        if self
            .tx
            .send(UploadIntent::Flush(request, sender))
            .await
            .is_err()
        {
            return Err(self.extract_worker_error().await);
        }

        let response = self.wait_response(receiver).await?;
        let size = persisted_size(&response)
            .ok_or_else(|| Error::io("flush response missing write_status"))?;
        if size < 0 {
            return Err(Error::io(format!(
                "server returned negative persisted_size ({size})"
            )));
        }
        self.persisted_size = size;

        Ok(size)
    }

    async fn finalize(mut self) -> Result<crate::model::Object> {
        if self.tx.is_closed() {
            return Err(self.extract_worker_error().await);
        }
        if let Some(residual) = self.coalescing_buffer.flush() {
            self.append_sub_chunk(residual).await?;
        }

        let (sender, receiver) = oneshot::channel();
        let object_checksums = self.running_crc32c.map(|crc| ObjectChecksums {
            crc32c: Some(crc),
            md5_hash: bytes::Bytes::new(),
        });
        let request = BidiWriteObjectRequest {
            finish_write: true,
            flush: true,
            write_offset: self.write_offset,
            object_checksums,
            ..BidiWriteObjectRequest::default()
        };

        if self
            .tx
            .send(UploadIntent::Finalize(request, sender))
            .await
            .is_err()
        {
            return Err(self.extract_worker_error().await);
        }

        let response = self.wait_response(receiver).await?;
        let resource = match response.write_status {
            // An object resource alone is not proof of finalization: the service also returns one
            // as the first message of a create stream and of a handle-less takeover stream. Only
            // `finalize_time` proves the upload finalized.
            Some(WriteStatus::Resource(r)) if r.finalize_time.is_some() => r,
            _ => return Err(Error::io("finalize did not return a finalized resource")),
        };
        let object = FromProto::<Object>::cnv(resource).map_err(Error::deser)?;

        self.drop_and_join_worker().await?;

        Ok(object)
    }

    async fn close(mut self) -> Result<i64> {
        let size = self.flush().await?;
        self.drop_and_join_worker().await?;

        Ok(size)
    }

    fn generation(&self) -> i64 {
        self.generation
    }

    fn persisted_size(&self) -> i64 {
        self.persisted_size
    }
}

#[cfg(test)]
mod tests {
    use super::super::mocks::{MockTestClient, SharedMockClient, mock_connector};
    use super::super::tests::permanent_error;
    use super::*;
    use crate::google::storage::v2::{
        BidiWriteObjectResponse, Object, bidi_write_object_response::WriteStatus,
    };
    use crate::model_ext::{OpenAppendableObjectRequest, ReopenAppendableObjectRequest};
    use gaxi::grpc::tonic::{
        Response as TonicResponse, Result as TonicResult, Status as TonicStatus,
    };
    use google_cloud_gax::error::rpc::Code;
    use test_case::test_case;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn success() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(10);
        let transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        let handle = tokio::spawn(async move {
            let mut transport = transport;
            transport.append(bytes::Bytes::from("hello")).await.unwrap();
            transport.flush().await.unwrap();
            transport.finalize().await.unwrap();
        });

        // Assert append.
        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Append(req) = intent {
            assert_eq!(req.write_offset, 0);
            assert!(!req.finish_write);
            if let Some(Data::ChecksummedData(data)) = req.data {
                assert_eq!(data.content.as_ref(), b"hello");
                assert_eq!(data.crc32c, Some(crc32c::crc32c(b"hello")));
            } else {
                panic!("expected ChecksummedData");
            }
        } else {
            panic!("expected Append");
        }

        // Assert flush.
        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Flush(req, sender) = intent {
            assert!(req.flush);
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(5)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Flush");
        }

        // Assert finalize.
        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Finalize(req, sender) = intent {
            assert!(req.finish_write);
            let expected_crc = crc32c::crc32c(b"hello");
            assert_eq!(
                req.object_checksums,
                Some(ObjectChecksums {
                    crc32c: Some(expected_crc),
                    md5_hash: bytes::Bytes::new(),
                })
            );

            let object = Object {
                finalize_time: Some(prost_types::Timestamp::default()),
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 5,
                generation: 123456,
                ..Default::default()
            };
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::Resource(object)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Finalize");
        }

        handle.await?;
        Ok(())
    }

    #[tokio::test]
    async fn append_error() -> anyhow::Result<()> {
        let (tx, rx) = mpsc::channel(1);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        // Simulate an early stream closure, e.g. worker dying.
        drop(rx);
        // Append full 2 MiB to force flush to channel
        let err = transport
            .append(bytes::Bytes::from(vec![1u8; MAX_WRITE_CHUNK_SIZE]))
            .await
            .unwrap_err();
        assert!(err.is_binding(), "{err:?}");

        // Assert that state was NOT modified due to the error
        assert_eq!(transport.write_offset, 0);
        assert_eq!(transport.running_crc32c, Some(0));

        Ok(())
    }

    #[tokio::test]
    async fn append_without_running_checksum() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: None, // No running crc
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        let handle = tokio::spawn(async move {
            transport
                .append(bytes::Bytes::from(vec![1u8; MAX_WRITE_CHUNK_SIZE]))
                .await
                .unwrap();
            transport
        });

        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Append(_) = intent {
        } else {
            panic!("expected Append");
        }

        let transport = handle.await?;
        assert_eq!(transport.running_crc32c, None);
        Ok(())
    }

    #[tokio::test]
    async fn append_splits_large_chunks() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(10);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        // Create a payload larger than 2 MiB (e.g. 5 MiB = 5 * 1024 * 1024 bytes)
        let large_payload = bytes::Bytes::from(vec![0x42u8; 5 * 1024 * 1024]);
        let expected_total_crc = crc32c::crc32c(&large_payload);

        let handle = tokio::spawn(async move {
            transport.append(large_payload).await.unwrap();
            // Flushing drains the remaining 1 MiB residual
            transport.flush().await.unwrap();
            transport
        });

        // First chunk (2 MiB)
        let intent1 = rx.recv().await.unwrap();
        if let UploadIntent::Append(req) = intent1 {
            assert_eq!(req.write_offset, 0);
            if let Some(Data::ChecksummedData(data)) = req.data {
                assert_eq!(data.content.len(), MAX_WRITE_CHUNK_SIZE);
            } else {
                panic!("expected ChecksummedData");
            }
        } else {
            panic!("expected Append");
        }

        // Second chunk (2 MiB)
        let intent2 = rx.recv().await.unwrap();
        if let UploadIntent::Append(req) = intent2 {
            assert_eq!(req.write_offset, MAX_WRITE_CHUNK_SIZE as i64);
            if let Some(Data::ChecksummedData(data)) = req.data {
                assert_eq!(data.content.len(), MAX_WRITE_CHUNK_SIZE);
            } else {
                panic!("expected ChecksummedData");
            }
        } else {
            panic!("expected Append");
        }

        // Third chunk (1 MiB)
        let intent3 = rx.recv().await.unwrap();
        if let UploadIntent::Append(req) = intent3 {
            assert_eq!(req.write_offset, (2 * MAX_WRITE_CHUNK_SIZE) as i64);
            if let Some(Data::ChecksummedData(data)) = req.data {
                assert_eq!(data.content.len(), 1024 * 1024);
            } else {
                panic!("expected ChecksummedData");
            }
        } else {
            panic!("expected Append");
        }

        // Fourth intent: Flush
        let intent4 = rx.recv().await.unwrap();
        if let UploadIntent::Flush(req, sender) = intent4 {
            assert!(req.flush);
            assert_eq!(req.write_offset, 5 * 1024 * 1024);
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(5 * 1024 * 1024)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Flush");
        }

        let transport = handle.await?;
        assert_eq!(transport.write_offset, (5 * 1024 * 1024) as i64);
        assert_eq!(transport.running_crc32c, Some(expected_total_crc));
        Ok(())
    }

    #[tokio::test]
    async fn append_empty_chunk_noop() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        transport.append(bytes::Bytes::new()).await?;
        assert_eq!(transport.write_offset, 0);
        assert!(rx.try_recv().is_err());

        Ok(())
    }

    #[tokio::test]
    async fn flush_resource_response() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        let handle = tokio::spawn(async move { transport.flush().await });

        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Flush(req, sender) = intent {
            assert!(req.flush);
            let object = Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 42,
                generation: 123456,
                ..Default::default()
            };
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::Resource(object)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Flush");
        }

        let size = handle.await??;
        assert_eq!(size, 42);

        Ok(())
    }

    #[tokio::test]
    async fn flush_missing_status_error() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        let handle = tokio::spawn(async move { transport.flush().await });

        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Flush(req, sender) = intent {
            assert!(req.flush);
            let resp = BidiWriteObjectResponse {
                write_status: None,
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Flush");
        }

        let err = handle.await?.unwrap_err();
        assert!(err.is_io(), "{err:?}");
        assert!(
            err.to_string()
                .contains("flush response missing write_status")
        );

        Ok(())
    }

    #[tokio::test]
    async fn close_success() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let worker_handle = tokio::spawn(async { Ok(()) });

        let transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        let handle = tokio::spawn(async move { transport.close().await });

        // Assert flush intent triggered by close.
        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Flush(req, sender) = intent {
            assert!(req.flush);
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(17)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Flush");
        }

        let size = handle.await??;
        assert_eq!(size, 17);

        Ok(())
    }

    #[tokio::test]
    async fn close_trailing_error() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let worker_handle =
            tokio::spawn(async { Err(crate::Error::io("trailing metadata EOF error!")) });

        let transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        let handle = tokio::spawn(async move { transport.close().await });

        // Assert flush intent triggered by close.
        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Flush(req, sender) = intent {
            assert!(req.flush);
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(17)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Flush");
        }

        // Flush succeeded, but when close awaits the worker handle, it receives
        // the error.
        let err = handle.await?.unwrap_err();
        assert!(err.to_string().contains("trailing metadata EOF error!"));

        Ok(())
    }

    #[tokio::test]
    async fn finalize_without_running_checksum() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: None,
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        let handle = tokio::spawn(async move { transport.finalize().await });

        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Finalize(req, sender) = intent {
            assert!(req.object_checksums.is_none());
            let object = Object {
                finalize_time: Some(prost_types::Timestamp::default()),
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 5,
                generation: 123456,
                ..Default::default()
            };
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::Resource(object)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Finalize");
        }

        handle.await??;
        Ok(())
    }

    #[test_case(WriteStatus::PersistedSize(5); "persisted_size")]
    #[test_case(WriteStatus::Resource(Object {
        bucket: "projects/_/buckets/test-bucket".into(),
        name: "test-object".into(),
        size: 5,
        generation: 123456,
        finalize_time: None,
        ..Default::default()
    }); "unfinalized_resource")]
    #[tokio::test]
    async fn finalize_error(status: WriteStatus) -> anyhow::Result<()> {
        // Arrange.
        let (tx, mut rx) = mpsc::channel(1);
        let transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        // Act.
        let handle = tokio::spawn(async move { transport.finalize().await });

        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Finalize(_, sender) = intent {
            let resp = BidiWriteObjectResponse {
                write_status: Some(status),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Finalize");
        }

        // Assert.
        let err = handle.await?.unwrap_err();
        assert!(err.is_io(), "{err:?}");
        assert!(
            err.to_string()
                .contains("finalize did not return a finalized resource"),
            "{err:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn finalize_trailing_error() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let worker_handle =
            tokio::spawn(async { Err(crate::Error::io("trailing metadata EOF error!")) });

        let transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        let handle = tokio::spawn(async move { transport.finalize().await });

        let intent = rx.recv().await.unwrap();
        if let UploadIntent::Finalize(req, sender) = intent {
            assert!(req.flush);
            let object = Object {
                finalize_time: Some(prost_types::Timestamp::default()),
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 17,
                generation: 123456,
                ..Default::default()
            };
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::Resource(object)),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Finalize");
        }

        // Finalize succeeded in stream, but when finalize awaits the worker handle, it receives
        // the error.
        let err = handle.await?.unwrap_err();
        assert!(err.to_string().contains("trailing metadata EOF error!"));

        Ok(())
    }

    #[tokio::test]
    async fn finalize_with_coalesced_residual() -> anyhow::Result<()> {
        // Arrange: Transport with 1 MiB residual in the coalescing buffer.
        let (tx, mut rx) = mpsc::channel(10);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        // Act: Append partial data (< 2 MiB) and finalize.
        let handle = tokio::spawn(async move {
            // Append 1 MiB (< 2 MiB) into coalescing buffer
            transport
                .append(bytes::Bytes::from(vec![1u8; ONE_MIB]))
                .await
                .unwrap();
            // Finalize should drain the 1 MiB residual and then send Finalize intent
            transport.finalize().await.unwrap()
        });

        // Assert: First intent is Append for the drained 1 MiB residual.
        let intent1 = rx.recv().await.unwrap();
        if let UploadIntent::Append(req) = intent1 {
            assert_eq!(req.write_offset, 0);
        } else {
            panic!("expected Append intent for residual");
        }

        // Assert: Second intent is Finalize at write_offset 1 MiB.
        let intent2 = rx.recv().await.unwrap();
        if let UploadIntent::Finalize(req, sender) = intent2 {
            assert_eq!(req.write_offset, ONE_MIB as i64);
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::Resource(Object {
                    finalize_time: Some(prost_types::Timestamp::default()),
                    name: "finalized-obj".into(),
                    generation: 123456,
                    ..Default::default()
                })),
                ..Default::default()
            };
            sender.send(resp).unwrap();
        } else {
            panic!("expected Finalize intent");
        }

        let obj = handle.await?;
        assert_eq!(obj.name, "finalized-obj");
        Ok(())
    }

    #[tokio::test]
    async fn extract_worker_error() -> anyhow::Result<()> {
        let (tx, rx) = mpsc::channel(1);
        drop(rx); // Close the channel before append to exercise fail-fast error extraction.
        let worker_handle = tokio::spawn(async { Err(crate::Error::io("simulated worker crash")) });
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        // Append fails fast when the worker channel is already closed.
        let err = transport
            .append(bytes::Bytes::from(vec![1u8; MAX_WRITE_CHUNK_SIZE]))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("simulated worker crash"),
            "{err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn open_initial_state() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let mut req = OpenAppendableObjectRequest {
            spec: Default::default(),
            params: None,
        };
        req.spec.resource = Some(
            crate::model::Object::default()
                .set_bucket("projects/_/buckets/test-bucket")
                .set_name("test-object"),
        );

        // Creating a new appendable object's initial response returns a Resource with the newly
        // generated object metadata, including generation, and an empty finalize_time.
        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 0,
                generation: 987654321,
                finalize_time: None,
                ..Default::default()
            })),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let transport = AppendableObjectWriterTransport::new_open(connector, req).await?;

        assert_eq!(transport.generation(), 987654321);
        assert_eq!(transport.persisted_size(), 0);
        assert_eq!(transport.write_offset, 0);

        // Fresh uploads inherently start from 0 for rolling checksums.
        assert_eq!(transport.running_crc32c, Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn open_connect_error() -> anyhow::Result<()> {
        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Err(permanent_error()));
        let connector = mock_connector(mock);
        let mut req = OpenAppendableObjectRequest {
            spec: Default::default(),
            params: None,
        };
        req.spec.resource = Some(
            crate::model::Object::default()
                .set_bucket("projects/_/buckets/test-bucket")
                .set_name("test-object"),
        );

        let err = AppendableObjectWriterTransport::new_open(connector, req)
            .await
            .unwrap_err();
        assert_eq!(err.status(), permanent_error().status(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn reopen_initial_state() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let req = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 123456,
            if_metageneration_match: None,
            if_metageneration_not_match: None,
            routing_token: None,
            write_handle: None,
            params: None,
        };

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(1024)),
            persisted_data_checksums: Some(ObjectChecksums {
                crc32c: Some(9999),
                md5_hash: bytes::Bytes::new(),
            }),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let transport = AppendableObjectWriterTransport::new_reopen(connector, req).await?;

        assert_eq!(transport.generation(), 123456);
        assert_eq!(transport.persisted_size(), 1024);
        assert_eq!(transport.write_offset, 1024);
        assert_eq!(transport.running_crc32c, Some(9999));
        Ok(())
    }

    #[tokio::test]
    async fn reopen_server_does_not_return_checksum() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let req = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 123456,
            if_metageneration_match: None,
            if_metageneration_not_match: None,
            routing_token: None,
            write_handle: None,
            params: None,
        };

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(1024)),
            // Persisted checksums intentionally omitted by mock server
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let transport = AppendableObjectWriterTransport::new_reopen(connector, req).await?;

        assert_eq!(transport.generation(), 123456);
        assert_eq!(transport.persisted_size(), 1024);
        assert_eq!(transport.running_crc32c, None);
        Ok(())
    }

    #[tokio::test]
    async fn reopen_connect_error() -> anyhow::Result<()> {
        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Err(permanent_error()));
        let connector = mock_connector(mock);
        let req = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 123,
            if_metageneration_match: None,
            if_metageneration_not_match: None,
            routing_token: None,
            write_handle: None,
            params: None,
        };

        let err = AppendableObjectWriterTransport::new_reopen(connector, req)
            .await
            .unwrap_err();
        assert_eq!(err.status(), permanent_error().status(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn reopen_object_already_finalized_error() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let req = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 123456,
            if_metageneration_match: None,
            if_metageneration_not_match: None,
            routing_token: None,
            write_handle: None,
            params: None,
        };

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 1024,
                generation: 123456,
                finalize_time: Some(prost_types::Timestamp::default()),
                ..Default::default()
            })),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let err = AppendableObjectWriterTransport::new_reopen(connector, req)
            .await
            .unwrap_err();

        assert!(err.is_io(), "{err:?}");
        assert!(err.to_string().contains("object is already finalized"));
        Ok(())
    }

    const ONE_MIB: usize = 1024 * 1024;
    const THREE_MIB: usize = MAX_WRITE_CHUNK_SIZE + ONE_MIB;

    fn test_open_request() -> OpenAppendableObjectRequest {
        let mut req = OpenAppendableObjectRequest {
            spec: Default::default(),
            params: None,
        };
        req.spec.resource = Some(
            crate::model::Object::default()
                .set_bucket("projects/_/buckets/test-bucket")
                .set_name("test-object"),
        );
        req
    }

    async fn setup_mock_open_transport_connector(
        generation: i64,
    ) -> anyhow::Result<Connector<SharedMockClient>> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 0,
                generation,
                finalize_time: None,
                ..Default::default()
            })),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        Ok(connector)
    }

    /// Handles returned by [`setup_mock_reconnecting_open_transport_connector`]: the connector,
    /// the response senders for stream 1 and stream 2, and a channel that yields stream 2's
    /// request receiver once the connector reconnects.
    type ReconnectingOpenTransportContext = (
        Connector<SharedMockClient>,
        mpsc::Sender<TonicResult<BidiWriteObjectResponse>>,
        mpsc::Sender<TonicResult<BidiWriteObjectResponse>>,
        mpsc::Receiver<mpsc::Receiver<BidiWriteObjectRequest>>,
    );

    /// Like [`setup_mock_open_transport_connector`], but the opening response reports `size` bytes
    /// already persisted and a second `start` call (the reconnect) yields stream 2.
    ///
    /// Stream 1's request receiver is dropped inside the first `start` closure, so any request the
    /// worker sends on stream 1 after that fails and is replayed on stream 2.
    async fn setup_mock_reconnecting_open_transport_connector(
        generation: i64,
        size: i64,
    ) -> anyhow::Result<ReconnectingOpenTransportContext> {
        let (tx1, rx1) = mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);
        let (tx2, rx2) = mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream2 = TonicResponse::from(rx2);
        let (captured_stream2_req_tx, captured_stream2_req_rx) =
            mpsc::channel::<mpsc::Receiver<BidiWriteObjectRequest>>(1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .times(1)
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        mock.expect_start()
            .times(1)
            .return_once(move |_, _, req_rx, _, _, _| {
                let _ = captured_stream2_req_tx.try_send(req_rx);
                Ok(Ok(stream2))
            });
        let connector = mock_connector(mock);

        tx1.send(Ok(BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size,
                generation,
                finalize_time: None,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;

        Ok((connector, tx1, tx2, captured_stream2_req_rx))
    }

    #[tokio::test]
    async fn open_and_append_initial_state() -> anyhow::Result<()> {
        // Arrange: Small payload to establish baseline state on open.
        let connector = setup_mock_open_transport_connector(987654321).await?;
        let chunk = bytes::Bytes::from_static(b"hello world");
        let expected_crc = crc32c::crc32c(&chunk);

        // Act: Open with small initial payload.
        let transport = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            chunk.clone(),
        )
        .await?;

        // Assert: Write offset initialized with payload length and computed CRC.
        assert_eq!(transport.generation(), 987654321);
        assert_eq!(transport.persisted_size(), 0);
        assert_eq!(transport.write_offset, chunk.len() as i64);
        assert_eq!(transport.running_crc32c, Some(expected_crc));
        Ok(())
    }

    #[tokio::test]
    async fn open_and_append_empty_payload() -> anyhow::Result<()> {
        // Arrange: Empty payload.
        let connector = setup_mock_open_transport_connector(987654321).await?;

        // Act: Open with empty payload (delegates to new_open without attaching data).
        let transport = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            bytes::Bytes::new(),
        )
        .await?;

        // Assert: Write offset remains 0 and running CRC starts at 0 for a new object.
        assert_eq!(transport.generation(), 987654321);
        assert_eq!(transport.persisted_size(), 0);
        assert_eq!(transport.write_offset, 0);
        assert_eq!(transport.running_crc32c, Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn open_and_append_exact_max_chunk_size() -> anyhow::Result<()> {
        // Arrange: Exact 2 MiB payload (MAX_WRITE_CHUNK_SIZE).
        let connector = setup_mock_open_transport_connector(987654321).await?;
        let chunk = bytes::Bytes::from(vec![0xAAu8; MAX_WRITE_CHUNK_SIZE]);
        let expected_crc = crc32c::crc32c(&chunk);

        // Act: Open with 2 MiB payload (fits completely in the initial opening request).
        let transport = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            chunk.clone(),
        )
        .await?;

        // Assert: Offset is advanced to 2 MiB; no trailing append calls needed.
        assert_eq!(transport.generation(), 987654321);
        assert_eq!(transport.persisted_size(), 0);
        assert_eq!(transport.write_offset, MAX_WRITE_CHUNK_SIZE as i64);
        assert_eq!(transport.running_crc32c, Some(expected_crc));
        Ok(())
    }

    #[tokio::test]
    async fn open_and_append_exceeding_max_chunk_size() -> anyhow::Result<()> {
        // Arrange: 3 MiB payload. The first 2 MiB (MAX_WRITE_CHUNK_SIZE) will be sent
        // in the initial opening request, and the remaining 1 MiB will be dispatched
        // via transport.append() into the coalescing buffer.
        let connector = setup_mock_open_transport_connector(987654321).await?;
        let chunk = bytes::Bytes::from(vec![0xBBu8; THREE_MIB]);
        let first_chunk = chunk.slice(0..MAX_WRITE_CHUNK_SIZE);
        let expected_first_crc = crc32c::crc32c(&first_chunk);

        // Act: Open with 3 MiB payload.
        let transport = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            chunk.clone(),
        )
        .await?;

        // Assert: 2 MiB was sent in the opening request; the remaining 1 MiB is held in the coalescing buffer.
        assert_eq!(transport.generation(), 987654321);
        assert_eq!(transport.persisted_size(), 0);
        assert_eq!(transport.write_offset, MAX_WRITE_CHUNK_SIZE as i64);
        assert_eq!(transport.running_crc32c, Some(expected_first_crc));
        assert_eq!(transport.coalescing_buffer.len(), ONE_MIB);
        Ok(())
    }

    #[tokio::test]
    async fn open_and_append_replays_initial_chunk_on_reconnect() -> anyhow::Result<()> {
        // Arrange.
        // Opening response creates generation 42 with size = 0 (initial_chunk not yet persisted).
        let (connector, tx1, tx2, mut captured_stream2_req_rx) =
            setup_mock_reconnecting_open_transport_connector(42, 0).await?;
        let initial_chunk = Bytes::from_static(b"initial-chunk-payload");
        let len = initial_chunk.len() as i64;

        let mut transport = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            initial_chunk.clone(),
        )
        .await?;
        assert_eq!(transport.persisted_size(), 0);
        assert_eq!(transport.write_offset, len);

        // Act.
        // Break stream 1 before initial_chunk is persisted; stream 2 reports PersistedSize(0) in
        // its opening response.
        drop(tx1);
        tx2.send(Ok(BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(0)),
            ..Default::default()
        }))
        .await?;

        let flush_task = tokio::spawn(async move { transport.flush().await });

        // Assert.
        // The handshake carries the spec only; the connector must not re-attach initial_chunk.
        let mut stream2_req_rx = captured_stream2_req_rx.recv().await.unwrap();
        let handshake = stream2_req_rx.recv().await.unwrap();
        assert!(handshake.first_message.is_some());
        assert!(handshake.data.is_none(), "{handshake:?}");
        assert!(handshake.state_lookup, "{handshake:?}");

        // The second message on stream 2 must be the replayed initial_chunk at write_offset 0, as
        // a plain append.
        let replayed = stream2_req_rx.recv().await.unwrap();
        assert_eq!(replayed.write_offset, 0);
        assert!(replayed.first_message.is_none(), "{replayed:?}");
        assert!(!replayed.flush, "{replayed:?}");
        assert!(!replayed.state_lookup, "{replayed:?}");
        if let Some(Data::ChecksummedData(cd)) = replayed.data {
            assert_eq!(cd.content, initial_chunk);
            assert_eq!(cd.crc32c, Some(crc32c::crc32c(&initial_chunk)));
        } else {
            panic!("expected replayed ChecksummedData for initial_chunk");
        }

        // Wait for the flush request on stream 2 before replying with the persisted size.
        let flush_req = stream2_req_rx.recv().await.unwrap();
        assert!(flush_req.flush);
        assert!(flush_req.state_lookup);
        assert_eq!(flush_req.write_offset, len);

        tx2.send(Ok(BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(len)),
            ..Default::default()
        }))
        .await?;

        let persisted = flush_task.await??;
        assert_eq!(persisted, len);
        // Nothing else was sent: no duplicate of initial_chunk and no watermark probe.
        assert!(stream2_req_rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn open_and_append_does_not_replay_persisted_initial_chunk() -> anyhow::Result<()> {
        // Arrange.
        let initial_chunk = Bytes::from_static(b"initial-chunk-payload");
        let len = initial_chunk.len() as i64;
        // The opening response already reports every byte of initial_chunk as persisted.
        let (connector, tx1, tx2, mut captured_stream2_req_rx) =
            setup_mock_reconnecting_open_transport_connector(42, len).await?;

        let mut transport = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            initial_chunk,
        )
        .await?;
        assert_eq!(transport.persisted_size(), len);
        assert_eq!(transport.write_offset, len);

        // Act.
        // Break stream 1; the reconnect handshake on stream 2 reports the same persisted size.
        drop(tx1);
        tx2.send(Ok(BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(len)),
            ..Default::default()
        }))
        .await?;

        // Wait for the handshake before issuing the flush. Otherwise the handshake could satisfy
        // a pending flush itself, and the flush would never appear as its own request on stream 2.
        let mut stream2_req_rx = captured_stream2_req_rx.recv().await.unwrap();
        let handshake = stream2_req_rx.recv().await.unwrap();
        assert!(handshake.first_message.is_some());

        let flush_task = tokio::spawn(async move { transport.flush().await });

        // Assert.
        // The message after the handshake is the flush itself: `ack(len)` dropped initial_chunk
        // from the replay buffer at open, so no data chunk precedes it.
        let flush_req = stream2_req_rx.recv().await.unwrap();
        assert!(flush_req.data.is_none(), "{flush_req:?}");
        assert!(flush_req.flush, "{flush_req:?}");
        assert!(flush_req.state_lookup, "{flush_req:?}");
        assert_eq!(flush_req.write_offset, len);

        tx2.send(Ok(BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(len)),
            ..Default::default()
        }))
        .await?;

        let persisted = flush_task.await??;
        assert_eq!(persisted, len);
        assert!(stream2_req_rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn reopen_negative_persisted_size_error() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let req = ReopenAppendableObjectRequest {
            bucket: "projects/_/buckets/test-bucket".into(),
            object: "test-object".into(),
            generation: 123456,
            if_metageneration_match: None,
            if_metageneration_not_match: None,
            routing_token: None,
            write_handle: None,
            params: None,
        };

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::PersistedSize(-1)),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let err = AppendableObjectWriterTransport::new_reopen(connector, req)
            .await
            .unwrap_err();
        assert!(err.is_io(), "{err:?}");
        assert!(err.to_string().contains("negative persisted_size"), "{err}");
        Ok(())
    }

    #[tokio::test]
    async fn open_negative_resource_size_error() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: -10,
                generation: 987654321,
                finalize_time: None,
                ..Default::default()
            })),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let err = AppendableObjectWriterTransport::new_open(connector, test_open_request())
            .await
            .unwrap_err();
        assert!(err.is_io(), "{err:?}");
        assert!(err.to_string().contains("negative persisted_size"), "{err}");
        Ok(())
    }

    #[tokio::test]
    async fn append_write_offset_overflow_error() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(4);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: i64::MAX - 4,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: i64::MAX - 4,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        // Buffer 3 bytes within the remaining 4-byte headroom below `i64::MAX`.
        transport.append(bytes::Bytes::from_static(b"abc")).await?;
        assert_eq!(transport.coalescing_buffer.len(), 3);
        assert_eq!(transport.write_offset, i64::MAX - 4);

        // Appending 2 more bytes (`3 + 2 = 5 > 4`) must fail before mutating `coalescing_buffer`.
        let err = transport
            .append(bytes::Bytes::from_static(b"de"))
            .await
            .expect_err("expected write_offset overflow");
        assert!(err.is_io(), "{err:?}");
        assert!(err.to_string().contains("write_offset overflow"), "{err}");
        assert_eq!(transport.coalescing_buffer.len(), 3);
        assert_eq!(transport.write_offset, i64::MAX - 4);
        assert_eq!(transport.running_crc32c, Some(0));
        assert!(rx.try_recv().is_err());

        // The previously buffered 3 bytes remain intact and flush cleanly.
        let flush_handle = tokio::spawn(async move {
            let size = transport.flush().await?;
            Ok::<_, crate::Error>((transport, size))
        });

        let intent = rx.recv().await.expect("expected Append intent");
        if let UploadIntent::Append(req) = intent {
            assert_eq!(req.write_offset, i64::MAX - 4);
            if let Some(Data::ChecksummedData(data)) = req.data {
                assert_eq!(data.content.as_ref(), b"abc");
            } else {
                panic!("expected ChecksummedData");
            }
        } else {
            panic!("expected Append");
        }

        let intent = rx.recv().await.expect("expected Flush intent");
        if let UploadIntent::Flush(req, sender) = intent {
            assert_eq!(req.write_offset, i64::MAX - 1);
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(i64::MAX - 1)),
                ..Default::default()
            };
            sender.send(resp).expect("failed to send response");
        } else {
            panic!("expected Flush");
        }

        let (transport, size) = flush_handle.await??;
        assert_eq!(size, i64::MAX - 1);
        assert_eq!(transport.write_offset, i64::MAX - 1);
        Ok(())
    }

    #[tokio::test]
    async fn open_and_append_excessive_persisted_size_error() -> anyhow::Result<()> {
        let (tx1, rx1) = tokio::sync::mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream1 = TonicResponse::from(rx1);

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .return_once(move |_, _, _, _, _, _| Ok(Ok(stream1)));
        let connector = mock_connector(mock);

        let chunk = bytes::Bytes::from_static(b"hello");
        let initial_response = BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 6,
                generation: 987654321,
                finalize_time: None,
                ..Default::default()
            })),
            ..Default::default()
        };
        tx1.send(Ok(initial_response)).await?;

        let err = AppendableObjectWriterTransport::new_open_and_append(
            connector,
            test_open_request(),
            chunk,
        )
        .await
        .expect_err("expected error when persisted_size exceeds initial chunk length");
        assert!(err.is_io(), "{err:?}");
        assert!(
            err.to_string()
                .contains("exceeded highest sent write offset"),
            "{err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn flush_negative_persisted_size_error() -> anyhow::Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: None,
        };

        let handle = tokio::spawn(async move { transport.flush().await });

        let intent = rx.recv().await.expect("expected an upload intent");
        if let UploadIntent::Flush(_, sender) = intent {
            let resp = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(-5)),
                ..Default::default()
            };
            sender.send(resp).expect("failed to send response");
        } else {
            panic!("expected Flush");
        }

        let err = handle.await?.unwrap_err();
        assert!(err.is_io(), "{err:?}");
        assert!(err.to_string().contains("negative persisted_size"), "{err}");
        Ok(())
    }

    async fn open_live_transport() -> anyhow::Result<(
        AppendableObjectWriterTransport,
        mpsc::Sender<TonicResult<BidiWriteObjectResponse>>,
        mpsc::Receiver<BidiWriteObjectRequest>,
    )> {
        let (tx, rx) = mpsc::channel::<TonicResult<BidiWriteObjectResponse>>(5);
        let stream = TonicResponse::from(rx);
        let (req_rx_tx, req_rx_rx) = oneshot::channel();

        let mut mock = MockTestClient::new();
        mock.expect_start()
            .times(1)
            .return_once(move |_, _, req_rx, _, _, _| {
                let _ = req_rx_tx.send(req_rx);
                Ok(Ok(stream))
            });
        let connector = mock_connector(mock);

        tx.send(Ok(BidiWriteObjectResponse {
            write_status: Some(WriteStatus::Resource(Object {
                bucket: "projects/_/buckets/test-bucket".into(),
                name: "test-object".into(),
                size: 0,
                generation: 123456,
                finalize_time: None,
                ..Default::default()
            })),
            ..Default::default()
        }))
        .await?;

        let transport =
            AppendableObjectWriterTransport::new_open(connector, test_open_request()).await?;
        let mut req_rx = req_rx_rx.await?;
        // Drain the initial opening WriteObjectSpec request.
        let _ = req_rx.recv().await.expect("initial open request");
        Ok((transport, tx, req_rx))
    }

    #[test_case(0; "empty_chunk")]
    #[test_case(5; "small_chunk")]
    #[test_case(MAX_WRITE_CHUNK_SIZE; "full_chunk")]
    #[tokio::test]
    async fn append_after_worker_error_preserves_status_then_returns_binding(
        first_chunk_len: usize,
    ) -> anyhow::Result<()> {
        // Arrange.
        let (mut transport, tx, _req_rx) = open_live_transport().await?;
        tx.send(Err(TonicStatus::permission_denied("denied")))
            .await?;
        transport.tx.closed().await;

        // Act.
        let err = transport
            .append(Bytes::from(vec![b'a'; first_chunk_len]))
            .await
            .unwrap_err();

        // Assert.
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(
            err.status().map(|s| s.code),
            Some(Code::PermissionDenied),
            "{err:?}"
        );
        assert_eq!(transport.coalescing_buffer.len(), 0);
        assert_eq!(transport.write_offset, 0);

        // Subsequent small append and flush return Error::binding without buffering.
        let reuse_append_err = transport
            .append(Bytes::from_static(b"more"))
            .await
            .unwrap_err();
        assert!(reuse_append_err.is_binding(), "{reuse_append_err:?}");
        assert_eq!(transport.coalescing_buffer.len(), 0);

        let reuse_flush_err = transport.flush().await.unwrap_err();
        assert!(reuse_flush_err.is_binding(), "{reuse_flush_err:?}");
        assert_eq!(transport.coalescing_buffer.len(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn flush_finalize_and_close_preserve_worker_permission_denied() -> anyhow::Result<()> {
        // Arrange & Act: flush fails in-flight with PermissionDenied.
        let (mut transport, tx, mut req_rx) = open_live_transport().await?;
        let flush_handle = tokio::spawn(async move {
            let err = transport.flush().await.unwrap_err();
            (transport, err)
        });
        let req = req_rx.recv().await.expect("flush request");
        assert!(req.flush);
        tx.send(Err(TonicStatus::permission_denied("denied flush")))
            .await?;
        let (mut transport, err) = flush_handle.await?;
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(
            err.status().map(|s| s.code),
            Some(Code::PermissionDenied),
            "{err:?}"
        );
        assert!(transport.flush().await.unwrap_err().is_binding());

        // Arrange & Act: finalize fails in-flight with PermissionDenied.
        let (transport, tx, mut req_rx) = open_live_transport().await?;
        let finalize_handle = tokio::spawn(async move { transport.finalize().await.unwrap_err() });
        let req = req_rx.recv().await.expect("finalize request");
        assert!(req.finish_write);
        tx.send(Err(TonicStatus::permission_denied("denied finalize")))
            .await?;
        let err = finalize_handle.await?;
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(
            err.status().map(|s| s.code),
            Some(Code::PermissionDenied),
            "{err:?}"
        );

        // Arrange & Act: close fails after worker exits with PermissionDenied.
        let (transport, tx, _req_rx) = open_live_transport().await?;
        tx.send(Err(TonicStatus::permission_denied("denied close")))
            .await?;
        transport.tx.closed().await;
        let err = transport.close().await.unwrap_err();
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(
            err.status().map(|s| s.code),
            Some(Code::PermissionDenied),
            "{err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn finalize_after_worker_error_preserves_status_and_reuse_returns_binding()
    -> anyhow::Result<()> {
        // Arrange & Act: finalize called after worker has already exited.
        let (transport, tx, _req_rx) = open_live_transport().await?;
        tx.send(Err(TonicStatus::permission_denied(
            "denied before finalize",
        )))
        .await?;
        transport.tx.closed().await;
        let err = transport.finalize().await.unwrap_err();
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(
            err.status().map(|s| s.code),
            Some(Code::PermissionDenied),
            "{err:?}"
        );

        // Arrange & Act: finalize called after an earlier error consumed worker_handle.
        let (mut transport, tx, _req_rx) = open_live_transport().await?;
        tx.send(Err(TonicStatus::permission_denied("denied before flush")))
            .await?;
        transport.tx.closed().await;
        let first_err = transport.flush().await.unwrap_err();
        assert_eq!(
            first_err.status().map(|s| s.code),
            Some(Code::PermissionDenied),
            "{first_err:?}"
        );
        let reuse_err = transport.finalize().await.unwrap_err();
        assert!(reuse_err.is_binding(), "{reuse_err:?}");
        Ok(())
    }

    #[test_case(false; "flush")]
    #[test_case(true; "finalize")]
    #[tokio::test]
    async fn worker_panic_reports_worker_task_error(is_finalize: bool) -> anyhow::Result<()> {
        // Arrange.
        let (tx, mut rx) = mpsc::channel(4);
        let worker_handle = tokio::spawn(async move {
            let _intent = rx.recv().await;
            panic!("boom");
        });
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        // Act.
        let err = if is_finalize {
            transport.finalize().await.unwrap_err()
        } else {
            transport.flush().await.unwrap_err()
        };

        // Assert.
        assert!(err.is_io(), "{err:?}");
        let msg = err.to_string();
        assert!(msg.contains("worker task error"), "{msg}");
        assert!(!msg.contains("channel closed"), "{msg}");
        Ok(())
    }

    #[tokio::test]
    async fn wait_response_recovers_error_when_sender_trapped_in_closed_channel()
    -> anyhow::Result<()> {
        // Arrange.
        let (tx, rx) = mpsc::channel(1);
        let (sender, receiver) = oneshot::channel();
        let permit = tx.reserve().await?;
        // Drop `rx` between `reserve` and `permit.send`, trapping `sender` in the closed channel.
        drop(rx);
        permit.send(UploadIntent::Flush(
            BidiWriteObjectRequest::default(),
            sender,
        ));
        let worker_handle = tokio::spawn(async { Err(permanent_error()) });
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        // Act.
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            transport.wait_response(receiver),
        )
        .await
        .expect("wait_response must not hang when intent is trapped in closed channel")
        .unwrap_err();

        // Assert.
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(err.status(), permanent_error().status(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn wait_response_returns_ok_when_response_sent_before_channel_close() -> anyhow::Result<()>
    {
        // Run multiple iterations so non-biased `select!` exercises both arms
        // when the oneshot reply and intent-channel closure are ready together.
        for _ in 0..64 {
            // Arrange.
            let (tx, rx) = mpsc::channel(1);
            let (sender, receiver) = oneshot::channel();
            let expected = BidiWriteObjectResponse {
                write_status: Some(WriteStatus::PersistedSize(42)),
                ..Default::default()
            };
            sender.send(expected.clone()).unwrap();
            drop(rx);
            let worker_handle = tokio::spawn(async { Err(permanent_error()) });
            let mut transport = AppendableObjectWriterTransport {
                tx,
                write_offset: 0,
                running_crc32c: Some(0),
                generation: 123456,
                persisted_size: 0,
                coalescing_buffer: CoalescingBuffer::new(),
                worker_handle: Some(worker_handle),
            };

            // Act.
            let resp = transport.wait_response(receiver).await?;

            // Assert.
            assert_eq!(resp, expected);
            let follow_up_err = transport.flush().await.unwrap_err();
            assert!(!follow_up_err.is_serialization(), "{follow_up_err:?}");
            assert_eq!(
                follow_up_err.status(),
                permanent_error().status(),
                "{follow_up_err:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn extract_worker_error_preserves_error_after_cancelled_join() -> anyhow::Result<()> {
        use futures::FutureExt as _;

        // Arrange.
        let (tx, rx) = mpsc::channel(1);
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let worker_handle = tokio::spawn(async move {
            let _ = release_rx.await;
            Err(permanent_error())
        });
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };
        transport.append(Bytes::from_static(b"abc")).await?;
        drop(rx);

        // Act: Cancel `flush()` mid-join, then release the worker and retry `flush()`.
        assert!(transport.flush().now_or_never().is_none());
        let _ = release_tx.send(());
        let err = transport.flush().await.unwrap_err();

        // Assert.
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(err.status(), permanent_error().status(), "{err:?}");
        // The buffered bytes remain only because `flush()` returned at the
        // closed-channel guard before draining `coalescing_buffer`, not because
        // `flush()` is cancel-safe on a live writer.
        assert_eq!(transport.coalescing_buffer.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn append_blocked_on_full_channel_recovers_worker_error() -> anyhow::Result<()> {
        // Arrange.
        let (tx, rx) = mpsc::channel(1);
        tx.send(UploadIntent::Append(BidiWriteObjectRequest::default()))
            .await?;
        let worker_handle = tokio::spawn(async { Err(permanent_error()) });
        let mut transport = AppendableObjectWriterTransport {
            tx,
            write_offset: 0,
            running_crc32c: Some(0),
            generation: 123456,
            persisted_size: 0,
            coalescing_buffer: CoalescingBuffer::new(),
            worker_handle: Some(worker_handle),
        };

        // Act: Park `append` on the full channel's `tx.send().await`, then drop `rx`.
        let err = {
            let append_fut = transport.append(Bytes::from(vec![1u8; MAX_WRITE_CHUNK_SIZE]));
            tokio::pin!(append_fut);
            assert!(futures::poll!(&mut append_fut).is_pending());
            drop(rx);
            append_fut.await.unwrap_err()
        };

        // Assert.
        assert!(!err.is_serialization(), "{err:?}");
        assert_eq!(err.status(), permanent_error().status(), "{err:?}");
        assert_eq!(transport.write_offset, 0);
        assert_eq!(transport.running_crc32c, Some(0));
        Ok(())
    }
}
