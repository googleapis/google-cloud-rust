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
use crate::Error;
use crate::model::Object;
use crate::read_object::dynamic::ReadObjectResponse;
use crate::{error::ReadError, model_ext::ObjectHighlights};
use std::sync::Arc;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::oneshot;

/// Read the data from a [ObjectDescriptor][super::ObjectDescriptor] range.
///
/// This type is used to stream an open object descriptor range.
#[derive(Debug)]
pub struct RangeReader {
    inner: Receiver<bytes::Bytes>,
    terminal: Option<oneshot::Receiver<Result<(), ReadError>>>,
    object: Arc<Object>,
    // Keep the worker alive after descriptor drop and detect a failed handoff.
    requests: Sender<ActiveRead>,
    checksum: crate::storage::checksum::details::Checksum,
    offset: u64,
}

impl RangeReader {
    /// Create a new instance.
    ///
    /// This constructor is useful when mocking `ObjectDescriptor`.
    pub fn new(
        inner: Receiver<bytes::Bytes>,
        terminal: oneshot::Receiver<Result<(), ReadError>>,
        object: Arc<Object>,
        requests: Sender<ActiveRead>,
        checksum: crate::storage::checksum::details::Checksum,
    ) -> Self {
        // If the server didn't return any checksums in the metadata (e.g. for composite objects),
        // we disable local checksum computation to save CPU cycles.
        let checksum = if object.checksums.is_none() {
            crate::storage::checksum::details::Checksum::default()
        } else {
            checksum
        };

        Self {
            inner,
            terminal: Some(terminal),
            object,
            requests,
            checksum,
            offset: 0,
        }
    }
}

#[async_trait::async_trait]
impl ReadObjectResponse for RangeReader {
    fn object(&self) -> ObjectHighlights {
        ObjectHighlights {
            generation: self.object.generation,
            metageneration: self.object.metageneration,
            size: self.object.size,
            content_encoding: self.object.content_encoding.clone(),
            checksums: self.object.checksums.clone(),
            storage_class: self.object.storage_class.clone(),
            content_language: self.object.content_language.clone(),
            content_type: self.object.content_type.clone(),
            content_disposition: self.object.content_disposition.clone(),
            etag: self.object.etag.clone(),
            metadata: self.object.metadata.clone(),
        }
    }

    /// Fetches the next chunk of data from the underlying stream.
    ///
    /// This function drains all queued data chunks from the bounded data channel,
    /// updating the running checksum as chunks are received. Once the data channel
    /// closes (`None`), it awaits the explicit terminal outcome before finalizing
    /// checksum validation and reporting EOF or propagating an interruption error.
    async fn next(&mut self) -> Option<crate::Result<bytes::Bytes>> {
        let terminal = self.terminal.as_mut()?;
        // A reserved request can be enqueued after the worker has drained and
        // dropped its receiver. The queue then holds both range senders, and
        // this reader keeps the queue alive. Once data arrives, the worker has
        // taken ownership, so subsequent chunks need no extra notification.
        let chunk = if self.offset == 0 {
            tokio::select! {
                biased;
                chunk = self.inner.recv() => chunk,
                _ = self.requests.closed() => {
                    // No more deliveries are possible. Closing the receivers
                    // preserves queued bytes and any committed terminal result.
                    self.inner.close();
                    terminal.close();
                    self.inner.recv().await
                }
            }
        } else {
            self.inner.recv().await
        };
        match chunk {
            // A valid chunk was received from the stream.
            // Update the running checksum and advance our offset tracker.
            Some(b) => {
                self.checksum.update(self.offset, &b);
                self.offset += b.len() as u64;
                Some(Ok(b))
            }
            // The data channel is closed and drained. Await the explicit
            // terminal outcome before treating the range as complete.
            None => {
                // Keep the receiver in place if the caller cancels next().
                let outcome = terminal.await;
                self.terminal = None;
                match outcome {
                    Ok(Ok(())) => {
                        if let Some(expected) = &self.object.checksums {
                            let computed = self.checksum.finalize();
                            let res = crate::storage::checksum::details::validate(
                                expected,
                                &Some(computed),
                            );
                            if let Err(e) = res {
                                return Some(Err(Error::deser(ReadError::ChecksumMismatch(e))));
                            }
                        }
                        None
                    }
                    Ok(Err(e)) => Some(Err(Error::io(e))),
                    Err(_) => Some(Err(Error::io(ReadError::UnrecoverableBidiReadInterrupt(
                        Arc::new(Error::io(
                            "bidi read worker terminated before completing range",
                        )),
                    )))),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::permanent_error;
    use super::*;
    use crate::model::{Object, ObjectChecksums};
    use std::error::Error as _;

    #[tokio::test]
    async fn object() -> anyhow::Result<()> {
        let object = Object::new()
            .set_generation(123456)
            .set_metageneration(234567)
            .set_size(1024)
            .set_checksums(ObjectChecksums::new().set_crc32c(456789_u32))
            .set_etag("test-etag")
            .set_storage_class("STANDARD")
            .set_content_encoding("content-encoding")
            .set_content_language("content-language")
            .set_content_type("content-type")
            .set_content_disposition("content-disposition");
        let object = Arc::new(object);

        let (tx, inner) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, mut pending_rx) = tokio::sync::mpsc::channel(100);

        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object.clone(),
            pending_tx,
            crate::storage::checksum::details::Checksum::default(),
        );
        let got = reader.object();
        let want = ObjectHighlights {
            generation: 123456,
            metageneration: 234567,
            size: 1024,
            checksums: Some(ObjectChecksums::new().set_crc32c(456789_u32)),
            etag: "test-etag".into(),
            storage_class: "STANDARD".into(),
            content_encoding: "content-encoding".into(),
            content_language: "content-language".into(),
            content_type: "content-type".into(),
            content_disposition: "content-disposition".into(),
            metadata: std::collections::HashMap::new(),
        };
        assert_eq!(got, want);

        let data = bytes::Bytes::from_static(b"the quick brown fox jumps over the lazy dog");
        tx.send(data.clone()).await?;
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref d)) if *d == data), "{got:?}");

        let error = ReadError::UnrecoverableBidiReadInterrupt(Arc::new(permanent_error()));
        terminal_tx.send(Err(error)).unwrap();
        drop(tx);

        let got = reader.next().await;
        assert!(matches!(got, Some(Err(_))), "{got:?}");
        let got = got.unwrap().unwrap_err();
        assert!(got.is_io(), "{got:?}");
        let source = got.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.status() == permanent_error().status()),
            "{source:?}"
        );

        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}");

        drop(reader);
        let done = pending_rx.recv().await;
        assert!(done.is_none(), "{done:?}");

        Ok(())
    }

    #[tokio::test]
    async fn dropped_terminal_sender_returns_interruption_error() -> anyhow::Result<()> {
        let object = Arc::new(Object::new());
        let (tx, inner) = tokio::sync::mpsc::channel(2);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(100);

        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object,
            pending_tx,
            crate::storage::checksum::details::Checksum::default(),
        );

        let data = bytes::Bytes::from_static(b"partial");
        tx.send(data.clone()).await?;
        drop(terminal_tx);
        drop(tx);

        // Queued data must be drained first.
        let got = reader.next().await.transpose()?;
        assert_eq!(got, Some(data));

        // Missing explicit completion must surface an interruption error, never EOF.
        let err = reader
            .next()
            .await
            .transpose()
            .expect_err("dropped terminal sender must return error");
        assert!(err.is_io(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.is_io()),
            "{err:?}"
        );
        assert!(reader.next().await.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn object_with_checksum_success() -> anyhow::Result<()> {
        use crate::storage::checksum::details::{Checksum, Crc32c, Md5};
        let data = bytes::Bytes::from_static(b"the quick brown fox jumps over the lazy dog");
        let crc32c = crc32c::crc32c(&data);
        let md5 = bytes::Bytes::from_owner(Vec::from_iter(md5::compute(&data).0));

        let object = Object::new()
            .set_checksums(ObjectChecksums::new().set_crc32c(crc32c).set_md5_hash(md5));
        let object = Arc::new(object);

        let (tx, inner) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(100);

        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object.clone(),
            pending_tx,
            Checksum {
                crc32c: Some(Crc32c::default()),
                md5_hash: Some(Md5::default()),
            },
        );

        tx.send(data.clone()).await?;
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref d)) if *d == data), "{got:?}");

        terminal_tx.send(Ok(())).unwrap();
        drop(tx);

        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}"); // Successfully matched checksums

        Ok(())
    }

    #[tokio::test]
    async fn object_with_checksum_mismatch() -> anyhow::Result<()> {
        use crate::storage::checksum::details::{Checksum, Crc32c};
        let data = bytes::Bytes::from_static(b"the quick brown fox jumps over the lazy dog");
        let wrong_crc32c = crc32c::crc32c(&data) + 1; // Incorrect checksum

        let object = Object::new().set_checksums(ObjectChecksums::new().set_crc32c(wrong_crc32c));
        let object = Arc::new(object);

        let (tx, inner) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(100);

        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object.clone(),
            pending_tx,
            Checksum {
                crc32c: Some(Crc32c::default()),
                md5_hash: None,
            },
        );

        tx.send(data.clone()).await?;
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref d)) if *d == data), "{got:?}");

        terminal_tx.send(Ok(())).unwrap();
        drop(tx);

        let got = reader.next().await;
        // Should yield a ChecksumMismatch error
        assert!(matches!(got, Some(Err(_))), "{got:?}");
        let err = got.unwrap().unwrap_err();

        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::ChecksumMismatch(_))),
            "{source:?}"
        );

        // Subsequent calls should yield None
        let got_none = reader.next().await;
        assert!(got_none.is_none(), "{got_none:?}");

        Ok(())
    }

    #[tokio::test]
    async fn object_with_default_checksum_skips_all_validation() -> anyhow::Result<()> {
        let data = bytes::Bytes::from_static(b"the quick brown fox jumps over the lazy dog");
        let wrong_crc32c = crc32c::crc32c(&data) + 1; // Incorrect checksum for the whole object

        let object = Object::new().set_checksums(ObjectChecksums::new().set_crc32c(wrong_crc32c));
        let object = Arc::new(object);

        let (tx, inner) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(100);

        // Using Checksum::default() disables local validation
        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object.clone(),
            pending_tx,
            crate::storage::checksum::details::Checksum::default(),
        );

        tx.send(data.clone()).await?;
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref d)) if *d == data), "{got:?}");

        terminal_tx.send(Ok(())).unwrap();
        drop(tx);

        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}"); // Successfully bypassed checksums, no error returned

        Ok(())
    }

    #[tokio::test]
    async fn object_with_md5_disabled_skips_md5_validation() -> anyhow::Result<()> {
        use crate::storage::checksum::details::{Checksum, Crc32c};
        let data = bytes::Bytes::from_static(b"the quick brown fox jumps over the lazy dog");
        let wrong_md5 = bytes::Bytes::from_static(b"wrongmd5hashhere");

        let object = Object::new().set_checksums(ObjectChecksums::new().set_md5_hash(wrong_md5));
        let object = Arc::new(object);

        let (tx, inner) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(100);

        // Using Checksum with md5_hash=None simulates compute_md5 not called
        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object.clone(),
            pending_tx,
            Checksum {
                crc32c: Some(Crc32c::default()),
                md5_hash: None,
            },
        );

        tx.send(data.clone()).await?;
        let got = reader.next().await;
        assert!(matches!(got, Some(Ok(ref d)) if *d == data), "{got:?}");

        terminal_tx.send(Ok(())).unwrap();
        drop(tx);

        let got = reader.next().await;
        assert!(got.is_none(), "{got:?}"); // Successfully bypassed md5 checksums, no error returned

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn worker_shutdown_preserves_committed_error() {
        // Model shutdown becoming visible after the data poll returned Pending.
        // Keep the data sender alive to force the request-closure path.
        let (_data, rx) = tokio::sync::mpsc::channel(1);
        let (terminal, outcome) = oneshot::channel();
        let (requests, worker) = tokio::sync::mpsc::channel(1);
        let mut reader =
            RangeReader::new(rx, outcome, Arc::default(), requests, Default::default());
        let cause = Arc::new(permanent_error());
        terminal
            .send(Err(ReadError::UnrecoverableBidiReadInterrupt(
                cause.clone(),
            )))
            .unwrap();
        drop(worker);

        let err = tokio::time::timeout(std::time::Duration::from_secs(1), reader.next())
            .await
            .expect("worker already exited")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(err.source().and_then(|e| e.downcast_ref::<ReadError>()),
            Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if Arc::ptr_eq(e, &cause))
        );
        assert!(reader.next().await.is_none());
    }

    #[tokio::test]
    async fn next_is_cancel_safe_while_awaiting_terminal() -> anyhow::Result<()> {
        use futures::FutureExt as _;

        let object = Arc::new(Object::new());
        let (tx, inner) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let (pending_tx, _pending_rx) = tokio::sync::mpsc::channel(100);

        let mut reader = RangeReader::new(
            inner,
            terminal_rx,
            object,
            pending_tx,
            crate::storage::checksum::details::Checksum::default(),
        );

        // Close data channel before terminal outcome is sent.
        drop(tx);

        // Cancel `next()` while awaiting the terminal oneshot.
        assert!(reader.next().now_or_never().is_none());

        // Delivering an explicit error afterward must still be observed on the next poll.
        let error = ReadError::UnrecoverableBidiReadInterrupt(Arc::new(permanent_error()));
        terminal_tx.send(Err(error)).unwrap();
        let err = reader
            .next()
            .await
            .transpose()
            .expect_err("cancelled next() must preserve terminal outcome");
        assert!(err.is_io(), "{err:?}");
        let source = err.source().and_then(|e| e.downcast_ref::<ReadError>());
        assert!(
            matches!(source, Some(ReadError::UnrecoverableBidiReadInterrupt(e)) if e.status() == permanent_error().status()),
            "{err:?}"
        );
        assert!(reader.next().await.is_none());

        Ok(())
    }
}
