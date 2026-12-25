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

use super::remaining_range::RemainingRange;
use crate::error::{ChecksumMismatch, ReadError};
use crate::google::storage::v2::{ChecksummedData, ReadRange as ProtoRange};
use crate::model_ext::RequestedRange;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;

type ReadResult<T> = std::result::Result<T, ReadError>;

/// A closed range stays in the worker's map until its last frame or a
/// reconnect, so late frames for a dropped reader are not unknown IDs.
#[derive(Debug)]
pub(crate) enum ActiveRead {
    Open {
        range: RemainingRange,
        sender: Sender<bytes::Bytes>,
        terminal: oneshot::Sender<ReadResult<()>>,
    },
    Closed,
}

impl ActiveRead {
    pub(super) fn new(
        sender: Sender<bytes::Bytes>,
        terminal: oneshot::Sender<ReadResult<()>>,
        requested_range: RequestedRange,
    ) -> Self {
        Self::Open {
            range: RemainingRange::Requested(requested_range),
            sender,
            terminal,
        }
    }

    pub(super) async fn handle_data(
        &mut self,
        data: Option<ChecksummedData>,
        received_range: ProtoRange,
        end: bool,
    ) -> ReadResult<()> {
        let Self::Open { range, sender, .. } = self else {
            return Ok(());
        };
        if sender.is_closed() {
            *self = Self::Closed;
            return Ok(());
        }
        range.update(received_range)?;
        if let Some(data) = data {
            if let Some(want) = data.crc32c {
                let got = crc32c::crc32c(&data.content);
                if want != got {
                    return Err(ReadError::ChecksumMismatch(ChecksumMismatch::Crc32c {
                        got,
                        want,
                    }));
                }
            }
            // Never commit success while the last chunk is waiting for capacity.
            if sender.send(data.content).await.is_err() {
                *self = Self::Closed;
                return Ok(());
            }
        } else {
            range.handle_empty(end)?;
        }
        if end {
            self.finish(Ok(()));
        }
        Ok(())
    }

    pub(super) fn interrupted(&mut self, error: Arc<crate::Error>) {
        self.finish(Err(ReadError::UnrecoverableBidiReadInterrupt(error)));
    }

    fn finish(&mut self, result: ReadResult<()>) {
        if let Self::Open {
            sender, terminal, ..
        } = std::mem::replace(self, Self::Closed)
        {
            if let Err(Err(e)) = terminal.send(result) {
                tracing::error!("cannot notify reader (dropped?) about: {e:?}");
            }
            drop(sender);
        }
    }

    pub(super) fn as_proto(&self, id: i64) -> Option<ProtoRange> {
        match self {
            Self::Open { range, sender, .. } if !sender.is_closed() => Some(range.as_proto(id)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{permanent_error, proto_range};
    use super::*;
    use crate::model_ext::ReadRange;
    use std::sync::Mutex;
    use tracing::Subscriber;

    #[tokio::test]
    async fn normal() -> anyhow::Result<()> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, mut terminal_rx) = oneshot::channel();
        let requested = ReadRange::all().0;
        let mut range = ActiveRead::new(tx, terminal_tx, requested);
        let response = proto_range(0, 25);
        let content = String::from_iter((0..25).map(|_| '0'));
        let data = ChecksummedData {
            content: bytes::Bytes::from_owner(content.clone()),
            ..ChecksummedData::default()
        };
        range.handle_data(Some(data), response, false).await?;
        assert_eq!(range.as_proto(0), Some(proto_range(25, 0)));

        let recv = rx.recv().await;
        assert_eq!(recv, Some(bytes::Bytes::from_owner(content)));
        assert!(matches!(
            terminal_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        let response = proto_range(25, 25);
        let content = String::from_iter((0..25).map(|_| '1'));
        let data = ChecksummedData {
            content: bytes::Bytes::from_owner(content.clone()),
            crc32c: Some(crc32c::crc32c(content.as_bytes())),
        };
        range.handle_data(Some(data), response, true).await?;
        assert!(range.as_proto(0).is_none());

        assert_eq!(rx.recv().await, Some(bytes::Bytes::from_owner(content)));
        assert!(rx.recv().await.is_none());
        assert!(matches!(terminal_rx.await, Ok(Ok(()))));

        Ok(())
    }

    #[tokio::test]
    async fn closed_reader_cancels_active_read() -> anyhow::Result<()> {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, mut terminal_rx) = oneshot::channel();
        let mut range = ActiveRead::new(tx, terminal_tx, ReadRange::segment(0, 100).0);
        assert_eq!(range.as_proto(0), Some(proto_range(0, 100)));
        assert!(matches!(
            terminal_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        drop(rx);
        assert_eq!(range.as_proto(0), None);
        assert!(matches!(
            terminal_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        // Deliver an empty end frame that would otherwise return `ShortRead` to
        // verify the `sender.is_closed()` fast path skips range validation.
        range.handle_data(None, proto_range(0, 0), true).await?;
        assert!(matches!(
            terminal_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert_eq!(range.as_proto(0), None);

        Ok(())
    }

    #[test_case::test_case(false; "intermediate_chunk")]
    #[test_case::test_case(true; "final_chunk")]
    #[tokio::test]
    async fn drop_while_sending_releases_terminal(end: bool) -> anyhow::Result<()> {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(bytes::Bytes::from_static(b"0")).await?;
        let (terminal_tx, mut terminal_rx) = oneshot::channel();
        let mut range = ActiveRead::new(tx, terminal_tx, ReadRange::all().0);
        let data = ChecksummedData {
            content: bytes::Bytes::from_static(b"1"),
            ..ChecksummedData::default()
        };
        // Poll once to block on the full queue, without scheduler timing assumptions.
        let mut send = std::pin::pin!(range.handle_data(Some(data), proto_range(0, 1), end));
        assert!(futures::poll!(&mut send).is_pending());
        drop(rx);
        assert!(matches!(
            terminal_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        send.await?;
        assert!(matches!(
            terminal_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn unexpected_empty_read() -> anyhow::Result<()> {
        // An empty response, that is also the end of the range, while the
        // range has a known, non-zero number of bytes remaining is a problem.
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, _terminal_rx) = oneshot::channel();
        let requested = ReadRange::segment(0, 100).0;
        let mut range = ActiveRead::new(tx, terminal_tx, requested);
        let response = proto_range(0, 0);
        let result = range.handle_data(None, response, true).await;
        assert!(
            matches!(result, Err(ReadError::ShortRead(ref l)) if *l == 100),
            "result={result:?} {range:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn harmless_empty_read() -> anyhow::Result<()> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let requested = ReadRange::offset(100).0;
        let mut range = ActiveRead::new(tx, terminal_tx, requested);
        let proto_range = ProtoRange {
            read_offset: 100,
            read_length: 0,
            read_id: 0,
        };
        range.handle_data(None, proto_range, false).await?;
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        range.handle_data(None, proto_range, true).await?;
        assert!(rx.recv().await.is_none());
        assert!(matches!(terminal_rx.await, Ok(Ok(()))));
        Ok(())
    }

    #[tokio::test]
    async fn checksum_mismatch() -> anyhow::Result<()> {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, _terminal_rx) = oneshot::channel();
        let mut range = ActiveRead::new(tx, terminal_tx, ReadRange::all().0);
        let proto_range = ProtoRange {
            read_offset: 0,
            read_length: 25,
            read_id: 0,
        };
        let content = String::from_iter((0..25).map(|_| '0'));
        let actual = crc32c::crc32c(content.as_bytes());
        let data = ChecksummedData {
            content: bytes::Bytes::from_owner(content.clone()),
            crc32c: Some(actual.wrapping_add(1)),
        };
        let err = range
            .handle_data(Some(data), proto_range, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ReadError::ChecksumMismatch(ChecksumMismatch::Crc32c {ref got, ..}) if *got == actual),
            "err={err:?} range={range:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn offset_mismatch() -> anyhow::Result<()> {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, _terminal_rx) = oneshot::channel();
        let mut range = ActiveRead::new(tx, terminal_tx, ReadRange::all().0);
        let proto_range = ProtoRange {
            read_offset: 25,
            read_length: 25,
            read_id: 0,
        };
        let content = String::from_iter((0..25).map(|_| '0'));
        let data = ChecksummedData {
            content: bytes::Bytes::from_owner(content.clone()),
            ..ChecksummedData::default()
        };
        let err = range
            .handle_data(Some(data), proto_range, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ReadError::InvalidBidiStreamingReadResponse(_)),
            "err={err:?} range={range:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn interrupted() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let requested = ReadRange::all().0;
        let mut range = ActiveRead::new(tx, terminal_tx, requested);
        let error = Arc::new(permanent_error());
        range.interrupted(error.clone());
        assert!(rx.recv().await.is_none());
        let got = terminal_rx
            .await
            .expect("the active reader propagates error messages")
            .unwrap_err();
        assert!(
            matches!(got, ReadError::UnrecoverableBidiReadInterrupt(ref e) if e.status() == permanent_error().status()),
            "{got:?}"
        );

        // Sending errors on dropped/closed terminal channel does not panic and gets logged.
        let (tx2, _rx2) = tokio::sync::mpsc::channel(1);
        let (terminal_tx2, mut terminal_rx2) = oneshot::channel();
        let mut range2 = ActiveRead::new(tx2, terminal_tx2, ReadRange::all().0);
        let capture = CaptureEvents::new();
        let _guard = tracing::subscriber::set_default(capture.clone());
        terminal_rx2.close();
        range2.interrupted(error);
        let events = capture.events();
        let got = events
            .iter()
            .find(|m| m.contains("cannot notify reader (dropped?) about: "));
        assert!(got.is_some(), "{events:?}");
    }

    #[derive(Clone, Debug)]
    struct CaptureEvents {
        captured: Arc<Mutex<Vec<String>>>,
    }

    impl CaptureEvents {
        pub fn new() -> Self {
            Self {
                captured: Arc::new(Mutex::new(Vec::new())),
            }
        }
        pub fn events(&self) -> Vec<String> {
            self.captured.lock().expect("never poisoned").clone()
        }
    }

    use tracing::span;

    impl Subscriber for CaptureEvents {
        fn register_callsite(
            &self,
            _metadata: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.is_event()
        }
        fn event(&self, event: &tracing::Event<'_>) {
            let mut guard = self.captured.lock().expect("never poisoned");
            guard.push(format!("{event:?}"));
        }
        fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
            unimplemented!("not interested in spans")
        }
        fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {
            unimplemented!("not interested in spans")
        }
        fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {
            unimplemented!("not interested in spans")
        }
        fn enter(&self, _span: &span::Id) {
            unimplemented!("not interested in spans")
        }
        fn exit(&self, _span: &span::Id) {
            unimplemented!("not interested in spans")
        }
    }
}
