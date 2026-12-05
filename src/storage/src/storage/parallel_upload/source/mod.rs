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

//! Defines payload types for
//! [Storage::parallel_upload][crate::client::Storage::parallel_upload].

use crate::streaming_source::{BytesSource, Seek, StreamingSource};
use bytes::Bytes;
use std::fmt;
use std::io::{Error as IoError, ErrorKind};
use std::marker::PhantomData;

#[cfg(any(unix, windows))]
#[cfg_attr(not(test), allow(dead_code))]
mod file;

#[cfg(any(unix, windows))]
use file::FileParallelUploadSource;
#[cfg(any(unix, windows))]
use std::fs::File;
#[cfg(any(unix, windows))]
use std::path::{Path, PathBuf};
#[cfg(any(unix, windows))]
use std::sync::Arc;

/// The payload for uploads via
/// [Storage::parallel_upload][crate::client::Storage::parallel_upload].
///
/// Supports zero-copy conversion from in-memory byte buffers such as [`Bytes`],
/// `Vec<u8>`, and static byte slices. On Unix and Windows, also supports local
/// files via `PathBuf`, `&Path`, `&PathBuf`, `std::fs::File`, and
/// `Arc<std::fs::File>`.
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
pub struct Payload {
    inner: PayloadKind,
    // Opts out of `UnwindSafe` and `RefUnwindSafe` while preserving
    // `Send + Sync + Unpin`, so future dynamic variants stay SemVer-safe.
    _not_unwind_safe: PhantomData<dyn Send + Sync + Unpin>,
}

enum PayloadKind {
    Bytes(Bytes),
    #[cfg(any(unix, windows))]
    Path(PathBuf),
    #[cfg(any(unix, windows))]
    File(Arc<File>),
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum ResolvedSource {
    Bytes(BytesParallelUploadSource),
    #[cfg(any(unix, windows))]
    File(FileParallelUploadSource),
}

impl Payload {
    fn new(inner: PayloadKind) -> Self {
        Self {
            inner,
            _not_unwind_safe: PhantomData,
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn resolve(self) -> Result<ResolvedSource, IoError> {
        match self.inner {
            PayloadKind::Bytes(contents) => Ok(ResolvedSource::Bytes(
                BytesParallelUploadSource::new(contents),
            )),
            #[cfg(any(unix, windows))]
            PayloadKind::Path(path) => Ok(ResolvedSource::File(file::open_path_buf(path).await?)),
            #[cfg(any(unix, windows))]
            PayloadKind::File(file) => Ok(ResolvedSource::File(
                FileParallelUploadSource::from_file(file).await?,
            )),
        }
    }
}

impl fmt::Debug for Payload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            PayloadKind::Bytes(contents) => f
                .debug_struct("Payload")
                .field("len", &contents.len())
                .finish_non_exhaustive(),
            #[cfg(any(unix, windows))]
            PayloadKind::Path(_) | PayloadKind::File(_) => {
                f.debug_struct("Payload").finish_non_exhaustive()
            }
        }
    }
}

impl From<Bytes> for Payload {
    fn from(value: Bytes) -> Self {
        Self::new(PayloadKind::Bytes(value))
    }
}

impl From<Vec<u8>> for Payload {
    fn from(value: Vec<u8>) -> Self {
        Self::new(PayloadKind::Bytes(Bytes::from(value)))
    }
}

impl From<&'static [u8]> for Payload {
    fn from(value: &'static [u8]) -> Self {
        Self::new(PayloadKind::Bytes(Bytes::from_static(value)))
    }
}

impl<const N: usize> From<&'static [u8; N]> for Payload {
    fn from(value: &'static [u8; N]) -> Self {
        Self::new(PayloadKind::Bytes(Bytes::from_static(value)))
    }
}

#[cfg(any(unix, windows))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(google_cloud_unstable_storage_parallel_upload, any(unix, windows))))
)]
impl From<PathBuf> for Payload {
    fn from(value: PathBuf) -> Self {
        Self::new(PayloadKind::Path(value))
    }
}

#[cfg(any(unix, windows))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(google_cloud_unstable_storage_parallel_upload, any(unix, windows))))
)]
impl From<&Path> for Payload {
    fn from(value: &Path) -> Self {
        Self::new(PayloadKind::Path(value.to_path_buf()))
    }
}

#[cfg(any(unix, windows))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(google_cloud_unstable_storage_parallel_upload, any(unix, windows))))
)]
impl From<&PathBuf> for Payload {
    fn from(value: &PathBuf) -> Self {
        Self::new(PayloadKind::Path(value.to_path_buf()))
    }
}

#[cfg(any(unix, windows))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(google_cloud_unstable_storage_parallel_upload, any(unix, windows))))
)]
impl From<File> for Payload {
    fn from(value: File) -> Self {
        Self::new(PayloadKind::File(Arc::new(value)))
    }
}

#[cfg(any(unix, windows))]
#[cfg_attr(
    docsrs,
    doc(cfg(all(google_cloud_unstable_storage_parallel_upload, any(unix, windows))))
)]
impl From<Arc<File>> for Payload {
    fn from(value: Arc<File>) -> Self {
        Self::new(PayloadKind::File(value))
    }
}

/// A data source of known size that can be sliced into independent, rewindable
/// segment readers for concurrent parallel uploads.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) trait ParallelUploadSource: Send + Sync + 'static {
    /// The segment reader returned by [`slice`][Self::slice].
    ///
    /// Implementations must treat [`Seek::seek`] offsets as relative to the
    /// segment (`0..=len`), report the exact segment length via
    /// `SizeHint::with_exact(len)` from [`StreamingSource::size_hint`], and
    /// give each [`Clone`] an independent cursor starting at the cloned read
    /// offset.
    type SegmentSource: StreamingSource + Seek + Clone + Send + Sync + 'static;

    /// The error type returned by [`slice`][Self::slice].
    type Error: std::error::Error + Send + Sync + 'static;

    /// Returns the total size of the upload payload in bytes.
    fn total_size(&self) -> u64;

    /// Returns an independent segment reader covering `[offset, offset + len)`.
    ///
    /// Zero-length slices (`len == 0` with `offset <= total_size`, including
    /// `slice(0, 0)` on an empty source) must succeed and yield no bytes.
    fn slice(&self, offset: u64, len: u64) -> Result<Self::SegmentSource, Self::Error>;
}

/// An in-memory [`ParallelUploadSource`] backed by [`Bytes`].
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Clone)]
pub(crate) struct BytesParallelUploadSource {
    contents: Bytes,
}

#[cfg_attr(not(test), allow(dead_code))]
impl BytesParallelUploadSource {
    /// Creates a new in-memory source from any value convertible to [`Bytes`].
    pub(crate) fn new(contents: impl Into<Bytes>) -> Self {
        Self {
            contents: contents.into(),
        }
    }
}

impl fmt::Debug for BytesParallelUploadSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BytesParallelUploadSource")
            .field("len", &self.contents.len())
            .finish_non_exhaustive()
    }
}

fn validate_slice_range(offset: u64, len: u64, total_size: u64) -> Result<u64, IoError> {
    offset
        .checked_add(len)
        .filter(|&end| end <= total_size)
        .ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("slice range offset={offset}, len={len} exceeds total size {total_size}"),
            )
        })
}

impl ParallelUploadSource for BytesParallelUploadSource {
    type SegmentSource = BytesSource;
    type Error = IoError;

    fn total_size(&self) -> u64 {
        self.contents.len() as u64
    }

    fn slice(&self, offset: u64, len: u64) -> Result<Self::SegmentSource, Self::Error> {
        let total_size = self.contents.len() as u64;
        let end = validate_slice_range(offset, len, total_size)?;
        // Invariant: `offset <= end <= self.contents.len() <= usize::MAX` holds on all platforms.
        let start = offset as usize;
        let end = end as usize;
        Ok(BytesSource::new(self.contents.slice(start..end)))
    }
}

#[cfg(test)]
mod tests {
    use super::super::mocks::MockSession;
    use super::*;
    use crate::model_ext::Segment;
    use crate::parallel_upload_session::ParallelUploadSession;
    use crate::streaming_source::tests::collect_mut;
    use static_assertions::assert_impl_all;
    use std::sync::{Arc, Mutex};

    pub(super) fn assert_send<T: Send>(_: &T) {}
    pub(super) fn assert_static<T: 'static>(_: &T) {}

    impl ResolvedSource {
        pub(super) fn into_bytes(self) -> BytesParallelUploadSource {
            match self {
                Self::Bytes(src) => src,
                #[cfg(any(unix, windows))]
                Self::File(_) => panic!("expected BytesParallelUploadSource"),
            }
        }

        #[cfg(any(unix, windows))]
        pub(super) fn into_file(self) -> FileParallelUploadSource {
            match self {
                Self::File(src) => src,
                Self::Bytes(_) => panic!("expected FileParallelUploadSource"),
            }
        }
    }

    async fn generic_write_first_segment<S>(
        session: &ParallelUploadSession,
        source: &S,
    ) -> anyhow::Result<Segment>
    where
        S: ParallelUploadSource,
    {
        let len = source.total_size();
        let segment = source.slice(0, len)?;
        Ok(session.write_segment(1, segment).send().await?)
    }

    pub(super) fn assert_generic_write_is_send<S>(session: &ParallelUploadSession, source: &S)
    where
        S: ParallelUploadSource,
    {
        assert_send(&generic_write_first_segment(session, source));
    }

    pub(super) async fn assert_empty_and_zero_length_slices<S>(
        empty: &S,
        non_empty: &S,
    ) -> anyhow::Result<()>
    where
        S: ParallelUploadSource<Error = IoError>,
        S::SegmentSource: fmt::Debug,
    {
        // Arrange.
        let non_empty_len = non_empty.total_size();
        assert!(
            non_empty_len >= 2,
            "expected non-empty fixture of at least 2 bytes, got {non_empty_len}"
        );

        // Act.
        let mut s_empty = empty.slice(0, 0)?;
        let mut s_mid = non_empty.slice(non_empty_len / 2, 0)?;
        let mut s_end = non_empty.slice(non_empty_len, 0)?;

        // Assert.
        assert_eq!(empty.total_size(), 0);
        assert_eq!(
            empty.slice(0, 1).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            empty.slice(1, 0).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        for seg in [&mut s_empty, &mut s_mid, &mut s_end] {
            assert_eq!(seg.size_hint().await?.exact(), Some(0));
            assert!(collect_mut(seg).await?.is_empty());
            seg.seek(0).await?;
            assert!(collect_mut(seg).await?.is_empty());
        }
        Ok(())
    }

    pub(super) fn assert_slice_out_of_bounds_errors<S>(source: &S)
    where
        S: ParallelUploadSource<Error = IoError>,
        S::SegmentSource: fmt::Debug,
    {
        let total = source.total_size();
        assert!(
            total >= 2,
            "expected non-empty fixture of at least 2 bytes, got {total}"
        );
        let mid = total / 2;
        let cases = [
            ("offset past end on non-empty", total + 1, 0_u64),
            ("len exceeds total", 0, total + 1),
            ("offset plus len exceeds total", mid, total - mid + 1),
            ("max offset zero len", u64::MAX, 0),
            ("offset overflow", u64::MAX, 1),
            ("len overflow", 1, u64::MAX),
        ];
        for (label, offset, len) in cases {
            let err = source.slice(offset, len).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput, "{label}: {err:?}");
        }
    }

    pub(super) async fn assert_segment_seek_and_size_hint<S>(source: &S) -> anyhow::Result<()>
    where
        S: ParallelUploadSource,
    {
        // Arrange: expects a 10-byte source containing `b"abcdefghij"`.
        let mut seg = source.slice(2, 6)?; // "cdefgh"

        // Act & Assert.
        assert_eq!(seg.size_hint().await?.exact(), Some(6));
        assert_eq!(collect_mut(&mut seg).await?, b"cdefgh");
        // `size_hint()` stays equal to the total segment length after exhaustion.
        assert_eq!(seg.size_hint().await?.exact(), Some(6));

        // Rewind to mid-segment.
        seg.seek(2).await?;
        assert_eq!(seg.size_hint().await?.exact(), Some(6));
        assert_eq!(collect_mut(&mut seg).await?, b"efgh");

        // Seek to exact end yields no bytes.
        seg.seek(6).await?;
        assert!(collect_mut(&mut seg).await?.is_empty());

        // Rewind to segment start (offset 0 relative to the slice, not the object).
        seg.seek(0).await?;
        assert_eq!(collect_mut(&mut seg).await?, b"cdefgh");
        Ok(())
    }

    pub(super) async fn assert_segment_clone_preserves_independent_cursors<S>(
        source: &S,
    ) -> anyhow::Result<()>
    where
        S: ParallelUploadSource,
    {
        // Arrange: expects `b"xxhello world"` so `seek(0)` tests segment-relative rewind.
        let mut seg = source.slice(2, 11)?;

        // Act & Assert: clone at segment offset 0.
        let mut clone_at_start = seg.clone();
        assert_eq!(collect_mut(&mut seg).await?, b"hello world");
        assert_eq!(collect_mut(&mut clone_at_start).await?, b"hello world");

        // Act & Assert: clone mid-stream preserves segment offset 6 independently.
        seg.seek(6).await?;
        let mut clone_mid = seg.clone();
        assert_eq!(collect_mut(&mut seg).await?, b"world");
        assert_eq!(collect_mut(&mut clone_mid).await?, b"world");

        // Act & Assert: clone while exhausted stays exhausted. Rewinding one leaves the other
        // unaffected.
        let mut clone_exhausted = seg.clone();
        seg.seek(0).await?;
        assert_eq!(collect_mut(&mut seg).await?, b"hello world");
        assert_eq!(clone_exhausted.next().await.transpose()?, None);
        Ok(())
    }

    pub(super) async fn assert_works_with_parallel_upload_session_write_segment<S>(
        source: &S,
    ) -> anyhow::Result<()>
    where
        S: ParallelUploadSource,
    {
        // Arrange: expects `b"hello world"`.
        let captured = Arc::new(Mutex::new(Vec::new()));
        let captured_clone = captured.clone();
        let mut mock = MockSession::new();
        mock.expect_write_segment()
            .times(2)
            .returning(move |payload, req, _| {
                captured_clone
                    .lock()
                    .expect("never poisoned")
                    .push((req.segment_number, payload));
                Ok(Segment::new().set_name(format!("seg-{}", req.segment_number)))
            });
        let session = ParallelUploadSession::new(mock);

        // Act: test both concrete `SegmentSource` and generic `S: ParallelUploadSource`.
        let concrete_seg = source.slice(6, 5)?;
        let r1 = session.write_segment(2, concrete_seg).send().await?;
        let r2 = generic_write_first_segment(&session, source).await?;

        // Assert.
        assert_eq!(r1.name, "seg-2");
        assert_eq!(r2.name, "seg-1");
        let mut recorded = std::mem::take(&mut *captured.lock().expect("never poisoned"));
        assert_eq!(recorded.len(), 2);

        let (n1, mut p1) = recorded.remove(0);
        assert_eq!(n1, 2);
        assert_eq!(collect_mut(&mut p1).await?, b"world");
        p1.seek(0).await?;
        assert_eq!(collect_mut(&mut p1).await?, b"world");

        let (n2, mut p2) = recorded.remove(0);
        assert_eq!(n2, 1);
        assert_eq!(collect_mut(&mut p2).await?, b"hello world");
        Ok(())
    }

    pub(super) async fn assert_concurrent_reads_across_tasks<S>(
        source: Arc<S>,
        data: &[u8],
        ranges: &[(u64, u64)],
    ) -> anyhow::Result<()>
    where
        S: ParallelUploadSource,
    {
        // Act.
        let mut handles = Vec::new();
        for &(offset, len) in ranges {
            let src = Arc::clone(&source);
            handles.push(tokio::spawn(async move {
                let mut seg = src.slice(offset, len)?;
                let mut cloned = seg.clone();
                let first = collect_mut(&mut seg).await?;
                let from_clone = collect_mut(&mut cloned).await?;
                seg.seek(0).await?;
                let rewound = collect_mut(&mut seg).await?;
                anyhow::Ok((offset, len, first, from_clone, rewound))
            }));
        }

        // Assert.
        for handle in handles {
            let (offset, len, first, from_clone, rewound) = handle.await??;
            let want = &data[offset as usize..(offset + len) as usize];
            assert_eq!(first, want);
            assert_eq!(from_clone, want);
            assert_eq!(rewound, want);
        }
        Ok(())
    }

    #[test]
    fn traits_and_debug() {
        // Arrange.
        assert_impl_all!(BytesParallelUploadSource: Clone, fmt::Debug, Send, Sync);
        let source =
            BytesParallelUploadSource::new(Bytes::from_static(b"sensitive-payload-content"));
        assert_static(&source);

        // Act.
        let source_debug = format!("{source:?}");

        // Assert.
        assert!(
            source_debug.contains("BytesParallelUploadSource"),
            "{source_debug}"
        );
        assert!(source_debug.contains("len: 25"), "{source_debug}");
        assert!(
            !source_debug.contains("sensitive-payload-content"),
            "{source_debug}"
        );
    }

    #[test]
    fn futures_are_send() -> anyhow::Result<()> {
        // Arrange.
        let source = BytesParallelUploadSource::new(Bytes::from_static(b"hello"));
        let mut segment = source.slice(0, 5)?;
        let session = ParallelUploadSession::new(MockSession::new());

        // Act & Assert.
        assert_generic_write_is_send(&session, &source);

        let resolve_fut = Payload::from(Bytes::from_static(b"hello")).resolve();
        assert_send(&resolve_fut);
        assert_static(&resolve_fut);
        drop(resolve_fut);

        let hint_fut = segment.size_hint();
        assert_send(&hint_fut);
        drop(hint_fut);

        let next_fut = segment.next();
        assert_send(&next_fut);
        drop(next_fut);

        let seek_fut = segment.seek(0);
        assert_send(&seek_fut);
        drop(seek_fut);

        Ok(())
    }

    #[tokio::test]
    async fn payload_conversions() -> anyhow::Result<()> {
        // Arrange.
        let want = b"parallel upload payload";

        // Act.
        let payloads = [
            Payload::from(Bytes::from_static(want)),
            Payload::from(want.to_vec()),
            Payload::from(want.as_slice()),
            Payload::from(want),
        ];

        // Assert.
        for payload in payloads {
            let src = payload.resolve().await?.into_bytes();
            let total = src.total_size();
            assert_eq!(total, want.len() as u64);
            let mut seg = src.slice(0, total)?;
            assert_eq!(collect_mut(&mut seg).await?, want);
        }

        // Untyped integer literals infer `u8` cleanly for `Vec<u8>` and `&'static [u8; N]`.
        let inferred_vec = Payload::from(vec![1, 2, 3]).resolve().await?.into_bytes();
        let inferred_arr = Payload::from(&[1, 2, 3]).resolve().await?.into_bytes();
        assert_eq!(
            collect_mut(&mut inferred_vec.slice(0, 3)?).await?,
            [1, 2, 3]
        );
        assert_eq!(
            collect_mut(&mut inferred_arr.slice(0, 3)?).await?,
            [1, 2, 3]
        );
        Ok(())
    }

    #[tokio::test]
    async fn zero_copy_slicing() -> anyhow::Result<()> {
        // Arrange: verify zero-copy pointer preservation across all input conversions.
        let backing_bytes = Bytes::from(b"0123456789abcdef".to_vec());
        let bytes_ptr = backing_bytes.as_ptr();
        let source = Payload::from(backing_bytes).resolve().await?.into_bytes();

        let exact_vec = b"0123456789abcdef".to_vec();
        assert_eq!(exact_vec.capacity(), exact_vec.len());
        let exact_vec_ptr = exact_vec.as_ptr();
        let exact_vec_src = Payload::from(exact_vec).resolve().await?.into_bytes();

        let mut spare_vec = Vec::with_capacity(64);
        spare_vec.extend_from_slice(b"0123456789abcdef");
        assert!(spare_vec.capacity() > spare_vec.len());
        let spare_vec_ptr = spare_vec.as_ptr();
        let spare_vec_src = Payload::from(spare_vec).resolve().await?.into_bytes();

        let static_array: &'static [u8; 16] = b"0123456789abcdef";
        let static_slice: &'static [u8] = static_array.as_slice();
        let static_ptr = static_array.as_ptr();
        let slice_src = Payload::from(static_slice).resolve().await?.into_bytes();
        let array_src = Payload::from(static_array).resolve().await?.into_bytes();

        // Act & Assert: slicing and cloning `BytesParallelUploadSource` share backing memory.
        let cloned_source = source.clone();
        let mut s1 = source.slice(0, 6)?;
        let mut s1_clone = s1.clone();
        let mut s2 = cloned_source.slice(6, 10)?;
        let mut overlap = source.slice(4, 4)?;
        let c1 = s1.next().await.transpose()?.expect("chunk 1");
        let c1_clone = s1_clone.next().await.transpose()?.expect("chunk 1 clone");
        let c2 = s2.next().await.transpose()?.expect("chunk 2");
        let c3 = overlap.next().await.transpose()?.expect("overlap chunk");

        assert_eq!(c1.as_ref(), b"012345");
        assert_eq!(c1_clone.as_ref(), b"012345");
        assert_eq!(c2.as_ref(), b"6789abcdef");
        assert_eq!(c3.as_ref(), b"4567");
        assert_eq!(c1.as_ptr(), bytes_ptr);
        assert_eq!(c1_clone.as_ptr(), bytes_ptr);
        assert_eq!(c2.as_ptr(), bytes_ptr.wrapping_add(6));
        assert_eq!(c3.as_ptr(), bytes_ptr.wrapping_add(4));
        assert_eq!(s1.next().await.transpose()?, None);
        assert_eq!(s1_clone.next().await.transpose()?, None);
        assert_eq!(s2.next().await.transpose()?, None);
        assert_eq!(overlap.next().await.transpose()?, None);

        // Act & Assert: input conversions preserve original buffer pointers without copying.
        for (label, src, base_ptr) in [
            ("exact vec", exact_vec_src, exact_vec_ptr),
            ("spare vec", spare_vec_src, spare_vec_ptr),
            ("static slice", slice_src, static_ptr),
            ("static array", array_src, static_ptr),
        ] {
            let chunk = src.slice(3, 5)?.next().await.transpose()?.expect(label);
            assert_eq!(chunk.as_ref(), b"34567", "{label}");
            assert_eq!(chunk.as_ptr(), base_ptr.wrapping_add(3), "{label}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn empty_source_and_zero_length_slices() -> anyhow::Result<()> {
        // Arrange.
        let empty = Payload::from(Bytes::new()).resolve().await?.into_bytes();
        let non_empty = Payload::from(Bytes::from_static(b"abcd"))
            .resolve()
            .await?
            .into_bytes();

        // Act & Assert.
        assert_empty_and_zero_length_slices(&empty, &non_empty).await
    }

    #[test]
    fn slice_out_of_bounds_errors() {
        // Arrange.
        let source = BytesParallelUploadSource::new(Bytes::from_static(b"12345"));

        // Act & Assert.
        assert_slice_out_of_bounds_errors(&source);
    }

    #[tokio::test]
    async fn segment_seek_and_size_hint() -> anyhow::Result<()> {
        // Arrange.
        let source = BytesParallelUploadSource::new(Bytes::from_static(b"abcdefghij"));

        // Act & Assert.
        assert_segment_seek_and_size_hint(&source).await
    }

    #[tokio::test]
    async fn segment_clone_preserves_independent_cursors() -> anyhow::Result<()> {
        // Arrange.
        let source = BytesParallelUploadSource::new(Bytes::from_static(b"xxhello world"));

        // Act & Assert.
        assert_segment_clone_preserves_independent_cursors(&source).await
    }

    #[tokio::test]
    async fn works_with_parallel_upload_session_write_segment() -> anyhow::Result<()> {
        // Arrange.
        let source = BytesParallelUploadSource::new(Bytes::from_static(b"hello world"));

        // Act & Assert.
        assert_works_with_parallel_upload_session_write_segment(&source).await
    }

    #[tokio::test]
    async fn eager_conversion_allows_dropped_borrow_in_spawned_future() -> anyhow::Result<()> {
        // Arrange: a borrowed input converted eagerly produces a `Send + 'static` future that
        // outlives the local borrow.
        struct Borrowed<'a>(&'a [u8]);

        impl From<Borrowed<'_>> for Payload {
            fn from(value: Borrowed<'_>) -> Self {
                Payload::from(value.0.to_vec())
            }
        }

        let want = b"borrowed local payload".to_vec();

        // Act: convert eagerly and drop `local` before spawning the returned future.
        let fut = {
            let local = want.clone();
            let payload = Payload::from(Borrowed(&local));
            async move { payload.resolve().await }
        };
        assert_send(&fut);
        assert_static(&fut);
        let source = tokio::spawn(fut).await??.into_bytes();
        let mut segment = source.slice(0, want.len() as u64)?;

        // Assert.
        assert_eq!(collect_mut(&mut segment).await?, want);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_across_tasks() -> anyhow::Result<()> {
        // Arrange.
        let data: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
        let source = Arc::new(BytesParallelUploadSource::new(data.clone()));
        let ranges = [(0_u64, 256_u64), (256, 256), (512, 512), (128, 384)];

        // Act & Assert.
        assert_concurrent_reads_across_tasks(source, &data, &ranges).await
    }
}
