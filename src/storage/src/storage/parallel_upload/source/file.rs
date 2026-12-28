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

use super::{ParallelUploadSource, validate_slice_range};
use crate::streaming_source::{Seek, SizeHint, StreamingSource};
use bytes::Bytes;
use std::fmt;
use std::fs::{File, Metadata};
use std::io::{Error as IoError, ErrorKind, Result as IoResult};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::task::spawn_blocking;

/// Maximum bytes read per positioned file read (`2 MiB`).
///
/// Matches the GCS v2 gRPC 2 MiB maximum write chunk size so each blocking
/// read maps 1:1 to one wire message without splitting, while bounding memory.
const FILE_READ_CHUNK_SIZE: usize = 2 * 1024 * 1024;

/// A local-file [`ParallelUploadSource`] using OS positioned reads.
///
/// Reads always start from byte `0` and ignore any prior seek position on the
/// handle. The file size is snapshotted once when the source is created.
/// Callers must not modify the file while an upload is in progress.
///
/// Cursor behavior when sharing an [`Arc<File>`][Arc]:
/// - Unix: positioned reads leave the handle's OS cursor untouched.
/// - Windows: positioned reads update the handle's OS cursor.
#[derive(Clone)]
pub(crate) struct FileParallelUploadSource {
    file: Arc<File>,
    total_size: u64,
}

fn check_regular_file(metadata: &Metadata) -> IoResult<()> {
    if !metadata.is_file() {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "parallel upload source must be a regular file",
        ));
    }
    Ok(())
}

pub(super) async fn open_path_buf(path: PathBuf) -> IoResult<FileParallelUploadSource> {
    spawn_blocking(move || {
        // Check metadata before opening so a Unix FIFO with no writer fails
        // immediately instead of blocking `File::open` indefinitely.
        check_regular_file(&std::fs::metadata(&path)?)?;
        let file = File::open(&path)?;
        from_std_file_sync(Arc::new(file))
    })
    .await
    .map_err(IoError::other)?
}

pub(super) async fn from_file(file: Arc<File>) -> IoResult<FileParallelUploadSource> {
    spawn_blocking(move || from_std_file_sync(file))
        .await
        .map_err(IoError::other)?
}

fn from_std_file_sync(file: Arc<File>) -> IoResult<FileParallelUploadSource> {
    let metadata = file.metadata()?;
    check_regular_file(&metadata)?;
    Ok(FileParallelUploadSource {
        file,
        total_size: metadata.len(),
    })
}

impl fmt::Debug for FileParallelUploadSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileParallelUploadSource")
            .field("total_size", &self.total_size)
            .finish_non_exhaustive()
    }
}

impl ParallelUploadSource for FileParallelUploadSource {
    type SegmentSource = FileSegmentSource;
    type Error = IoError;

    fn total_size(&self) -> u64 {
        self.total_size
    }

    fn slice(&self, offset: u64, len: u64) -> Result<Self::SegmentSource, Self::Error> {
        let _ = validate_slice_range(offset, len, self.total_size)?;
        Ok(FileSegmentSource::new(Arc::clone(&self.file), offset, len))
    }
}

/// A rewindable, cloneable file segment reader backed by OS positioned reads.
///
/// Cloning performs an `O(1)` handle clone and preserves the current read
/// offset while giving each clone an independent cursor. Calling [`Seek::seek`]
/// with an offset greater than the segment length returns
/// [`ErrorKind::InvalidInput`] without changing the cursor.
#[derive(Clone)]
pub(crate) struct FileSegmentSource {
    file: Arc<File>,
    start: u64,
    len: u64,
    pos: u64,
}

impl FileSegmentSource {
    fn new(file: Arc<File>, start: u64, len: u64) -> Self {
        Self {
            file,
            start,
            len,
            pos: 0,
        }
    }
}

impl fmt::Debug for FileSegmentSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileSegmentSource")
            .field("start", &self.start)
            .field("len", &self.len)
            .field("pos", &self.pos)
            .finish_non_exhaustive()
    }
}

impl StreamingSource for FileSegmentSource {
    type Error = IoError;

    async fn next(&mut self) -> Option<Result<Bytes, Self::Error>> {
        if self.pos >= self.len {
            return None;
        }
        let remaining = self.len - self.pos;
        // Invariant: bounded by `FILE_READ_CHUNK_SIZE <= usize::MAX`.
        let to_read = remaining.min(FILE_READ_CHUNK_SIZE as u64) as usize;
        let file = Arc::clone(&self.file);
        // Invariant: `slice()` validated `self.start + self.len <= total_size <= u64::MAX`,
        // and `self.pos < self.len`, so `self.start + self.pos` cannot overflow.
        let file_offset = self.start + self.pos;

        let result = spawn_blocking(move || read_chunk(&file, file_offset, to_read))
            .await
            .map_err(IoError::other)
            .and_then(|res| res);

        match result {
            Ok(chunk) => {
                self.pos += chunk.len() as u64;
                Some(Ok(chunk))
            }
            Err(err) => Some(Err(err)),
        }
    }

    async fn size_hint(&self) -> Result<SizeHint, Self::Error> {
        Ok(SizeHint::with_exact(self.len))
    }
}

impl Seek for FileSegmentSource {
    type Error = IoError;

    async fn seek(&mut self, offset: u64) -> Result<(), Self::Error> {
        if offset > self.len {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                format!("seek offset {offset} exceeds segment length {}", self.len),
            ));
        }
        self.pos = offset;
        Ok(())
    }
}

fn read_chunk(file: &File, offset: u64, len: usize) -> IoResult<Bytes> {
    read_chunk_with(offset, len, |buf, pos| read_at_once(file, buf, pos))
}

fn read_chunk_with(
    offset: u64,
    len: usize,
    mut read_at: impl FnMut(&mut [u8], u64) -> IoResult<usize>,
) -> IoResult<Bytes> {
    let mut buf = vec![0_u8; len];
    let mut filled = 0;
    while filled < len {
        let read_offset = offset + filled as u64;
        match read_at(&mut buf[filled..], read_offset) {
            Ok(0) => {
                return Err(IoError::new(
                    ErrorKind::UnexpectedEof,
                    format!(
                        "file truncated while reading at offset {offset}: \
                         expected {len} bytes, got {filled}"
                    ),
                ));
            }
            Ok(n) => filled += n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(Bytes::from(buf))
}

#[cfg(unix)]
fn read_at_once(file: &File, buf: &mut [u8], offset: u64) -> IoResult<usize> {
    use std::os::unix::fs::FileExt;
    file.read_at(buf, offset)
}

#[cfg(windows)]
fn read_at_once(file: &File, buf: &mut [u8], offset: u64) -> IoResult<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(buf, offset)
}

#[cfg(test)]
mod tests {
    use super::super::Payload;
    use super::super::tests::{
        assert_concurrent_reads_across_tasks, assert_empty_and_zero_length_slices,
        assert_generic_write_is_send, assert_segment_clone_preserves_independent_cursors,
        assert_segment_seek_and_size_hint, assert_send, assert_slice_out_of_bounds_errors,
        assert_static, assert_works_with_parallel_upload_session_write_segment,
    };
    use super::*;
    use crate::parallel_upload_session::ParallelUploadSession;
    use crate::storage::parallel_upload::mocks::MockSession;
    use crate::streaming_source::tests::collect_mut;
    use static_assertions::assert_impl_all;
    use std::io::{Seek as _, SeekFrom, Write as _};
    use std::path::Path;
    use tempfile::{NamedTempFile, tempdir};

    fn write_temp_file(contents: &[u8]) -> anyhow::Result<NamedTempFile> {
        let mut tmp = NamedTempFile::new()?;
        tmp.write_all(contents)?;
        tmp.flush()?;
        Ok(tmp)
    }

    async fn open_file(path: impl AsRef<Path>) -> IoResult<FileParallelUploadSource> {
        open_path_buf(path.as_ref().to_path_buf()).await
    }

    #[test]
    fn traits_and_debug() -> anyhow::Result<()> {
        // Arrange: use a distinctive filename so Debug redaction verifies path and fd are hidden.
        assert_impl_all!(FileParallelUploadSource: Clone, fmt::Debug, Send, Sync);
        assert_impl_all!(FileSegmentSource: Clone, fmt::Debug, Send, Sync);
        let dir = tempdir()?;
        let path = dir.path().join("secret-file-name.bin");
        std::fs::write(&path, b"payload-bytes-123456789")?;
        let source = from_std_file_sync(Arc::new(File::open(&path)?))?;
        let cloned_source = source.clone();
        let segment = cloned_source.slice(2, 9)?;
        assert_static(&source);
        assert_static(&segment);

        // Act.
        let source_debug = format!("{source:?}");
        let segment_debug = format!("{segment:?}");

        // Assert.
        assert!(source_debug.contains("FileParallelUploadSource"));
        assert!(source_debug.contains("total_size: 23"));
        assert!(source_debug.contains(".."));
        assert!(!source_debug.contains("secret-file-name"));
        assert!(!source_debug.contains("file:"));
        assert!(segment_debug.contains("FileSegmentSource"));
        assert!(segment_debug.contains("start: 2"));
        assert!(segment_debug.contains("len: 9"));
        assert!(segment_debug.contains("pos: 0"));
        assert!(segment_debug.contains(".."));
        assert!(!segment_debug.contains("secret-file-name"));
        assert!(!segment_debug.contains("file:"));
        Ok(())
    }

    #[test]
    fn futures_are_send() -> anyhow::Result<()> {
        // Arrange.
        let tmp = write_temp_file(b"hello")?;
        let path_buf = tmp.path().to_path_buf();
        let file = tmp.reopen()?;
        let arc_file = Arc::new(tmp.reopen()?);
        let source = from_std_file_sync(Arc::clone(&arc_file))?;
        let mut segment = source.slice(0, 5)?;
        let session = ParallelUploadSession::new(MockSession::new());

        // Act & Assert.
        assert_generic_write_is_send(&session, &source);

        for payload in [
            Payload::from(path_buf.clone()),
            Payload::from(tmp.path()),
            Payload::from(&path_buf),
            Payload::from(file),
            Payload::from(Arc::clone(&arc_file)),
        ] {
            let resolve_fut = payload.resolve();
            assert_send(&resolve_fut);
            assert_static(&resolve_fut);
            drop(resolve_fut);
        }

        let from_file_fut = from_file(arc_file);
        assert_send(&from_file_fut);
        assert_static(&from_file_fut);
        drop(from_file_fut);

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
    async fn payload_file_conversions() -> anyhow::Result<()> {
        // Arrange.
        let want = b"parallel upload file payload";
        let tmp = write_temp_file(want)?;
        let path_buf = tmp.path().to_path_buf();
        // Seek handles past byte 0 to verify positioned reads still start at 0.
        let mut positioned_file = tmp.reopen()?;
        positioned_file.seek(SeekFrom::Start(10))?;
        let mut positioned_arc_inner = tmp.reopen()?;
        positioned_arc_inner.seek(SeekFrom::Start(10))?;
        let arc_file = Arc::new(positioned_arc_inner);

        // Act.
        let payloads = [
            Payload::from(path_buf.clone()),
            Payload::from(tmp.path()),
            Payload::from(&path_buf),
            Payload::from(positioned_file),
            Payload::from(Arc::clone(&arc_file)),
        ];

        // Assert.
        for payload in payloads {
            let src = payload.resolve().await?.into_file();
            let total = src.total_size();
            assert_eq!(total, want.len() as u64);
            let mut seg = src.slice(0, total)?;
            assert_eq!(collect_mut(&mut seg).await?, want);
        }
        // On Unix, `pread` leaves the shared file handle's OS cursor untouched.
        #[cfg(unix)]
        assert_eq!((&*arc_file).stream_position()?, 10);
        Ok(())
    }

    #[tokio::test]
    async fn borrowed_path_dropped_before_spawned_resolve() -> anyhow::Result<()> {
        // Arrange: keep `tmp` alive on disk while dropping the local `PathBuf` borrow before
        // spawning the future.
        let want = b"spawned borrowed path payload";
        let tmp = write_temp_file(want)?;

        // Act.
        let fut = {
            let local_path = tmp.path().to_path_buf();
            let payload = Payload::from(local_path.as_path());
            async move { payload.resolve().await }
        };
        assert_send(&fut);
        assert_static(&fut);
        let src = tokio::spawn(fut).await??.into_file();
        let mut seg = src.slice(0, src.total_size())?;

        // Assert.
        assert_eq!(collect_mut(&mut seg).await?, want);
        Ok(())
    }

    #[tokio::test]
    async fn multi_chunk_segment_reads_seek_and_clone() -> anyhow::Result<()> {
        // Arrange: create a file larger than 2 * FILE_READ_CHUNK_SIZE and slice at a non-zero
        // offset so multiple 2 MiB chunks plus a partial trailing chunk are read.
        let total_len = FILE_READ_CHUNK_SIZE * 2 + 4096;
        let data: Vec<u8> = (0..total_len).map(|i| (i % 251) as u8).collect();
        let tmp = write_temp_file(&data)?;
        let source = open_file(tmp.path()).await?;
        let offset = 1024_u64;
        let seg_len = (FILE_READ_CHUNK_SIZE * 2 + 123) as u64;
        let want = &data[offset as usize..(offset + seg_len) as usize];
        let mut seg = source.slice(offset, seg_len)?;

        // Act: read chunk 0, clone mid-stream, then drain both independently.
        let chunk0 = seg.next().await.transpose()?.expect("chunk 0");
        let mut mid_clone = seg.clone();
        let chunk1 = seg.next().await.transpose()?.expect("chunk 1");
        let chunk2 = seg.next().await.transpose()?.expect("chunk 2");
        let from_mid_clone = collect_mut(&mut mid_clone).await?;

        // Assert: chunk boundaries and mid-stream clone independence.
        assert_eq!(chunk0.len(), FILE_READ_CHUNK_SIZE);
        assert_eq!(chunk1.len(), FILE_READ_CHUNK_SIZE);
        assert_eq!(chunk2.len(), 123);
        let reassembled = [chunk0, chunk1, chunk2].concat();
        assert_eq!(reassembled, want);
        assert_eq!(from_mid_clone, &want[FILE_READ_CHUNK_SIZE..]);
        assert_eq!(seg.size_hint().await?.exact(), Some(seg_len));
        assert_eq!(seg.next().await.transpose()?, None);

        // Act & Assert: seek across chunk boundary and rewind to 0.
        let mid_offset = (FILE_READ_CHUNK_SIZE + 500) as u64;
        seg.seek(mid_offset).await?;
        assert_eq!(collect_mut(&mut seg).await?, &want[mid_offset as usize..]);
        seg.seek(0).await?;
        assert_eq!(collect_mut(&mut seg).await?, want);
        Ok(())
    }

    #[test]
    fn read_chunk_with_handles_partial_reads_interrupted_and_errors() -> anyhow::Result<()> {
        // Arrange: script Interrupted, partial reads, and exact completion.
        let payload = b"0123456789";
        let mut calls = Vec::new();
        let mut step = 0;

        // Act: multi-step partial read with Interrupted retry.
        let got = read_chunk_with(100, payload.len(), |buf, pos| {
            calls.push((pos, buf.len()));
            step += 1;
            match step {
                1 => Err(IoError::new(ErrorKind::Interrupted, "signal")),
                2 => {
                    buf[..3].copy_from_slice(&payload[0..3]);
                    Ok(3)
                }
                3 => {
                    buf[..4].copy_from_slice(&payload[3..7]);
                    Ok(4)
                }
                4 => {
                    buf[..3].copy_from_slice(&payload[7..10]);
                    Ok(3)
                }
                _ => unreachable!("unexpected read step {step}"),
            }
        })?;

        // Assert: offsets and remaining buffer lengths advance only after Ok(n).
        assert_eq!(got.as_ref(), payload);
        assert_eq!(calls, vec![(100, 10), (100, 10), (103, 7), (107, 3)]);

        // Act & Assert: mid-chunk truncation returns UnexpectedEof.
        let mut trunc_step = 0;
        let trunc_err = read_chunk_with(200, 10, |buf, _pos| {
            trunc_step += 1;
            match trunc_step {
                1 => {
                    buf[..3].copy_from_slice(b"abc");
                    Ok(3)
                }
                2 => Ok(0),
                _ => unreachable!("unexpected truncation step"),
            }
        })
        .unwrap_err();
        assert_eq!(trunc_err.kind(), ErrorKind::UnexpectedEof);

        // Act & Assert: non-Interrupted I/O errors propagate immediately.
        let io_err = read_chunk_with(300, 10, |_buf, _pos| {
            Err(IoError::new(ErrorKind::PermissionDenied, "denied"))
        })
        .unwrap_err();
        assert_eq!(io_err.kind(), ErrorKind::PermissionDenied);
        Ok(())
    }

    #[tokio::test]
    async fn empty_file_and_zero_length_slices() -> anyhow::Result<()> {
        // Arrange.
        let empty_tmp = write_temp_file(b"")?;
        let non_empty_tmp = write_temp_file(b"abcd")?;
        let empty = open_file(empty_tmp.path()).await?;
        let non_empty = open_file(non_empty_tmp.path()).await?;

        // Act & Assert: shared contract checks.
        assert_empty_and_zero_length_slices(&empty, &non_empty).await?;

        // Assert `FileSegmentSource`-specific guarantees: zero-length slices yield `None`
        // immediately (without an empty `Bytes` chunk) and out-of-range `seek` errors.
        let mut s_empty = empty.slice(0, 0)?;
        let mut s_mid = non_empty.slice(2, 0)?;
        let mut s_end = non_empty.slice(4, 0)?;
        for seg in [&mut s_empty, &mut s_mid, &mut s_end] {
            assert_eq!(seg.next().await.transpose()?, None);
            seg.seek(0).await?;
            assert_eq!(seg.next().await.transpose()?, None);
            assert_eq!(
                seg.seek(1).await.unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        Ok(())
    }

    #[test]
    fn slice_out_of_bounds_errors() -> anyhow::Result<()> {
        // Arrange.
        let tmp = write_temp_file(b"12345")?;
        let source = from_std_file_sync(Arc::new(tmp.reopen()?))?;

        // Act & Assert.
        assert_slice_out_of_bounds_errors(&source);
        Ok(())
    }

    #[tokio::test]
    async fn open_missing_file_directory_and_symlinks() -> anyhow::Result<()> {
        // Arrange.
        let dir = tempdir()?;
        let missing = dir.path().join("does-not-exist.bin");

        // Act.
        let missing_err = Payload::from(&missing)
            .resolve()
            .await
            .err()
            .expect("missing file should fail");
        let dir_err = Payload::from(dir.path())
            .resolve()
            .await
            .err()
            .expect("directory should fail");

        // Assert.
        assert_eq!(missing_err.kind(), ErrorKind::NotFound, "{missing_err:?}");
        assert_eq!(dir_err.kind(), ErrorKind::InvalidInput, "{dir_err:?}");
        #[cfg(unix)]
        {
            let dir_file = File::open(dir.path())?;
            let from_dir_err = Payload::from(dir_file)
                .resolve()
                .await
                .err()
                .expect("directory handle should fail");
            assert_eq!(
                from_dir_err.kind(),
                ErrorKind::InvalidInput,
                "{from_dir_err:?}"
            );

            // Non-directory special file (`/dev/null`) is rejected upfront.
            let dev_null_err = Payload::from(Path::new("/dev/null"))
                .resolve()
                .await
                .err()
                .expect("/dev/null should fail");
            assert_eq!(
                dev_null_err.kind(),
                ErrorKind::InvalidInput,
                "{dev_null_err:?}"
            );

            // FIFO with no writer fails immediately via metadata check instead of blocking open.
            let fifo = dir.path().join("test.fifo");
            let status = std::process::Command::new("mkfifo").arg(&fifo).status()?;
            assert!(status.success(), "mkfifo failed: {status}");
            let fifo_err = Payload::from(&fifo)
                .resolve()
                .await
                .err()
                .expect("FIFO should fail");
            assert_eq!(fifo_err.kind(), ErrorKind::InvalidInput, "{fifo_err:?}");

            // Symlink to a regular file succeeds. Symlink to dir and dangling symlink fail.
            use std::os::unix::fs::symlink;
            let target = write_temp_file(b"symlink-target")?;
            let link_file = dir.path().join("link-to-file");
            let link_dir = dir.path().join("link-to-dir");
            let link_dangling = dir.path().join("link-dangling");
            symlink(target.path(), &link_file)?;
            symlink(dir.path(), &link_dir)?;
            symlink(&missing, &link_dangling)?;

            let sym_src = Payload::from(&link_file).resolve().await?.into_file();
            assert_eq!(sym_src.total_size(), 14);
            let mut sym_seg = sym_src.slice(0, 14)?;
            assert_eq!(collect_mut(&mut sym_seg).await?, b"symlink-target");

            assert_eq!(
                Payload::from(&link_dir)
                    .resolve()
                    .await
                    .err()
                    .expect("symlink to dir should fail")
                    .kind(),
                ErrorKind::InvalidInput
            );
            assert_eq!(
                Payload::from(&link_dangling)
                    .resolve()
                    .await
                    .err()
                    .expect("dangling symlink should fail")
                    .kind(),
                ErrorKind::NotFound
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn file_truncated_mid_upload_returns_unexpected_eof() -> anyhow::Result<()> {
        // Arrange.
        let tmp = write_temp_file(&[b'x'; 100])?;
        let source = open_file(tmp.path()).await?;
        assert_eq!(source.total_size(), 100);
        tmp.as_file().set_len(40)?;
        let mut seg_partial = source.slice(0, 100)?;
        let mut seg_past_eof = source.slice(50, 50)?;

        // Act.
        let err_partial = seg_partial.next().await.expect("error item").unwrap_err();
        let err_past_eof = seg_past_eof.next().await.expect("error item").unwrap_err();
        // Subsequent `next()` calls must keep returning an error rather than `None`.
        let err_partial_retry = seg_partial
            .next()
            .await
            .expect("second error item")
            .unwrap_err();

        // Assert.
        assert_eq!(err_partial.kind(), ErrorKind::UnexpectedEof);
        assert_eq!(err_past_eof.kind(), ErrorKind::UnexpectedEof);
        assert_eq!(err_partial_retry.kind(), ErrorKind::UnexpectedEof);
        // Failed reads must not advance the cursor.
        assert_eq!(seg_partial.pos, 0);
        assert_eq!(seg_past_eof.pos, 0);
        Ok(())
    }

    #[tokio::test]
    async fn file_grown_mid_upload_ignores_appended_bytes() -> anyhow::Result<()> {
        // Arrange.
        let initial = b"initial-50-bytes-0123456789-abcdefghijklmnopqrstuv";
        assert_eq!(initial.len(), 50);
        let mut tmp = write_temp_file(initial)?;
        let source = open_file(tmp.path()).await?;
        assert_eq!(source.total_size(), 50);

        // Act: grow the file on disk after snapshotting total_size.
        tmp.write_all(b"appended-tail-bytes")?;
        tmp.flush()?;
        let mut seg = source.slice(0, source.total_size())?;
        let got = collect_mut(&mut seg).await?;

        // Assert.
        assert_eq!(source.total_size(), 50);
        assert_eq!(got, initial);
        assert_eq!(
            source.slice(0, 60).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[tokio::test]
    async fn segment_seek_and_size_hint() -> anyhow::Result<()> {
        // Arrange.
        let tmp = write_temp_file(b"abcdefghij")?;
        let source = open_file(tmp.path()).await?;

        // Act & Assert: shared contract checks.
        assert_segment_seek_and_size_hint(&source).await?;

        // `FileSegmentSource`-specific: out-of-bounds seek fails without mutating current offset
        // (`BytesSource` clamps out-of-range seeks instead, tested in `streaming_source`).
        let mut seg = source.slice(2, 6)?;
        seg.seek(2).await?;
        assert_eq!(
            seg.seek(7).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            seg.seek(u64::MAX).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(collect_mut(&mut seg).await?, b"efgh");
        Ok(())
    }

    #[tokio::test]
    async fn segment_clone_preserves_independent_cursors() -> anyhow::Result<()> {
        // Arrange.
        let tmp = write_temp_file(b"xxhello world")?;
        let source = open_file(tmp.path()).await?;

        // Act & Assert.
        assert_segment_clone_preserves_independent_cursors(&source).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_across_tasks() -> anyhow::Result<()> {
        // Arrange.
        let data: Vec<u8> = (0..(FILE_READ_CHUNK_SIZE + 8192))
            .map(|i| (i % 251) as u8)
            .collect();
        let tmp = write_temp_file(&data)?;
        let source = Arc::new(open_file(tmp.path()).await?);
        let ranges = [
            (0_u64, 4096_u64),
            (4096, 4096),
            (2048, (FILE_READ_CHUNK_SIZE + 1024) as u64),
            ((FILE_READ_CHUNK_SIZE + 4096) as u64, 4096),
        ];

        // Act & Assert.
        assert_concurrent_reads_across_tasks(source, &data, &ranges).await
    }

    #[tokio::test]
    async fn works_with_parallel_upload_session_write_segment() -> anyhow::Result<()> {
        // Arrange.
        let tmp = write_temp_file(b"hello world")?;
        let source = open_file(tmp.path()).await?;

        // Act & Assert.
        assert_works_with_parallel_upload_session_write_segment(&source).await
    }

    #[tokio::test]
    async fn write_only_file_handle_errors_on_read() -> anyhow::Result<()> {
        // Arrange: a write-only handle passes `metadata()` during `from_file()`
        // and must fail with an OS read error without advancing `seg.pos`.
        let tmp = write_temp_file(b"hello")?;
        let write_only = std::fs::OpenOptions::new().write(true).open(tmp.path())?;
        let source = from_file(Arc::new(write_only)).await?;
        let mut seg = source.slice(0, 5)?;

        // Act.
        let err = seg
            .next()
            .await
            .transpose()
            .expect_err("reading from a write-only file handle should fail");

        // Assert.
        #[cfg(unix)]
        {
            assert!(err.raw_os_error().is_some(), "{err:?}");
            assert_ne!(err.kind(), ErrorKind::UnexpectedEof, "{err:?}");
        }
        #[cfg(windows)]
        {
            assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err:?}");
        }
        assert_eq!(seg.pos, 0);
        Ok(())
    }
}
