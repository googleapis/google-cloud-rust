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

#![cfg(google_cloud_unstable_storage_parallel_upload)]

use bytes::Bytes;
use google_cloud_storage::Result;
use google_cloud_storage::client::Storage;
use google_cloud_storage::model::Object;
use google_cloud_storage::model_ext::{
    CreateObjectWriteSessionRequest, FinalizeSessionRequest, Segment, WriteSegmentRequest,
};
use google_cloud_storage::parallel_upload::Payload;
use google_cloud_storage::parallel_upload_session::{ParallelUploadSession, SegmentPayload};
use google_cloud_storage::request_options::RequestOptions;
use google_cloud_storage::streaming_source::StreamingSource;
use static_assertions::{assert_impl_all, assert_not_impl_any};
use std::collections::BTreeMap;
use std::fmt;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::{Arc, Mutex};

fn assert_static<T: 'static>(_: &T) {}

#[test]
fn public_payload_surface() {
    // Arrange.
    assert_impl_all!(Payload: fmt::Debug, Send, Sync, Unpin);
    assert_not_impl_any!(
        Payload: Clone,
        From<String>,
        From<&'static str>,
        RefUnwindSafe,
        UnwindSafe
    );
    let secret = b"sensitive-payload-content";

    // Act.
    let payloads = [
        Payload::from(Bytes::from_static(secret)),
        Payload::from(secret.to_vec()),
        Payload::from(secret.as_slice()),
        Payload::from(secret),
    ];

    // Assert.
    for payload in payloads {
        assert_static(&payload);
        let debug = format!("{payload:?}");
        assert!(debug.contains("Payload"), "{debug}");
        assert!(debug.contains("len: 25"), "{debug}");
        assert!(debug.contains(".."), "{debug}");
        assert!(!debug.contains("sensitive-payload-content"), "{debug}");
    }

    // Untyped integer literals infer `u8` through the public `From` impls.
    let _ = Payload::from(vec![1, 2, 3]);
    let _ = Payload::from(&[1, 2, 3]);
}

#[cfg(any(unix, windows))]
#[test]
fn public_file_payload_surface() -> anyhow::Result<()> {
    use std::fs::File;
    use tempfile::tempdir;

    // Arrange: use a distinctive filename to verify `Debug` hides paths and file handles.
    let dir = tempdir()?;
    let path_buf = dir.path().join("secret-file-name.bin");
    std::fs::write(&path_buf, b"sensitive-file-content")?;
    let file = File::open(&path_buf)?;
    let arc_file = Arc::new(File::open(&path_buf)?);

    // Act.
    let payloads = [
        Payload::from(path_buf.clone()),
        Payload::from(path_buf.as_path()),
        Payload::from(&path_buf),
        Payload::from(file),
        Payload::from(arc_file),
    ];

    // Assert.
    for payload in payloads {
        assert_static(&payload);
        let debug = format!("{payload:?}");
        assert!(debug.contains("Payload"), "{debug}");
        assert!(debug.contains(".."), "{debug}");
        assert!(!debug.contains("secret-file-name"), "{debug}");
        assert!(!debug.contains("sensitive-file-content"), "{debug}");
        assert!(!debug.contains("file:"), "{debug}");
    }
    Ok(())
}

#[derive(Debug)]
struct RecordingSession {
    bucket: String,
    name: String,
    seg_size: u64,
    segments: Arc<Mutex<BTreeMap<u32, Vec<u8>>>>,
}

impl google_cloud_storage::stub::ParallelUploadSession for RecordingSession {
    fn segment_size_bytes(&self) -> u64 {
        self.seg_size
    }

    async fn write_segment(
        &self,
        mut payload: SegmentPayload,
        req: WriteSegmentRequest,
        _options: RequestOptions,
    ) -> Result<Segment> {
        let mut buf = Vec::new();
        while let Some(chunk) = payload.next().await.transpose()? {
            buf.extend_from_slice(&chunk);
        }
        let len = buf.len() as i64;
        self.segments
            .lock()
            .expect("never poisoned")
            .insert(req.segment_number, buf);
        Ok(Segment::new()
            .set_name(format!("seg-{}", req.segment_number))
            .set_size_bytes(len))
    }

    async fn finalize(
        &self,
        _req: FinalizeSessionRequest,
        _options: RequestOptions,
    ) -> Result<Object> {
        let total: usize = self
            .segments
            .lock()
            .expect("never poisoned")
            .values()
            .map(Vec::len)
            .sum();
        Ok(Object::new()
            .set_bucket(self.bucket.clone())
            .set_name(self.name.clone())
            .set_size(total as i64))
    }
}

#[derive(Debug)]
struct FakeStorage {
    seg_size: u64,
    segments: Arc<Mutex<BTreeMap<u32, Vec<u8>>>>,
}

impl google_cloud_storage::stub::Storage for FakeStorage {
    async fn create_object_write_session(
        &self,
        request: CreateObjectWriteSessionRequest,
        _options: RequestOptions,
    ) -> Result<ParallelUploadSession> {
        let resource = request.resource.expect("resource set");
        Ok(ParallelUploadSession::new(RecordingSession {
            bucket: resource.bucket,
            name: resource.name,
            seg_size: self.seg_size,
            segments: Arc::clone(&self.segments),
        }))
    }
}

#[tokio::test]
async fn public_send_end_to_end() -> anyhow::Result<()> {
    // Arrange.
    let segments = Arc::new(Mutex::new(BTreeMap::new()));
    let client = Storage::from_stub(FakeStorage {
        seg_size: 5,
        segments: Arc::clone(&segments),
    });

    // Act: send in-memory bytes via the public `ParallelUpload::send` API.
    let obj = client
        .parallel_upload("projects/_/buckets/b", "uploaded-object")
        .with_max_concurrency(2)
        .send(b"0123456789a")
        .await?;

    // Assert.
    assert_eq!(obj.bucket, "projects/_/buckets/b");
    assert_eq!(obj.name, "uploaded-object");
    assert_eq!(obj.size, 11);
    {
        let got = segments.lock().expect("never poisoned");
        assert_eq!(got.len(), 3);
        assert_eq!(got.get(&1).map(Vec::as_slice), Some(b"01234".as_slice()));
        assert_eq!(got.get(&2).map(Vec::as_slice), Some(b"56789".as_slice()));
        assert_eq!(got.get(&3).map(Vec::as_slice), Some(b"a".as_slice()));
    }

    #[cfg(any(unix, windows))]
    {
        use std::io::Write as _;

        // Act: spawn `builder.send(local_path.as_path())` after dropping `local_path`.
        let mut tmp = tempfile::NamedTempFile::new()?;
        tmp.write_all(b"abcdefg")?;
        tmp.flush()?;

        let file_segments = Arc::new(Mutex::new(BTreeMap::new()));
        let file_client = Storage::from_stub(FakeStorage {
            seg_size: 3,
            segments: Arc::clone(&file_segments),
        });
        let fut = {
            let local_path = tmp.path().to_path_buf();
            file_client
                .parallel_upload("projects/_/buckets/b", "uploaded-file-object")
                .send(local_path.as_path())
        };
        let file_obj = tokio::spawn(fut).await??;

        // Assert.
        assert_eq!(file_obj.bucket, "projects/_/buckets/b");
        assert_eq!(file_obj.name, "uploaded-file-object");
        assert_eq!(file_obj.size, 7);
        let got_file = file_segments.lock().expect("never poisoned");
        assert_eq!(got_file.len(), 3);
        assert_eq!(got_file.get(&1).map(Vec::as_slice), Some(b"abc".as_slice()));
        assert_eq!(got_file.get(&2).map(Vec::as_slice), Some(b"def".as_slice()));
        assert_eq!(got_file.get(&3).map(Vec::as_slice), Some(b"g".as_slice()));
    }
    Ok(())
}
