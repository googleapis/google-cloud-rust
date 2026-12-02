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

use super::GaxRequestOptions;
use super::segment_payload::SegmentPayload;
use super::stub::dynamic::ParallelUploadSession as ParallelUploadSessionStub;
use crate::Result;
use crate::model::Object;
use crate::model_ext::{
    AbortSessionRequest, AbortSessionResponse, FinalizeSessionRequest, Segment, WriteSegmentRequest,
};
use std::sync::Arc;

/// A request builder for
/// [ParallelUploadSession::write_segment][crate::parallel_upload_session::ParallelUploadSession::write_segment].
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
#[must_use = "request builders do nothing until `.send()` is called"]
#[derive(Clone, Debug)]
pub struct WriteSegment {
    inner: Arc<dyn ParallelUploadSessionStub>,
    payload: SegmentPayload,
    request: WriteSegmentRequest,
    options: GaxRequestOptions,
}

impl WriteSegment {
    pub(crate) fn new(
        inner: Arc<dyn ParallelUploadSessionStub>,
        segment_number: u32,
        payload: SegmentPayload,
    ) -> Self {
        Self {
            inner,
            payload,
            request: WriteSegmentRequest::new().set_segment_number(segment_number),
            options: GaxRequestOptions::default(),
        }
    }

    /// Sends the segment upload request and returns the completed segment metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if the segment number is `0`, the payload exceeds
    /// [`ParallelUploadSession::segment_size_bytes`][crate::parallel_upload_session::ParallelUploadSession::segment_size_bytes],
    /// reading from the payload fails, or the segment upload RPC fails.
    pub async fn send(self) -> Result<Segment> {
        self.inner
            .write_segment(self.payload, self.request, self.options)
            .await
    }
}

/// A request builder for
/// [ParallelUploadSession::finalize][crate::parallel_upload_session::ParallelUploadSession::finalize].
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
#[must_use = "request builders do nothing until `.send()` is called"]
#[derive(Clone, Debug)]
pub struct FinalizeSession {
    inner: Arc<dyn ParallelUploadSessionStub>,
    request: FinalizeSessionRequest,
    options: GaxRequestOptions,
}

impl FinalizeSession {
    pub(crate) fn new(inner: Arc<dyn ParallelUploadSessionStub>) -> Self {
        Self {
            inner,
            request: FinalizeSessionRequest::new(),
            options: GaxRequestOptions::default(),
        }
    }

    /// Sends the finalize request and returns the created object metadata.
    ///
    /// # Errors
    ///
    /// Returns an error if segment validation fails or the finalize RPC fails.
    pub async fn send(self) -> Result<Object> {
        self.inner.finalize(self.request, self.options).await
    }
}

/// A request builder for
/// [ParallelUploadSession::abort][crate::parallel_upload_session::ParallelUploadSession::abort].
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
#[must_use = "request builders do nothing until `.send()` is called"]
#[derive(Clone, Debug)]
pub struct AbortSession {
    inner: Arc<dyn ParallelUploadSessionStub>,
    request: AbortSessionRequest,
    options: GaxRequestOptions,
}

impl AbortSession {
    pub(crate) fn new(inner: Arc<dyn ParallelUploadSessionStub>) -> Self {
        Self {
            inner,
            request: AbortSessionRequest::new(),
            options: GaxRequestOptions::default(),
        }
    }

    /// Sends the abort request and discards any uncommitted segment data.
    ///
    /// # Errors
    ///
    /// Returns an error if the abort RPC fails.
    pub async fn send(self) -> Result<AbortSessionResponse> {
        self.inner.abort(self.request, self.options).await
    }
}
