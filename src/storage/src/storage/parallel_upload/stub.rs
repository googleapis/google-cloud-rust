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

use super::segment_payload::SegmentPayload;

pub(crate) mod dynamic {
    use super::SegmentPayload;
    use crate::RequestOptions as GaxRequestOptions;
    use crate::model::Object;
    use crate::model_ext::{
        AbortSessionRequest, AbortSessionResponse, FinalizeSessionRequest, Segment,
        WriteSegmentRequest,
    };

    /// An object-safe dynamic trait for [crate::parallel_upload_session::ParallelUploadSession].
    #[async_trait::async_trait]
    pub trait ParallelUploadSession: std::fmt::Debug + Send + Sync {
        fn name(&self) -> &str;
        fn segment_size_bytes(&self) -> u64;
        async fn write_segment(
            &self,
            payload: SegmentPayload,
            req: WriteSegmentRequest,
            options: GaxRequestOptions,
        ) -> crate::Result<Segment>;
        async fn finalize(
            &self,
            req: FinalizeSessionRequest,
            options: GaxRequestOptions,
        ) -> crate::Result<Object>;
        async fn abort(
            &self,
            req: AbortSessionRequest,
            options: GaxRequestOptions,
        ) -> crate::Result<AbortSessionResponse>;
    }

    #[async_trait::async_trait]
    impl<T: crate::stub::ParallelUploadSession> ParallelUploadSession for T {
        fn name(&self) -> &str {
            T::name(self)
        }

        fn segment_size_bytes(&self) -> u64 {
            T::segment_size_bytes(self)
        }

        async fn write_segment(
            &self,
            payload: SegmentPayload,
            req: WriteSegmentRequest,
            options: GaxRequestOptions,
        ) -> crate::Result<Segment> {
            T::write_segment(self, payload, req, options).await
        }

        async fn finalize(
            &self,
            req: FinalizeSessionRequest,
            options: GaxRequestOptions,
        ) -> crate::Result<Object> {
            T::finalize(self, req, options).await
        }

        async fn abort(
            &self,
            req: AbortSessionRequest,
            options: GaxRequestOptions,
        ) -> crate::Result<AbortSessionResponse> {
            T::abort(self, req, options).await
        }
    }
}
