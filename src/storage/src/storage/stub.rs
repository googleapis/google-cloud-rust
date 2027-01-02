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

use crate::Result;
use crate::model::{Object, ReadObjectRequest};
use crate::model_ext::WriteObjectRequest;
use crate::read_object::ReadObjectResponse;
use crate::storage::request_options::RequestOptions;
use crate::streaming_source::{Seek, StreamingSource};
use crate::{
    http::HeaderMap,
    model_ext::{OpenObjectRequest, ReadRange},
    object_descriptor::ObjectDescriptor as Descriptor,
};
#[cfg(google_cloud_unstable_storage_parallel_upload)]
use crate::{
    model_ext::{
        AbortSessionRequest, AbortSessionResponse, CreateObjectWriteSessionRequest,
        FinalizeSessionRequest, Segment, WriteSegmentRequest,
    },
    parallel_upload_session::SegmentPayload,
};
#[cfg(google_cloud_unstable_storage_bidi)]
use bytes::Bytes;
use gaxi::unimplemented::UNIMPLEMENTED;

/// Defines the trait used to implement [crate::client::Storage].
///
/// Application developers may need to implement this trait to mock
/// `client::Storage`. In other use-cases, application developers only
/// use `client::Storage` and need not be concerned with this trait or
/// its implementations.
///
/// Services gain new RPCs routinely. Consequently, this trait gains new methods
/// too. To avoid breaking applications the trait provides a default
/// implementation of each method. Most of these implementations just return an
/// error.
pub trait Storage: std::fmt::Debug + Send + Sync {
    /// Implements [crate::client::Storage::read_object].
    fn read_object(
        &self,
        _req: ReadObjectRequest,
        _options: RequestOptions,
    ) -> impl std::future::Future<Output = Result<ReadObjectResponse>> + Send {
        unimplemented_stub::<ReadObjectResponse>()
    }

    /// Implements [crate::client::Storage::write_object].
    fn write_object_buffered<P>(
        &self,
        _payload: P,
        _req: WriteObjectRequest,
        _options: RequestOptions,
    ) -> impl std::future::Future<Output = Result<Object>> + Send
    where
        P: StreamingSource + Send + Sync + 'static,
    {
        unimplemented_stub::<Object>()
    }

    /// Implements [crate::client::Storage::write_object].
    fn write_object_unbuffered<P>(
        &self,
        _payload: P,
        _req: WriteObjectRequest,
        _options: RequestOptions,
    ) -> impl std::future::Future<Output = Result<Object>> + Send
    where
        P: StreamingSource + Seek + Send + Sync + 'static,
    {
        unimplemented_stub::<Object>()
    }

    /// Implements [crate::client::Storage::open_object].
    fn open_object(
        &self,
        _request: OpenObjectRequest,
        _options: RequestOptions,
    ) -> impl std::future::Future<Output = Result<(Descriptor, Vec<ReadObjectResponse>)>> + Send
    {
        unimplemented_stub::<(Descriptor, Vec<ReadObjectResponse>)>()
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
    /// Implements [crate::client::Storage::open_appendable_object].
    fn open_appendable_object(
        &self,
        _request: crate::model_ext::OpenAppendableObjectRequest,
        _options: RequestOptions,
    ) -> impl std::future::Future<
        Output = Result<crate::appendable_object_writer::AppendableObjectWriter>,
    > + Send {
        unimplemented_stub::<crate::appendable_object_writer::AppendableObjectWriter>()
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
    /// Implements [crate::client::Storage::open_appendable_object]. Also sends an
    /// initial chunk of data with the opening request.
    fn open_appendable_object_and_append(
        &self,
        _request: crate::model_ext::OpenAppendableObjectRequest,
        _chunk: Bytes,
        _options: RequestOptions,
    ) -> impl std::future::Future<
        Output = Result<crate::appendable_object_writer::AppendableObjectWriter>,
    > + Send {
        unimplemented_stub::<crate::appendable_object_writer::AppendableObjectWriter>()
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
    /// Implements [crate::client::Storage::reopen_appendable_object].
    fn reopen_appendable_object(
        &self,
        _request: crate::model_ext::ReopenAppendableObjectRequest,
        _options: RequestOptions,
    ) -> impl std::future::Future<
        Output = Result<crate::appendable_object_writer::AppendableObjectWriter>,
    > + Send {
        unimplemented_stub::<crate::appendable_object_writer::AppendableObjectWriter>()
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
    /// Implements [crate::client::Storage::parallel_upload] via
    /// [ParallelUpload::create_session][crate::builder::storage::ParallelUpload::create_session]
    /// and [ParallelUpload::send][crate::builder::storage::ParallelUpload::send].
    ///
    /// When called via `ParallelUpload::send`, local-file payloads are opened
    /// and validated before this method is invoked.
    fn create_object_write_session(
        &self,
        _request: CreateObjectWriteSessionRequest,
        _options: RequestOptions,
    ) -> impl Future<Output = Result<crate::parallel_upload_session::ParallelUploadSession>> + Send
    {
        unimplemented_stub::<crate::parallel_upload_session::ParallelUploadSession>()
    }
}

/// Defines the trait used to implement [crate::object_descriptor::ObjectDescriptor].
///
/// Application developers may need to implement this trait to mock
/// `ObjectDescriptor`. In other use-cases, application developers
/// should use `ObjectDescriptor` directly, and need not be concerned
/// with this trait or its implementations.
pub trait ObjectDescriptor: std::fmt::Debug + Send + Sync {
    /// The implementation for [ObjectDescriptor::object][Descriptor::object].
    fn object(&self) -> Object;

    /// The implementation for [ObjectDescriptor::read_range][Descriptor::read_range].
    fn read_range(&self, range: ReadRange) -> impl Future<Output = ReadObjectResponse> + Send;

    /// The implementation for [ObjectDescriptor::headers][Descriptor::headers].
    fn headers(&self) -> HeaderMap;
}

/// Defines the trait used to implement [crate::appendable_object_writer::AppendableObjectWriter].
///
/// Application developers may need to implement this trait to mock
/// `AppendableObjectWriter`. All methods provide default implementations that
/// panic if called, so mock authors only need to implement the methods
/// exercised by their tests. In other use-cases, application developers
/// should use `AppendableObjectWriter` directly, and need not be concerned
/// with this trait or its implementations.
#[cfg(google_cloud_unstable_storage_bidi)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
pub trait AppendableObjectWriter: std::fmt::Debug + Send + Sync {
    /// The implementation for [AppendableObjectWriter::append][crate::appendable_object_writer::AppendableObjectWriter::append].
    fn append(
        &mut self,
        _chunk: Bytes,
    ) -> impl std::future::Future<Output = crate::Result<()>> + Send {
        unimplemented_stub::<()>()
    }

    /// The implementation for [AppendableObjectWriter::flush][crate::appendable_object_writer::AppendableObjectWriter::flush].
    fn flush(&mut self) -> impl std::future::Future<Output = crate::Result<i64>> + Send {
        unimplemented_stub::<i64>()
    }

    /// The implementation for [AppendableObjectWriter::finalize][crate::appendable_object_writer::AppendableObjectWriter::finalize].
    fn finalize(
        self,
    ) -> impl std::future::Future<Output = crate::Result<crate::model::Object>> + Send
    where
        Self: Sized,
    {
        unimplemented_stub::<crate::model::Object>()
    }

    /// The implementation for [AppendableObjectWriter::close][crate::appendable_object_writer::AppendableObjectWriter::close].
    fn close(self) -> impl std::future::Future<Output = crate::Result<i64>> + Send
    where
        Self: Sized,
    {
        unimplemented_stub::<i64>()
    }

    /// The implementation for [AppendableObjectWriter::generation][crate::appendable_object_writer::AppendableObjectWriter::generation].
    fn generation(&self) -> i64 {
        unimplemented!("{UNIMPLEMENTED}")
    }

    /// The implementation for [AppendableObjectWriter::persisted_size][crate::appendable_object_writer::AppendableObjectWriter::persisted_size].
    fn persisted_size(&self) -> i64 {
        unimplemented!("{UNIMPLEMENTED}")
    }
}

/// Defines the trait used to implement [crate::parallel_upload_session::ParallelUploadSession].
///
/// Application developers may need to implement this trait to mock
/// `ParallelUploadSession`. All methods provide default implementations that
/// panic if called, so mock authors only need to implement the methods
/// exercised by their tests. When mocking
/// [ParallelUpload::send][crate::builder::storage::ParallelUpload::send],
/// implement [`segment_size_bytes`][Self::segment_size_bytes],
/// [`write_segment`][Self::write_segment], and [`finalize`][Self::finalize],
/// plus [`abort`][Self::abort] for failure-path tests. In other use-cases,
/// application developers should use `ParallelUploadSession` directly, and
/// need not be concerned with this trait or its implementations.
#[cfg(google_cloud_unstable_storage_parallel_upload)]
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
pub trait ParallelUploadSession: std::fmt::Debug + Send + Sync {
    /// The implementation for [ParallelUploadSession::name][crate::parallel_upload_session::ParallelUploadSession::name].
    fn name(&self) -> &str {
        unimplemented!("{UNIMPLEMENTED}")
    }

    /// The implementation for [ParallelUploadSession::segment_size_bytes][crate::parallel_upload_session::ParallelUploadSession::segment_size_bytes].
    fn segment_size_bytes(&self) -> u64 {
        unimplemented!("{UNIMPLEMENTED}")
    }

    /// The implementation for [ParallelUploadSession::write_segment][crate::parallel_upload_session::ParallelUploadSession::write_segment]
    /// via [WriteSegment::send][crate::builder::storage::WriteSegment::send].
    fn write_segment(
        &self,
        _payload: SegmentPayload,
        _req: WriteSegmentRequest,
        _options: RequestOptions,
    ) -> impl Future<Output = Result<Segment>> + Send {
        unimplemented_stub::<Segment>()
    }

    /// The implementation for [ParallelUploadSession::finalize][crate::parallel_upload_session::ParallelUploadSession::finalize]
    /// via [FinalizeSession::send][crate::builder::storage::FinalizeSession::send].
    fn finalize(
        &self,
        _req: FinalizeSessionRequest,
        _options: RequestOptions,
    ) -> impl Future<Output = Result<Object>> + Send {
        unimplemented_stub::<Object>()
    }

    /// The implementation for [ParallelUploadSession::abort][crate::parallel_upload_session::ParallelUploadSession::abort]
    /// via [AbortSession::send][crate::builder::storage::AbortSession::send].
    fn abort(
        &self,
        _req: AbortSessionRequest,
        _options: RequestOptions,
    ) -> impl Future<Output = Result<AbortSessionResponse>> + Send {
        unimplemented_stub::<AbortSessionResponse>()
    }
}

async fn unimplemented_stub<T>() -> google_cloud_gax::Result<T> {
    unimplemented!("{UNIMPLEMENTED}");
}
