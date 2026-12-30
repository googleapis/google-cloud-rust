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

use crate::Result;
use crate::model::{Object, ObjectAccessControl, ObjectContexts, object::Retention};
use crate::model_ext::{CreateObjectWriteSessionRequest, KeyAes256};
use crate::parallel_upload_session::ParallelUploadSession;
use crate::request_options::RequestOptions;
use std::sync::Arc;

/// A request builder for [Storage::parallel_upload][crate::client::Storage::parallel_upload].
#[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
#[derive(Clone, Debug)]
pub struct ParallelUpload<S = crate::storage::transport::Storage> {
    pub(crate) stub: Arc<S>,
    pub(crate) request: CreateObjectWriteSessionRequest,
    pub(crate) expected_crc32c: Option<u32>,
    pub(crate) max_concurrency: Option<usize>,
    pub(crate) enable_hedging: bool,
    pub(crate) options: RequestOptions,
}

impl<S> ParallelUpload<S> {
    pub(crate) fn new<B, O>(stub: Arc<S>, bucket: B, object: O, options: RequestOptions) -> Self
    where
        B: Into<String>,
        O: Into<String>,
    {
        let request = CreateObjectWriteSessionRequest {
            resource: Some(
                Object::new()
                    .set_bucket(bucket.into())
                    .set_name(object.into()),
            ),
            ..CreateObjectWriteSessionRequest::default()
        };
        Self {
            stub,
            request,
            expected_crc32c: None,
            max_concurrency: None,
            enable_hedging: false,
            options,
        }
    }

    /// Sets the access control list for the new object.
    pub fn set_acl<I, V>(mut self, v: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<ObjectAccessControl>,
    {
        self.mut_resource().acl = v.into_iter().map(|a| a.into()).collect();
        self
    }

    /// Sets the `Cache-Control` directive for the new object.
    pub fn set_cache_control<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().cache_control = v.into();
        self
    }

    /// Sets the `Content-Disposition` header for the new object.
    pub fn set_content_disposition<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().content_disposition = v.into();
        self
    }

    /// Sets the `Content-Encoding` header for the object data.
    pub fn set_content_encoding<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().content_encoding = v.into();
        self
    }

    /// Sets the `Content-Language` header for the new object.
    pub fn set_content_language<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().content_language = v.into();
        self
    }

    /// Sets the `Content-Type` header for the new object.
    pub fn set_content_type<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().content_type = v.into();
        self
    }

    /// Sets the object custom contexts.
    pub fn set_contexts<V: Into<ObjectContexts>>(mut self, v: V) -> Self {
        self.mut_resource().contexts = Some(v.into());
        self
    }

    /// Sets the custom time for the new object.
    pub fn set_custom_time<V: Into<wkt::Timestamp>>(mut self, v: V) -> Self {
        self.mut_resource().custom_time = Some(v.into());
        self
    }

    /// Sets the event-based hold flag for the new object.
    pub fn set_event_based_hold<V: Into<bool>>(mut self, v: V) -> Self {
        self.mut_resource().event_based_hold = Some(v.into());
        self
    }

    /// Sets the expected CRC32C checksum for the complete object.
    ///
    /// Finalization fails before sending the RPC if the checksum computed from
    /// the uploaded segments does not match this value. When used with
    /// [`create_session`][Self::create_session], this becomes the default for
    /// [`ParallelUploadSession::finalize`] and can be overridden with
    /// [`FinalizeSession::set_expected_crc32c`][crate::builder::storage::FinalizeSession::set_expected_crc32c].
    pub fn set_expected_crc32c(mut self, v: u32) -> Self {
        self.expected_crc32c = Some(v);
        self
    }

    /// Sets the customer-supplied AES-256 encryption key for this object.
    pub fn set_key(mut self, v: KeyAes256) -> Self {
        self.request.params = Some(v.into());
        self
    }

    /// Sets the resource name of the Cloud KMS key used to encrypt this object.
    pub fn set_kms_key<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().kms_key = v.into();
        self
    }

    /// Sets the user-provided custom metadata for the new object.
    pub fn set_metadata<I, K, V>(mut self, i: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.mut_resource().metadata = i.into_iter().map(|(k, v)| (k.into(), v.into())).collect();
        self
    }

    /// Configures this object to use one of the predefined ACLs.
    pub fn set_predefined_acl<V: Into<String>>(mut self, v: V) -> Self {
        self.request.predefined_acl = v.into();
        self
    }

    /// Sets the preferred segment size hint in bytes.
    pub fn set_preferred_segment_size_bytes<V: Into<i64>>(mut self, v: V) -> Self {
        self.request.preferred_segment_size_bytes = v.into();
        self
    }

    /// Sets the retention configuration for the new object.
    pub fn set_retention<V: Into<Retention>>(mut self, v: V) -> Self {
        self.mut_resource().retention = Some(v.into());
        self
    }

    /// Sets the storage class for the new object.
    pub fn set_storage_class<V: Into<String>>(mut self, v: V) -> Self {
        self.mut_resource().storage_class = v.into();
        self
    }

    /// Sets the temporary hold flag for the new object.
    pub fn set_temporary_hold<V: Into<bool>>(mut self, v: V) -> Self {
        self.mut_resource().temporary_hold = v.into();
        self
    }

    /// Sets the backoff policy used for this upload.
    pub fn with_backoff_policy<V: Into<google_cloud_gax::backoff_policy::BackoffPolicyArg>>(
        mut self,
        v: V,
    ) -> Self {
        self.options.backoff_policy = v.into().into();
        self
    }

    /// Enables or disables hedging for segment uploads.
    pub fn with_enable_hedging(mut self, enable_hedging: bool) -> Self {
        self.enable_hedging = enable_hedging;
        self
    }

    /// Sets the maximum number of concurrent segment uploads.
    ///
    /// Values of `0` are clamped to `1`.
    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = Some(max_concurrency.max(1));
        self
    }

    /// Sets the project that will be billed for this upload.
    pub fn with_quota_project<V: Into<String>>(mut self, project: V) -> Self {
        self.options.set_quota_project(project);
        self
    }

    /// Sets the retry policy used for this upload.
    pub fn with_retry_policy<V: Into<google_cloud_gax::retry_policy::RetryPolicyArg>>(
        mut self,
        v: V,
    ) -> Self {
        self.options.retry_policy = v.into().into();
        self
    }

    /// Sets the retry throttler used for this upload.
    pub fn with_retry_throttler<V: Into<google_cloud_gax::retry_throttler::RetryThrottlerArg>>(
        mut self,
        v: V,
    ) -> Self {
        self.options.retry_throttler = v.into().into();
        self
    }

    /// Sets the `User-Agent` header for this upload.
    pub fn with_user_agent<V: Into<String>>(mut self, user_agent: V) -> Self {
        self.options.user_agent = Some(user_agent.into());
        self
    }

    fn mut_resource(&mut self) -> &mut Object {
        self.request.resource.get_or_insert_with(Object::new)
    }
}

impl<S> ParallelUpload<S>
where
    S: crate::storage::stub::Storage + 'static,
{
    /// Creates a new parallel upload session without uploading payload bytes yet.
    ///
    /// # Errors
    ///
    /// Returns an error if the bucket name is missing or the session creation RPC fails.
    pub async fn create_session(self) -> Result<ParallelUploadSession> {
        // `max_concurrency` only applies to whole-object uploads;
        // TODO: plumb `enable_hedging` via `RequestOptions` once hedging is implemented.
        let _ = self.enable_hedging;
        let session = self
            .stub
            .create_object_write_session(self.request, self.options.clone())
            .await?;
        Ok(session
            .with_expected_crc32c(self.expected_crc32c)
            .with_options(self.options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Storage;
    use crate::model::{CommonObjectRequestParams, ObjectCustomContextPayload, object::retention};
    use crate::storage::client::tests::{MockBackoffPolicy, MockRetryPolicy, MockRetryThrottler};
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use static_assertions::assert_impl_all;

    const BUCKET_NAME: &str = "projects/_/buckets/test-bucket";
    const OBJECT_NAME: &str = "test-object";

    #[derive(Debug)]
    struct StorageStub;
    impl crate::stub::Storage for StorageStub {}

    #[tokio::test]
    async fn traits_and_defaults() -> anyhow::Result<()> {
        fn assert_send<T: Send>(_: &T) {}
        fn assert_static<T: 'static>(_: &T) {}

        assert_impl_all!(ParallelUpload: Clone, std::fmt::Debug, Send, Sync);

        let client = Storage::builder()
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let builder = client.parallel_upload(BUCKET_NAME, OBJECT_NAME);
        assert_static(&builder);

        let resource = builder.request.resource.as_ref().expect("resource set");
        assert_eq!(resource.bucket, BUCKET_NAME);
        assert_eq!(resource.name, OBJECT_NAME);
        assert!(builder.request.predefined_acl.is_empty());
        assert_eq!(builder.request.params, None);
        assert_eq!(builder.request.preferred_segment_size_bytes, 0);
        assert_eq!(builder.expected_crc32c, None);
        assert_eq!(builder.max_concurrency, None);
        assert!(!builder.enable_hedging);

        let create_fut = builder.create_session();
        assert_send(&create_fut);
        assert_static(&create_fut);
        drop(create_fut);

        Ok(())
    }

    fn test_timestamps() -> anyhow::Result<(wkt::Timestamp, wkt::Timestamp)> {
        Ok((
            wkt::Timestamp::try_from("2025-07-07T18:11:00Z")?,
            wkt::Timestamp::try_from("2035-07-07T18:14:00Z")?,
        ))
    }

    fn apply_test_attributes<S>(
        builder: ParallelUpload<S>,
        key: KeyAes256,
        custom_time: wkt::Timestamp,
        retain_until: wkt::Timestamp,
    ) -> ParallelUpload<S> {
        builder
            .set_acl([ObjectAccessControl::new()
                .set_entity("allAuthenticatedUsers")
                .set_role("READER")])
            .set_cache_control("public; max-age=7200")
            .set_content_disposition("inline")
            .set_content_encoding("gzip")
            .set_content_language("en")
            .set_content_type("text/plain")
            .set_contexts(ObjectContexts::new().set_custom([(
                "context-key",
                ObjectCustomContextPayload::new().set_value("context-value"),
            )]))
            .set_custom_time(custom_time)
            .set_event_based_hold(true)
            .set_expected_crc32c(0x1234_5678)
            .set_key(key)
            .set_kms_key(
                "projects/test-project/locations/us-central1/keyRings/test-ring/cryptoKeys/test-key",
            )
            .set_metadata([("k0", "v0"), ("k1", "v1")])
            .set_predefined_acl("private")
            .set_preferred_segment_size_bytes(64 * 1024 * 1024)
            .set_retention(
                Retention::new()
                    .set_mode(retention::Mode::Locked)
                    .set_retain_until_time(retain_until),
            )
            .set_storage_class("ARCHIVE")
            .set_temporary_hold(true)
    }

    fn want_test_object(custom_time: wkt::Timestamp, retain_until: wkt::Timestamp) -> Object {
        Object::new()
            .set_bucket(BUCKET_NAME)
            .set_name(OBJECT_NAME)
            .set_acl([ObjectAccessControl::new()
                .set_entity("allAuthenticatedUsers")
                .set_role("READER")])
            .set_cache_control("public; max-age=7200")
            .set_content_disposition("inline")
            .set_content_encoding("gzip")
            .set_content_language("en")
            .set_content_type("text/plain")
            .set_contexts(ObjectContexts::new().set_custom([(
                "context-key",
                ObjectCustomContextPayload::new().set_value("context-value"),
            )]))
            .set_custom_time(custom_time)
            .set_event_based_hold(true)
            .set_kms_key(
                "projects/test-project/locations/us-central1/keyRings/test-ring/cryptoKeys/test-key",
            )
            .set_metadata([("k0", "v0"), ("k1", "v1")])
            .set_retention(
                Retention::new()
                    .set_mode(retention::Mode::Locked)
                    .set_retain_until_time(retain_until),
            )
            .set_storage_class("ARCHIVE")
            .set_temporary_hold(true)
    }

    fn apply_test_options<S>(builder: ParallelUpload<S>) -> ParallelUpload<S> {
        builder
            .with_max_concurrency(8)
            .with_enable_hedging(true)
            .with_user_agent("test-agent")
            .with_quota_project("override-project")
            .with_retry_policy(MockRetryPolicy::new())
            .with_backoff_policy(MockBackoffPolicy::new())
            .with_retry_throttler(MockRetryThrottler::new())
    }

    fn assert_test_options(options: &RequestOptions) {
        assert_eq!(options.user_agent.as_deref(), Some("test-agent"));
        assert_eq!(options.quota_project.as_deref(), Some("override-project"));

        let gax_debug = format!("{:?}", options.gax());
        assert!(gax_debug.contains("MockRetryPolicy"), "{gax_debug}");
        assert!(gax_debug.contains("MockBackoffPolicy"), "{gax_debug}");
        assert!(gax_debug.contains("MockRetryThrottler"), "{gax_debug}");
    }

    #[test]
    fn attributes() -> anyhow::Result<()> {
        let key = KeyAes256::new(&[0x42; 32])?;
        let (custom_time, retain_until) = test_timestamps()?;

        let builder = apply_test_attributes(
            ParallelUpload::new(
                Arc::new(StorageStub),
                BUCKET_NAME,
                OBJECT_NAME,
                RequestOptions::new(),
            ),
            key.clone(),
            custom_time,
            retain_until,
        );

        assert_eq!(builder.request.predefined_acl, "private");
        assert_eq!(
            builder.request.params,
            Some(CommonObjectRequestParams::from(key))
        );
        assert_eq!(
            builder.request.preferred_segment_size_bytes,
            64 * 1024 * 1024
        );
        assert_eq!(builder.expected_crc32c, Some(0x1234_5678));

        let want_resource = want_test_object(custom_time, retain_until);
        assert_eq!(builder.request.resource, Some(want_resource));
        assert_eq!(builder.set_expected_crc32c(0).expected_crc32c, Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn options() -> anyhow::Result<()> {
        let client = Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_retry_policy(google_cloud_gax::retry_policy::NeverRetry)
            .with_backoff_policy(
                google_cloud_gax::exponential_backoff::ExponentialBackoff::default(),
            )
            .with_retry_throttler(google_cloud_gax::retry_throttler::CircuitBreaker::new(
                1000, 250, 10,
            )?)
            .build()
            .await?;

        let default_builder = client.parallel_upload(BUCKET_NAME, OBJECT_NAME);
        let default_gax_debug = format!("{:?}", default_builder.options.gax());
        assert!(
            default_gax_debug.contains("NeverRetry"),
            "{default_gax_debug}"
        );
        assert!(
            default_gax_debug.contains("ExponentialBackoff"),
            "{default_gax_debug}"
        );
        assert!(
            default_gax_debug.contains("CircuitBreaker"),
            "{default_gax_debug}"
        );

        let builder = apply_test_options(default_builder);

        assert_eq!(builder.max_concurrency, Some(8));
        assert_eq!(
            builder.clone().with_max_concurrency(0).max_concurrency,
            Some(1)
        );
        assert!(builder.enable_hedging);
        assert_test_options(&builder.options);

        Ok(())
    }

    #[tokio::test]
    async fn create_session_forwards_request_and_options() -> anyhow::Result<()> {
        let mut session_mock = super::super::mocks::MockSession::new();
        session_mock
            .expect_name()
            .return_const("projects/_/buckets/test-bucket/objectWriteSessions/s-1".to_string());
        session_mock
            .expect_write_segment()
            .times(1)
            .returning(|_, _, got_options| {
                assert_test_options(&got_options);
                Ok(crate::model_ext::Segment::new())
            });
        session_mock
            .expect_finalize()
            .times(1)
            .withf(|req, _| {
                req == &crate::model_ext::FinalizeSessionRequest::new()
                    .set_expected_crc32c(0x1234_5678)
            })
            .returning(|_, got_options| {
                assert_test_options(&got_options);
                Ok(crate::model::Object::new())
            });
        session_mock
            .expect_abort()
            .times(1)
            .returning(|_, got_options| {
                assert_test_options(&got_options);
                Ok(crate::model_ext::AbortSessionResponse::new())
            });

        let key = KeyAes256::new(&[0x42; 32])?;
        let (custom_time, retain_until) = test_timestamps()?;

        let want_request = CreateObjectWriteSessionRequest::new()
            .set_predefined_acl("private")
            .set_params(CommonObjectRequestParams::from(key.clone()))
            .set_preferred_segment_size_bytes(64 * 1024 * 1024)
            .set_resource(want_test_object(custom_time, retain_until));

        let mut mock = super::super::mocks::MockStorageStub::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(move |got_request, got_options| {
                assert_eq!(got_request, want_request);
                assert_test_options(&got_options);
                Ok(ParallelUploadSession::new(session_mock))
            });

        let client = Storage::from_stub(mock);
        let builder = apply_test_attributes(
            client.parallel_upload(BUCKET_NAME, OBJECT_NAME),
            key,
            custom_time,
            retain_until,
        );
        let session = apply_test_options(builder).create_session().await?;

        assert_eq!(
            session.name(),
            "projects/_/buckets/test-bucket/objectWriteSessions/s-1"
        );
        let _ = session.write_segment(1, "hello").send().await?;
        let _ = session.finalize().send().await?;
        let _ = session.abort().send().await?;
        Ok(())
    }

    #[tokio::test]
    async fn create_session_finalize_override_expected_crc32c() -> anyhow::Result<()> {
        let mut session_mock = super::super::mocks::MockSession::new();
        session_mock
            .expect_finalize()
            .times(1)
            .withf(|req, _| {
                req == &crate::model_ext::FinalizeSessionRequest::new().set_expected_crc32c(0)
            })
            .returning(|_, _| Ok(Object::new()));

        let mut mock = super::super::mocks::MockStorageStub::new();
        mock.expect_create_object_write_session()
            .times(1)
            .return_once(move |_, _| Ok(ParallelUploadSession::new(session_mock)));

        let client = Storage::from_stub(mock);
        let session = client
            .parallel_upload(BUCKET_NAME, OBJECT_NAME)
            .set_expected_crc32c(0x1234_5678)
            .create_session()
            .await?;
        let _ = session.finalize().set_expected_crc32c(0).send().await?;
        Ok(())
    }
}
