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

use super::request_options::RequestOptions;
#[cfg(google_cloud_unstable_storage_bidi)]
use crate::builder::storage::OpenAppendableObject;
#[cfg(google_cloud_unstable_storage_parallel_upload)]
use crate::builder::storage::ParallelUpload;
use crate::builder::storage::ReadObject;
#[cfg(google_cloud_unstable_storage_bidi)]
use crate::builder::storage::ReopenAppendableObject;
use crate::builder::storage::WriteObject;
use crate::read_resume_policy::ReadResumePolicy;
use crate::storage::bidi::{GrpcClient, OpenObject};
use crate::storage::common_options::CommonOptions;
use crate::storage::o11y_config::{ResolvedStorageO11y, StorageO11yConfig};
use crate::streaming_source::Payload;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use gaxi::http::HttpRequestBuilder;
use gaxi::options::{ClientConfig, Credentials};
use google_cloud_auth::credentials::Builder as CredentialsBuilder;
use google_cloud_gax::client_builder::{Error as BuilderError, Result as BuilderResult};
use std::sync::Arc;

/// Implements a client for the Cloud Storage API.
///
/// # Example
/// ```
/// # async fn sample() -> anyhow::Result<()> {
/// # use google_cloud_storage::client::Storage;
/// let client = Storage::builder().build().await?;
/// // use `client` to make requests to Cloud Storage.
/// # Ok(()) }
/// ```
///
/// # Configuration
///
/// To configure `Storage` use the `with_*` methods in the type returned
/// by [builder()][Storage::builder]. The default configuration should
/// work for most applications. Common configuration changes include
///
/// * [with_endpoint()]: by default this client uses the global default endpoint
///   (`https://storage.googleapis.com`). Applications using regional
///   endpoints or running in restricted networks (e.g. a network configured
///   with [Private Google Access with VPC Service Controls]) may want to
///   override this default.
/// * [with_credentials()]: by default this client uses
///   [Application Default Credentials]. Applications using custom
///   authentication may need to override this default.
///
/// # Pooling and Cloning
///
/// `Storage` holds a connection pool internally, it is advised to
/// create one and then reuse it.  You do not need to wrap `Storage` in
/// an [Rc](std::rc::Rc) or [Arc] to reuse it, because it already uses an `Arc`
/// internally.
///
/// # Service Description
///
/// The Cloud Storage API allows applications to read and write data through
/// the abstractions of buckets and objects. For a description of these
/// abstractions please see <https://cloud.google.com/storage/docs>.
///
/// Resources are named as follows:
///
/// - Projects are referred to as they are defined by the Resource Manager API,
///   using strings like `projects/123456` or `projects/my-string-id`.
///
/// - Buckets are named using string names of the form:
///   `projects/{project}/buckets/{bucket}`
///   For globally unique buckets, `_` may be substituted for the project.
///
/// - Objects are uniquely identified by their name along with the name of the
///   bucket they belong to, as separate strings in this API. For example:
///   ```no_rust
///   bucket = "projects/_/buckets/my-bucket"
///   object = "my-object/with/a/folder-like/name"
///   ```
///   Note that object names can contain `/` characters, which are treated as
///   any other character (no special directory semantics).
///
/// [with_endpoint()]: ClientBuilder::with_endpoint
/// [with_credentials()]: ClientBuilder::with_credentials
/// [Private Google Access with VPC Service Controls]: https://cloud.google.com/vpc-service-controls/docs/private-connectivity
/// [Application Default Credentials]: https://cloud.google.com/docs/authentication#adc
#[derive(Clone, Debug)]
pub struct Storage<S = crate::stub::DefaultStorage>
where
    S: crate::stub::Storage + 'static,
{
    stub: std::sync::Arc<S>,
    options: RequestOptions,
}

#[derive(Clone, Debug)]
pub(crate) struct StorageInner {
    pub client: gaxi::http::ReqwestClient,
    pub options: RequestOptions,
    pub grpc: GrpcClient,
}

impl Storage {
    /// Returns a builder for [Storage].
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder().build().await?;
    /// # Ok(()) }
    /// ```
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }
}

impl<S> Storage<S>
where
    S: crate::storage::stub::Storage + 'static,
{
    /// Creates a new client from the provided stub.
    ///
    /// The most common case for calling this function is in tests mocking the
    /// client's behavior.
    pub fn from_stub(stub: impl Into<std::sync::Arc<S>>) -> Self {
        Self {
            stub: stub.into(),
            options: RequestOptions::new(),
        }
    }

    /// Write an object with data from any data source.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .write_object("projects/_/buckets/my-bucket", "my-object", "hello world")
    ///     .send_buffered()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    /// ```
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let response = client
    ///     .write_object("projects/_/buckets/my-bucket", "my-object", "hello world")
    ///     .send_unbuffered()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    /// ```
    ///
    /// You can use many different types as the payload. For example, a string,
    /// a [bytes::Bytes], a [tokio::fs::File], or a custom type that implements
    /// the [StreamingSource] trait.
    ///
    /// If your data source also implements [Seek], prefer [send_unbuffered()]
    /// to start the write. Otherwise use [send_buffered()].
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    /// * `payload` - the object data.
    ///
    /// [Seek]: crate::streaming_source::Seek
    /// [StreamingSource]: crate::streaming_source::StreamingSource
    /// [send_buffered()]: crate::builder::storage::WriteObject::send_buffered
    /// [send_unbuffered()]: crate::builder::storage::WriteObject::send_unbuffered
    pub fn write_object<B, O, T, P>(&self, bucket: B, object: O, payload: T) -> WriteObject<P, S>
    where
        B: Into<String>,
        O: Into<String>,
        T: Into<Payload<P>>,
    {
        WriteObject::new(
            self.stub.clone(),
            bucket,
            object,
            payload,
            self.options.clone(),
        )
    }

    /// Reads the contents of an object.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let mut resp = client
    ///     .read_object("projects/_/buckets/my-bucket", "my-object")
    ///     .send()
    ///     .await?;
    /// let mut contents = Vec::new();
    /// while let Some(chunk) = resp.next().await.transpose()? {
    ///   contents.extend_from_slice(&chunk);
    /// }
    /// println!("object contents={:?}", bytes::Bytes::from_owner(contents));
    /// # Ok(()) }
    /// ```
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    pub fn read_object<B, O>(&self, bucket: B, object: O) -> ReadObject<S>
    where
        B: Into<String>,
        O: Into<String>,
    {
        ReadObject::new(self.stub.clone(), bucket, object, self.options.clone())
    }

    /// Opens an object to read its contents using concurrent ranged reads.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// use google_cloud_storage::model_ext::ReadRange;
    /// let descriptor = client
    ///     .open_object("projects/_/buckets/my-bucket", "my-object")
    ///     .send()
    ///     .await?;
    /// // Print the object metadata
    /// println!("metadata = {:?}", descriptor.object());
    /// // Read 2000 bytes starting at offset 1000.
    /// let mut reader = descriptor.read_range(ReadRange::segment(1000, 2000)).await;
    /// let mut contents = Vec::new();
    /// while let Some(chunk) = reader.next().await.transpose()? {
    ///   contents.extend_from_slice(&chunk);
    /// }
    /// println!("range contents={:?}", bytes::Bytes::from_owner(contents));
    /// // `descriptor` can be used to read more ranges, concurrently if needed.
    /// # Ok(()) }
    /// ```
    ///
    /// # Example: open and read in a single RPC
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// use google_cloud_storage::model_ext::ReadRange;
    /// let (descriptor, mut reader) = client
    ///     .open_object("projects/_/buckets/my-bucket", "my-object")
    ///     .send_and_read(ReadRange::segment(1000, 2000))
    ///     .await?;
    /// // `descriptor` can be used to read more ranges.
    /// # Ok(()) }
    /// ```
    ///
    /// <div class="warning">
    /// The APIs used by this method are only enabled for some projects and
    /// buckets. Contact your account team to enable this API.
    /// </div>
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    pub fn open_object<B, O>(&self, bucket: B, object: O) -> OpenObject<S>
    where
        B: Into<String>,
        O: Into<String>,
    {
        OpenObject::new(self.stub.clone(), bucket, object, self.options.clone())
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
    /// Opens a new appendable object for exclusive appends.
    ///
    /// This method allows you to incrementally append data to a single object.
    ///
    /// Opening a new appendable object without a
    /// [`set_if_generation_match`][OpenAppendableObject::set_if_generation_match]
    /// precondition is treated as non-idempotent, so transient errors during the
    /// initial open handshake are not retried. Set `set_if_generation_match(0)`
    /// when creating a brand-new object so the client can safely retry opening
    /// the stream. Once opened, mid-stream reconnections target the created
    /// object's generation and write handle and are retried automatically.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let mut writer = client
    ///     .open_appendable_object("projects/_/buckets/my-bucket", "my-object")
    ///     .set_if_generation_match(0)
    ///     .send()
    ///     .await?;
    ///
    /// writer.append("hello ").await?;
    /// writer.append("world").await?;
    /// writer.flush().await?;
    ///
    /// let object = writer.finalize().await?;
    /// println!("Finalized object size: {:?}", object.size);
    /// # Ok(()) }
    /// ```
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    pub fn open_appendable_object<B, O>(&self, bucket: B, object: O) -> OpenAppendableObject<S>
    where
        B: Into<String>,
        O: Into<String>,
    {
        OpenAppendableObject::new(self.stub.clone(), bucket, object, self.options.clone())
    }

    #[cfg(google_cloud_unstable_storage_bidi)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_bidi)))]
    /// Reopens an existing appendable object for exclusive appends.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample(client: &Storage) -> anyhow::Result<()> {
    /// let mut writer = client
    ///     .reopen_appendable_object("projects/_/buckets/my-bucket", "my-object", 12345)
    ///     .send()
    ///     .await?;
    ///
    /// writer.append("more bytes").await?;
    /// writer.flush().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    /// * `generation` - the object generation.
    pub fn reopen_appendable_object<B, O>(
        &self,
        bucket: B,
        object: O,
        generation: i64,
    ) -> ReopenAppendableObject<S>
    where
        B: Into<String>,
        O: Into<String>,
    {
        ReopenAppendableObject::new(
            self.stub.clone(),
            bucket,
            object,
            generation,
            self.options.clone(),
        )
    }

    #[cfg(google_cloud_unstable_storage_parallel_upload)]
    #[cfg_attr(docsrs, doc(cfg(google_cloud_unstable_storage_parallel_upload)))]
    /// Starts a parallel upload for an object.
    ///
    /// # Parameters
    /// * `bucket` - the bucket name containing the object. In
    ///   `projects/_/buckets/{bucket_id}` format.
    /// * `object` - the object name.
    pub fn parallel_upload<B, O>(&self, bucket: B, object: O) -> ParallelUpload<S>
    where
        B: Into<String>,
        O: Into<String>,
    {
        ParallelUpload::new(self.stub.clone(), bucket, object, self.options.clone())
    }
}

impl Storage {
    pub(crate) async fn new(builder: ClientBuilder) -> BuilderResult<Self> {
        let resolved = builder.o11y.resolve();
        Self::new_with_resolved(builder, resolved).await
    }

    /// Creates the client with observability settings that are already resolved.
    ///
    /// The HTTP and gRPC transports and the `Storage` stub must use the same
    /// tracing setting. The `TracingOverride` extension makes the transports
    /// use `resolved.tracing`, instead of checking `config.tracing` and
    /// `GOOGLE_CLOUD_RUST_LOGGING` on their own.
    async fn new_with_resolved(
        builder: ClientBuilder,
        resolved: ResolvedStorageO11y,
    ) -> BuilderResult<Self> {
        let inner = StorageInner::from_parts_with_resolved(builder, &resolved).await?;
        let options = inner.options.clone();
        let stub = crate::storage::transport::Storage::new(Arc::new(inner), resolved.tracing);
        Ok(Self { stub, options })
    }
}

impl StorageInner {
    pub(self) fn new(
        client: gaxi::http::ReqwestClient,
        options: RequestOptions,
        grpc: GrpcClient,
    ) -> Self {
        Self {
            client,
            options,
            grpc,
        }
    }

    /// Creates the HTTP and gRPC transports with the resolved tracing setting.
    pub(self) async fn from_parts_with_resolved(
        mut builder: ClientBuilder,
        resolved: &ResolvedStorageO11y,
    ) -> BuilderResult<Self> {
        builder
            .config
            .extensions
            .insert(gaxi::options::TracingOverride(resolved.tracing));
        let (mut config, options) = builder.into_parts()?;
        config.disable_automatic_decompression = true;

        let client = gaxi::http::ReqwestClient::new(config.clone(), super::DEFAULT_HOST).await?;
        let client = if resolved.tracing {
            client.with_instrumentation(&super::info::INSTRUMENTATION)
        } else {
            client
        };
        let grpc = if resolved.tracing {
            GrpcClient::new_with_instrumentation(
                config,
                super::DEFAULT_HOST,
                &super::info::INSTRUMENTATION,
            )
            .await?
        } else {
            GrpcClient::new(config, super::DEFAULT_HOST).await?
        };

        let inner = StorageInner::new(client, options, grpc);
        Ok(inner)
    }

    /// Creates the transports in unit tests without reading process tracing
    /// environment variables.
    #[cfg(test)]
    pub(self) async fn from_parts(builder: ClientBuilder) -> BuilderResult<Self> {
        let resolved = builder.o11y.resolve_with(|_| None);
        Self::from_parts_with_resolved(builder, &resolved).await
    }
}

/// A builder for [Storage].
///
/// ```
/// # use google_cloud_storage::client::Storage;
/// # async fn sample() -> anyhow::Result<()> {
/// let builder = Storage::builder();
/// let client = builder
///     .with_endpoint("https://storage.googleapis.com")
///     .build()
///     .await?;
/// # Ok(()) }
/// ```
pub struct ClientBuilder {
    // Common options for all clients (generated or not).
    pub(crate) config: ClientConfig,
    // Specific options for the storage client. `RequestOptions` also requires
    // these, it makes sense to share them.
    common_options: CommonOptions,
    // Observability settings. `Storage::new()` resolves them against the
    // environment variables.
    o11y: StorageO11yConfig,
}

impl ClientBuilder {
    pub(crate) fn new() -> Self {
        let mut config = ClientConfig::default();
        config.retry_policy = Some(Arc::new(crate::retry_policy::storage_default()));
        config.backoff_policy = Some(Arc::new(crate::backoff_policy::default()));
        {
            let count = std::thread::available_parallelism().ok();
            config.grpc_subchannel_count = Some(count.map(|x| x.get()).unwrap_or(1));
        }
        let common_options = CommonOptions::new();
        Self {
            config,
            common_options,
            o11y: StorageO11yConfig::default(),
        }
    }

    /// Creates a new client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder().build().await?;
    /// # Ok(()) }
    /// ```
    pub async fn build(self) -> BuilderResult<Storage> {
        Storage::new(self).await
    }

    /// Creates a new client without reading process tracing environment
    /// variables.
    #[cfg(test)]
    pub(crate) async fn build_without_env(self) -> BuilderResult<Storage> {
        let resolved = self.o11y.resolve_with(|_| None);
        Storage::new_with_resolved(self, resolved).await
    }

    /// Sets the endpoint.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder()
    ///     .with_endpoint("https://private.googleapis.com")
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_endpoint<V: Into<String>>(mut self, v: V) -> Self {
        self.config.endpoint = Some(v.into());
        self
    }

    /// Configure the universe domain.
    ///
    /// The universe domain is the default service domain for a given cloud universe.
    /// The default value is "googleapis.com".
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder()
    ///     .with_universe_domain("googleapis.com")
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_universe_domain<V: Into<String>>(mut self, v: V) -> Self {
        self.config.universe_domain = Some(v.into());
        self
    }

    /// Configures the authentication credentials.
    ///
    /// Google Cloud Storage requires authentication for most buckets. Use this
    /// method to change the credentials used by the client. More information
    /// about valid credentials types can be found in the [google-cloud-auth]
    /// crate documentation.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_auth::credentials::mds;
    /// let client = Storage::builder()
    ///     .with_credentials(
    ///         mds::Builder::default()
    ///             .with_scopes(["https://www.googleapis.com/auth/cloud-platform.read-only"])
    ///             .build()?)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// [google-cloud-auth]: https://docs.rs/google-cloud-auth
    pub fn with_credentials<V: Into<Credentials>>(mut self, v: V) -> Self {
        self.config.cred = Some(v.into());
        self
    }

    /// Configure the retry policy.
    ///
    /// The client libraries can automatically retry operations that fail. The
    /// retry policy controls what errors are considered retryable, sets limits
    /// on the number of attempts or the time trying to make attempts.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
    /// let client = Storage::builder()
    ///     .with_retry_policy(AlwaysRetry.with_attempt_limit(3))
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_retry_policy<V: Into<google_cloud_gax::retry_policy::RetryPolicyArg>>(
        mut self,
        v: V,
    ) -> Self {
        self.config.retry_policy = Some(v.into().into());
        self
    }

    /// Configure the retry backoff policy.
    ///
    /// The client libraries can automatically retry operations that fail. The
    /// backoff policy controls how long to wait in between retry attempts.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_gax::exponential_backoff::ExponentialBackoff;
    /// use std::time::Duration;
    /// let policy = ExponentialBackoff::default();
    /// let client = Storage::builder()
    ///     .with_backoff_policy(policy)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_backoff_policy<V: Into<google_cloud_gax::backoff_policy::BackoffPolicyArg>>(
        mut self,
        v: V,
    ) -> Self {
        self.config.backoff_policy = Some(v.into().into());
        self
    }

    /// Configure the retry throttler.
    ///
    /// Advanced applications may want to configure a retry throttler to
    /// [Address Cascading Failures] and when [Handling Overload] conditions.
    /// The client libraries throttle their retry loop, using a policy to
    /// control the throttling algorithm. Use this method to fine tune or
    /// customize the default retry throtler.
    ///
    /// [Handling Overload]: https://sre.google/sre-book/handling-overload/
    /// [Address Cascading Failures]: https://sre.google/sre-book/addressing-cascading-failures/
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_gax::retry_throttler::AdaptiveThrottler;
    /// let client = Storage::builder()
    ///     .with_retry_throttler(AdaptiveThrottler::default())
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_retry_throttler<V: Into<google_cloud_gax::retry_throttler::RetryThrottlerArg>>(
        mut self,
        v: V,
    ) -> Self {
        self.config.retry_throttler = v.into().into();
        self
    }

    /// Configure the timeout for establishing HTTP connections.
    ///
    /// By default there is no connect timeout. This only applies to requests
    /// made over HTTP, such as [read_object][Storage::read_object] and
    /// [write_object][Storage::write_object].
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use std::time::Duration;
    /// let client = Storage::builder()
    ///     .with_connect_timeout(Duration::from_secs(5))
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_connect_timeout(mut self, v: std::time::Duration) -> Self {
        self.config.connect_timeout = Some(v);
        self
    }

    /// Configure the timeout for each read from an HTTP connection.
    ///
    /// For downloads via [read_object][Storage::read_object], the timeout
    /// resets after every successful read, so it bounds how long a stalled
    /// transfer waits for data, without limiting the total duration of large
    /// downloads.
    ///
    /// For uploads via [write_object][Storage::write_object], the timer starts
    /// when a request is sent and does not reset until response headers arrive.
    /// Because the service only sends response headers after receiving the
    /// request body, this bounds the entire upload duration of a
    /// [send_unbuffered()][crate::builder::storage::WriteObject::send_unbuffered]
    /// request (or each buffered chunk in
    /// [send_buffered()][crate::builder::storage::WriteObject::send_buffered]).
    ///
    /// By default there is no read timeout. This only applies to requests
    /// made over HTTP, such as [read_object][Storage::read_object] and
    /// [write_object][Storage::write_object].
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use std::time::Duration;
    /// let client = Storage::builder()
    ///     .with_read_timeout(Duration::from_secs(30))
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_read_timeout(mut self, v: std::time::Duration) -> Self {
        self.config.read_timeout = Some(v);
        self
    }

    /// Sets the payload size threshold to switch from single-shot to resumable uploads.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder()
    ///     .with_resumable_upload_threshold(0_usize) // Forces a resumable upload.
    ///     .build()
    ///     .await?;
    /// let response = client
    ///     .write_object("projects/_/buckets/my-bucket", "my-object", "hello world")
    ///     .send_buffered()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    /// ```
    ///
    /// The client library can write objects using [single-shot] or [resumable]
    /// uploads. For small objects, single-shot uploads offer better
    /// performance, as they require a single HTTP transfer. For larger objects,
    /// the additional request latency is not significant, and resumable uploads
    /// offer better recovery on errors.
    ///
    /// The library automatically selects resumable uploads when the payload is
    /// equal to or larger than this option. For smaller writes the client
    /// library uses single-shot uploads.
    ///
    /// The exact threshold depends on where the application is deployed and
    /// destination bucket location with respect to where the application is
    /// running. The library defaults should work well in most cases, but some
    /// applications may benefit from fine-tuning.
    ///
    /// [single-shot]: https://cloud.google.com/storage/docs/uploading-objects
    /// [resumable]: https://cloud.google.com/storage/docs/resumable-uploads
    pub fn with_resumable_upload_threshold<V: Into<usize>>(mut self, v: V) -> Self {
        self.common_options.resumable_upload_threshold = v.into();
        self
    }

    /// Changes the buffer size for some resumable uploads.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder()
    ///     .with_resumable_upload_buffer_size(32 * 1024 * 1024_usize)
    ///     .build()
    ///     .await?;
    /// let response = client
    ///     .write_object("projects/_/buckets/my-bucket", "my-object", "hello world")
    ///     .send_buffered()
    ///     .await?;
    /// println!("response details={response:?}");
    /// # Ok(()) }
    /// ```
    ///
    /// When performing [resumable uploads] from sources without [Seek] the
    /// client library needs to buffer data in memory until it is persisted by
    /// the service. Otherwise the data would be lost if the upload is
    /// interrupted. Applications may want to tune this buffer size:
    ///
    /// - Use smaller buffer sizes to support more concurrent writes in the
    ///   same application.
    /// - Use larger buffer sizes for better throughput. Sending many small
    ///   buffers stalls the writer until the client receives a successful
    ///   response from the service.
    ///
    /// Keep in mind that there are diminishing returns on using larger buffers.
    ///
    /// [resumable uploads]: https://cloud.google.com/storage/docs/resumable-uploads
    /// [Seek]: crate::streaming_source::Seek
    pub fn with_resumable_upload_buffer_size<V: Into<usize>>(mut self, v: V) -> Self {
        self.common_options.resumable_upload_buffer_size = v.into();
        self
    }

    /// Configure the resume policy for object reads.
    ///
    /// The Cloud Storage client library can automatically resume a read request
    /// that is interrupted by a transient error. Applications may want to
    /// limit the number of read attempts, or may wish to expand the type
    /// of errors treated as retryable.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use google_cloud_storage::read_resume_policy::{AlwaysResume, ReadResumePolicyExt};
    /// let client = Storage::builder()
    ///     .with_read_resume_policy(AlwaysResume.with_attempt_limit(3))
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn with_read_resume_policy<V>(mut self, v: V) -> Self
    where
        V: ReadResumePolicy + 'static,
    {
        self.common_options.read_resume_policy = Arc::new(v);
        self
    }

    /// Configure the number of subchannels used by the client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// // By default the client uses `count` subchannels.
    /// let count = std::thread::available_parallelism()?.get();
    /// let client = Storage::builder()
    ///     .with_grpc_subchannel_count(std::cmp::max(1, count / 2))
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// gRPC-based clients may exhibit high latency if many requests need to be
    /// demuxed over a single HTTP/2 connection (often called a *subchannel* in gRPC).
    /// Consider using more subchannels if your application makes many
    /// concurrent requests. Consider using fewer subchannels if your
    /// application needs the file descriptors for other purposes.
    ///
    /// Keep in mind that Google Cloud limits the number of concurrent RPCs in
    /// a single connection to about 100.
    pub fn with_grpc_subchannel_count(mut self, v: usize) -> Self {
        self.config.grpc_subchannel_count = Some(v);
        self
    }

    /// Enables observability signals for the client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// let client = Storage::builder()
    ///     .with_tracing()
    ///     .build()
    ///     .await?;
    /// // For observing traces and logs, you must also enable a tracing subscriber in your `main` function,
    /// // for example:
    /// //     tracing_subscriber::fmt::init();
    /// // For observing metrics, you must also install an OpenTelemetry meter provider in your `main` function,
    /// // for example:
    /// //     opentelemetry::global::set_meter_provider(provider.clone());
    /// # Ok(()) }
    /// ```
    ///
    /// This is equivalent to [with_tracing_enabled(true)][Self::with_tracing_enabled].
    /// If you call both methods, the last call wins. Environment variables
    /// override this setting. The "Environment variables" section below
    /// describes the precedence rules.
    ///
    /// <div class="warning">
    ///
    /// Observability signals at any level may contain sensitive data such as resource names (bucket
    /// and object names), full URLs, and error messages.
    ///
    /// Before configuring subscribers or exporters for traces and logs, review the contents of the
    /// spans and consult the [tracing] framework documentation to set up filters and formatters to
    /// prevent leaking sensitive information, depending on your intended use case.
    ///
    /// [OpenTelemetry Semantic Conventions]: https://opentelemetry.io/docs/concepts/semantic-conventions/
    /// [tracing]: https://docs.rs/tracing/latest/tracing/
    ///
    /// </div>
    ///
    /// The libraries are instrumented to generate the following signals:
    ///
    /// 1. `INFO` spans for each logical client request. Typically a single method call in the client
    ///    struct gets such a span.
    /// 1. A histogram metric measuring the elapsed time for each logical client request.
    /// 1. `WARN` logs for each logical client requests that fail.
    /// 1. `INFO` spans for each low-level attempt RPC attempt. Typically a single method in the client
    ///    struct gets one such span, but there may be more if the library had to retry the RPC.
    /// 1. `DEBUG` logs for each low-level attempt that fails.
    ///
    /// These spans and logs follow [OpenTelemetry Semantic Conventions] with additional Google
    /// Cloud attributes. Both the spans and logs and are should be suitable for production
    /// monitoring.
    ///
    /// The libraries also have `DEBUG` spans for each request, these include the full request body,
    /// and the full response body for successful requests, and the full error message, with
    /// details, for failed requests. Consider the contents of these requests and responses before
    /// enabling them in production environments, as the request or responses may include sensitive
    /// data. These `DEBUG` spans use the `google_cloud_storage::tracing` as their target and the
    /// method name as the span name. You can use the name and/or target to set up your filters.
    ///
    /// # Environment variables
    ///
    /// Environment variables take precedence over this method and
    /// [with_tracing_enabled()][Self::with_tracing_enabled]. The client
    /// resolves the setting once, when it is built, in this order:
    ///
    /// 1. `GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES`: trimmed and compared
    ///    ignoring ASCII case. `true` or `1` enables the signals. `false` or
    ///    `0` disables them. An empty value is ignored. Any other value is
    ///    ignored, and the client logs a warning once per process.
    /// 1. `GOOGLE_CLOUD_RUST_LOGGING`: exact `true` enables the signals. Exact
    ///    `false` disables them. Any other value is ignored.
    /// 1. The last call to [with_tracing()][Self::with_tracing] or
    ///    [with_tracing_enabled()][Self::with_tracing_enabled].
    /// 1. The default: the signals are disabled.
    ///
    /// These environment variable rules apply only to [Storage] for now.
    /// [StorageControl][crate::client::StorageControl] ignores
    /// `GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES`, and
    /// `GOOGLE_CLOUD_RUST_LOGGING=false` does not override its `with_tracing()`.
    ///
    /// # More information
    ///
    /// The [Enable logging] guide shows you how to initialize a subscriber to
    /// log events to the console.
    ///
    /// [Enable logging]: https://docs.cloud.google.com/rust/enable-logging
    /// [tracing]: https://docs.rs/tracing
    pub fn with_tracing(self) -> Self {
        self.with_tracing_enabled(true)
    }

    /// Enables or disables observability signals for the client.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// // For example, read the setting from the application configuration.
    /// let enabled = true;
    /// let client = Storage::builder()
    ///     .with_tracing_enabled(enabled)
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// `with_tracing_enabled(true)` is equivalent to
    /// [with_tracing()][Self::with_tracing]. `with_tracing_enabled(false)`
    /// disables the signals. If you call both methods, the last call wins.
    ///
    /// The `GOOGLE_CLOUD_RUST_STORAGE_ENABLE_TRACES` and
    /// `GOOGLE_CLOUD_RUST_LOGGING` environment variables override this
    /// setting. See [with_tracing()][Self::with_tracing] for the precedence
    /// rules, and for a description of the signals.
    pub fn with_tracing_enabled(mut self, enabled: bool) -> Self {
        self.o11y.tracing = Some(enabled);
        self
    }

    /// Injects a global custom header for all HTTP and gRPC requests made by this client.
    ///
    /// Global custom headers serve as client-wide defaults. To configure headers for a single
    /// request, use [`RequestOptionsBuilder::with_custom_header`](google_cloud_gax::options::RequestOptionsBuilder::with_custom_header)
    /// instead. Request-level headers override global headers when keys conflict.
    /// Like request-level headers, global headers cannot overwrite reserved system headers.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use http::header::{HeaderName, HeaderValue};
    ///
    /// let client = Storage::builder()
    ///     .with_custom_header(
    ///         HeaderName::from_static("x-custom-client-id"),
    ///         HeaderValue::from_static("my-app-v1"),
    ///     )
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// ### Repeated Headers
    ///
    /// Under HTTP RFC 9110 (Section 5.3), standard repeated headers (e.g. `Cache-Control`, `Accept`, or `Allow`)
    /// are defined as comma-separated lists. Callers can supply repeated values natively as a single
    /// comma-separated [`HeaderValue`]:
    ///
    /// ```
    /// # use google_cloud_storage::client::Storage;
    /// # async fn sample() -> anyhow::Result<()> {
    /// use http::header::{HeaderName, HeaderValue};
    ///
    /// let client = Storage::builder()
    ///     .with_custom_header(
    ///         HeaderName::from_static("cache-control"),
    ///         HeaderValue::from_static("no-cache, no-store"),
    ///     )
    ///     .build()
    ///     .await?;
    /// # Ok(()) }
    /// ```
    ///
    /// [`HeaderValue`]: http::header::HeaderValue
    pub fn with_custom_header(
        mut self,
        name: http::header::HeaderName,
        value: http::header::HeaderValue,
    ) -> Self {
        let mut headers = self
            .config
            .extensions
            .get::<http::HeaderMap>()
            .cloned()
            .unwrap_or_default();
        headers.insert(name, value);
        self.config.extensions.insert(headers);
        self
    }

    pub(crate) fn apply_default_credentials(&mut self) -> BuilderResult<()> {
        if self.config.cred.is_some() {
            return Ok(());
        };
        let default = CredentialsBuilder::default()
            .build()
            .map_err(BuilderError::cred)?;
        self.config.cred = Some(default);
        Ok(())
    }

    // Breaks the builder into its parts, with default credentials applied.
    pub(crate) fn into_parts(
        mut self,
    ) -> google_cloud_gax::client_builder::Result<(ClientConfig, RequestOptions)> {
        self.apply_default_credentials()?;
        let request_options =
            RequestOptions::new_with_client_config(&self.config, self.common_options);
        Ok((self.config, request_options))
    }
}

/// The set of characters to percent-encode.
///
/// We encode everything except RFC 3986 [unreserved]
/// characters (`ALPHA`, `DIGIT`, `-`, `.`, `_`, `~`).
///
/// Encoding `%`, `\`, and other special ASCII characters prevents the service
/// from decoding `%XX` sequences in object names and keeps URL parsers and HTTP
/// clients from rewriting the path.
///
/// [unreserved]: https://datatracker.ietf.org/doc/html/rfc3986#section-2.3
pub(crate) const ENCODED_CHARS: percent_encoding::AsciiSet = percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Percent-encodes a string using [`ENCODED_CHARS`].
pub(crate) fn enc(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, &ENCODED_CHARS).to_string()
}

/// Expected prefix for bucket resource names (`projects/_/buckets/{bucket}`).
pub(crate) const BUCKET_NAME_PREFIX: &str = "projects/_/buckets/";

/// Extracts the bucket ID from a `projects/_/buckets/{bucket}` resource name.
///
/// Returns a binding error if the name lacks the `projects/_/buckets/` prefix, or
/// if the bucket ID is empty, `.`, `..`, or contains `/`. This is a path-building
/// check rather than service-side bucket validation: URL parsers resolve `.` and
/// `..` (including percent-encoded forms) as dot segments, and a bucket ID segment
/// in `projects/_/buckets/{bucket}` cannot be empty or contain `/`.
pub(crate) fn bucket_id(bucket: &str) -> crate::Result<&str> {
    let bucket_id = bucket.strip_prefix(BUCKET_NAME_PREFIX).ok_or_else(|| {
        crate::Error::binding(format!(
            "malformed bucket name, it must start with `{BUCKET_NAME_PREFIX}`: {bucket}"
        ))
    })?;
    if bucket_id.is_empty() || matches!(bucket_id, "." | "..") || bucket_id.contains('/') {
        return Err(crate::Error::binding(format!(
            "malformed bucket name, bucket ID must be non-empty, must not be `.` or `..`, and must not contain `/`: {bucket}"
        )));
    }
    Ok(bucket_id)
}

/// Extracts and percent-encodes the bucket ID from a `projects/_/buckets/{bucket}` resource name.
///
/// See [`bucket_id`] for the path-building checks applied before percent-encoding
/// remaining special characters via [`enc`].
pub(crate) fn encoded_bucket_id(bucket: &str) -> crate::Result<String> {
    bucket_id(bucket).map(enc)
}

/// Percent-encodes an object name for use as a single URL path segment.
///
/// Returns a binding error if the object name is empty, `.`, or `..`. This is a
/// path-building check rather than service-side object validation: URL parsers
/// resolve `.` and `..` as dot segments, and an empty name leaves the path ending
/// in `/o/`. Unlike bucket IDs, object names may contain `/` and other special
/// characters, which are percent-encoded via [`enc`] so the encoded value remains
/// a single path segment.
pub(crate) fn encoded_object_name(object: &str) -> crate::Result<String> {
    if matches!(object, "" | "." | "..") {
        return Err(crate::Error::binding(format!(
            "malformed object name, it must be non-empty and must not be `.` or `..`: {object:?}"
        )));
    }
    Ok(enc(object))
}

pub(crate) fn apply_customer_supplied_encryption_headers(
    builder: HttpRequestBuilder,
    common_object_request_params: &Option<crate::model::CommonObjectRequestParams>,
) -> HttpRequestBuilder {
    common_object_request_params.iter().fold(builder, |b, v| {
        // Hide the key value in `HeaderMap` `Debug` output.
        let mut key = http::HeaderValue::from_str(&BASE64_STANDARD.encode(&v.encryption_key_bytes))
            .expect("base64-encoded key is valid ASCII");
        key.set_sensitive(true);
        b.header(
            "x-goog-encryption-algorithm",
            v.encryption_algorithm.clone(),
        )
        .header("x-goog-encryption-key", key)
        .header(
            "x-goog-encryption-key-sha256",
            BASE64_STANDARD.encode(v.encryption_key_sha256_bytes.clone()),
        )
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::storage::o11y_config::env as tracing_env;
    use gaxi::grpc::tonic::Status as TonicStatus;
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_auth::credentials::{CacheableResource, EntityTag};
    use google_cloud_auth::errors::CredentialsError;
    use google_cloud_gax::error::rpc::Code;
    use google_cloud_gax::retry_policy::NeverRetry;
    use google_cloud_gax::retry_result::RetryResult;
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_test_utils::test_layer::{AttributeValue, CapturedSpan, TestLayer};
    use httptest::{Expectation, Server, matchers::request, responders::status_code};
    use pretty_assertions::assert_eq;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::{sync::Arc, time::Duration};
    use storage_grpc_mock::{MockStorage, start};
    use test_case::test_case;

    #[test]
    fn default_settings() {
        let builder = ClientBuilder::new().with_credentials(Anonymous::new().build());
        let config = builder.config;
        assert!(config.retry_policy.is_some(), "{config:?}");
        assert!(config.backoff_policy.is_some(), "{config:?}");
        {
            assert!(
                config.grpc_subchannel_count.is_some_and(|v| v >= 1),
                "{config:?}"
            );
        }
    }

    #[test]
    fn subchannel_count() {
        let builder = ClientBuilder::new()
            .with_credentials(Anonymous::new().build())
            .with_grpc_subchannel_count(42);
        let config = builder.config;
        assert!(
            config.grpc_subchannel_count.is_some_and(|v| v == 42),
            "{config:?}"
        );
    }

    #[test]
    fn universe_domain() {
        let builder = ClientBuilder::new()
            .with_credentials(Anonymous::new().build())
            .with_universe_domain("my-universe.com");
        let config = builder.config;
        assert_eq!(
            config.universe_domain.as_deref(),
            Some("my-universe.com"),
            "{config:?}"
        );
    }

    fn mock_credentials(universe_domain: Option<&str>, fail_headers: bool) -> Credentials {
        let mut mock = MockCredentials::new();
        let ud = universe_domain.map(str::to_string);
        mock.expect_universe_domain().returning(move || ud.clone());
        mock.expect_headers().returning(move |_| {
            if fail_headers {
                Err(CredentialsError::from_msg(false, "stop before network"))
            } else {
                Ok(CacheableResource::New {
                    data: http::HeaderMap::new(),
                    entity_tag: EntityTag::default(),
                })
            }
        });
        Credentials::from(mock)
    }

    #[test]
    fn into_parts_preserves_unset_endpoint() -> anyhow::Result<()> {
        let builder = Storage::builder().with_credentials(Anonymous::new().build());
        let (config, _options) = builder.into_parts()?;
        assert_eq!(config.endpoint, None, "{config:?}");

        let builder = Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_endpoint("https://custom.example.com");
        let (config, _options) = builder.into_parts()?;
        assert_eq!(
            config.endpoint.as_deref(),
            Some("https://custom.example.com"),
            "{config:?}"
        );
        Ok(())
    }

    #[test_case(
        None,
        None,
        "https://storage.googleapis.com/storage/v1/b/bucket/o/object",
        "storage.googleapis.com";
        "default universe domain"
    )]
    #[test_case(
        Some("my-universe.com"),
        None,
        "https://storage.my-universe.com/storage/v1/b/bucket/o/object",
        "storage.my-universe.com";
        "custom universe domain via builder"
    )]
    #[test_case(
        None,
        Some("https://private.googleapis.com"),
        "https://private.googleapis.com/storage/v1/b/bucket/o/object",
        "storage.googleapis.com";
        "explicit VPC-SC endpoint with default universe domain"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://private.my-universe.com"),
        "https://private.my-universe.com/storage/v1/b/bucket/o/object",
        "storage.my-universe.com";
        "explicit VPC-SC endpoint with custom universe domain"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://storage.us-central1.rep.my-universe.com"),
        "https://storage.us-central1.rep.my-universe.com/storage/v1/b/bucket/o/object",
        "storage.us-central1.rep.my-universe.com";
        "explicit regional endpoint with custom universe domain"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://custom.example.com"),
        "https://custom.example.com/storage/v1/b/bucket/o/object",
        "custom.example.com";
        "explicit custom endpoint with custom universe domain"
    )]
    #[tokio::test]
    async fn http_endpoint(
        universe_domain: Option<&str>,
        endpoint_override: Option<&str>,
        want_url: &str,
        want_host: &str,
    ) -> anyhow::Result<()> {
        let mut builder =
            Storage::builder().with_credentials(mock_credentials(universe_domain, false));
        if let Some(ud) = universe_domain {
            builder = builder.with_universe_domain(ud);
        }
        if let Some(ep) = endpoint_override {
            builder = builder.with_endpoint(ep);
        }
        let inner = StorageInner::from_parts(builder).await?;
        let request = inner
            .client
            .http_builder(
                gaxi::http::reqwest::Method::GET,
                "/storage/v1/b/bucket/o/object",
            )
            .build_for_tests()
            .await?;

        assert_eq!(request.url().as_str(), want_url, "{request:?}");
        assert_eq!(
            request
                .headers()
                .get(http::header::HOST)
                .and_then(|v| v.to_str().ok()),
            Some(want_host),
            "{request:?}"
        );
        Ok(())
    }

    async fn execute_unary_grpc_expect_auth_error(inner: &StorageInner, context: &str) {
        let result = inner
            .grpc
            .execute::<
                crate::google::storage::v2::BidiReadObjectRequest,
                crate::google::storage::v2::BidiReadObjectResponse,
            >(
                gaxi::grpc::tonic::Extensions::new(),
                http::uri::PathAndQuery::from_static("/google.storage.v2.Storage/BidiReadObject"),
                crate::google::storage::v2::BidiReadObjectRequest::default(),
                google_cloud_gax::options::RequestOptions::default(),
                "test-client",
                "",
            )
            .await;
        assert!(
            matches!(result, Err(ref e) if e.is_authentication()),
            "{context}{result:?}"
        );
    }

    #[test_case(None, None, "storage.googleapis.com"; "default universe domain")]
    #[test_case(Some("my-universe.com"), None, "storage.my-universe.com"; "custom universe domain via builder")]
    #[test_case(
        None,
        Some("https://private.googleapis.com"),
        "private.googleapis.com";
        "explicit VPC-SC endpoint with default universe domain"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://private.my-universe.com"),
        "private.my-universe.com";
        "explicit VPC-SC endpoint with custom universe domain"
    )]
    #[test_case(
        Some("my-universe.com"),
        Some("https://custom.example.com"),
        "custom.example.com";
        "explicit custom endpoint with custom universe domain"
    )]
    #[tokio::test]
    async fn grpc_endpoint(
        universe_domain: Option<&str>,
        endpoint_override: Option<&str>,
        want_server_address: &str,
    ) -> anyhow::Result<()> {
        let guard = TestLayer::initialize();

        let mut builder = Storage::builder()
            .with_credentials(mock_credentials(universe_domain, true))
            .with_tracing();
        if let Some(ud) = universe_domain {
            builder = builder.with_universe_domain(ud);
        }
        if let Some(ep) = endpoint_override {
            builder = builder.with_endpoint(ep);
        }
        let inner = StorageInner::from_parts(builder).await?;

        execute_unary_grpc_expect_auth_error(&inner, "").await;

        let captured = TestLayer::capture(&guard);
        let span = captured
            .iter()
            .find(|s| s.name == "grpc.request")
            .unwrap_or_else(|| panic!("missing `grpc.request` span in capture: {captured:#?}"));
        assert_eq!(
            span.attributes.get("server.address"),
            Some(&want_server_address.to_string().into()),
            "{span:?}"
        );
        Ok(())
    }

    #[test]
    fn timeouts() {
        let builder = ClientBuilder::new()
            .with_credentials(Anonymous::new().build())
            .with_connect_timeout(Duration::from_secs(5))
            .with_read_timeout(Duration::from_secs(30));
        let config = builder.config;
        assert_eq!(config.connect_timeout, Some(Duration::from_secs(5)));
        assert_eq!(config.read_timeout, Some(Duration::from_secs(30)));
    }

    #[derive(Debug)]
    struct DummyStorage;

    impl crate::storage::stub::Storage for DummyStorage {}

    #[test]
    fn from_stub_accepts_both_raw_and_arc() {
        let stub = DummyStorage;
        let _client = Storage::<DummyStorage>::from_stub(stub);

        let stub_arc = std::sync::Arc::new(DummyStorage);
        let _client_arc = Storage::<DummyStorage>::from_stub(stub_arc);
    }

    #[test]
    fn test_client_builder_with_custom_header() {
        use http::header::{HeaderName, HeaderValue};
        let name = HeaderName::from_static("x-custom-global");
        let value = HeaderValue::from_static("global-value");
        let builder = ClientBuilder::new()
            .with_credentials(Anonymous::new().build())
            .with_custom_header(name.clone(), value.clone());
        let headers = builder.config.extensions.get::<http::HeaderMap>().unwrap();
        assert_eq!(headers.get(&name).unwrap(), &value);
    }

    #[test]
    fn from_stub_allows_sharing_stub() {
        let stub_arc = std::sync::Arc::new(DummyStorage);

        let _client1 = Storage::<DummyStorage>::from_stub(stub_arc.clone());
        let _client2 = Storage::<DummyStorage>::from_stub(stub_arc);
    }

    pub(crate) fn test_builder() -> ClientBuilder {
        ClientBuilder::new()
            .with_credentials(Anonymous::new().build())
            .with_endpoint("http://private.googleapis.com")
            .with_universe_domain("googleapis.com")
            .with_backoff_policy(
                google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder::new()
                    .with_initial_delay(Duration::from_millis(1))
                    .with_maximum_delay(Duration::from_millis(2))
                    .build()
                    .expect("hard coded policy should build correctly"),
            )
    }

    /// This is used by the request builder tests.
    pub(crate) async fn test_inner_client(builder: ClientBuilder) -> Arc<StorageInner> {
        let inner = StorageInner::from_parts(builder)
            .await
            .expect("creating an test inner client succeeds");
        Arc::new(inner)
    }

    mockall::mock! {
        #[derive(Debug)]
        pub RetryThrottler {}

        impl google_cloud_gax::retry_throttler::RetryThrottler for RetryThrottler {
            fn throttle_retry_attempt(&self) -> bool;
            fn on_retry_failure(&mut self, flow: &RetryResult);
            fn on_success(&mut self);
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub RetryPolicy {}

        impl google_cloud_gax::retry_policy::RetryPolicy for RetryPolicy {
            fn on_error(&self, state: &RetryState, error: google_cloud_gax::error::Error) -> RetryResult;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub BackoffPolicy {}

        impl google_cloud_gax::backoff_policy::BackoffPolicy for BackoffPolicy {
            fn on_failure(&self, state: &RetryState) -> std::time::Duration;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub ReadResumePolicy {}

        impl crate::read_resume_policy::ReadResumePolicy for ReadResumePolicy {
            fn on_error(&self, query: &crate::read_resume_policy::ResumeQuery, error: google_cloud_gax::error::Error) -> crate::read_resume_policy::ResumeResult;
        }
    }

    mockall::mock! {
        #[derive(Debug)]
        pub Credentials {}

        impl google_cloud_auth::credentials::CredentialsProvider for Credentials {
            async fn headers(
                &self,
                extensions: http::Extensions,
            ) -> std::result::Result<
                google_cloud_auth::credentials::CacheableResource<http::HeaderMap>,
                google_cloud_gax::error::CredentialsError,
            >;
            async fn universe_domain(&self) -> Option<String>;
        }
    }

    #[test]
    fn enc_only_keeps_unreserved_ascii() {
        // Arrange
        let input: String = (0_u8..=0x7F).map(char::from).collect();
        let want: String = (0_u8..=0x7F)
            .map(|b| {
                if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                    char::from(b).to_string()
                } else {
                    format!("%{b:02X}")
                }
            })
            .collect();
        // Act
        let got = enc(&input);
        // Assert
        assert_eq!(got, want);
    }

    #[test]
    fn enc_non_ascii_as_utf8() {
        // Arrange
        let input = "test-\u{e9} \u{1F600}";
        // Act
        let got = enc(input);
        // Assert
        assert_eq!(got, "test-%C3%A9%20%F0%9F%98%80");
    }

    #[test_case("projects/_/buckets/my-bucket", "my-bucket")]
    #[test_case("projects/_/buckets/my.bucket_1~a", "my.bucket_1~a")]
    #[test_case("projects/_/buckets/a..b", "a..b")]
    #[test_case("projects/_/buckets/...", "...")]
    #[test_case("projects/_/buckets/a\\..\\b", "a%5C..%5Cb")]
    #[test_case("projects/_/buckets/a?b=c#d", "a%3Fb%3Dc%23d")]
    #[test_case("projects/_/buckets/%2e%2e", "%252e%252e")]
    #[test_case("projects/_/buckets/a%2Fb", "a%252Fb")]
    #[test_case("projects/_/buckets/bucket name", "bucket%20name")]
    #[test_case("projects/_/buckets/test-\u{e9}", "test-%C3%A9")]
    fn encoded_bucket_id_valid(bucket: &str, want: &str) -> anyhow::Result<()> {
        let got = encoded_bucket_id(bucket)?;
        assert_eq!(got, want);
        Ok(())
    }

    #[test_case("malformed"; "missing prefix")]
    #[test_case("projects/_/buckets/"; "empty bucket ID")]
    #[test_case("projects/_/buckets/."; "dot segment")]
    #[test_case("projects/_/buckets/.."; "dot-dot segment")]
    #[test_case("projects/_/buckets/a/b"; "slash in bucket ID")]
    #[test_case("projects/_/buckets/../other-bucket"; "dot-dot prefix with slash")]
    #[test_case("projects/_/buckets/a/"; "trailing slash")]
    fn encoded_bucket_id_invalid(bucket: &str) {
        let err = encoded_bucket_id(bucket).expect_err("malformed bucket name should error");
        assert!(err.is_binding(), "bucket={bucket}, err={err:?}");
    }

    #[test_case("my-object", "my-object"; "simple name")]
    #[test_case("/", "%2F"; "single slash")]
    #[test_case("./foo", ".%2Ffoo"; "dot slash prefix")]
    #[test_case("../foo", "..%2Ffoo"; "dot-dot slash prefix")]
    #[test_case("a/./b", "a%2F.%2Fb"; "inner dot segment")]
    #[test_case("a/../b", "a%2F..%2Fb"; "inner dot-dot segment")]
    #[test_case("a/.", "a%2F."; "trailing slash dot")]
    #[test_case("a/..", "a%2F.."; "trailing slash dot-dot")]
    #[test_case("...", "..."; "triple dot")]
    #[test_case(".hidden", ".hidden"; "leading dot")]
    #[test_case("a.", "a."; "trailing dot")]
    #[test_case("..a", "..a"; "leading double dot")]
    #[test_case("a..", "a.."; "trailing double dot")]
    #[test_case("a..b", "a..b"; "inner double dot")]
    #[test_case("%2e", "%252e"; "percent-encoded dot")]
    #[test_case(".%2e", ".%252e"; "dot and percent-encoded dot")]
    #[test_case("%2e%2e", "%252e%252e"; "percent-encoded double dot")]
    #[test_case(".\t.", ".%09."; "tab between dots")]
    #[test_case(".\n.", ".%0A."; "newline between dots")]
    #[test_case("..\r", "..%0D"; "double dot with cr")]
    fn encoded_object_name_valid(object: &str, want: &str) -> anyhow::Result<()> {
        let got = encoded_object_name(object)?;
        assert_eq!(got, want);
        Ok(())
    }

    #[test_case(""; "empty object name")]
    #[test_case("."; "dot segment")]
    #[test_case(".."; "dot-dot segment")]
    fn encoded_object_name_invalid(object: &str) {
        let err = encoded_object_name(object).expect_err("malformed object name should error");
        assert!(err.is_binding(), "object={object:?}, err={err:?}");
    }

    #[tokio::test]
    async fn malformed_bucket_sends_no_http_requests() -> anyhow::Result<()> {
        let server = httptest::Server::run();
        server.expect(
            httptest::Expectation::matching(httptest::matchers::any())
                .times(0)
                .respond_with(httptest::responders::status_code(200)),
        );
        let client = Storage::builder()
            .with_endpoint(format!("http://{}", server.addr()))
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let bucket = "projects/_/buckets/../other-bucket";

        let err = client
            .read_object(bucket, "object")
            .send()
            .await
            .expect_err("read_object with malformed bucket should fail locally");
        assert!(err.is_binding(), "{err:?}");

        let err = client
            .write_object(bucket, "object", "hello")
            .send_unbuffered()
            .await
            .expect_err("single-shot unbuffered upload with malformed bucket should fail locally");
        assert!(err.is_binding(), "{err:?}");

        let err = client
            .write_object(bucket, "object", "hello")
            .send_buffered()
            .await
            .expect_err("single-shot buffered upload with malformed bucket should fail locally");
        assert!(err.is_binding(), "{err:?}");

        let err = client
            .write_object(bucket, "object", "hello")
            .with_resumable_upload_threshold(0_usize)
            .send_unbuffered()
            .await
            .expect_err("resumable unbuffered upload with malformed bucket should fail locally");
        assert!(err.is_binding(), "{err:?}");

        let err = client
            .write_object(bucket, "object", "hello")
            .with_resumable_upload_threshold(0_usize)
            .send_buffered()
            .await
            .expect_err("resumable buffered upload with malformed bucket should fail locally");
        assert!(err.is_binding(), "{err:?}");

        Ok(())
    }

    #[tokio::test]
    async fn csek_header_debug_omits_key() -> anyhow::Result<()> {
        use crate::csek_test_helpers::{TEST_CSEK_KEY, assert_key_absent};

        // Arrange
        let key = crate::model_ext::KeyAes256::new(&TEST_CSEK_KEY)?;
        let params = Some(crate::model::CommonObjectRequestParams::from(key));
        let inner = test_inner_client(test_builder()).await;
        let builder = inner
            .client
            .http_builder(http::Method::GET, "/b/test/o/obj");

        // Act
        let builder = apply_customer_supplied_encryption_headers(builder, &params);
        let builder_compact = format!("{builder:?}");
        let builder_pretty = format!("{builder:#?}");
        let request = builder.build_for_tests().await?;
        let request_compact = format!("{request:?}");
        let request_pretty = format!("{request:#?}");

        // Assert
        let header = request
            .headers()
            .get("x-goog-encryption-key")
            .expect("x-goog-encryption-key header should be present");
        assert!(header.is_sensitive());
        assert_eq!(
            header.as_bytes(),
            BASE64_STANDARD.encode(TEST_CSEK_KEY).as_bytes()
        );
        for output in [
            builder_compact,
            builder_pretty,
            request_compact,
            request_pretty,
        ] {
            assert_key_absent(&output);
        }
        Ok(())
    }

    #[test]
    fn tracing_builder_default() {
        let builder = ClientBuilder::new();
        assert_eq!(builder.o11y.tracing, None);
        assert!(!builder.config.tracing);
    }

    #[test_case(true; "enabled")]
    #[test_case(false; "disabled")]
    fn tracing_builder_with_tracing_enabled(enabled: bool) {
        let builder = ClientBuilder::new().with_tracing_enabled(enabled);
        assert_eq!(builder.o11y.tracing, Some(enabled));
        assert!(!builder.config.tracing);
    }

    #[test]
    fn tracing_builder_last_call_wins() {
        let builder = ClientBuilder::new().with_tracing();
        assert_eq!(builder.o11y.tracing, Some(true));
        assert!(!builder.config.tracing);

        let builder = ClientBuilder::new()
            .with_tracing()
            .with_tracing_enabled(false);
        assert_eq!(builder.o11y.tracing, Some(false));
        assert!(!builder.config.tracing);

        let builder = ClientBuilder::new()
            .with_tracing_enabled(false)
            .with_tracing();
        assert_eq!(builder.o11y.tracing, Some(true));
        assert!(!builder.config.tracing);

        let builder = ClientBuilder::new()
            .with_tracing_enabled(true)
            .with_tracing_enabled(false);
        assert_eq!(builder.o11y.tracing, Some(false));
        assert!(!builder.config.tracing);
    }

    /// The builder calls in a test case, applied in order.
    #[derive(Clone, Copy, Debug)]
    enum TracingCall {
        WithTracing,
        Enabled(bool),
    }

    fn apply_tracing_calls(mut builder: ClientBuilder, calls: &[TracingCall]) -> ClientBuilder {
        for call in calls {
            builder = match call {
                TracingCall::WithTracing => builder.with_tracing(),
                TracingCall::Enabled(v) => builder.with_tracing_enabled(*v),
            };
        }
        builder
    }

    fn span_names(captured: &[CapturedSpan]) -> Vec<&str> {
        captured.iter().map(|s| s.name.as_str()).collect()
    }

    fn assert_transport_span(captured: &[CapturedSpan], span_name: &str, want: bool, case: &str) {
        let span = captured.iter().find(|s| s.name == span_name);
        if want {
            let span = span.unwrap_or_else(|| {
                panic!("case={case}, missing `{span_name}` span in capture: {captured:#?}")
            });
            assert_eq!(
                span.attributes.get("gcp.client.service"),
                Some(&AttributeValue::from("storage")),
                "case={case}, {span:?}"
            );
        } else {
            assert!(
                span.is_none(),
                "case={case}, unexpected `{span_name}` span: {captured:?}"
            );
        }
    }

    /// A tracing resolution test case:
    /// `(name, traces_env, logging_env, builder_calls, want_traced)`.
    #[derive(Clone, Copy)]
    struct TracingCase(
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
        &'static [TracingCall],
        bool,
    );

    #[tokio::test]
    async fn tracing_resolution_http() -> anyhow::Result<()> {
        use TracingCall::{Enabled, WithTracing};

        // Run sequentially against one mock server with one gRPC subchannel to
        // keep open file descriptors low when running the full test binary.
        let cases = [
            TracingCase("default", None, None, &[], false),
            TracingCase("with tracing", None, None, &[WithTracing], true),
            TracingCase("enabled true", None, None, &[Enabled(true)], true),
            TracingCase("enabled false", None, None, &[Enabled(false)], false),
            TracingCase(
                "with tracing then disabled",
                None,
                None,
                &[WithTracing, Enabled(false)],
                false,
            ),
            TracingCase(
                "disabled then with tracing",
                None,
                None,
                &[Enabled(false), WithTracing],
                true,
            ),
            TracingCase("logging true", None, Some("true"), &[], true),
            TracingCase(
                "logging true over builder",
                None,
                Some("true"),
                &[Enabled(false)],
                true,
            ),
            TracingCase(
                "logging false over builder",
                None,
                Some("false"),
                &[WithTracing],
                false,
            ),
            TracingCase("logging TRUE ignored", None, Some("TRUE"), &[], false),
            TracingCase(
                "logging FALSE ignored",
                None,
                Some("FALSE"),
                &[WithTracing],
                true,
            ),
            TracingCase(
                "logging invalid falls through",
                None,
                Some("invalid"),
                &[WithTracing],
                true,
            ),
            TracingCase(
                "traces true over logging false",
                Some("true"),
                Some("false"),
                &[],
                true,
            ),
            TracingCase(
                "traces false over logging and builder",
                Some("false"),
                Some("true"),
                &[WithTracing],
                false,
            ),
            TracingCase(
                "traces zero over builder",
                Some("0"),
                None,
                &[Enabled(true)],
                false,
            ),
            TracingCase(
                "traces one over builder",
                Some("1"),
                None,
                &[Enabled(false)],
                true,
            ),
            TracingCase(
                "traces empty falls through",
                Some(""),
                None,
                &[WithTracing],
                true,
            ),
            TracingCase(
                "traces invalid falls through",
                Some("invalid"),
                Some("false"),
                &[WithTracing],
                false,
            ),
        ];

        let guard = TestLayer::initialize();
        let mut server = Server::run();
        let endpoint = format!("http://{}", server.addr());

        for TracingCase(name, traces, logging, calls, want) in cases {
            server.expect(
                Expectation::matching(request::method_path(
                    "GET",
                    "/storage/v1/b/test-bucket/o/test-object",
                ))
                .times(1)
                .respond_with(status_code(404)),
            );

            let builder = Storage::builder()
                .with_endpoint(&endpoint)
                .with_credentials(Anonymous::new().build())
                .with_grpc_subchannel_count(1)
                .with_retry_policy(NeverRetry);
            let builder = apply_tracing_calls(builder, calls);
            let resolved = builder.o11y.resolve_with(tracing_env(traces, logging));
            assert_eq!(resolved.tracing, want, "case={name}, {resolved:?}");
            let client = Storage::new_with_resolved(builder, resolved).await?;

            let response = client
                .read_object("projects/_/buckets/test-bucket", "test-object")
                .send()
                .await;
            assert!(
                matches!(response, Err(ref e) if e.http_status_code() == Some(404)),
                "case={name}, {response:?}"
            );
            drop(client);
            server.verify_and_clear();

            let captured = TestLayer::capture(&guard);
            let names = span_names(&captured);
            // The `Storage` stub spans.
            assert_eq!(
                names.contains(&"client_request"),
                want,
                "case={name}, {names:?}"
            );
            assert_eq!(
                names.contains(&"read_object"),
                want,
                "case={name}, {names:?}"
            );
            // The HTTP transport span and its instrumentation.
            assert_transport_span(&captured, "http_request", want, name);
        }
        Ok(())
    }

    #[tokio::test]
    async fn tracing_resolution_grpc() -> anyhow::Result<()> {
        use TracingCall::{Enabled, WithTracing};

        let cases = [
            TracingCase("default", None, None, &[], false),
            TracingCase("with tracing", None, None, &[WithTracing], true),
            TracingCase(
                "with tracing then disabled",
                None,
                None,
                &[WithTracing, Enabled(false)],
                false,
            ),
            TracingCase("logging true", None, Some("true"), &[], true),
            TracingCase(
                "logging false over builder",
                None,
                Some("false"),
                &[WithTracing],
                false,
            ),
            TracingCase(
                "traces true over all",
                Some("true"),
                Some("false"),
                &[Enabled(false)],
                true,
            ),
            TracingCase(
                "traces false over all",
                Some("false"),
                Some("true"),
                &[WithTracing],
                false,
            ),
        ];

        let guard = TestLayer::initialize();
        let bidi_calls = Arc::new(AtomicUsize::new(0));
        let bidi_calls_mock = bidi_calls.clone();
        let mut mock = MockStorage::new();
        mock.expect_bidi_read_object().returning(move |_| {
            bidi_calls_mock.fetch_add(1, Ordering::SeqCst);
            Err(TonicStatus::not_found("not here"))
        });
        let (endpoint, server) = start("0.0.0.0:0", mock).await?;

        for TracingCase(name, traces, logging, calls, want) in cases {
            let builder = Storage::builder()
                .with_endpoint(&endpoint)
                .with_credentials(Anonymous::new().build())
                .with_grpc_subchannel_count(1)
                .with_retry_policy(NeverRetry);
            let builder = apply_tracing_calls(builder, calls);
            let resolved = builder.o11y.resolve_with(tracing_env(traces, logging));
            assert_eq!(resolved.tracing, want, "case={name}, {resolved:?}");
            let client = Storage::new_with_resolved(builder, resolved.clone()).await?;

            let response = client
                .open_object("projects/_/buckets/test-bucket", "test-object")
                .send()
                .await;
            assert!(
                matches!(
                    response,
                    Err(ref e) if e.status().is_some_and(|s| s.code == Code::NotFound)
                ),
                "case={name}, {response:?}"
            );
            drop(client);

            let captured = TestLayer::capture(&guard);
            let names = span_names(&captured);
            // The `Storage` stub spans.
            assert_eq!(
                names.contains(&"client_request"),
                want,
                "case={name}, {names:?}"
            );
            assert_eq!(
                names.contains(&"open_object"),
                want,
                "case={name}, {names:?}"
            );

            // The gRPC transport only creates `grpc.request` spans for unary
            // RPCs, so test it directly. A plaintext endpoint skips TLS root
            // loading, and the mock credentials fail before any network I/O.
            let builder = Storage::builder()
                .with_endpoint(&endpoint)
                .with_credentials(mock_credentials(None, true))
                .with_grpc_subchannel_count(1)
                .with_retry_policy(NeverRetry);
            let builder = apply_tracing_calls(builder, calls);
            let inner = StorageInner::from_parts_with_resolved(builder, &resolved).await?;
            execute_unary_grpc_expect_auth_error(&inner, &format!("case={name}, ")).await;
            drop(inner);

            let captured = TestLayer::capture(&guard);
            assert_transport_span(&captured, "grpc.request", want, name);
        }

        assert_eq!(bidi_calls.load(Ordering::SeqCst), cases.len());
        server.abort();
        let _ = server.await;
        Ok(())
    }

    #[test]
    fn build_future_is_send() {
        fn assert_send<T: Send>(_: &T) {}
        let future = Storage::builder()
            .with_credentials(Anonymous::new().build())
            .with_tracing_enabled(true)
            .build();
        assert_send(&future);
    }
}
