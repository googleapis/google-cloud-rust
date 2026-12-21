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

use crate::channel_pool::TransactionAffinity;
use crate::database_client::DatabaseClient;
use crate::error::internal_error;
use crate::from_row::FromRow;
use crate::google::spanner::v1::{self, PartialResultSet};
use crate::model::result_set_stats::RowCount;
use crate::model::{MultiplexedSessionPrecommitToken, ResultSetStats};
use crate::precommit::PrecommitTokenTracker;
use crate::read_only_transaction::{AbortedInfo, AbortedState, ReadContextTransactionSelector};
use crate::request_id_interceptor::update_request_id_attempt;
use crate::result_set_metadata::ResultSetMetadata;
use crate::retry_delay::extract_retry_delay_from_error;
use crate::retry_policy::SpannerRetryPolicy;
use crate::row::Row;
use crate::server_streaming::stream::PartialResultSetStream;
use crate::value::Value as RowValue;
use bytes::Bytes;
use gaxi::prost::FromProto;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
use google_cloud_gax::options::RequestOptions as GaxRequestOptions;
use google_cloud_gax::retry_policy::RetryPolicyExt;
use google_cloud_gax::retry_result::RetryResult;
use google_cloud_gax::retry_state::RetryState;
use http::HeaderMap;
use prost_types::Value;
use prost_types::value::Kind;
use std::collections::VecDeque;
use std::mem::take;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread::panicking;
use std::time::{Duration, Instant};
use std::vec;
use tokio::runtime::Handle;
use tokio::time::{sleep, timeout};

#[cfg(feature = "unstable-stream")]
use futures::Stream;

/// `ResultSet` contains the rows of a query result.
///
/// # Example
/// ```
/// # use google_cloud_spanner::result::ResultSet;
/// # use google_cloud_spanner::result::Row;
/// # async fn process_result_set(mut rs: ResultSet) -> Result<(), google_cloud_spanner::Error> {
/// while let Some(row) = rs.next().await {
///     let row: Row = row?;
///     // Process the row
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct ResultSet {
    inner: Box<ResultSetInner>,
}

#[derive(Debug)]
struct ResultSetInner {
    stream: Option<PartialResultSetStream>,
    // Complete values awaiting row assembly. Whenever `current_values` is `Some`, it and
    // every queued chunk in `pending_value_chunks` are non-empty; when `current_values` is
    // `None`, `pending_value_chunks` is empty.
    current_values: Option<vec::IntoIter<Value>>,
    pending_value_chunks: VecDeque<Vec<Value>>,
    partial_row: Vec<RowValue>,
    chunked_value: Option<Value>,
    seen_last: bool,
    local_metadata: Option<ResultSetMetadata>,
    stats: Option<ResultSetStats>,
    precommit_token_tracker: PrecommitTokenTracker,
    tokio_handle: Option<Handle>,

    // Fields for retries and buffering of a stream of PartialResultSets.
    client: DatabaseClient,
    operation: StreamOperation,
    last_resume_token: Bytes,
    partial_result_sets_buffer: VecDeque<PartialResultSet>,
    safe_to_retry: bool,
    max_buffered_partial_result_sets: usize,
    retry_count: usize,
    transaction_selector: Option<ReadContextTransactionSelector>,
    gax_options: GaxRequestOptions,
    method_name: &'static str,
    headers: HeaderMap,
    attempt_start_time: Instant,
    operation_start_time: Instant,
    attempt_recorded: bool,
    operation_recorded: bool,
    affinity: Option<Arc<TransactionAffinity>>,
    aborted_state: AbortedState,
}

#[derive(Debug, Clone)]
pub(crate) enum StreamOperation {
    Query(crate::model::ExecuteSqlRequest),
    Read(crate::model::ReadRequest),
}

pub(crate) struct ResultSetParams {
    pub transaction_selector: Option<ReadContextTransactionSelector>,
    pub precommit_token_tracker: PrecommitTokenTracker,
    pub client: DatabaseClient,
    pub operation: StreamOperation,
    pub gax_options: GaxRequestOptions,
    pub method_name: &'static str,
    pub affinity: Option<Arc<TransactionAffinity>>,
    pub aborted_state: AbortedState,
}

// The maximum number of PartialResultSets to buffer without a resume token.
// Spanner will normally include a resume token with each PartialResultSet.
// This maximum is therefore primarily for safety.
const MAX_BUFFERED_PARTIAL_RESULT_SETS: usize = 10;

// The default maximum number of attempts, including the initial attempt.
const DEFAULT_ATTEMPT_LIMIT: u32 = 10;

impl ResultSet {
    /// Creates a new result set asynchronously, waiting for the first chunk to arrive.
    pub(crate) async fn create(params: ResultSetParams) -> crate::Result<Self> {
        let mut inner = Box::new(ResultSetInner::new(params));
        if let Err(error) = inner.init_stream().await {
            inner.record_if_aborted(&error);
            inner.record_current_attempt(Some(&error));
            inner.record_operation_complete(Some(&error));
            return Err(error);
        }
        Ok(Self { inner })
    }
}

impl ResultSetInner {
    /// Creates a new result set inner state.
    fn new(params: ResultSetParams) -> Self {
        let ResultSetParams {
            transaction_selector,
            precommit_token_tracker,
            client,
            operation,
            gax_options,
            method_name,
            affinity,
            aborted_state,
        } = params;

        let gax_options = Self::apply_defaults(gax_options);
        let now = Instant::now();

        Self {
            stream: None,
            current_values: None,
            pending_value_chunks: VecDeque::new(),
            partial_row: Vec::new(),
            chunked_value: None,
            seen_last: false,
            local_metadata: None,
            stats: None,
            precommit_token_tracker,
            client,
            operation,
            last_resume_token: Bytes::new(),
            partial_result_sets_buffer: VecDeque::new(),
            safe_to_retry: true,
            max_buffered_partial_result_sets: MAX_BUFFERED_PARTIAL_RESULT_SETS,
            retry_count: 0,
            transaction_selector,
            gax_options,
            tokio_handle: Handle::try_current().ok(),
            method_name,
            headers: HeaderMap::new(),
            attempt_start_time: now,
            operation_start_time: now,
            attempt_recorded: false,
            operation_recorded: false,
            affinity,
            aborted_state,
        }
    }

    fn apply_defaults(mut gax_options: GaxRequestOptions) -> GaxRequestOptions {
        if gax_options.retry_policy().is_none() {
            gax_options.set_retry_policy(
                SpannerRetryPolicy::new().with_attempt_limit(DEFAULT_ATTEMPT_LIMIT),
            );
        }
        if gax_options.backoff_policy().is_none() {
            gax_options.set_backoff_policy(Self::default_backoff_policy());
        }
        gax_options
    }

    fn default_backoff_policy() -> Arc<dyn BackoffPolicy> {
        Arc::new(ExponentialBackoffBuilder::default().clamp())
    }

    fn record_if_aborted(&self, error: &crate::Error) {
        self.aborted_state.record(error, self.client.is_emulator());
    }

    fn aborted_info(&self) -> Option<&AbortedInfo> {
        self.aborted_state.aborted_info()
    }

    fn record_current_attempt(&mut self, error: Option<&crate::Error>) {
        if self.attempt_recorded {
            return;
        }
        self.attempt_recorded = true;
        let elapsed = self.attempt_start_time.elapsed();
        self.client
            .o11y()
            .record_attempt(self.method_name, elapsed, error, Some(&self.headers));
    }

    fn record_operation_complete(&mut self, error: Option<&crate::Error>) {
        if self.operation_recorded {
            return;
        }
        self.operation_recorded = true;
        let elapsed = self.operation_start_time.elapsed();
        self.client
            .o11y()
            .record_operation(self.method_name, elapsed, error);
    }

    fn record_error_and_return(&mut self, error: crate::Error) -> Option<crate::Result<Row>> {
        self.seen_last = true;
        self.stream = None;
        self.current_values = None;
        self.pending_value_chunks = VecDeque::new();
        self.partial_row = Vec::new();
        self.chunked_value = None;
        self.last_resume_token = Bytes::new();
        self.partial_result_sets_buffer = VecDeque::new();
        self.safe_to_retry = false;
        self.record_current_attempt(Some(&error));
        self.record_operation_complete(Some(&error));
        Some(Err(error))
    }

    async fn init_stream(&mut self) -> crate::Result<()> {
        if let Err(error) = self.restart_stream().await {
            // Box the cold error-recovery path so `init_stream` stays compact.
            Box::pin(self.handle_stream_error(error)).await?;
        }

        // We loop here because if an initial stream failure occurs and is retriable (e.g., UNAVAILABLE),
        // we restart the stream and retry fetching the initial chunk.
        loop {
            let stream_result = match &mut self.stream {
                Some(s) => s.next_message().await,
                None => {
                    let err = internal_error("Query stream ended without metadata or error");
                    self.record_current_attempt(Some(&err));
                    return Err(err);
                }
            };

            match stream_result {
                Some(Ok(partial_result_set)) => {
                    if let Err(e) = self.handle_partial_result_set(partial_result_set) {
                        self.record_if_aborted(&e);
                        if let Some(selector) = &self.transaction_selector {
                            selector.set_failed(&e, self.client.is_emulator());
                        }
                        return Err(e);
                    }
                    return Ok(());
                }
                Some(Err(e)) => {
                    Box::pin(self.handle_stream_error(e)).await?;
                }
                None => {
                    let err = internal_error("Query stream ended without metadata or error");
                    Box::pin(self.handle_stream_error(err)).await?;
                }
            }
        }
    }
}

impl ResultSet {
    /// Returns the metadata of the result set.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::result::ResultSet;
    /// # use google_cloud_spanner::result::Row;
    /// # async fn fetch_metadata(mut rs: ResultSet) -> Result<(), Box<dyn std::error::Error>> {
    /// let metadata = rs.metadata();
    /// for column in metadata.column_names() {
    ///     println!("Column name: {}", column);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn metadata(&self) -> &ResultSetMetadata {
        self.inner
            .local_metadata
            .as_ref()
            .expect("metadata is guaranteed on initialized ResultSet")
    }

    /// Returns the stats of the result set, if available.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::result::ResultSet;
    /// # use google_cloud_spanner::result::Row;
    /// # async fn process_stats(mut rs: ResultSet) -> Result<(), google_cloud_spanner::Error> {
    /// while let Some(row) = rs.next().await {
    ///     let row = row?;
    ///     // Process row
    /// }
    /// if let Some(stats) = rs.stats() {
    ///     println!("Query plan: {:?}", stats.query_plan);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Stats are only available after the results have been fully consumed
    /// and the query was run in PLAN or PROFILE mode.
    pub fn stats(&self) -> Option<&ResultSetStats> {
        self.inner.stats.as_ref()
    }

    /// Returns the number of rows modified by the DML statement, if available.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::client::DatabaseClient;
    /// # use google_cloud_spanner::result::ResultSet;
    /// # use google_cloud_spanner::statement::Statement;
    /// # async fn check_update_count(db_client: &DatabaseClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let runner = db_client.read_write_transaction().build();
    /// runner.run(async |tx| {
    ///     let stmt = Statement::builder("UPDATE Singers SET LastName = 'Simpson' WHERE SingerId = @id THEN RETURN SingerId, LastName")
    ///         .add_param("id", &123_i64)
    ///         .build();
    ///     let mut rs = tx.execute_query(stmt).await?;
    ///     while let Some(row) = rs.next().await.transpose()? {
    ///         // Process returned rows
    ///     }
    ///     if let Some(count) = rs.update_count() {
    ///         println!("Rows modified: {}", count);
    ///     }
    ///     Ok(())
    /// }).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Returns the number of rows modified when this [`ResultSet`] was produced from a
    /// DML statement with a `THEN RETURN` clause.
    pub fn update_count(&self) -> Option<i64> {
        self.inner.stats.as_ref().and_then(|s| {
            s.row_count.as_ref().map(|rc| match rc {
                RowCount::RowCountExact(c) => *c,
                RowCount::RowCountLowerBound(c) => *c,
            })
        })
    }

    /// Fetches the next row from the result set.
    ///
    /// # Example
    /// ```
    /// # use google_cloud_spanner::result::ResultSet;
    /// # use google_cloud_spanner::result::Row;
    /// # async fn fetch_next(mut rs: ResultSet) -> Result<(), google_cloud_spanner::Error> {
    /// if let Some(row) = rs.next().await.transpose()? {
    ///     // Process the row
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Returns `None` when all rows have been retrieved.
    pub async fn next(&mut self) -> Option<crate::Result<Row>> {
        let inner = &mut *self.inner;
        loop {
            if let Some(row) = inner.next_row() {
                return Some(Ok(row));
            }

            if inner.seen_last {
                if let Some(stream) = inner.stream.take() {
                    drain_stream(inner.tokio_handle.as_ref(), stream);
                }
                if let Err(error) = inner.validate_stream_termination() {
                    return inner.record_error_and_return(error);
                }
                inner.record_current_attempt(None);
                inner.record_operation_complete(None);
                return None;
            }

            if let Some(info) = inner.aborted_info() {
                return inner.record_error_and_return(info.to_error());
            }

            let Some(stream) = &mut inner.stream else {
                return None;
            };

            let stream_result = stream.next_message().await;

            let result = match stream_result {
                Some(Ok(partial_result_set)) => inner.handle_partial_result_set(partial_result_set),
                // Keep stream recovery state out of the future for each row.
                Some(Err(stream_error)) => Box::pin(inner.handle_stream_error(stream_error)).await,
                None => inner.handle_stream_end(),
            };

            if let Err(error) = result {
                return inner.record_error_and_return(error);
            }
        }
    }

    /// Fetches the next row from the result set and converts it into type `T`.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_spanner::result::ResultSet;
    /// # async fn fetch_next(mut result_set: ResultSet) -> Result<(), google_cloud_spanner::Error> {
    /// if let Some(record) = result_set.next_as::<(String, i64)>().await.transpose()? {
    ///     println!("Name: {}, Age: {}", record.0, record.1);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// Single-column scalar queries (such as `SELECT COUNT(*) FROM Users`) can be
    /// retrieved using a 1-tuple `(T,)`, for example `next_as::<(i64,)>()`.
    ///
    /// Returns `None` when all rows have been retrieved, or `Some(Err(..))` if fetching
    /// the row or converting it into `T` fails.
    pub async fn next_as<T: FromRow>(&mut self) -> Option<crate::Result<T>> {
        let row = self.next().await?;
        Some(row.and_then(T::from_row))
    }

    /// Converts the [`ResultSet`] into a [`Stream`].
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_spanner::result::ResultSet;
    /// # use futures::TryStreamExt;
    /// # async fn example(result_set: ResultSet) -> Result<(), google_cloud_spanner::Error> {
    /// let ids: Vec<String> = result_set
    ///     .into_stream()
    ///     .and_then(|row| async move { row.get("Id") })
    ///     .try_collect()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This consumes the [`ResultSet`] and returns a stream of rows.
    #[cfg(feature = "unstable-stream")]
    pub fn into_stream(self) -> impl Stream<Item = crate::Result<Row>> + Unpin {
        use futures::stream::unfold;
        Box::pin(unfold(self, |mut result_set| async move {
            result_set.next().await.map(|row| (row, result_set))
        }))
    }

    /// Converts the [`ResultSet`] into a [`Stream`] of typed records.
    ///
    /// # Example
    ///
    /// ```
    /// # use google_cloud_spanner::result::ResultSet;
    /// # use futures::TryStreamExt;
    /// # async fn example(result_set: ResultSet) -> Result<(), google_cloud_spanner::Error> {
    /// let records: Vec<(String, i64)> = result_set
    ///     .into_stream_as()
    ///     .try_collect()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This consumes the [`ResultSet`] and returns a stream of records converted via [`FromRow`].
    #[cfg(feature = "unstable-stream")]
    pub fn into_stream_as<T: FromRow>(self) -> impl Stream<Item = crate::Result<T>> + Unpin {
        use futures::stream::unfold;
        Box::pin(unfold(self, |mut result_set| async move {
            result_set
                .next_as()
                .await
                .map(|record| (record, result_set))
        }))
    }
}

impl ResultSetInner {
    fn handle_partial_result_set(
        &mut self,
        mut partial_result_set: PartialResultSet,
    ) -> crate::Result<()> {
        // `FromProto::cnv` for `MultiplexedSessionPrecommitToken` is infallible
        // (it only converts `Vec<u8>` to `Bytes` and copies `seq_num`), so `.ok()`
        // never discards an error.
        self.precommit_token_tracker.update(
            partial_result_set
                .precommit_token
                .take()
                .and_then(|token| FromProto::<MultiplexedSessionPrecommitToken>::cnv(token).ok()),
        );

        if partial_result_set.last {
            self.seen_last = true;
        }

        self.client
            .observe_proto_cache_update(&mut partial_result_set.cache_update);

        match (
            self.local_metadata.as_ref(),
            partial_result_set.metadata.take(),
        ) {
            (Some(_), None) => {}
            (None, None) => {
                return Err(internal_error(
                    "First PartialResultSet did not contain metadata",
                ));
            }
            (Some(_), Some(m))
                if self.last_resume_token.is_empty()
                    && self.safe_to_retry
                    && self.partial_result_sets_buffer.is_empty() =>
            {
                self.handle_metadata(m)?;
            }
            (Some(_), Some(_)) => {
                return Err(internal_error("Additional metadata after first result set"));
            }
            (None, Some(m)) => {
                self.handle_metadata(m)?;
            }
        }

        // Keep track of the last resume_token that we see to be able to resume the stream
        // in case of a transient error. Most PartialResultSets will have a resume token,
        // but the API contract is not explicitly guaranteeing that each of them will have
        // one.
        let has_resume_token = !partial_result_set.resume_token.is_empty();
        if has_resume_token {
            self.last_resume_token = take(&mut partial_result_set.resume_token);
            self.safe_to_retry = true;
        }
        if has_resume_token || self.seen_last {
            self.flush_buffer()?;
            return self.process_partial_result_set(partial_result_set);
        }

        // The PartialResultSet did not have a resume_token. Buffer the result
        // and continue with the next PartialResultSet, unless the buffer is full.
        if self.partial_result_sets_buffer.len() >= self.max_buffered_partial_result_sets {
            // Mark this stream as 'unsafe to retry', meaning that any transient error
            // that we see will not be retried. We will instead propagate the error.
            self.safe_to_retry = false;
            if let Some(oldest) = self.partial_result_sets_buffer.pop_front() {
                self.process_partial_result_set(oldest)?;
            }
        }
        self.partial_result_sets_buffer
            .push_back(partial_result_set);

        Ok(())
    }

    fn handle_metadata(&mut self, mut m: v1::ResultSetMetadata) -> crate::Result<()> {
        let transaction = m.transaction.take();
        let meta = ResultSetMetadata::new(m);
        if let Some(selector) = &self.transaction_selector {
            if let Some(transaction) = transaction.filter(|t| !t.id.is_empty()) {
                selector.update(
                    transaction.id,
                    transaction
                        .read_timestamp
                        .and_then(|t| wkt::Timestamp::new(t.seconds, t.nanos).ok()),
                )?;
            } else if selector.is_lazy() && !selector.is_started() {
                return Err(internal_error(
                    "Spanner failed to return a transaction ID for a query that included a BeginTransaction option",
                ));
            }
        }
        self.local_metadata = Some(meta);
        Ok(())
    }
    async fn handle_stream_error(&mut self, e: crate::Error) -> crate::Result<()> {
        self.record_if_aborted(&e);
        // Record the failure of the current attempt before checking retries and restarting the stream.
        // `record_current_attempt` ensures that only one attempt metric is recorded per attempt cycle.
        self.record_current_attempt(Some(&e));
        let mut e = e;
        if self.safe_to_retry {
            // Repeatedly attempt to restart the stream as long as the retry policy allows.
            // If `restart_stream()` itself encounters a transient failure, `e` is updated
            // with the new error and the loop repeats, passing it through `check_retry` and
            // applying backoff for each subsequent attempt.
            loop {
                let retry_delay = extract_retry_delay_from_error(&e);
                match self.check_retry(e) {
                    Ok(()) => {
                        self.retry_count += 1;
                        // Clear the buffer and restart the stream using the last
                        // resume_token that we have seen.
                        self.partial_result_sets_buffer.clear();

                        // Apply backoff delay: prefer server-recommended retry delay if present,
                        // otherwise use configured backoff policy.
                        let delay = retry_delay.or_else(|| {
                            self.gax_options.backoff_policy().as_ref().map(|policy| {
                                let state = RetryState::new(self.safe_to_retry)
                                    .set_attempt_count(self.retry_count as u32);
                                policy.on_failure(&state)
                            })
                        });
                        if let Some(delay) = delay {
                            sleep(delay).await;
                        }

                        match self.restart_stream().await {
                            Ok(()) => return Ok(()),
                            Err(restart_err) => {
                                self.record_if_aborted(&restart_err);
                                e = restart_err;
                            }
                        }
                    }
                    Err(err) => {
                        e = err;
                        break;
                    }
                }
            }
        }

        // If this stream included an inlined BeginTransaction option and has not
        // yet returned a transaction ID, mark the transaction as failed on the selector
        // and wake any waiting concurrent operations.
        if let Some(selector) = self.transaction_selector.as_ref() {
            selector.set_failed(&e, self.client.is_emulator());
        }

        Err(e)
    }

    fn handle_stream_end(&mut self) -> crate::Result<()> {
        self.stream.take();
        self.seen_last = true;
        self.flush_buffer()
    }

    fn validate_stream_termination(&self) -> crate::Result<()> {
        if self.chunked_value.is_some() {
            return Err(internal_error("Stream ended with chunked_value=true"));
        }
        if !self.partial_row.is_empty() {
            return Err(internal_error("Stream ended before row is complete"));
        }
        Ok(())
    }

    fn flush_buffer(&mut self) -> crate::Result<()> {
        while let Some(partial_result_set) = self.partial_result_sets_buffer.pop_front() {
            self.process_partial_result_set(partial_result_set)?;
        }
        Ok(())
    }

    fn push_value_chunk(&mut self, values: Vec<Value>) {
        if values.is_empty() {
            return;
        }
        if self.current_values.is_none() {
            self.current_values = Some(values.into_iter());
            return;
        }
        self.pending_value_chunks.push_back(values);
    }

    fn next_row(&mut self) -> Option<Row> {
        self.current_values.as_ref()?;
        let metadata = self
            .local_metadata
            .as_ref()
            .expect("metadata is guaranteed on initialized ResultSet");
        let column_count = metadata.column_types().len();
        if self.partial_row.is_empty() {
            self.partial_row.reserve_exact(column_count);
        }

        while self.partial_row.len() < column_count
            && let Some(current_values) = self.current_values.as_mut()
        {
            let needed = column_count - self.partial_row.len();
            self.partial_row
                .extend(current_values.by_ref().take(needed).map(RowValue));
            if current_values.as_slice().is_empty() {
                self.current_values = self.pending_value_chunks.pop_front().map(Vec::into_iter);
            }
        }

        if self.partial_row.len() < column_count {
            return None;
        }
        Some(Row {
            values: take(&mut self.partial_row),
            metadata: metadata.clone(),
        })
    }

    fn process_partial_result_set(
        &mut self,
        partial_result_set: PartialResultSet,
    ) -> crate::Result<()> {
        let PartialResultSet {
            stats,
            mut values,
            chunked_value,
            ..
        } = partial_result_set;

        match (&self.stats, stats) {
            (Some(_), Some(_)) => {
                return Err(internal_error("Additional stats received after first"));
            }
            (None, Some(s)) => {
                let converted_stats = FromProto::<ResultSetStats>::cnv(s)
                    .map_err(|e| internal_error(format!("failed to convert stats: {}", e)))?;
                self.stats = Some(converted_stats);
            }
            _ => {}
        }

        let Some(first_slot) = values.first_mut() else {
            return Ok(());
        };
        let metadata = self
            .local_metadata
            .as_ref()
            .expect("metadata is guaranteed on initialized ResultSet");
        if metadata.column_types().is_empty() {
            return Err(internal_error(
                "PartialResultSet contained values but no column metadata was provided",
            ));
        }

        if let Some(mut pending) = self.chunked_value.take() {
            merge_values(&mut pending, take(first_slot))?;
            *first_slot = pending;
        }

        if chunked_value {
            self.chunked_value = values.pop();
        }

        self.push_value_chunk(values);
        Ok(())
    }

    async fn restart_stream(&mut self) -> crate::Result<()> {
        if let Some(info) = self.aborted_info() {
            return Err(info.to_error());
        }
        // Get the latest transaction selector for this transaction without dropping
        // in-progress starting state or waking parked followers prematurely.
        let transaction_selector = if let Some(s) = &self.transaction_selector {
            Some(s.selector_for_restart()?)
        } else {
            None
        };

        // When retrying a streaming SQL/read RPC after a transient failure, we manually increment
        // the attempt number suffix on the existing `x-goog-spanner-request-id` header in `RequestOptions`.
        // When `gaxi` invokes `SpannerRequestIdInterceptor` with attempt 1 for the retried stream,
        // the interceptor returns early without modifying the header, preserving our bumped attempt number.
        if self.retry_count > 0 {
            update_request_id_attempt(&mut self.gax_options, (self.retry_count + 1) as u32);
        }

        self.attempt_start_time = Instant::now();
        self.attempt_recorded = false;
        self.headers.clear();

        let affinity_target = self.affinity.as_deref();

        if let Some(selector) = transaction_selector {
            match &mut self.operation {
                StreamOperation::Query(req) => req.transaction = Some(selector),
                StreamOperation::Read(req) => req.transaction = Some(selector),
            }
        }

        let stream_result = match &mut self.operation {
            StreamOperation::Query(req) => {
                req.resume_token = self.last_resume_token.clone();
                let builder = self.client.execute_streaming_sql(
                    req.clone(),
                    take(&mut self.gax_options),
                    affinity_target,
                );
                self.gax_options = builder.options().clone();
                builder.send().await
            }
            StreamOperation::Read(req) => {
                req.resume_token = self.last_resume_token.clone();
                let builder = self.client.streaming_read(
                    req.clone(),
                    take(&mut self.gax_options),
                    affinity_target,
                );
                self.gax_options = builder.options().clone();
                builder.send().await
            }
        };
        let mut stream = match stream_result {
            Ok(s) => s,
            Err(e) => {
                self.record_current_attempt(Some(&e));
                return Err(e);
            }
        };
        self.headers = stream.take_headers();
        self.stream = Some(stream);
        Ok(())
    }

    fn check_retry(&self, e: crate::Error) -> Result<(), crate::Error> {
        if let Some(policy) = self.gax_options.retry_policy() {
            // Initial attempt plus number of retries.
            let attempt_count = 1 + self.retry_count as u32;
            let state = RetryState::new(self.safe_to_retry).set_attempt_count(attempt_count);

            match policy.on_error(&state, e) {
                RetryResult::Continue(_) => return Ok(()),
                RetryResult::Permanent(err) | RetryResult::Exhausted(err) => return Err(err),
            }
        }
        Err(e)
    }
}

impl Drop for ResultSetInner {
    fn drop(&mut self) {
        if !self.attempt_recorded {
            self.record_current_attempt(None);
        }
        if !self.operation_recorded {
            self.record_operation_complete(None);
        }

        // If the query stream has finished sending all chunks (seen_last is true), but
        // the client hasn't read the trailers/EOF yet, dropping the stream receiver
        // would cause tonic to send an HTTP/2 RST_STREAM.
        // If an application often executes a query that it knows only returns one or a
        // few rows, and the application stops reading after that many rows, then these
        // stream resets could trigger GFE/frontend security protection (too_many_internal_resets).
        // To prevent this, drain an already-buffered EOF right away and otherwise
        // finish draining the remaining trailers asynchronously in a background task.
        // Note: We only do this if seen_last is true, to prevent a background task from potentially
        // iterating through a large number of partial results.
        if self.seen_last
            && let Some(stream) = self.stream.take()
        {
            drain_stream(self.tokio_handle.as_ref(), stream);
        }
    }
}

// Try one non-blocking poll with a no-op waker so we skip spawning a task,
// reading the clock, and building a `Timeout` when trailers are already here.
// Dropping the future on `Poll::Pending` relies on `next_message` keeping all
// partial stream state on `stream` itself. Skip the inline poll while unwinding
// so polling, locks, and guard callbacks stay off the unwinding thread whenever
// `handle` is live to take ownership. Otherwise (including an unexpected message
// after `last`), finish draining on `handle` so we don't block the caller or
// send an HTTP/2 RST_STREAM.
fn drain_stream(handle: Option<&Handle>, mut stream: PartialResultSetStream) {
    if !panicking() {
        let mut context = Context::from_waker(Waker::noop());
        let drained = matches!(
            pin!(stream.next_message()).poll(&mut context),
            Poll::Ready(None | Some(Err(_)))
        );
        if drained {
            return;
        }
    }
    if let Some(handle) = handle {
        drain_stream_in_background(handle, stream);
    }
}

#[inline(never)]
fn drain_stream_in_background(handle: &Handle, mut stream: PartialResultSetStream) {
    handle.spawn(async move {
        let _ = timeout(Duration::from_secs(5), async move {
            while let Some(Ok(_)) = stream.next_message().await {}
        })
        .await;
    });
}

/// Merges two values from successive `PartialResultSet`s into a single value.
///
/// Cloud Spanner can return a single logical row or column value split across multiple
/// `PartialResultSet` messages. This occurs when a value (especially large strings or
/// arrays) exceeds the message size limits of the underlying stream. In these cases,
/// the `chunked_value` flag is set on the first `PartialResultSet`, indicating that the
/// final value in the message's `values` array is incomplete and must be combined with
/// the first value in the `values` array of the subsequent `PartialResultSet`.
///
/// This function handles the concatenation of split `StringValue` and `ListValue` types.
fn merge_values(target: &mut Value, source: Value) -> crate::Result<()> {
    match (&mut target.kind, source.kind) {
        (Some(Kind::StringValue(target_string)), Some(Kind::StringValue(source_string))) => {
            target_string.push_str(&source_string);
            Ok(())
        }
        (Some(Kind::ListValue(target_list)), Some(Kind::ListValue(source_list))) => {
            if source_list.values.is_empty() {
                return Ok(());
            }
            if target_list.values.is_empty() {
                target_list.values = source_list.values;
                return Ok(());
            }

            let mut source_iterator = source_list.values.into_iter();
            if let Some(source_first) = source_iterator.next() {
                let target_last = target_list
                    .values
                    .last_mut()
                    .expect("target_list.values is non-empty");
                match (&target_last.kind, &source_first.kind) {
                    (Some(Kind::StringValue(_)), Some(Kind::StringValue(_)))
                    | (Some(Kind::ListValue(_)), Some(Kind::ListValue(_))) => {
                        merge_values(target_last, source_first)?;
                    }
                    _ => {
                        target_list.values.push(source_first);
                    }
                }
            }
            target_list.values.extend(source_iterator);
            Ok(())
        }
        // This is not expected to happen and indicates that Spanner returned data that
        // violates the contract. In this case we return a service error with error code
        // Internal.
        _ => Err(internal_error(
            "Incompatible types for merging chunked values",
        )),
    }
}

#[cfg(test)]
impl ResultSet {
    /// Returns a reference to the transaction affinity handle attached to this result set, if set.
    pub(crate) fn affinity(&self) -> Option<&TransactionAffinity> {
        self.inner.affinity.as_deref()
    }

    pub(crate) fn set_max_buffered_partial_result_sets(&mut self, limit: usize) {
        self.inner.max_buffered_partial_result_sets = limit;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::Error;
    use crate::client::Spanner;
    use crate::key::KeySet;
    #[cfg(feature = "builtin-metrics")]
    use crate::observability::metrics::{Observability, SpannerMetrics};
    use crate::read::ReadRequest;
    use crate::row::RowError;
    use crate::server_streaming::stream::{
        DynamicStream, SpannerServerStream, StreamGuard, StreamLifetimeGuard, StreamSource,
    };
    use crate::statement::Statement;
    use crate::transaction::BeginTransactionOption;
    use crate::transaction_retry_policy::is_aborted;
    use gaxi::grpc::tonic::{Code as GrpcCode, MetadataMap, Response, Status};
    use google_cloud_auth::credentials::anonymous::Builder as Anonymous;
    use google_cloud_gax::backoff_policy::BackoffPolicy;
    use google_cloud_gax::error::rpc::{Code as GaxCode, Status as GaxStatus};
    use google_cloud_gax::retry_policy::{Aip194Strict, RetryPolicyExt};
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_test_macros::tokio_test_no_panics;
    use http::HeaderValue;
    use mockall::Sequence;
    #[cfg(feature = "builtin-metrics")]
    use opentelemetry::KeyValue;
    #[cfg(feature = "builtin-metrics")]
    use opentelemetry::metrics::MeterProvider;
    #[cfg(feature = "builtin-metrics")]
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    #[cfg(feature = "builtin-metrics")]
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
    use prost_types::value::Kind;
    use serde::Deserialize;
    use serde_json::Value as JsonValue;
    use spanner_grpc_mock::MockSpanner;
    use spanner_grpc_mock::google::spanner::v1 as spanner_v1;
    use spanner_grpc_mock::google::spanner::v1::struct_type::Field;
    use spanner_grpc_mock::google::spanner::v1::{
        MultiplexedSessionPrecommitToken, PartialResultSet, ResultSetMetadata, Session, StructType,
    };
    use spanner_grpc_mock::start;
    use spanner_v1::result_set_stats::RowCount;
    use std::fmt::Debug;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use test_case::test_case;
    use tokio::runtime::{Builder as RuntimeBuilder, Runtime};
    use tokio::sync::{Notify, mpsc, oneshot};
    use tokio::task::{spawn_blocking, yield_now};

    mockall::mock! {
        #[derive(Debug)]
        BackoffPolicy {}
        impl BackoffPolicy for BackoffPolicy {
            fn on_failure(&self, state: &RetryState) -> Duration;
        }
    }

    pub(crate) fn string_val(s: &str) -> Value {
        Value {
            kind: Some(prost_types::value::Kind::StringValue(s.to_string())),
        }
    }

    fn list_val(vals: Vec<Value>) -> Value {
        Value {
            kind: Some(prost_types::value::Kind::ListValue(
                prost_types::ListValue { values: vals },
            )),
        }
    }

    fn metadata(cols: usize) -> Option<ResultSetMetadata> {
        let mut fields = vec![];
        for i in 0..cols {
            fields.push(Field {
                name: format!("col{}", i),
                r#type: None,
            });
        }
        Some(ResultSetMetadata {
            row_type: Some(StructType { fields }),
            transaction: None,
            undeclared_parameters: None,
        })
    }

    fn string_metadata(columns: usize) -> Option<ResultSetMetadata> {
        let mut fields = Vec::with_capacity(columns);
        for index in 0..columns {
            fields.push(Field {
                name: format!("col{index}"),
                r#type: Some(spanner_v1::Type {
                    code: spanner_v1::TypeCode::String as i32,
                    array_element_type: None,
                    struct_type: None,
                    type_annotation: 0,
                    proto_type_fqn: String::new(),
                }),
            });
        }
        Some(ResultSetMetadata {
            row_type: Some(StructType { fields }),
            transaction: None,
            undeclared_parameters: None,
        })
    }

    pub(crate) fn adapt<I, T>(items: I) -> tokio::sync::mpsc::Receiver<T>
    where
        I: IntoIterator<Item = T>,
        I::IntoIter: ExactSizeIterator,
    {
        let items = items.into_iter();
        let (tx, rx) = tokio::sync::mpsc::channel(items.len().max(1));
        for i in items {
            tx.try_send(i)
                .expect("can't fail, we allocated enough capacity.");
        }
        rx
    }

    async fn run_mock_query(results: Vec<PartialResultSet>) -> ResultSet {
        run_mock_query_fallible(results)
            .await
            .expect("mock query should succeed")
    }

    async fn run_mock_query_fallible(results: Vec<PartialResultSet>) -> crate::Result<ResultSet> {
        let mut mock = MockSpanner::new();
        let rx = adapt(results.into_iter().map(Ok));
        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock)
            .await
            .expect("Failed to start mock server");

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        tx.execute_query("SELECT 1").await
    }

    #[test]
    fn auto_traits() {
        static_assertions::assert_impl_all!(ResultSet: Debug, Send, Sync);
    }

    #[test]
    fn next_future_size() {
        fn future_size<F>(_: fn(&'static mut ResultSet) -> F) -> usize {
            size_of::<F>()
        }

        let size = future_size(ResultSet::next);
        assert!(size < 1024, "ResultSet::next() future is {size} bytes");
    }

    #[test]
    fn result_set_is_pointer_sized() {
        assert_eq!(
            std::mem::size_of::<ResultSet>(),
            std::mem::size_of::<usize>(),
            "ResultSet should stay a single Box pointer"
        );
    }

    #[tokio_test_no_panics]
    async fn result_set_next_as() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: string_metadata(2),
                values: vec![string_val("alice"), string_val("30")],
                last: false,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("bob"), string_val("25")],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let first = result_set
            .next_as::<(String, String)>()
            .await
            .expect("first record must be present")?;
        assert_eq!(
            first,
            ("alice".to_string(), "30".to_string()),
            "first record must match expected tuple"
        );

        let second = result_set
            .next_as::<(String, String)>()
            .await
            .expect("second record must be present")?;
        assert_eq!(
            second,
            ("bob".to_string(), "25".to_string()),
            "second record must match expected tuple"
        );

        let done = result_set.next_as::<(String, String)>().await;
        assert!(
            done.is_none(),
            "next_as must return None after all rows are consumed"
        );

        Ok(())
    }

    #[cfg(feature = "unstable-stream")]
    #[tokio_test_no_panics]
    async fn result_set_into_stream_as() -> anyhow::Result<()> {
        use futures::TryStreamExt;

        let result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: string_metadata(2),
                values: vec![string_val("alice"), string_val("30")],
                last: false,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("bob"), string_val("25")],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let records: Vec<(String, String)> = result_set.into_stream_as().try_collect().await?;
        assert_eq!(
            records,
            vec![
                ("alice".to_string(), "30".to_string()),
                ("bob".to_string(), "25".to_string()),
            ],
            "into_stream_as must collect all records into vector"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_next_as_conversion_error() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: string_metadata(2),
            values: vec![string_val("not-an-int"), string_val("alice")],
            last: true,
            ..Default::default()
        }])
        .await;

        let result = result_set.next_as::<(i64, String)>().await;
        assert!(
            result.is_some(),
            "next_as must return Some when a row is received"
        );
        let error = result
            .expect("must be Some")
            .expect_err("next_as must return Err when row deserialization fails");
        let row_error = RowError::extract(&error).expect("error chain must contain a RowError");
        match row_error {
            RowError::TypeConversion { column, .. } => {
                assert_eq!(column, "col0", "expected conversion error on column 'col0'");
            }
            other => panic!("expected RowError::TypeConversion, got: {other:?}"),
        }

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_zero_rows() {
        let mut rs = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![],
            chunked_value: false,
            resume_token: vec![],
            stats: None,
            precommit_token: None,
            last: true,
            cache_update: None,
        }])
        .await;

        let next = rs.next().await;
        assert!(next.is_none());
    }

    #[tokio_test_no_panics]
    async fn test_result_set_metadata() -> anyhow::Result<()> {
        let mut rs = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: true,
            ..Default::default()
        }])
        .await;

        // Called before next() -> metadata is immediately available.
        let meta = rs.metadata();
        assert_eq!(
            meta.column_names(),
            &["col0".to_string(), "col1".to_string()]
        );

        // Advance
        let _next = rs.next().await.expect("Expected a row")?;

        // Called after next() -> returns metadata
        let meta = rs.metadata();
        assert_eq!(
            meta.column_names(),
            &["col0".to_string(), "col1".to_string()]
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_metadata_remains_available_after_stream_error() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let chunk1 = PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: false,
            resume_token: b"token1".to_vec(),
            ..Default::default()
        };
        let responses = vec![
            Ok(chunk1),
            Err(Status::new(
                GrpcCode::Internal,
                "simulated unrecoverable stream error",
            )),
        ];
        let rx = adapt(responses.into_iter());
        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut rs = tx.execute_query("SELECT 1").await?;

        // Metadata is immediately available before iterating rows.
        let meta_before = rs.metadata();
        assert_eq!(
            meta_before.column_names(),
            &["col0".to_string(), "col1".to_string()]
        );

        // Consume first row.
        let row1 = rs.next().await.expect("first row should be available")?;
        assert_eq!(row1.raw_values().len(), 2);

        // Second row encounters unrecoverable stream error.
        let err = rs.next().await.expect("stream error should yield item");
        assert!(err.is_err(), "expected stream error");

        // Metadata remains intact and accessible without panic.
        let meta_after = rs.metadata();
        assert_eq!(
            meta_after.column_names(),
            &["col0".to_string(), "col1".to_string()]
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_handle_partial_result_set_error() -> anyhow::Result<()> {
        let res = run_mock_query_fallible(vec![PartialResultSet {
            values: vec![string_val("row1")],
            ..Default::default()
        }])
        .await;

        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("First PartialResultSet did not contain metadata"),
            "Expected error to contain 'First PartialResultSet did not contain metadata', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_handle_partial_result_set_error_immediate() -> anyhow::Result<()> {
        let res = run_mock_query_fallible(vec![
            PartialResultSet {
                values: vec![string_val("row1")],
                ..Default::default()
            },
            PartialResultSet {
                resume_token: b"token".to_vec(),
                ..Default::default()
            },
        ])
        .await;

        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("First PartialResultSet did not contain metadata"),
            "Expected error to contain 'First PartialResultSet did not contain metadata', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_stream_ended_with_chunked_value() -> anyhow::Result<()> {
        let mut rs = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a")],
            chunked_value: true,
            ..Default::default()
        }])
        .await;

        let res = rs.next().await;
        assert!(res.is_some(), "Expected an error but got None");
        let res = res.expect("Expected some response but got None");
        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("Stream ended with chunked_value=true"),
            "Expected error to contain 'Stream ended with chunked_value=true', but got '{}'",
            err_str
        );

        Ok(())
    }

    async fn assert_stream_error(result_set: &mut ResultSet, expected_substring: &str) {
        let response = result_set
            .next()
            .await
            .expect("Expected next() to return Some(Err(..)) but got None");
        let error = response.expect_err("Expected next() to return Err but got Ok(Row)");
        let error_string = error.to_string();
        assert!(
            error_string.contains(expected_substring),
            "Expected error to contain '{expected_substring}', but got: '{error_string}'"
        );
        assert!(
            result_set.next().await.is_none(),
            "Stream should be fused and return None after error on first check"
        );
        assert!(
            result_set.next().await.is_none(),
            "Stream should remain fused and return None after error on repeated check"
        );
    }

    async fn assert_next_row_values(
        result_set: &mut ResultSet,
        first_column_value: &str,
        second_column_value: &str,
    ) -> anyhow::Result<()> {
        let row = result_set
            .next()
            .await
            .expect("Expected next row to be Some")?;
        assert_eq!(
            row.raw_values()[0].0,
            string_val(first_column_value),
            "Expected column 0 to match {first_column_value}"
        );
        assert_eq!(
            row.raw_values()[1].0,
            string_val(second_column_value),
            "Expected column 1 to match {second_column_value}"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn single_chunk_with_exact_column_count_and_chunked_value_errors() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("partial_val2")],
            chunked_value: true,
            last: true,
            resume_token: b"token".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn error_resets_all_internal_buffers_and_flags() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a")],
            chunked_value: true,
            last: true,
            resume_token: b"token".to_vec(),
            ..Default::default()
        }])
        .await;

        let response = result_set.next().await.expect("Expected Some(Err(..))");
        assert!(response.is_err(), "Expected error response");

        assert!(
            result_set.inner.seen_last,
            "seen_last must be true after terminal error"
        );
        assert!(
            result_set.inner.stream.is_none(),
            "stream must be dropped after terminal error"
        );
        assert!(
            result_set.inner.current_values.is_none(),
            "current_values must be none"
        );
        assert!(
            result_set.inner.pending_value_chunks.is_empty(),
            "pending_value_chunks must be empty"
        );
        assert!(
            result_set.inner.partial_row.is_empty(),
            "partial_row must be empty"
        );
        assert!(
            result_set.inner.chunked_value.is_none(),
            "chunked_value must be none"
        );
        assert!(
            result_set.inner.partial_result_sets_buffer.is_empty(),
            "partial_result_sets_buffer must be empty"
        );
        assert!(
            result_set.inner.last_resume_token.is_empty(),
            "last_resume_token must be empty"
        );
        assert!(
            !result_set.inner.safe_to_retry,
            "safe_to_retry must be false"
        );
        assert!(
            result_set.next().await.is_none(),
            "Stream must remain fused on first poll"
        );
        assert!(
            result_set.next().await.is_none(),
            "Stream must remain fused on repeated poll"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn stream_ended_with_chunked_value_and_resume_token() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a")],
            chunked_value: true,
            last: true,
            resume_token: b"token-with-chunked".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn stream_ended_with_incomplete_row_on_last_flag() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a")],
            last: true,
            resume_token: b"token-with-partial".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn stream_ended_with_incomplete_row_on_transport_eof() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a")],
            last: false,
            resume_token: b"token-with-partial".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn stream_ended_with_chunked_value_on_transport_eof() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a")],
            chunked_value: true,
            last: false,
            resume_token: b"token-with-chunked".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn complete_rows_yielded_before_stream_ended_with_incomplete_row() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("val2"), string_val("val3")],
            last: true,
            resume_token: b"token".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn complete_rows_yielded_before_transport_eof_with_incomplete_row() -> anyhow::Result<()>
    {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("val2"), string_val("val3")],
            last: false,
            resume_token: b"token".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn complete_rows_yielded_before_stream_ended_with_chunked_value() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("val2"), string_val("val3")],
            chunked_value: true,
            last: true,
            resume_token: b"token".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn complete_rows_yielded_before_transport_eof_with_chunked_value() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("val2"), string_val("val3")],
            chunked_value: true,
            last: false,
            resume_token: b"token".to_vec(),
            ..Default::default()
        }])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_value_followed_by_empty_last_chunk_errors() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("id1"), string_val("partial_val")],
                chunked_value: true,
                resume_token: b"token-1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![],
                last: true,
                resume_token: b"token-2".to_vec(),
                ..Default::default()
            },
        ])
        .await;

        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn incomplete_row_followed_by_empty_last_chunk_errors() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("id1")],
                resume_token: b"token-1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![],
                last: true,
                resume_token: b"token-2".to_vec(),
                ..Default::default()
            },
        ])
        .await;

        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn unresumable_buffered_chunk_ending_in_error_flushed_on_eof() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1")],
            last: false,
            resume_token: vec![],
            ..Default::default()
        }])
        .await;

        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn unresumable_buffered_chunk_with_complete_rows_before_incomplete_row_on_transport_eof()
    -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("val2"), string_val("val3")],
            last: false,
            resume_token: vec![],
            ..Default::default()
        }])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn unresumable_buffered_chunk_with_complete_rows_before_chunked_value_on_transport_eof()
    -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("val1"), string_val("val2"), string_val("val3")],
            chunked_value: true,
            last: false,
            resume_token: vec![],
            ..Default::default()
        }])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended with chunked_value=true").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn multi_chunk_resumable_followed_by_unresumable_truncated_chunk() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("val1"), string_val("val2")],
                resume_token: b"tok1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("val3")],
                last: false,
                resume_token: vec![],
                ..Default::default()
            },
        ])
        .await;

        assert_next_row_values(&mut result_set, "val1", "val2").await?;
        assert_stream_error(&mut result_set, "Stream ended before row is complete").await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn unresumable_buffered_chunk_with_incompatible_types_flushed_on_eof_fails()
    -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("a"), string_val("b")],
                chunked_value: true,
                last: false,
                resume_token: vec![],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![Value {
                    kind: Some(Kind::BoolValue(true)),
                }],
                last: false,
                resume_token: vec![],
                ..Default::default()
            },
        ])
        .await;

        assert_stream_error(
            &mut result_set,
            "Incompatible types for merging chunked values",
        )
        .await;
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_duplicate_metadata() -> anyhow::Result<()> {
        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("a"), string_val("b")],
                resume_token: b"token1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("c"), string_val("d")],
                ..Default::default()
            },
        ])
        .await;

        rs.next().await.expect("Expected a row")?;

        let res2 = rs.next().await;
        assert!(res2.is_some(), "Expected an error but got None");
        let res2 = res2.expect("Expected some response but got None");
        assert!(res2.is_err(), "Expected an error but got Ok");
        let err_str = res2.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("Additional metadata after first result set"),
            "Expected error to contain 'Additional metadata after first result set', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_empty_column_metadata() -> anyhow::Result<()> {
        let mut rs = run_mock_query(vec![PartialResultSet {
            metadata: Some(ResultSetMetadata {
                row_type: Some(StructType { fields: vec![] }),
                ..Default::default()
            }),
            values: vec![string_val("a")],
            ..Default::default()
        }])
        .await;

        let res = rs.next().await;
        assert!(res.is_some(), "Expected an error but got None");
        let res = res.expect("Expected some response but got None");
        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str
                .contains("PartialResultSet contained values but no column metadata was provided"),
            "Expected error to contain 'PartialResultSet contained values but no column metadata was provided', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_default_policies_applied() -> anyhow::Result<()> {
        let rs = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            last: true,
            ..Default::default()
        }])
        .await;

        assert!(
            rs.inner.gax_options.retry_policy().is_some(),
            "Default retry policy should be applied"
        );
        assert!(
            rs.inner.gax_options.backoff_policy().is_some(),
            "Default backoff policy should be applied"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_retry_read_stream() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(2),
                        values: vec![string_val("row1"), string_val("b")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::unavailable("Unavailable error")),
                ]);
                Ok(Response::from(stream))
            });

        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("row2"), string_val("d")],
                    resume_token: b"token2".to_vec(),
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let read_req = crate::read::ReadRequest::builder("table", vec!["Id", "Value"])
            .with_keys(crate::key::KeySet::all())
            .with_backoff_policy(mock_backoff)
            .build();
        let mut rs: ResultSet = tx.execute_read(read_req).await?;

        let row1 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1"));

        let row2 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row2.raw_values()[0].0, string_val("row2"));

        assert!(rs.next().await.is_none());

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_initial_handshake_retry_read_stream() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = mockall::Sequence::new();

        // 1. Initial streaming read handshake fails with transient Unavailable error
        mock.expect_streaming_read()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Err(Status::unavailable("handshake transient failure")));

        // 2. Retried streaming read handshake succeeds and returns the data stream
        mock.expect_streaming_read()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                let stream = adapt([Ok(PartialResultSet {
                    metadata: metadata(2),
                    values: vec![string_val("row1"), string_val("b")],
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();

        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let read_request = ReadRequest::builder("table", vec!["Id", "Value"])
            .with_keys(KeySet::all())
            .with_backoff_policy(mock_backoff)
            .with_retry_policy(SpannerRetryPolicy::new().with_attempt_limit(2))
            .build();
        let mut result_set: ResultSet = transaction.execute_read(read_request).await?;

        let row = result_set.next().await.expect("Stream should yield row")?;
        assert_eq!(
            row.raw_values()[0].0,
            string_val("row1"),
            "row value should match expected mock output"
        );
        assert!(
            result_set.next().await.is_none(),
            "stream should be exhausted after single row"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_initial_handshake_retry_query_stream() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = mockall::Sequence::new();

        // 1. Initial execute streaming SQL handshake fails with transient Unavailable error
        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Err(Status::unavailable("handshake transient failure")));

        // 2. Retried execute streaming SQL handshake succeeds and returns the data stream
        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                let stream = adapt([Ok(PartialResultSet {
                    metadata: metadata(1),
                    values: vec![string_val("1")],
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();

        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .with_retry_policy(SpannerRetryPolicy::new().with_attempt_limit(2))
            .build();
        let mut result_set: ResultSet = transaction.execute_query(statement).await?;

        let row = result_set.next().await.expect("Stream should yield row")?;
        assert_eq!(
            row.raw_values()[0].0,
            string_val("1"),
            "row value should match expected mock output"
        );
        assert!(
            result_set.next().await.is_none(),
            "stream should be exhausted after single row"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_retry_behavior_on_internal_errors() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = mockall::Sequence::new();

        // 1. Unrelated INTERNAL error fails immediately and is not retried.
        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                Err(Status::new(
                    GrpcCode::Internal,
                    "Corrupted database page encountered on disk",
                ))
            });

        // 2. Initial stream yields first row with resume_token and drops with INTERNAL RST_STREAM.
        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(1),
                        values: vec![string_val("first")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::new(
                        GrpcCode::Internal,
                        "stream terminated by RST_STREAM",
                    )),
                ]);
                Ok(Response::from(stream))
            });

        // 3. Resumed stream passes resume_token, yields second row and finishes.
        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|request| {
                let request = request.into_inner();
                assert_eq!(
                    request.resume_token,
                    b"token1".to_vec(),
                    "resumed request must include last resume token"
                );
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("second")],
                    resume_token: b"token2".to_vec(),
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;

        // Case 1: Unrelated internal error is not retried.
        let transaction1 = db_client.single_use().build();
        let error = transaction1
            .execute_query("SELECT 1")
            .await
            .expect_err("expected query to fail immediately with unrelated internal error");
        assert!(
            error.to_string().contains("Corrupted database page"),
            "error should preserve original message: {error}"
        );

        // Case 2: Transient RST_STREAM is retried midstream using default retry policy.
        let transaction2 = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut result_set: ResultSet = transaction2.execute_query(statement).await?;

        let first_row = result_set
            .next()
            .await
            .expect("stream should yield first row")?;
        assert_eq!(
            first_row.raw_values()[0].0,
            string_val("first"),
            "first row value should match mock output"
        );

        let second_row = result_set
            .next()
            .await
            .expect("stream should yield second row")?;
        assert_eq!(
            second_row.raw_values()[0].0,
            string_val("second"),
            "second row value should match resumed mock output"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should be exhausted after second row"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_custom_retry_policy() -> anyhow::Result<()> {
        // Extend the default retry policy to also retry on ResourceExhausted.
        let retry_policy = Aip194Strict.continue_on_too_many_requests();

        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // Fail with RESOURCE_EXHAUSTED on first call
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(2),
                        values: vec![string_val("row1"), string_val("b")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::new(GrpcCode::ResourceExhausted, "Quota exceeded")),
                ]);
                Ok(Response::from(stream))
            });

        // Succeed on second call
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("row2"), string_val("d")],
                    resume_token: b"token2".to_vec(),
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();

        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .times(1)
            .returning(|_| Duration::from_nanos(1));

        let read_req = ReadRequest::builder("table", vec!["Id", "Value"])
            .with_keys(KeySet::all())
            .with_retry_policy(retry_policy)
            .with_backoff_policy(mock_backoff)
            .build();

        let mut rs: ResultSet = tx.execute_read(read_req).await?;

        let row1 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1"));

        // This next() call should trigger the retry because the previous stream ended with error!
        let row2 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row2.raw_values()[0].0, string_val("row2"));

        assert!(rs.next().await.is_none());

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_transport_error_retry() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // Fail with transport error in the middle of stream on first call
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let mut status = Status::unavailable("connection reset");
                let mut headers = std::mem::take(status.metadata_mut()).into_headers();
                headers.insert("content-type", HeaderValue::from_static("text/html"));
                *status.metadata_mut() = MetadataMap::from_headers(headers);
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(2),
                        values: vec![string_val("row1"), string_val("b")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(status),
                ]);
                Ok(Response::from(stream))
            });

        // Succeed on second call
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("row2"), string_val("d")],
                    resume_token: b"token2".to_vec(),
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();

        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .times(1)
            .returning(|_| Duration::from_nanos(1));

        let read_req = ReadRequest::builder("table", vec!["Id", "Value"])
            .with_keys(KeySet::all())
            .with_backoff_policy(mock_backoff)
            .build();

        let mut rs: ResultSet = tx.execute_read(read_req).await?;

        let row1 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(
            row1.raw_values()[0].0,
            string_val("row1"),
            "Expected row1 to be read successfully before transport error"
        );

        // This next() call should trigger the retry because the previous stream ended with a transport error.
        let row2 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(
            row2.raw_values()[0].0,
            string_val("row2"),
            "Expected stream to resume and return row2 after transport error retry"
        );

        assert!(
            rs.next().await.is_none(),
            "Expected stream to end successfully"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_restart_send_retry_recovers() -> anyhow::Result<()> {
        use mockall::Sequence;

        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        // 1. Initial call returns row1, then encounters a transport/unavailable error
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(2),
                        values: vec![string_val("row1"), string_val("b")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::unavailable("connection reset mid-stream")),
                ]);
                Ok(Response::from(stream))
            });

        // 2. First restart attempt (restart_stream) fails with transient error (connection refused)
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_request| Err(Status::unavailable("reconnection failed temporarily")));

        // 3. Second restart attempt on retry loop succeeds and returns remaining data
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("row2"), string_val("d")],
                    resume_token: b"token2".to_vec(),
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let database_client = client.database_client("db").build().await?;
        let transaction = database_client.single_use().build();

        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .times(2)
            .returning(|_| Duration::from_nanos(1));

        let read_request = ReadRequest::builder("table", vec!["Id", "Value"])
            .with_keys(KeySet::all())
            .with_backoff_policy(mock_backoff)
            .build();

        let mut result_set: ResultSet = transaction.execute_read(read_request).await?;

        let row1 = result_set
            .next()
            .await
            .expect("Stream ended unexpectedly")?;
        assert_eq!(
            row1.raw_values()[0].0,
            string_val("row1"),
            "Expected row1 to be read successfully before transport error"
        );

        // This next() call triggers handle_stream_error, which attempts restart_stream,
        // encounters the transient reconnect failure, retries restart_stream, and recovers row2.
        let row2 = result_set
            .next()
            .await
            .expect("Stream ended unexpectedly")?;
        assert_eq!(
            row2.raw_values()[0].0,
            string_val("row2"),
            "Expected stream to recover after failed restart attempt and return row2"
        );

        assert!(
            result_set.next().await.is_none(),
            "Expected stream to end successfully"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_one_row() {
        let mut rs = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            chunked_value: false,
            resume_token: vec![],
            stats: None,
            precommit_token: None,
            last: true,
            cache_update: None,
        }])
        .await;

        let row = rs.next().await.unwrap().unwrap();
        assert_eq!(row.raw_values().len(), 2);
        assert_eq!(row.raw_values()[0].0, string_val("a"));
        assert_eq!(row.raw_values()[1].0, string_val("b"));

        assert!(rs.next().await.is_none());
    }

    #[tokio_test_no_panics]
    async fn result_set_last_flag() -> anyhow::Result<()> {
        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("a"), string_val("b")],
                last: true,
                ..Default::default()
            },
            // Note: This is not something that would be returned by Spanner.
            // Once a PartialResultSet with last == true is returned, no more
            // PartialResultSets will be returned by Spanner.
            PartialResultSet {
                values: vec![string_val("c"), string_val("d")],
                ..Default::default()
            },
        ])
        .await;

        let row = rs.next().await.expect("Expected a row")?;
        assert_eq!(row.raw_values()[0].0, string_val("a"));

        // Verify that the second PartialResultSet is ignored.
        assert!(rs.next().await.is_none());

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_last_flag_drained_in_background() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx_single = db_client.single_use().build();

        // 1. Send the first message with last: true
        tx.send(Ok(PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: true,
            ..Default::default()
        }))
        .await
        .expect("Failed to send first message");

        let mut rs: ResultSet = tx_single.execute_query("SELECT 1").await?;

        // 2. Consume the first message
        let row = rs.next().await.expect("Expected a row")?;
        assert_eq!(row.raw_values()[0].0, string_val("a"));

        // 3. Call next again. It should see seen_last and return None early.
        assert!(rs.next().await.is_none());
        drop(rs);

        // 4. Since the stream is being drained in a background task, the connection
        // receiver should still be alive, and therefore tx should NOT be closed yet.
        assert!(
            !tx.is_closed(),
            "Expected stream to remain open in background task for draining"
        );

        // 5. Drop the sender to close the stream.
        drop(tx);

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_last_flag_drained_in_background_on_drop() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx_single = db_client.single_use().build();

        // 1. Send the first message with last: true
        tx.send(Ok(PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: true,
            ..Default::default()
        }))
        .await
        .expect("Failed to send first message");

        let mut result_set: ResultSet = tx_single.execute_query("SELECT 1").await?;

        // 2. Consume the first message
        let row = result_set.next().await.expect("Expected a row")?;
        assert_eq!(row.raw_values()[0].0, string_val("a"));

        // 3. Drop result_set early (without calling next() to get None).
        // Since we got a message with last: true, seen_last is true.
        // It should spawn a background task on drop.
        drop(result_set);

        // 4. Since the stream is being drained in a background task, the connection
        // receiver should still be alive, and therefore tx should NOT be closed yet.
        assert!(
            !tx.is_closed(),
            "Expected stream to remain open in background task for draining"
        );

        // 5. Drop the sender to close the stream.
        drop(tx);

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_last_flag_drained_in_background_on_drop_outside_runtime()
    -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx_single = db_client.single_use().build();

        // 1. Send the first message with last: true
        tx.send(Ok(PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: true,
            ..Default::default()
        }))
        .await
        .expect("Failed to send first message");

        let mut result_set: ResultSet = tx_single.execute_query("SELECT 1").await?;

        // 2. Consume the first message
        let row = result_set.next().await.expect("Expected a row")?;
        assert_eq!(row.raw_values()[0].0, string_val("a"));

        // 3. Move the ResultSet to a separate non-Tokio OS thread and drop it there.
        std::thread::spawn(move || {
            drop(result_set);
        })
        .join()
        .expect("Thread panicked");

        // 4. Since the stream is being drained in a background task on the captured runtime,
        // the connection receiver should still be alive, and therefore tx should NOT be closed yet.
        assert!(
            !tx.is_closed(),
            "Expected stream to remain open in background task for draining when dropped outside runtime"
        );

        // 5. Drop the sender to close the stream.
        drop(tx);

        Ok(())
    }

    #[derive(Debug, Default)]
    struct DrainGuardState {
        succeeded: AtomicBool,
        errored: AtomicBool,
        dropped: AtomicBool,
        dropped_notify: Notify,
    }

    #[derive(Debug)]
    struct RecordingStreamGuard(Arc<DrainGuardState>);

    impl StreamGuard for RecordingStreamGuard {
        fn record_error(&self, _error: &Error) {
            self.0.errored.store(true, Ordering::Release);
        }

        fn record_success(&self) {
            self.0.succeeded.store(true, Ordering::Release);
        }
    }

    impl Drop for RecordingStreamGuard {
        fn drop(&mut self) {
            self.0.dropped.store(true, Ordering::Release);
            self.0.dropped_notify.notify_one();
        }
    }

    #[derive(Debug)]
    struct ChannelStream {
        receiver: mpsc::Receiver<crate::Result<v1::PartialResultSet>>,
        next_message_calls: Arc<AtomicUsize>,
    }

    impl DynamicStream<v1::PartialResultSet> for ChannelStream {
        fn next_message<'a>(
            &'a mut self,
        ) -> Pin<Box<dyn Future<Output = Option<crate::Result<v1::PartialResultSet>>> + Send + 'a>>
        {
            Box::pin(async move {
                self.next_message_calls.fetch_add(1, Ordering::Relaxed);
                self.receiver.recv().await
            })
        }
    }

    fn channel_server_stream(
        capacity: usize,
    ) -> (
        mpsc::Sender<crate::Result<v1::PartialResultSet>>,
        PartialResultSetStream,
        Arc<DrainGuardState>,
        Arc<AtomicUsize>,
    ) {
        let (sender, receiver) = mpsc::channel(capacity);
        let guard_state = Arc::new(DrainGuardState::default());
        let next_message_calls = Arc::new(AtomicUsize::new(0));
        let stream = SpannerServerStream {
            inner: StreamSource::Stub(Box::new(ChannelStream {
                receiver,
                next_message_calls: Arc::clone(&next_message_calls),
            })),
            headers: HeaderMap::new(),
            lifetime_guard: Some(StreamLifetimeGuard::from(Arc::new(RecordingStreamGuard(
                Arc::clone(&guard_state),
            )))),
            on_first_transaction_id: None,
        };
        (sender, stream, guard_state, next_message_calls)
    }

    struct DrainRuntime(Option<Runtime>);

    impl DrainRuntime {
        fn new() -> anyhow::Result<Self> {
            Ok(Self(Some(
                RuntimeBuilder::new_current_thread().enable_time().build()?,
            )))
        }

        fn handle(&self) -> &Handle {
            self.0.as_ref().expect("runtime is active").handle()
        }

        fn into_inner(mut self) -> Runtime {
            self.0.take().expect("runtime is active")
        }
    }

    impl Drop for DrainRuntime {
        fn drop(&mut self) {
            if let Some(runtime) = self.0.take() {
                runtime.shutdown_background();
            }
        }
    }

    async fn wait_for_drain(handle: &Handle, guard_state: &DrainGuardState) {
        timeout(Duration::from_secs(2), async {
            let notified = guard_state.dropped_notify.notified();
            if !guard_state.dropped.load(Ordering::Acquire) {
                notified.await;
            }
            while handle.metrics().num_alive_tasks() > 0 {
                yield_now().await;
            }
        })
        .await
        .expect("background drain task should finish");
    }

    #[test_case(false, false; "eof outside runtime")]
    #[test_case(true, false; "trailing error outside runtime")]
    #[test_case(false, true; "eof inside entered runtime")]
    fn drain_stream_skips_spawn_when_ready(
        trailing_error: bool,
        enter_runtime: bool,
    ) -> anyhow::Result<()> {
        let runtime = RuntimeBuilder::new_current_thread().enable_time().build()?;
        let (sender, stream, guard_state, next_message_calls) = channel_server_stream(1);
        if trailing_error {
            sender.try_send(Err(internal_error("trailing error")))?;
        }
        drop(sender);

        {
            let _entered = enter_runtime.then(|| runtime.enter());
            drain_stream(Some(runtime.handle()), stream);
        }

        assert_eq!(runtime.metrics().num_alive_tasks(), 0);
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            guard_state.succeeded.load(Ordering::Acquire),
            !trailing_error
        );
        assert_eq!(guard_state.errored.load(Ordering::Acquire), trailing_error);
        assert!(guard_state.dropped.load(Ordering::Acquire));
        Ok(())
    }

    #[test_case(false, false; "eof before first poll")]
    #[test_case(true, false; "eof after first poll")]
    #[test_case(true, true; "entered runtime")]
    fn drain_stream_spawns_when_pending_and_finishes_on_eof(
        poll_before_eof: bool,
        enter_runtime: bool,
    ) -> anyhow::Result<()> {
        let runtime = RuntimeBuilder::new_current_thread().enable_time().build()?;
        let handle = runtime.handle().clone();
        let (sender, stream, guard_state, next_message_calls) = channel_server_stream(1);

        {
            let _entered = enter_runtime.then(|| runtime.enter());
            drain_stream(Some(&handle), stream);
        }
        assert_eq!(handle.metrics().num_alive_tasks(), 1);
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 1);
        assert!(!sender.is_closed());
        assert!(!guard_state.dropped.load(Ordering::Acquire));

        if poll_before_eof {
            runtime.block_on(yield_now());
            assert_eq!(handle.metrics().num_alive_tasks(), 1);
            assert_eq!(next_message_calls.load(Ordering::Relaxed), 2);
            assert!(!guard_state.dropped.load(Ordering::Acquire));
        }

        drop(sender);
        runtime.block_on(wait_for_drain(&handle, &guard_state));
        assert!(guard_state.succeeded.load(Ordering::Acquire));
        assert!(!guard_state.errored.load(Ordering::Acquire));
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[test]
    fn drain_stream_polls_once_when_unexpected_message_is_buffered() -> anyhow::Result<()> {
        let runtime = RuntimeBuilder::new_current_thread().enable_time().build()?;
        let handle = runtime.handle().clone();
        let (sender, stream, guard_state, next_message_calls) = channel_server_stream(2);
        sender.try_send(Ok(v1::PartialResultSet::default()))?;
        sender.try_send(Ok(v1::PartialResultSet::default()))?;
        drop(sender);

        drain_stream(Some(&handle), stream);
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 1);
        assert_eq!(handle.metrics().num_alive_tasks(), 1);
        assert!(!guard_state.dropped.load(Ordering::Acquire));

        runtime.block_on(wait_for_drain(&handle, &guard_state));
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 3);
        assert!(guard_state.succeeded.load(Ordering::Acquire));
        Ok(())
    }

    #[test_case(true; "ready eof")]
    #[test_case(false; "pending")]
    fn drain_stream_without_runtime_handle(close_before_drain: bool) {
        let (sender, stream, guard_state, next_message_calls) = channel_server_stream(1);
        if close_before_drain {
            drop(sender);
            drain_stream(None, stream);
        } else {
            drain_stream(None, stream);
            assert!(sender.is_closed());
        }
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            guard_state.succeeded.load(Ordering::Acquire),
            close_before_drain
        );
        assert!(guard_state.dropped.load(Ordering::Acquire));
    }

    #[test_case(true; "with runtime handle")]
    #[test_case(false; "without runtime handle")]
    fn drain_stream_skips_inline_poll_while_unwinding(with_handle: bool) -> anyhow::Result<()> {
        struct DrainOnDrop(Option<(Option<Handle>, PartialResultSetStream)>);

        impl Drop for DrainOnDrop {
            fn drop(&mut self) {
                if let Some((handle, stream)) = self.0.take() {
                    drain_stream(handle.as_ref(), stream);
                }
            }
        }

        let runtime = RuntimeBuilder::new_current_thread().enable_time().build()?;
        let handle = runtime.handle().clone();
        let (sender, stream, guard_state, next_message_calls) = channel_server_stream(1);
        drop(sender);
        let drain_handle = with_handle.then(|| handle.clone());

        let result = catch_unwind(AssertUnwindSafe(move || {
            let _guard = DrainOnDrop(Some((drain_handle, stream)));
            panic!("simulated unwind");
        }));
        assert!(result.is_err());
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 0);

        if with_handle {
            assert_eq!(handle.metrics().num_alive_tasks(), 1);
            assert!(!guard_state.dropped.load(Ordering::Acquire));
            runtime.block_on(wait_for_drain(&handle, &guard_state));
            assert!(guard_state.succeeded.load(Ordering::Acquire));
            assert_eq!(next_message_calls.load(Ordering::Relaxed), 1);
        } else {
            assert_eq!(handle.metrics().num_alive_tasks(), 0);
            assert!(!guard_state.succeeded.load(Ordering::Acquire));
            assert!(guard_state.dropped.load(Ordering::Acquire));
        }
        Ok(())
    }

    #[test_case(true, true; "ready eof on next")]
    #[test_case(false, true; "ready eof on drop with unread row")]
    #[test_case(false, false; "pending eof on drop")]
    #[tokio_test_no_panics]
    async fn result_set_last_flag_drains_on_next_and_drop(
        exhaust_with_next: bool,
        close_before_drain: bool,
    ) -> anyhow::Result<()> {
        let drain_runtime = DrainRuntime::new()?;
        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(1),
            values: vec![string_val("first")],
            resume_token: b"tok-1".to_vec(),
            last: false,
            ..Default::default()
        }])
        .await;

        let (sender, stream, guard_state, next_message_calls) = channel_server_stream(1);
        sender.try_send(Ok(v1::PartialResultSet {
            values: vec![string_val("second"), string_val("third")],
            last: true,
            ..Default::default()
        }))?;
        let pending_sender = (!close_before_drain).then_some(sender);
        result_set.inner.stream = Some(stream);
        result_set.inner.tokio_handle = Some(drain_runtime.handle().clone());

        let first = result_set.next().await.expect("expected first row")?;
        assert_eq!(first.raw_values()[0].0, string_val("first"));
        let second = result_set.next().await.expect("expected second row")?;
        assert_eq!(second.raw_values()[0].0, string_val("second"));
        assert_eq!(next_message_calls.load(Ordering::Relaxed), 1);
        assert!(!guard_state.dropped.load(Ordering::Acquire));

        if exhaust_with_next {
            let third = result_set.next().await.expect("expected third row")?;
            assert_eq!(third.raw_values()[0].0, string_val("third"));
            assert!(result_set.next().await.is_none());
        } else {
            drop(result_set);
        }

        assert_eq!(next_message_calls.load(Ordering::Relaxed), 2);
        if close_before_drain {
            assert_eq!(drain_runtime.handle().metrics().num_alive_tasks(), 0);
            assert!(guard_state.succeeded.load(Ordering::Acquire));
            assert!(guard_state.dropped.load(Ordering::Acquire));
            return Ok(());
        }

        assert_eq!(drain_runtime.handle().metrics().num_alive_tasks(), 1);
        assert!(
            !pending_sender
                .as_ref()
                .expect("sender stays open")
                .is_closed()
        );
        assert!(!guard_state.dropped.load(Ordering::Acquire));
        drop(pending_sender);
        let guard_for_thread = Arc::clone(&guard_state);
        spawn_blocking(move || {
            let runtime = drain_runtime.into_inner();
            let handle = runtime.handle().clone();
            runtime.block_on(wait_for_drain(&handle, &guard_for_thread));
        })
        .await?;
        assert!(guard_state.succeeded.load(Ordering::Acquire));
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_last_flag_grpc_pending_drain_finishes_on_eof() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let (sender, receiver) = mpsc::channel(2);
        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(receiver)));
        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();

        sender
            .send(Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("only")],
                last: true,
                ..Default::default()
            }))
            .await?;

        let mut result_set = transaction.execute_query("SELECT 1").await?;
        let guard_state = Arc::new(DrainGuardState::default());
        let stream = result_set
            .inner
            .stream
            .as_mut()
            .expect("stream should remain open after last: true");
        assert!(matches!(stream.inner, StreamSource::Grpc(_)));
        stream.lifetime_guard = Some(StreamLifetimeGuard::from(Arc::new(RecordingStreamGuard(
            Arc::clone(&guard_state),
        ))));

        let drain_runtime = DrainRuntime::new()?;
        result_set.inner.tokio_handle = Some(drain_runtime.handle().clone());

        let row = result_set.next().await.expect("expected row")?;
        assert_eq!(row.raw_values()[0].0, string_val("only"));
        assert!(result_set.next().await.is_none());
        assert_eq!(drain_runtime.handle().metrics().num_alive_tasks(), 1);
        assert_eq!(drain_runtime.handle().metrics().global_queue_depth(), 1);
        assert!(!sender.is_closed());
        assert!(!guard_state.dropped.load(Ordering::Acquire));

        let (polled_sender, polled_receiver) = oneshot::channel();
        let guard_for_thread = Arc::clone(&guard_state);
        let drain_task = spawn_blocking(move || {
            let runtime = drain_runtime.into_inner();
            runtime.block_on(async {
                let handle = Handle::current();
                timeout(Duration::from_secs(2), async {
                    while handle.metrics().global_queue_depth() > 0 {
                        yield_now().await;
                    }
                })
                .await
                .expect("spawned drain task should be dequeued");
                let _ = polled_sender.send(());
                wait_for_drain(&handle, &guard_for_thread).await;
            });
        });

        polled_receiver.await?;
        assert!(!guard_state.dropped.load(Ordering::Acquire));
        drop(sender);
        drain_task.await?;

        assert!(guard_state.succeeded.load(Ordering::Acquire));
        assert!(!guard_state.errored.load(Ordering::Acquire));
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_chunked_values_string() {
        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("hello ")],
                chunked_value: true,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                last: false,
                cache_update: None,
            },
            PartialResultSet {
                metadata: None,
                values: vec![string_val("world")],
                chunked_value: false,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                last: true,
                cache_update: None,
            },
        ])
        .await;

        let row = rs
            .next()
            .await
            .expect("row should exist")
            .expect("row should be ok");
        assert_eq!(row.raw_values().len(), 1);
        assert_eq!(row.raw_values()[0].as_str(), Some("hello world"));
        assert!(rs.next().await.is_none());
    }

    #[tokio_test_no_panics]
    async fn test_result_set_chunked_values_list() {
        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(1),
                values: vec![list_val(vec![string_val("A")])],
                chunked_value: true,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                last: false,
                cache_update: None,
            },
            PartialResultSet {
                metadata: None,
                values: vec![list_val(vec![string_val("B")])],
                chunked_value: false,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                last: true,
                cache_update: None,
            },
        ])
        .await;

        let row = rs
            .next()
            .await
            .expect("row should exist")
            .expect("row should be ok");
        assert_eq!(row.raw_values().len(), 1);
        let list = row.raw_values()[0].as_list().expect("Expected ListValue");
        assert_eq!(list.len(), 1);
        assert_eq!(list.get(0).expect("element 0").as_str(), Some("AB"));
        assert!(rs.next().await.is_none());
    }

    #[tokio_test_no_panics]
    async fn test_multi_response_chunking_bool_array() {
        fn bool_val(b: bool) -> Value {
            Value {
                kind: Some(prost_types::value::Kind::BoolValue(b)),
            }
        }
        fn null_val() -> Value {
            Value {
                kind: Some(prost_types::value::Kind::NullValue(0)),
            }
        }

        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(1),
                values: vec![
                    list_val(vec![bool_val(true)]),
                    list_val(vec![bool_val(false), null_val(), bool_val(true)]),
                ],
                chunked_value: true,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: false,
            },
            PartialResultSet {
                metadata: None,
                values: vec![list_val(vec![bool_val(true), bool_val(true)])],
                chunked_value: true,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: false,
            },
            PartialResultSet {
                metadata: None,
                values: vec![
                    list_val(vec![null_val(), null_val(), bool_val(false)]),
                    list_val(vec![bool_val(true)]),
                ],
                chunked_value: false,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: true,
            },
        ])
        .await;

        let row1 = rs.next().await.unwrap().unwrap();
        assert_eq!(row1.raw_values()[0].0, list_val(vec![bool_val(true)]));

        let row2 = rs.next().await.unwrap().unwrap();
        assert_eq!(
            row2.raw_values()[0].0,
            list_val(vec![
                bool_val(false),
                null_val(),
                bool_val(true),
                bool_val(true),
                bool_val(true),
                null_val(),
                null_val(),
                bool_val(false)
            ])
        );

        let row3 = rs.next().await.unwrap().unwrap();
        assert_eq!(row3.raw_values()[0].0, list_val(vec![bool_val(true)]));

        assert!(rs.next().await.is_none());
    }

    #[tokio_test_no_panics]
    async fn test_multi_response_chunking_int64_array() {
        fn null_val() -> Value {
            Value {
                kind: Some(prost_types::value::Kind::NullValue(0)),
            }
        }

        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(1),
                values: vec![
                    list_val(vec![string_val("10")]),
                    list_val(vec![string_val("1"), string_val("2"), null_val()]),
                ],
                chunked_value: true,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: false,
            },
            PartialResultSet {
                metadata: None,
                values: vec![list_val(vec![null_val(), string_val("5")])],
                chunked_value: true,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: false,
            },
            PartialResultSet {
                metadata: None,
                values: vec![
                    list_val(vec![null_val(), string_val("7"), string_val("8")]),
                    list_val(vec![string_val("20")]),
                ],
                chunked_value: false,
                resume_token: vec![],
                stats: None,
                precommit_token: None,
                cache_update: None,
                last: true,
            },
        ])
        .await;

        let row1 = rs.next().await.unwrap().unwrap();
        assert_eq!(row1.raw_values()[0].0, list_val(vec![string_val("10")]));

        let row2 = rs.next().await.unwrap().unwrap();
        assert_eq!(
            row2.raw_values()[0].0,
            list_val(vec![
                string_val("1"),
                string_val("2"),
                null_val(),
                null_val(),
                string_val("5"),
                null_val(),
                string_val("7"),
                string_val("8")
            ])
        );

        let row3 = rs.next().await.unwrap().unwrap();
        assert_eq!(row3.raw_values()[0].0, list_val(vec![string_val("20")]));

        assert!(rs.next().await.is_none());
    }

    #[tokio_test_no_panics]
    async fn test_result_set_precommit_token_tracked() -> anyhow::Result<()> {
        let token = MultiplexedSessionPrecommitToken {
            precommit_token: b"test_token".to_vec(),
            seq_num: 99,
        };
        let results = vec![PartialResultSet {
            metadata: metadata(1),
            precommit_token: Some(token.clone()),
            last: true,
            ..Default::default()
        }];

        let mut mock = MockSpanner::new();
        let rx = adapt(results.into_iter().map(Ok));
        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock)
            .await
            .expect("Failed to start mock server");

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let db_client = client
            .database_client("db")
            .build()
            .await
            .expect("db client should build");

        let tracker = PrecommitTokenTracker::new();

        let req = crate::model::ExecuteSqlRequest::default()
            .set_session("session".to_string())
            .set_sql("SELECT 1".to_string());

        let mut rs = ResultSet::create(ResultSetParams {
            transaction_selector: None,
            precommit_token_tracker: tracker.clone(),
            client: db_client,
            operation: StreamOperation::Query(req),
            gax_options: GaxRequestOptions::default(),
            method_name: "ExecuteStreamingSql",
            affinity: None,
            aborted_state: AbortedState::new_noop(),
        })
        .await?;

        // Read a row to trigger precommit token extraction
        assert!(
            rs.next().await.is_none(),
            "Expected no rows, but received one"
        );

        // Validate the tracker correctly intercepted and preserved the token
        let tracked_token = tracker.get().expect("token should be tracked");
        assert_eq!(tracked_token.seq_num, 99);
        assert_eq!(
            tracked_token.precommit_token,
            bytes::Bytes::from("test_token")
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_retry_simple() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(1),
                        values: vec![string_val("row1")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::unavailable("Transient error")),
                ]);
                Ok(Response::from(stream))
            });

        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("row2")],
                    resume_token: b"token2".to_vec(),
                    last: true,
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let stmt = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut rs = tx.execute_query(stmt).await?;

        let row1 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1"));

        let row2 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row2.raw_values()[0].0, string_val("row2"));

        assert!(rs.next().await.is_none());

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_retry_non_retriable_error() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql()
            .times(1)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(1),
                        values: vec![string_val("row1")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::invalid_argument("Non-retriable error")),
                ]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut rs = tx.execute_query("SELECT 1").await?;

        let row1 = rs.next().await.expect("Stream ended unexpectedly")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1"));

        let res = rs.next().await;
        assert!(res.is_some(), "Expected an error but got None");
        let res = res.expect("Expected some response but got None");
        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("Non-retriable error"),
            "Expected error to contain 'Non-retriable error', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_buffer_overflow() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let (tx_msg, rx_msg) = tokio::sync::mpsc::channel(10);
        mock.expect_execute_streaming_sql()
            // Should only be called once, as it is not retried due to missing resume tokens.
            .times(1)
            .return_once(move |_request| Ok(Response::from(rx_msg)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();

        tx_msg
            .send(Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("row1")],
                resume_token: b"token1".to_vec(),
                ..Default::default()
            }))
            .await?;

        let mut rs = tx.execute_query("SELECT 1").await?;

        // Set max buffer size to 2
        rs.set_max_buffered_partial_result_sets(2);

        tx_msg
            .send(Ok(PartialResultSet {
                values: vec![string_val("row2")],
                ..Default::default()
            }))
            .await?;
        tx_msg
            .send(Ok(PartialResultSet {
                values: vec![string_val("row3")],
                ..Default::default()
            }))
            .await?;
        tx_msg
            .send(Ok(PartialResultSet {
                values: vec![string_val("row4")],
                ..Default::default()
            }))
            .await?;
        tx_msg
            .send(Err(Status::unavailable("Unavailable error")))
            .await?;

        // Read row 1.
        let row1 = rs.next().await.expect("Expected row1")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1"));

        // Read row 2 (flushed when row4 overflows buffer).
        let row2 = rs.next().await.expect("Expected row2")?;
        assert_eq!(row2.raw_values()[0].0, string_val("row2"));

        // Try to read next row. As the buffer is now full/unsafe, it will not retry and return the error.
        let res = rs.next().await;
        assert!(res.is_some(), "Expected an error but got None");
        let res = res.expect("Expected some response but got None");
        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("Unavailable error"),
            "Expected error to contain 'Unavailable error', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_retry_missing_resume_token_safe() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(1),
                        values: vec![string_val("row1")],
                        // no resume token
                        ..Default::default()
                    }),
                    Err(Status::unavailable("Unavailable error")),
                ]);
                Ok(Response::from(stream))
            });

        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    metadata: metadata(1),
                    values: vec![string_val("row1_retry")],
                    resume_token: b"token_retry".to_vec(),
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let stmt = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut rs = tx.execute_query(stmt).await?;

        let row1 = rs.next().await.expect("Expected row1")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1_retry"));

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_retry_under_limit_no_resume_token() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // First stream: 2 messages without resume token, then Error.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: metadata(1),
                        values: vec![string_val("row1")],
                        ..Default::default()
                    }),
                    Ok(PartialResultSet {
                        values: vec![string_val("row2")],
                        ..Default::default()
                    }),
                    Err(Status::unavailable("Unavailable error")),
                ]);
                Ok(Response::from(stream))
            });

        // Second stream: Retried from the start as the initial stream
        // returned Unavailable before the buffer was full.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|request| {
                assert!(
                    request.get_ref().resume_token.is_empty(),
                    "Expected empty resume token for retry"
                );
                let stream = adapt([Ok(PartialResultSet {
                    metadata: metadata(1),
                    values: vec![string_val("row1_retry")],
                    resume_token: b"token_retry".to_vec(),
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));

        let stmt = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut rs = tx.execute_query(stmt).await?;

        // Set max buffer size to 3 (so 2 messages is under the limit)
        rs.set_max_buffered_partial_result_sets(3);

        // Read row 1.
        // It reads row1, row2, and then the error from the first stream.
        // Since it is less than the buffer size, it retries without a resume token.
        // The retry stream returns "row1_retry".
        let row1 = rs.next().await.expect("Expected row1")?;
        assert_eq!(row1.raw_values()[0].0, string_val("row1_retry"));

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_retry_limit_exceeded() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();

        let attempt_limit = DEFAULT_ATTEMPT_LIMIT as usize;
        // The first attempt is not a retry, so backoff is called one less time.
        let expected_backoffs = attempt_limit - 1;

        mock.expect_execute_streaming_sql()
            .times(attempt_limit)
            .returning(|_request| {
                let stream = adapt([Err(Status::unavailable("Unavailable error"))]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .times(expected_backoffs)
            .returning(|_| Duration::from_nanos(1));

        let stmt = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let res = tx.execute_query(stmt).await;

        assert!(res.is_err(), "Expected an error but got Ok");
        let err_str = res.expect_err("Expected should be an error").to_string();
        assert!(
            err_str.contains("Unavailable error"),
            "Expected error to contain 'Unavailable error', but got '{}'",
            err_str
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_inline_begin_stream_error_fails_fast() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // 1. Stream yields an error on the first chunk before returning transaction metadata.
        // E.g., INVALID_ARGUMENT because the query is malformed.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Err(Status::invalid_argument("Invalid query"))]);
                Ok(Response::from(stream))
            });

        // 2. BeginTransaction must NEVER be called as a fallback.
        mock.expect_begin_transaction().never();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;

        let transaction = db_client
            .read_only_transaction()
            .set_begin_transaction_option(BeginTransactionOption::InlineBegin)
            .build()
            .await?;
        let result = transaction.execute_query("SELECT 1").await;
        assert!(
            result.is_err(),
            "Expected execute_query to fail fast on invalid query"
        );
        let error = result.expect_err("first query failed");
        assert!(
            error.to_string().contains("Invalid query"),
            "Expected original error message to propagate: {error}"
        );

        // Subsequent query on the failed transaction must also fail fast without any network calls.
        let second_result = transaction.execute_query("SELECT 1").await;
        assert!(
            second_result.is_err(),
            "Expected subsequent query on failed transaction to also fail fast"
        );
        let second_error = second_result.expect_err("second query failed");
        let status = second_error
            .status()
            .expect("Service status error must be preserved on subsequent query failure");
        assert_eq!(
            status.code,
            GaxCode::InvalidArgument,
            "Status code must match original failure"
        );
        assert_eq!(
            status.message,
            "Transaction cannot be used: initial statement failed with: Invalid query",
            "Subsequent query error message must explicitly explain transaction cannot be used"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_retry_inline_begin_transient_error() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // 1. Initial stream throws UNAVAILABLE before metadata.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Err(Status::unavailable("Transient network issue"))]);
                Ok(Response::from(stream))
            });

        // 2. We retry the stream since it was a transient error.
        // The retry should use the same transaction selector as the original request.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|req| {
                let req = req.into_inner();
                match req.transaction.unwrap().selector.unwrap() {
                    spanner_v1::transaction_selector::Selector::Begin(_) => {}
                    _ => panic!("Expected Selector::Begin on stream retry"),
                }

                let mut meta = metadata(1).unwrap();
                meta.transaction = Some(spanner_v1::Transaction {
                    id: vec![7, 8, 9],
                    read_timestamp: None,
                    ..Default::default()
                });

                let stream = adapt([Ok(PartialResultSet {
                    metadata: Some(meta),
                    values: vec![string_val("1")],
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;

        let tx = db_client
            .read_only_transaction()
            .set_begin_transaction_option(BeginTransactionOption::InlineBegin)
            .build()
            .await?;
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut rs = tx.execute_query(statement).await?;

        let row1 = rs
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("Expected stream to recover safely"))??;
        assert_eq!(
            row1.raw_values()[0].0,
            string_val("1"),
            "Verify resumed stream returns data"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_retry_inline_begin_id_recovered() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // 1. Stream successfully returns metadata chunk then throws UNAVAILABLE on chunk 2.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let mut meta = metadata(1).unwrap();
                meta.transaction = Some(spanner_v1::Transaction {
                    id: vec![7, 8, 9],
                    read_timestamp: None,
                    ..Default::default()
                });
                let stream = adapt([
                    Ok(PartialResultSet {
                        metadata: Some(meta),
                        values: vec![string_val("1")],
                        resume_token: b"token1".to_vec(),
                        ..Default::default()
                    }),
                    Err(Status::unavailable("Transient mid-stream network issue")),
                ]);
                Ok(Response::from(stream))
            });

        // 2. Stream resumes using Selector::Id.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|req| {
                let req = req.into_inner();
                match req.transaction.unwrap().selector.unwrap() {
                    spanner_v1::transaction_selector::Selector::Id(id) => {
                        assert_eq!(id, vec![7, 8, 9]);
                    }
                    _ => panic!("Expected Selector::Id on stream retry"),
                }

                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("2")],
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;

        let tx = db_client
            .read_only_transaction()
            .set_begin_transaction_option(BeginTransactionOption::InlineBegin)
            .build()
            .await?;
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut rs = tx.execute_query(statement).await?;

        let row1 = rs
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("Expected stream row1 extracted"))??;
        assert_eq!(
            row1.raw_values()[0].0,
            string_val("1"),
            "Verified chunk 1 payload"
        );
        let row2 = rs
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("Expected stream row2 recovered"))??;
        assert_eq!(
            row2.raw_values()[0].0,
            string_val("2"),
            "Verified chunk 2 reboot dynamically intercepted ID bounds correctly"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_inline_begin_metadata_missing_transaction_fails() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // 1. Initial stream successfully returns metadata chunk but completely lacks the `Transaction` entity.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    metadata: metadata(1), // Missing `.transaction` natively
                    values: vec![string_val("1")],
                    ..Default::default()
                })]);
                Ok(Response::from(stream))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;

        // Use explicitly deferred Lazy begin transaction!
        let tx = db_client
            .read_only_transaction()
            .set_begin_transaction_option(BeginTransactionOption::InlineBegin)
            .build()
            .await?;
        let err = tx
            .execute_query("SELECT 1")
            .await
            .expect_err("Expected eager validation error");
        assert!(
            err.to_string()
                .contains("failed to return a transaction ID"),
            "Caught implicit gap boundary: {}",
            err
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_stats() -> anyhow::Result<()> {
        let mock_stats = spanner_v1::ResultSetStats {
            query_plan: Some(spanner_v1::QueryPlan::default()),
            ..Default::default()
        };

        let mut rs = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: true,
            stats: Some(mock_stats),
            ..Default::default()
        }])
        .await;

        rs.next().await.transpose()?;

        let received_stats = rs.stats().expect("stats should be available");
        assert!(received_stats.query_plan.is_some());

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_update_count() -> anyhow::Result<()> {
        let mock_stats = spanner_v1::ResultSetStats {
            row_count: Some(RowCount::RowCountExact(42_i64)),
            ..Default::default()
        };

        let mut result_set = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("a"), string_val("b")],
            last: true,
            stats: Some(mock_stats),
            ..Default::default()
        }])
        .await;

        result_set.next().await.transpose()?;

        let update_count = result_set
            .update_count()
            .expect("Expected update count to be populated");
        assert_eq!(update_count, 42, "Expected exactly 42 rows updated");

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_duplicate_stats() -> anyhow::Result<()> {
        let mock_stats = spanner_v1::ResultSetStats {
            query_plan: Some(spanner_v1::QueryPlan::default()),
            ..Default::default()
        };

        let mut rs = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("a"), string_val("b")],
                stats: Some(mock_stats.clone()),
                resume_token: b"token1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("c"), string_val("d")],
                stats: Some(mock_stats),
                last: true,
                resume_token: b"token2".to_vec(),
                ..Default::default()
            },
        ])
        .await;

        // First row should be processed and returned successfully
        let next = rs.next().await;
        assert!(next.is_some());
        assert!(next.expect("should yield a row").is_ok());

        // Second call should process the second message and fail due to duplicate stats
        let res2 = rs.next().await;
        assert!(res2.is_some());
        let res2 = res2.expect("should yield an error");
        assert!(res2.is_err());
        let err_str = res2.expect_err("should be an error").to_string();
        assert!(err_str.contains("Additional stats received after first"));

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_lazy_begin_deadlock_fixed() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut seq = mockall::Sequence::new();

        // Setup mock to return metadata with transaction ID on first query.
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|_request| {
                let mut meta = metadata(1).expect("failed to create metadata");
                meta.transaction = Some(spanner_v1::Transaction {
                    id: b"lazy_tx_id".to_vec(),
                    ..Default::default()
                });
                let rx = adapt(
                    vec![Ok(PartialResultSet {
                        metadata: Some(meta),
                        values: vec![string_val("1")],
                        ..Default::default()
                    })]
                    .into_iter(),
                );
                Ok(Response::from(rx))
            });

        // Mock call for second query which must carry the returned transaction ID
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut seq)
            .returning(|req| {
                let req = req.into_inner();
                let selector = req
                    .transaction
                    .expect("missing transaction component")
                    .selector
                    .expect("missing selector component");

                match selector {
                    spanner_v1::transaction_selector::Selector::Id(id) => {
                        assert_eq!(id, b"lazy_tx_id".to_vec());
                    }
                    _ => panic!("Expected Selector::Id"),
                }

                let rx = adapt(
                    vec![Ok(PartialResultSet {
                        metadata: metadata(1),
                        values: vec![string_val("2")],
                        ..Default::default()
                    })]
                    .into_iter(),
                );
                Ok(Response::from(rx))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;

        // Use inline begin transaction
        let tx = db_client
            .read_only_transaction()
            .set_begin_transaction_option(BeginTransactionOption::InlineBegin)
            .build()
            .await?;

        // Execute query but DO NOT call rs.next()
        let _rs = tx.execute_query("SELECT 1").await?;

        // Execute second query against same transaction
        let mut rs2 = tx.execute_query("SELECT 2").await?;

        // Assert it does not hang and yielded elements properly
        let row2 = rs2.next().await;
        assert!(
            row2.is_some(),
            "Implicit deadlock encountered; query 2 stalled"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_metadata_not_available() {
        // Test our explicit safeguard for when Spanner violates the API contract and returns a first PartialResultSet without metadata.
        let res = run_mock_query_fallible(vec![PartialResultSet {
            metadata: None,
            values: vec![string_val("1")],
            ..Default::default()
        }])
        .await;

        let err = res.expect_err("Expected query initialization to fail eagerly");
        assert!(
            err.to_string()
                .contains("First PartialResultSet did not contain metadata"),
            "Expected missing metadata safeguard error, got: {}",
            err
        );
    }

    #[tokio_test_no_panics]
    async fn test_result_set_metadata_available_before_next() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();

        // Setup mock to return metadata in first chunk.
        mock.expect_execute_streaming_sql().returning(|_request| {
            let rx = adapt(
                vec![Ok(PartialResultSet {
                    metadata: metadata(1),
                    values: vec![string_val("1")],
                    ..Default::default()
                })]
                .into_iter(),
            );
            Ok(Response::from(rx))
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client.database_client("db").build().await?;
        let tx = db_client.single_use().build();

        let mut rs = tx.execute_query("SELECT 1").await?;

        // Call metadata() BEFORE next(). It should succeed immediately.
        let metadata = rs.metadata();
        assert_eq!(metadata.column_names().len(), 1);
        assert_eq!(metadata.column_names()[0], "col0");

        // Now consume the row
        let row = rs.next().await;
        assert!(row.is_some());

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_streaming_observes_cache_update() -> anyhow::Result<()> {
        use crate::client::SpannerBuilderExt;
        use crate::omni::InstanceType;
        use crate::routing::key_range_cache::RangeMode;
        use spanner_grpc_mock::google::spanner::v1::{CacheUpdate, Group, Range, Tablet};

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().returning(|_| {
            let cache_update = CacheUpdate {
                database_id: 42,
                group: vec![Group {
                    group_uid: 7,
                    leader_index: 0,
                    tablets: vec![Tablet {
                        server_address: "node-7.spanner.internal:15000".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                range: vec![Range {
                    group_uid: 7,
                    start_key: b"k1".to_vec(),
                    limit_key: b"k9".to_vec(),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let stream = adapt([Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("val1")],
                cache_update: Some(cache_update),
                ..Default::default()
            })]);
            Ok(Response::from(stream))
        });

        mock.expect_fetch_cache_update().returning(|_| {
            let (_sender, receiver) = tokio::sync::mpsc::channel(1);
            Ok(Response::from(receiver))
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_instance_type(InstanceType::Omni)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let db_client = client
            .database_client("db")
            .with_location_aware_routing(true)
            .build()
            .await?;
        let transaction = db_client.single_use().build();
        let mut result_set = transaction.execute_query("SELECT 1").await?;

        let row = result_set.next().await;
        assert!(row.is_some(), "expected row");

        assert_eq!(db_client.database_id(), Some(42));
        let router = db_client
            .location_router()
            .expect("location router present");
        let found = router
            .key_range_cache()
            .find_range(b"k5", &[], RangeMode::CoveringSplit);
        assert!(found.is_some(), "range covering 'k5' should be cached");
        assert_eq!(found.expect("range present").group_uid, 7);

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn streaming_query_records_attempt_metrics() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();

        mock.expect_execute_streaming_sql().returning(|_request| {
            let rx = adapt(
                vec![Ok(PartialResultSet {
                    metadata: metadata(1),
                    values: vec![string_val("1")],
                    last: true,
                    ..Default::default()
                })]
                .into_iter(),
            );
            let mut response = Response::from(rx);
            response.metadata_mut().insert(
                "server-timing",
                "gfet4t7;dur=15.5,afe;dur=7.2"
                    .parse()
                    .expect("valid server-timing header value"),
            );
            Ok(response)
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let common_attributes = [
            KeyValue::new("client_hash", "mock_client"),
            KeyValue::new("database", "db"),
            KeyValue::new("instance_id", "test-instance"),
        ];
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes,
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let mut result_set = tx.execute_query("SELECT 1").await?;

        while let Some(row) = result_set.next().await {
            let _ = row?;
        }

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        assert_metric_names_recorded(
            &finished,
            &[
                "spanner.googleapis.com/internal/client/attempt_count",
                "spanner.googleapis.com/internal/client/attempt_latencies",
                "spanner.googleapis.com/internal/client/gfe_latencies",
                "spanner.googleapis.com/internal/client/afe_latencies",
                "spanner.googleapis.com/internal/client/operation_latencies",
                "spanner.googleapis.com/internal/client/operation_count",
            ],
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn streaming_query_retry_records_multiple_attempts() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut mock = MockSpanner::new();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        mock.expect_execute_streaming_sql()
            .returning(move |_request| {
                let current_attempt = attempts_clone.fetch_add(1, Ordering::SeqCst);
                if current_attempt == 0 {
                    let rx = adapt(
                        vec![Err(Status::new(GrpcCode::Unavailable, "transient error"))]
                            .into_iter(),
                    );
                    Ok(Response::from(rx))
                } else {
                    let rx = adapt(
                        vec![Ok(PartialResultSet {
                            metadata: metadata(1),
                            values: vec![string_val("1")],
                            last: true,
                            ..Default::default()
                        })]
                        .into_iter(),
                    );
                    let mut response = Response::from(rx);
                    response.metadata_mut().insert(
                        "server-timing",
                        "gfet4t7;dur=22.0"
                            .parse()
                            .expect("valid server-timing header value"),
                    );
                    Ok(response)
                }
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let common_attributes = [
            KeyValue::new("client_hash", "mock_client"),
            KeyValue::new("database", "db"),
            KeyValue::new("instance_id", "test-instance"),
        ];
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes,
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut result_set = tx.execute_query(statement).await?;

        let mut row_count = 0;
        while let Some(row) = result_set.next().await {
            let _ = row?;
            row_count += 1;
        }
        assert_eq!(row_count, 1, "Expected exactly 1 row from retried stream");

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        assert!(
            !finished.is_empty(),
            "Expected exported metrics from streaming query retry"
        );

        let mut status_values = Vec::new();
        for resource_metrics in &finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == "spanner.googleapis.com/internal/client/attempt_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    status_values.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                }
            }
        }

        assert!(
            status_values.contains(&"UNAVAILABLE".to_string()),
            "Expected UNAVAILABLE attempt metric recorded for failed attempt 1, got: {:?}",
            status_values
        );
        assert!(
            status_values.contains(&"OK".to_string()),
            "Expected OK attempt metric recorded for successful attempt 2, got: {:?}",
            status_values
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn streaming_read_records_attempt_metrics() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();

        mock.expect_streaming_read().returning(|_request| {
            let rx = adapt(
                vec![Ok(PartialResultSet {
                    metadata: metadata(1),
                    values: vec![string_val("1")],
                    last: true,
                    ..Default::default()
                })]
                .into_iter(),
            );
            let mut response = Response::from(rx);
            response.metadata_mut().insert(
                "server-timing",
                "gfet4t7;dur=18.0,afe;dur=9.0"
                    .parse()
                    .expect("valid server-timing header value"),
            );
            Ok(response)
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let common_attributes = [
            KeyValue::new("client_hash", "mock_client"),
            KeyValue::new("database", "db"),
            KeyValue::new("instance_id", "test-instance"),
        ];
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes,
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let read = ReadRequest::builder("Singers", ["SingerId"])
            .with_keys(KeySet::all())
            .build();
        let mut result_set = tx.execute_read(read).await?;

        while let Some(row) = result_set.next().await {
            let _ = row?;
        }

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        assert_metric_names_recorded(
            &finished,
            &[
                "spanner.googleapis.com/internal/client/attempt_count",
                "spanner.googleapis.com/internal/client/attempt_latencies",
                "spanner.googleapis.com/internal/client/gfe_latencies",
                "spanner.googleapis.com/internal/client/afe_latencies",
                "spanner.googleapis.com/internal/client/operation_latencies",
                "spanner.googleapis.com/internal/client/operation_count",
            ],
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn streaming_query_midstream_retry_records_all_attempts() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use bytes::Bytes;
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut mock = MockSpanner::new();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        mock.expect_execute_streaming_sql()
            .returning(move |request| {
                let current_attempt = attempts_clone.fetch_add(1, Ordering::SeqCst);
                if current_attempt == 0 {
                    // Attempt 1: chunk 1 arrives with resume token, followed by mid-stream UNAVAILABLE error
                    let rx = adapt(vec![
                        Ok(PartialResultSet {
                            metadata: metadata(1),
                            values: vec![string_val("1")],
                            resume_token: b"tok-1".to_vec(),
                            ..Default::default()
                        }),
                        Err(Status::new(
                            GrpcCode::Unavailable,
                            "transient mid-stream error",
                        )),
                    ]);
                    let mut response = Response::from(rx);
                    response.metadata_mut().insert(
                        "server-timing",
                        "gfet4t7;dur=15.0".parse().expect("valid header"),
                    );
                    Ok(response)
                } else {
                    // Attempt 2: verify resume token and send final chunk
                    let req = request.into_inner();
                    assert_eq!(req.resume_token, Bytes::from("tok-1"));
                    let rx = adapt(vec![Ok(PartialResultSet {
                        values: vec![string_val("2")],
                        last: true,
                        ..Default::default()
                    })]);
                    let mut response = Response::from(rx);
                    response.metadata_mut().insert(
                        "server-timing",
                        "gfet4t7;dur=20.0".parse().expect("valid header"),
                    );
                    Ok(response)
                }
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_hash", "mock_client"),
                KeyValue::new("database", "db"),
                KeyValue::new("instance_id", "test-instance"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut result_set = tx.execute_query(statement).await?;

        let mut rows = Vec::new();
        while let Some(row) = result_set.next().await {
            rows.push(row?);
        }
        assert_eq!(rows.len(), 2, "Expected 2 rows total across attempts");

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        let mut attempt_statuses = Vec::new();
        let mut operation_statuses = Vec::new();

        for resource_metrics in &finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == "spanner.googleapis.com/internal/client/attempt_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    attempt_statuses.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                    if metric.name() == "spanner.googleapis.com/internal/client/operation_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    operation_statuses.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                }
            }
        }

        assert!(
            attempt_statuses.contains(&"UNAVAILABLE".to_string()),
            "Expected UNAVAILABLE attempt status recorded, got: {attempt_statuses:?}"
        );
        assert!(
            attempt_statuses.contains(&"OK".to_string()),
            "Expected OK attempt status recorded, got: {attempt_statuses:?}"
        );
        assert!(
            operation_statuses.contains(&"OK".to_string()),
            "Expected OK operation status recorded, got: {operation_statuses:?}"
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn streaming_query_permanent_failure_records_error_metrics() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().returning(|_| {
            let rx = adapt(vec![Err(Status::new(GrpcCode::PermissionDenied, "denied"))]);
            Ok(Response::from(rx))
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_hash", "mock_client"),
                KeyValue::new("database", "db"),
                KeyValue::new("instance_id", "test-instance"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let result = tx.execute_query("SELECT 1").await;
        assert!(
            result.is_err(),
            "Expected execute_query to fail on PERMISSION_DENIED"
        );

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        let mut attempt_statuses = Vec::new();
        let mut operation_statuses = Vec::new();

        for resource_metrics in &finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == "spanner.googleapis.com/internal/client/attempt_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    attempt_statuses.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                    if metric.name() == "spanner.googleapis.com/internal/client/operation_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    operation_statuses.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                }
            }
        }

        assert!(
            attempt_statuses.contains(&"PERMISSION_DENIED".to_string()),
            "Expected PERMISSION_DENIED attempt status, got: {attempt_statuses:?}"
        );
        assert!(
            operation_statuses.contains(&"PERMISSION_DENIED".to_string()),
            "Expected PERMISSION_DENIED operation status, got: {operation_statuses:?}"
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn streaming_query_without_server_timing_headers() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().returning(|_| {
            let rx = adapt(vec![Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("1")],
                last: true,
                ..Default::default()
            })]);
            // No server-timing header inserted
            Ok(Response::from(rx))
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_hash", "mock_client"),
                KeyValue::new("database", "db"),
                KeyValue::new("instance_id", "test-instance"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let mut result_set = tx.execute_query("SELECT 1").await?;
        while let Some(row) = result_set.next().await {
            let _ = row?;
        }

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        assert_metric_names_recorded(
            &finished,
            &[
                "spanner.googleapis.com/internal/client/attempt_count",
                "spanner.googleapis.com/internal/client/attempt_latencies",
                "spanner.googleapis.com/internal/client/operation_latencies",
                "spanner.googleapis.com/internal/client/operation_count",
            ],
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn init_stream_failure_records_failed_attempt_status() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().returning(|_| {
            let rx = adapt(vec![Err(Status::new(
                GrpcCode::InvalidArgument,
                "bad request",
            ))]);
            Ok(Response::from(rx))
        });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_hash", "mock_client"),
                KeyValue::new("database", "db"),
                KeyValue::new("instance_id", "test-instance"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let result = tx.execute_query("SELECT 1").await;
        assert!(
            result.is_err(),
            "Expected execute_query to fail on INVALID_ARGUMENT"
        );

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        let mut attempt_statuses = Vec::new();

        for resource_metrics in &finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == "spanner.googleapis.com/internal/client/attempt_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    attempt_statuses.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                }
            }
        }

        assert!(
            attempt_statuses.contains(&"INVALID_ARGUMENT".to_string()),
            "Expected INVALID_ARGUMENT attempt status, got: {attempt_statuses:?}"
        );
        assert!(
            !attempt_statuses.contains(&"OK".to_string()),
            "Did not expect OK attempt status on init_stream failure, got: {attempt_statuses:?}"
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn restart_stream_clears_previous_attempt_headers() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut mock = MockSpanner::new();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        mock.expect_execute_streaming_sql()
            .returning(move |_request| {
                let current_attempt = attempts_clone.fetch_add(1, Ordering::SeqCst);
                if current_attempt == 0 {
                    // Attempt 1: chunk 1 arrives with resume token and server-timing header, followed by error
                    let rx = adapt(vec![
                        Ok(PartialResultSet {
                            metadata: metadata(1),
                            values: vec![string_val("1")],
                            resume_token: b"tok-1".to_vec(),
                            ..Default::default()
                        }),
                        Err(Status::new(GrpcCode::Unavailable, "transient error")),
                    ]);
                    let mut response = Response::from(rx);
                    response.metadata_mut().insert(
                        "server-timing",
                        "gfet4t7;dur=25.0".parse().expect("valid header"),
                    );
                    Ok(response)
                } else {
                    // Attempt 2: returns permanent error with NO headers
                    Err(Status::new(GrpcCode::PermissionDenied, "denied on restart"))
                }
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_hash", "mock_client"),
                KeyValue::new("database", "db"),
                KeyValue::new("instance_id", "test-instance"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT 1")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut result_set = tx.execute_query(statement).await?;
        let first_row = result_set.next().await;
        assert!(
            first_row.is_some(),
            "First row from attempt 1 should succeed"
        );
        let second_row = result_set.next().await;
        assert!(
            second_row.expect("second row should return error").is_err(),
            "Second row attempt should fail"
        );

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        let mut gfe_data_points_count = 0;

        for resource_metrics in &finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == "spanner.googleapis.com/internal/client/gfe_latencies"
                        && let AggregatedMetrics::F64(MetricData::Histogram(hist)) = metric.data()
                    {
                        for dp in hist.data_points() {
                            gfe_data_points_count += dp.count();
                        }
                    }
                }
            }
        }

        // GFE latency should only be recorded once (for attempt 1), NOT leaked into attempt 2!
        assert_eq!(
            gfe_data_points_count, 1,
            "GFE latency should only be recorded for attempt 1 (got count {gfe_data_points_count})"
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn initial_stream_send_failure_records_attempt_and_operation_metrics()
    -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql()
            .returning(|_| Err(Status::new(GrpcCode::Unavailable, "connection refused")));
        mock.expect_streaming_read()
            .returning(|_| Err(Status::new(GrpcCode::PermissionDenied, "denied")));
        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_uid", "test-uid"),
                KeyValue::new("client_name", "test-name"),
                KeyValue::new("database", "db"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .times(1)
            .returning(|_| Duration::from_nanos(1));

        let transaction = db_client.single_use().build();
        let query_result = transaction
            .execute_query(
                Statement::builder("SELECT 1")
                    .with_backoff_policy(mock_backoff)
                    .with_retry_policy(SpannerRetryPolicy::new().with_attempt_limit(2))
                    .build(),
            )
            .await;
        assert!(
            query_result.is_err(),
            "query should fail after retries exhaust"
        );

        let read_request = ReadRequest::builder("table", vec!["Id"])
            .with_keys(KeySet::all())
            .build();
        let read_result = transaction.execute_read(read_request).await;
        assert!(
            read_result.is_err(),
            "read should fail on permission denied"
        );

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        let mut attempt_statuses = Vec::new();
        let mut operation_statuses = Vec::new();

        for resource_metrics in &finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    if metric.name() == "spanner.googleapis.com/internal/client/attempt_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            let mut status = None;
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    status = Some(key_value.value.as_str().to_string());
                                }
                            }
                            if let Some(status) = status {
                                attempt_statuses.push((status, data_point.value()));
                            }
                        }
                    }
                    if metric.name() == "spanner.googleapis.com/internal/client/operation_count"
                        && let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data()
                    {
                        for data_point in sum.data_points() {
                            for key_value in data_point.attributes() {
                                if key_value.key.as_str() == "status" {
                                    operation_statuses.push(key_value.value.as_str().to_string());
                                }
                            }
                        }
                    }
                }
            }
        }

        let unavailable_attempts: u64 = attempt_statuses
            .iter()
            .filter(|(s, _)| s == "UNAVAILABLE")
            .map(|(_, val)| *val)
            .sum();
        assert_eq!(
            unavailable_attempts, 2,
            "Expected 2 UNAVAILABLE attempt statuses recorded (initial + retry): {attempt_statuses:?}"
        );
        assert!(
            operation_statuses.contains(&"UNAVAILABLE".to_string()),
            "Expected UNAVAILABLE operation status recorded on initial query send failure: {operation_statuses:?}"
        );
        assert!(
            attempt_statuses
                .iter()
                .any(|(s, _)| s == "PERMISSION_DENIED"),
            "Expected PERMISSION_DENIED attempt status recorded on initial read send failure: {attempt_statuses:?}"
        );
        assert!(
            operation_statuses.contains(&"PERMISSION_DENIED".to_string()),
            "Expected PERMISSION_DENIED operation status recorded on initial read send failure: {operation_statuses:?}"
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    #[tokio_test_no_panics]
    async fn result_set_dropped_before_consumption_records_metrics() -> anyhow::Result<()> {
        use crate::observability::metrics::{Observability, SpannerMetrics};
        use opentelemetry::KeyValue;
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{
            InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
        };

        let mut mock = MockSpanner::new();
        mock.expect_execute_streaming_sql().returning(|_| {
            let rx = adapt(vec![Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("1")],
                last: true,
                ..Default::default()
            })]);
            Ok(Response::from(rx))
        });
        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let mut db_client = client.database_client("db").build().await?;

        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone()).build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let meter = provider.meter("cloud.google.com/rust");
        let metrics = SpannerMetrics::new(&meter);
        let o11y = Observability {
            metrics: vec![metrics],
            common_attributes: [
                KeyValue::new("client_uid", "test-uid"),
                KeyValue::new("client_name", "test-name"),
                KeyValue::new("database", "db"),
            ],
            meter_provider: Some(Arc::new(provider.clone())),
            caller_meter_provider: None,
        };
        db_client.set_o11y_for_test(Arc::new(o11y));

        let tx = db_client.single_use().build();
        let result_set = tx.execute_query("SELECT 1").await?;
        // Drop ResultSet without calling next()
        drop(result_set);

        provider.force_flush().expect("force_flush should succeed");

        let finished = exporter.get_finished_metrics()?;
        assert_metric_names_recorded(
            &finished,
            &[
                "spanner.googleapis.com/internal/client/attempt_count",
                "spanner.googleapis.com/internal/client/attempt_latencies",
                "spanner.googleapis.com/internal/client/operation_latencies",
                "spanner.googleapis.com/internal/client/operation_count",
            ],
        );

        Ok(())
    }

    #[cfg(feature = "builtin-metrics")]
    fn assert_metric_names_recorded(finished: &[ResourceMetrics], expected_names: &[&str]) {
        use std::collections::HashSet;

        let mut recorded = HashSet::new();
        for resource_metrics in finished {
            for scope_metrics in resource_metrics.scope_metrics() {
                for metric in scope_metrics.metrics() {
                    recorded.insert(metric.name());
                }
            }
        }
        for &expected in expected_names {
            assert!(
                recorded.contains(expected),
                "Expected metric {expected} to be recorded in exported metrics: {recorded:?}"
            );
        }
    }

    #[derive(Deserialize)]
    struct AcceptanceTestSuite {
        tests: Vec<AcceptanceTestCase>,
    }

    #[derive(Deserialize)]
    struct AcceptanceTestCase {
        name: String,
        chunks: Vec<String>,
        result: AcceptanceTestResult,
    }

    #[derive(Deserialize)]
    struct AcceptanceTestResult {
        value: JsonValue,
    }

    fn json_to_type(json_type: &JsonValue) -> Option<spanner_v1::Type> {
        let code_str = json_type.get("code")?.as_str()?;
        let type_code = spanner_v1::TypeCode::from_str_name(code_str)?;
        let array_element_type = json_type
            .get("arrayElementType")
            .and_then(json_to_type)
            .map(Box::new);
        let struct_type = json_type.get("structType").and_then(json_to_struct_type);
        Some(spanner_v1::Type {
            code: type_code as i32,
            array_element_type,
            struct_type,
            type_annotation: 0,
            proto_type_fqn: String::new(),
        })
    }

    fn json_to_struct_type(json_struct: &JsonValue) -> Option<spanner_v1::StructType> {
        let fields_json = json_struct.get("fields")?.as_array()?;
        let fields = fields_json
            .iter()
            .map(|field| {
                let name = field
                    .get("name")
                    .and_then(|field_name| field_name.as_str())
                    .unwrap_or_default()
                    .to_string();
                let field_type = field.get("type").and_then(json_to_type);
                Field {
                    name,
                    r#type: field_type,
                }
            })
            .collect();
        Some(spanner_v1::StructType { fields })
    }

    fn json_to_metadata(json_meta: &JsonValue) -> Option<ResultSetMetadata> {
        let row_type = json_meta.get("rowType").and_then(json_to_struct_type);
        Some(ResultSetMetadata {
            row_type,
            transaction: None,
            undeclared_parameters: None,
        })
    }

    fn json_to_prost_value(value: JsonValue) -> Value {
        match value {
            JsonValue::Null => Value {
                kind: Some(Kind::NullValue(0)),
            },
            JsonValue::Bool(boolean_value) => Value {
                kind: Some(Kind::BoolValue(boolean_value)),
            },
            JsonValue::Number(number_value) => {
                if let Some(float_value) = number_value.as_f64() {
                    Value {
                        kind: Some(Kind::NumberValue(float_value)),
                    }
                } else {
                    Value {
                        kind: Some(Kind::NullValue(0)),
                    }
                }
            }
            JsonValue::String(string_value) => Value {
                kind: Some(Kind::StringValue(string_value)),
            },
            JsonValue::Array(array_values) => Value {
                kind: Some(Kind::ListValue(prost_types::ListValue {
                    values: array_values.into_iter().map(json_to_prost_value).collect(),
                })),
            },
            JsonValue::Object(object_values) => Value {
                kind: Some(Kind::StructValue(prost_types::Struct {
                    fields: object_values
                        .into_iter()
                        .map(|(key, val)| (key, json_to_prost_value(val)))
                        .collect(),
                })),
            },
        }
    }

    fn parse_partial_result_set(chunk_string: &str) -> PartialResultSet {
        let chunk_json: JsonValue =
            serde_json::from_str(chunk_string).expect("chunk should be valid JSON");
        let metadata = chunk_json.get("metadata").and_then(json_to_metadata);
        let values = chunk_json
            .get("values")
            .and_then(|v| v.as_array())
            .map(|array| array.iter().cloned().map(json_to_prost_value).collect())
            .unwrap_or_default();
        let chunked_value = chunk_json
            .get("chunkedValue")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let resume_token = chunk_json
            .get("resumeToken")
            .and_then(|v| v.as_str())
            .map(|token_string| token_string.as_bytes().to_vec())
            .unwrap_or_default();

        PartialResultSet {
            metadata,
            values,
            chunked_value,
            resume_token,
            stats: None,
            precommit_token: None,
            last: false,
            cache_update: None,
        }
    }

    #[tokio_test_no_panics]
    async fn streaming_read_acceptance_tests() -> anyhow::Result<()> {
        let json_content = include_str!("../testdata/streaming_read_acceptance_test.json");
        let suite: AcceptanceTestSuite =
            serde_json::from_str(json_content).expect("acceptance test suite JSON must parse");

        for test_case in suite.tests {
            let partial_result_sets: Vec<PartialResultSet> = test_case
                .chunks
                .iter()
                .map(|chunk| parse_partial_result_set(chunk))
                .collect();

            let mut result_set = run_mock_query(partial_result_sets).await;
            let mut actual_rows = Vec::new();
            while let Some(row_result) = result_set.next().await {
                let row = match row_result {
                    Ok(r) => r,
                    Err(error) => {
                        panic!("test '{}': row retrieval failed: {error}", test_case.name)
                    }
                };
                let row_values: Vec<JsonValue> = row
                    .raw_values()
                    .iter()
                    .cloned()
                    .map(|val| val.into_serde_value())
                    .collect();
                actual_rows.push(JsonValue::Array(row_values));
            }

            let actual_value = JsonValue::Array(actual_rows);
            assert_eq!(
                actual_value, test_case.result.value,
                "test '{}' result mismatch",
                test_case.name
            );
        }

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_values_empty_string_start() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("")],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    string_val("tail-after-empty"),
                    string_val("val2"),
                    string_val("val3"),
                    string_val(""),
                ],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("tail-2")],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let row1 = result_set
            .next()
            .await
            .expect("row 1 should exist")
            .expect("row 1 should be ok");
        assert_eq!(
            row1.raw_values().len(),
            2,
            "row 1 should contain exactly 2 columns"
        );
        assert_eq!(
            row1.raw_values()[0].as_str(),
            Some("tail-after-empty"),
            "column 0 should match concatenation with empty prefix"
        );
        assert_eq!(
            row1.raw_values()[1].as_str(),
            Some("val2"),
            "column 1 should match value"
        );

        let row2 = result_set
            .next()
            .await
            .expect("row 2 should exist")
            .expect("row 2 should be ok");
        assert_eq!(
            row2.raw_values().len(),
            2,
            "row 2 should contain exactly 2 columns"
        );
        assert_eq!(
            row2.raw_values()[0].as_str(),
            Some("val3"),
            "column 0 should match value"
        );
        assert_eq!(
            row2.raw_values()[1].as_str(),
            Some("tail-2"),
            "column 1 should match concatenation with empty prefix"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should have no more rows"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_values_empty_list_head_and_tail() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![list_val(vec![])],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    list_val(vec![string_val("a"), string_val("b")]),
                    list_val(vec![]),
                ],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    list_val(vec![string_val("v1"), string_val("v2")]),
                    list_val(vec![string_val("x"), string_val("y")]),
                ],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    list_val(vec![]),
                    list_val(vec![string_val("w1"), string_val("w2")]),
                ],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![list_val(vec![]), list_val(vec![])],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    list_val(vec![]),
                    list_val(vec![string_val("z1"), string_val("z2")]),
                ],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let row1 = result_set
            .next()
            .await
            .expect("row 1 should exist")
            .expect("row 1 should be ok");
        let list1_col0 = row1.raw_values()[0].as_list().expect("column 0 is list");
        assert_eq!(
            list1_col0.len(),
            2,
            "row 1 column 0 list length should be 2"
        );
        assert_eq!(
            list1_col0.get(0).expect("element 0").as_str(),
            Some("a"),
            "row 1 column 0 element 0 should match"
        );
        assert_eq!(
            list1_col0.get(1).expect("element 1").as_str(),
            Some("b"),
            "row 1 column 0 element 1 should match"
        );
        let list1_col1 = row1.raw_values()[1].as_list().expect("column 1 is list");
        assert_eq!(
            list1_col1.len(),
            2,
            "row 1 column 1 list length should be 2"
        );
        assert_eq!(
            list1_col1.get(0).expect("element 0").as_str(),
            Some("v1"),
            "row 1 column 1 element 0 should match"
        );
        assert_eq!(
            list1_col1.get(1).expect("element 1").as_str(),
            Some("v2"),
            "row 1 column 1 element 1 should match"
        );

        let row2 = result_set
            .next()
            .await
            .expect("row 2 should exist")
            .expect("row 2 should be ok");
        let list2_col0 = row2.raw_values()[0].as_list().expect("column 0 is list");
        assert_eq!(
            list2_col0.len(),
            2,
            "row 2 column 0 list length should be 2"
        );
        assert_eq!(
            list2_col0.get(0).expect("element 0").as_str(),
            Some("x"),
            "row 2 column 0 element 0 should match"
        );
        assert_eq!(
            list2_col0.get(1).expect("element 1").as_str(),
            Some("y"),
            "row 2 column 0 element 1 should match"
        );
        let list2_col1 = row2.raw_values()[1].as_list().expect("column 1 is list");
        assert_eq!(
            list2_col1.len(),
            2,
            "row 2 column 1 list length should be 2"
        );
        assert_eq!(
            list2_col1.get(0).expect("element 0").as_str(),
            Some("w1"),
            "row 2 column 1 element 0 should match"
        );
        assert_eq!(
            list2_col1.get(1).expect("element 1").as_str(),
            Some("w2"),
            "row 2 column 1 element 1 should match"
        );

        let row3 = result_set
            .next()
            .await
            .expect("row 3 should exist")
            .expect("row 3 should be ok");
        let list3_col0 = row3.raw_values()[0].as_list().expect("column 0 is list");
        assert!(list3_col0.is_empty(), "row 3 column 0 list should be empty");
        let list3_col1 = row3.raw_values()[1].as_list().expect("column 1 is list");
        assert_eq!(
            list3_col1.len(),
            2,
            "row 3 column 1 list length should be 2"
        );
        assert_eq!(
            list3_col1.get(0).expect("element 0").as_str(),
            Some("z1"),
            "row 3 column 1 element 0 should match"
        );
        assert_eq!(
            list3_col1.get(1).expect("element 1").as_str(),
            Some("z2"),
            "row 3 column 1 element 1 should match"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should have no more rows"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_values_bytes_and_bytes_array() -> anyhow::Result<()> {
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD as BASE64;

        let full_bytes = b"hello-chunked-bytes-world";
        let full_base64 = BASE64.encode(full_bytes);
        let (base64_part1, base64_part2) = full_base64.split_at(10);

        let element1 = BASE64.encode(b"first-elem");
        let element2_raw = b"second-chunked-element";
        let element2_base64 = BASE64.encode(element2_raw);
        let (element2_part1, element2_part2) = element2_base64.split_at(8);
        let element3 = BASE64.encode(b"third-elem");

        fn null_value() -> Value {
            Value {
                kind: Some(Kind::NullValue(0)),
            }
        }

        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val(base64_part1)],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    string_val(base64_part2),
                    list_val(vec![
                        string_val(&element1),
                        null_value(),
                        string_val(element2_part1),
                    ]),
                ],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![list_val(vec![
                    string_val(element2_part2),
                    string_val(&element3),
                ])],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let row = result_set
            .next()
            .await
            .expect("row should exist")
            .expect("row should be ok");

        assert_eq!(
            row.raw_values()[0].as_str(),
            Some(full_base64.as_str()),
            "raw bytes column should be fully assembled"
        );

        let list = row.raw_values()[1]
            .as_list()
            .expect("bytes array column should be list");
        assert_eq!(list.len(), 4, "bytes array should contain 4 elements");
        assert_eq!(
            list.get(0).expect("element 0").as_str(),
            Some(element1.as_str()),
            "element 0 should match"
        );
        assert!(
            list.get(1).expect("element 1").is_null(),
            "element 1 should be null"
        );
        assert_eq!(
            list.get(2).expect("element 2").as_str(),
            Some(element2_base64.as_str()),
            "element 2 should match assembled bytes"
        );
        assert_eq!(
            list.get(3).expect("element 3").as_str(),
            Some(element3.as_str()),
            "element 3 should match"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should have no more rows"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_values_intermediate_single_value_chunk() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("id1"), string_val("hello-")],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("world-")],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("again"), string_val("id2"), string_val("text2")],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let row1 = result_set
            .next()
            .await
            .expect("row 1 should exist")
            .expect("row 1 should be ok");
        assert_eq!(
            row1.raw_values()[0].as_str(),
            Some("id1"),
            "row 1 id should match"
        );
        assert_eq!(
            row1.raw_values()[1].as_str(),
            Some("hello-world-again"),
            "row 1 text should match concatenated across intermediate single chunk"
        );

        let row2 = result_set
            .next()
            .await
            .expect("row 2 should exist")
            .expect("row 2 should be ok");
        assert_eq!(
            row2.raw_values()[0].as_str(),
            Some("id2"),
            "row 2 id should match"
        );
        assert_eq!(
            row2.raw_values()[1].as_str(),
            Some("text2"),
            "row 2 text should match"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should have no more rows"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn retry_after_chunked_value_with_resume_token() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut mock = MockSpanner::new();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        mock.expect_execute_streaming_sql()
            .returning(move |request| {
                let current_attempt = attempts_clone.fetch_add(1, Ordering::SeqCst);
                if current_attempt == 0 {
                    let rx = adapt(vec![
                        Ok(PartialResultSet {
                            metadata: metadata(2),
                            values: vec![string_val("id1"), string_val("part1-")],
                            chunked_value: true,
                            resume_token: b"token-1".to_vec(),
                            ..Default::default()
                        }),
                        Err(Status::new(
                            GrpcCode::Unavailable,
                            "transient error during chunked scalar",
                        )),
                    ]);
                    Ok(Response::from(rx))
                } else {
                    let req = request.into_inner();
                    assert_eq!(
                        req.resume_token,
                        Bytes::from("token-1"),
                        "Expected resume token 'token-1' on stream restart"
                    );
                    let rx = adapt(vec![
                        Ok(PartialResultSet {
                            values: vec![string_val("part2-actual-")],
                            chunked_value: true,
                            resume_token: b"token-2".to_vec(),
                            ..Default::default()
                        }),
                        Ok(PartialResultSet {
                            values: vec![string_val("part3-")],
                            chunked_value: true,
                            ..Default::default()
                        }),
                        Ok(PartialResultSet {
                            values: vec![
                                string_val("part4"),
                                string_val("id2"),
                                string_val("data2"),
                            ],
                            last: true,
                            ..Default::default()
                        }),
                    ]);
                    Ok(Response::from(rx))
                }
            });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let database_client = client.database_client("db").build().await?;
        let single_use_transaction = database_client.single_use().build();

        let mut result_set = single_use_transaction
            .execute_query(Statement::builder("SELECT id, data FROM table").build())
            .await?;

        let row1 = result_set
            .next()
            .await
            .expect("row 1 should exist")
            .expect("row 1 should be ok");
        assert_eq!(
            row1.raw_values()[0].as_str(),
            Some("id1"),
            "row 1 id should match"
        );
        assert_eq!(
            row1.raw_values()[1].as_str(),
            Some("part1-part2-actual-part3-part4"),
            "row 1 data should match merged value across retry"
        );

        let row2 = result_set
            .next()
            .await
            .expect("row 2 should exist")
            .expect("row 2 should be ok");
        assert_eq!(
            row2.raw_values()[0].as_str(),
            Some("id2"),
            "row 2 id should match"
        );
        assert_eq!(
            row2.raw_values()[1].as_str(),
            Some("data2"),
            "row 2 data should match"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should have no more rows"
        );
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "query should have executed exactly 2 attempts"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn retry_after_chunked_array_with_resume_token() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut mock = MockSpanner::new();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        mock.expect_execute_streaming_sql()
            .returning(move |request| {
                let current_attempt = attempts_clone.fetch_add(1, Ordering::SeqCst);
                if current_attempt == 0 {
                    let rx = adapt(vec![
                        Ok(PartialResultSet {
                            metadata: metadata(2),
                            values: vec![
                                string_val("id1"),
                                list_val(vec![string_val("tag1"), string_val("tag2-")]),
                            ],
                            chunked_value: true,
                            resume_token: b"token-array".to_vec(),
                            ..Default::default()
                        }),
                        Err(Status::new(
                            GrpcCode::Unavailable,
                            "transient error during chunked array",
                        )),
                    ]);
                    Ok(Response::from(rx))
                } else {
                    let req = request.into_inner();
                    assert_eq!(
                        req.resume_token,
                        Bytes::from("token-array"),
                        "Expected resume token 'token-array' on stream restart"
                    );
                    let rx = adapt(vec![Ok(PartialResultSet {
                        values: vec![list_val(vec![string_val("tag2-tail"), string_val("tag3")])],
                        last: true,
                        ..Default::default()
                    })]);
                    Ok(Response::from(rx))
                }
            });

        let (address, _server) = start("127.0.0.1:0", mock).await?;

        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;

        let database_client = client.database_client("db").build().await?;
        let single_use_transaction = database_client.single_use().build();

        let mut result_set = single_use_transaction
            .execute_query(Statement::builder("SELECT id, tags FROM table").build())
            .await?;

        let row = result_set
            .next()
            .await
            .expect("row should exist")
            .expect("row should be ok");
        assert_eq!(
            row.raw_values()[0].as_str(),
            Some("id1"),
            "row id should match"
        );
        let tags = row.raw_values()[1]
            .as_list()
            .expect("tags column should be list");
        assert_eq!(tags.len(), 3, "tags list should have 3 elements");
        assert_eq!(
            tags.get(0).expect("tag 0").as_str(),
            Some("tag1"),
            "tag 0 should match"
        );
        assert_eq!(
            tags.get(1).expect("tag 1").as_str(),
            Some("tag2-tag2-tail"),
            "tag 1 should match merged continuation"
        );
        assert_eq!(
            tags.get(2).expect("tag 2").as_str(),
            Some("tag3"),
            "tag 2 should match"
        );

        assert!(
            result_set.next().await.is_none(),
            "stream should have no more rows"
        );
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "query should have executed exactly 2 attempts"
        );
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_values_incompatible_types_error() -> anyhow::Result<()> {
        fn number_val(n: f64) -> Value {
            Value {
                kind: Some(Kind::NumberValue(n)),
            }
        }

        // Test 1: StringValue chunk followed by ListValue chunk (type mismatch)
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("hello")],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![list_val(vec![string_val("world")])],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let result = result_set
            .next()
            .await
            .expect("stream should yield an error result");
        let error =
            result.expect_err("stream should fail on incompatible types for chunked values");
        let error_message = error.to_string();
        assert!(
            error_message.contains("Incompatible types for merging chunked values"),
            "Expected error message to contain 'Incompatible types for merging chunked values', but got: {error_message}"
        );

        // Test 2: Unchunkable type (NumberValue) with chunked_value=true
        let mut result_set_number = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(1),
                values: vec![number_val(42.0)],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![number_val(10.0)],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let result_number = result_set_number
            .next()
            .await
            .expect("stream should yield an error result");
        let error_number =
            result_number.expect_err("stream should fail when unchunkable number value is chunked");
        let error_message_number = error_number.to_string();
        assert!(
            error_message_number.contains("Incompatible types for merging chunked values"),
            "Expected error message to contain 'Incompatible types for merging chunked values', but got: {error_message_number}"
        );

        Ok(())
    }
    #[tokio_test_no_panics]
    async fn result_set_records_operation_and_attempt_failure_on_error_and_subsequent_poll_does_not_override()
    -> crate::Result<()> {
        let mut mock = MockSpanner::new();
        let rx = adapt(vec![
            Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("row1")],
                resume_token: b"token1".to_vec(),
                ..Default::default()
            }),
            Err(Status::aborted("lock conflict in streaming query")),
        ]);
        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock)
            .await
            .expect("Failed to start mock server");

        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");

        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();
        let mut result_set = transaction.execute_query("SELECT 1").await?;

        // First item is row1
        let first_row = result_set
            .next()
            .await
            .expect("stream should yield first row")?;
        assert_eq!(first_row.raw_values()[0].as_str(), Some("row1"));
        assert!(!result_set.inner.attempt_recorded);
        assert!(!result_set.inner.operation_recorded);

        // Second item encounters the Aborted stream error
        let second_result = result_set
            .next()
            .await
            .expect("stream should yield error result");
        assert!(second_result.is_err(), "expected error result");
        assert!(
            result_set.inner.attempt_recorded,
            "attempt must be recorded after stream error"
        );
        assert!(
            result_set.inner.operation_recorded,
            "operation must be recorded after stream error"
        );
        assert!(
            result_set.inner.seen_last,
            "stream must be marked seen_last"
        );
        assert!(
            result_set.inner.stream.is_none(),
            "stream must be fused to None"
        );

        // Third poll on fused stream returns None
        let third_poll = result_set.next().await;
        assert!(
            third_poll.is_none(),
            "subsequent poll on fused stream must return None"
        );
        assert!(
            result_set.inner.attempt_recorded,
            "attempt_recorded must remain true and not be reset"
        );
        assert!(
            result_set.inner.operation_recorded,
            "operation_recorded must remain true and not be reset"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_fails_fast_when_transaction_aborts() -> crate::Result<()> {
        let mut mock = MockSpanner::new();
        let rx = adapt(vec![
            Ok(PartialResultSet {
                metadata: metadata(1),
                values: vec![string_val("row1")],
                resume_token: b"token1".to_vec(),
                ..Default::default()
            }),
            Ok(PartialResultSet {
                values: vec![string_val("row2")],
                ..Default::default()
            }),
        ]);
        mock.expect_execute_streaming_sql()
            .return_once(move |_request| Ok(Response::from(rx)));
        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });
        let (address, _server) = start("127.0.0.1:0", mock)
            .await
            .expect("Failed to start mock server");
        let client: Spanner = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await
            .expect("Failed to build client");
        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();
        let mut result_set = transaction.execute_query("SELECT 1").await?;

        result_set.inner.aborted_state = AbortedState::new();

        let first_row = result_set
            .next()
            .await
            .expect("stream should yield first row")?;
        assert_eq!(
            first_row.raw_values()[0].as_str(),
            Some("row1"),
            "expected row1"
        );

        let aborted_error = Error::service(GaxStatus::default().set_code(GaxCode::Aborted));
        result_set.inner.record_if_aborted(&aborted_error);

        let restart_result = result_set.inner.restart_stream().await;
        let restart_error = restart_result.expect_err("restart_stream must fail fast when aborted");
        assert!(
            is_aborted(&restart_error),
            "expected Aborted error: {restart_error:?}"
        );

        let next_result = result_set
            .next()
            .await
            .expect("next must return Some error when aborted");
        let next_error = next_result.expect_err("next must return error");
        assert!(
            is_aborted(&next_error),
            "expected Aborted error: {next_error:?}"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn resumable_and_final_chunks_bypass_buffers_and_materialize_lazily() -> anyhow::Result<()>
    {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![
                    string_val("r1c1"),
                    string_val("r1c2"),
                    string_val("r2c1"),
                    string_val("r2c2"),
                ],
                resume_token: b"token-1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("r3c1"), string_val("r3c2")],
                resume_token: b"token-2".to_vec(),
                last: true,
                ..Default::default()
            },
        ])
        .await;

        // `flush_buffer` drains in place without freeing the deque, so a zero
        // capacity here confirms resumable chunks never pushed to the buffer.
        assert_eq!(
            result_set.inner.partial_result_sets_buffer.capacity(),
            0,
            "resumable chunk must bypass partial_result_sets_buffer without allocating"
        );
        assert_eq!(
            result_set.inner.pending_value_chunks.capacity(),
            0,
            "single active chunk must not allocate pending_value_chunks"
        );
        assert_eq!(
            result_set
                .inner
                .current_values
                .as_ref()
                .map(ExactSizeIterator::len),
            Some(4),
            "rows must remain unmaterialized until next() is called"
        );

        assert_next_row_values(&mut result_set, "r1c1", "r1c2").await?;
        assert_eq!(
            result_set
                .inner
                .current_values
                .as_ref()
                .map(ExactSizeIterator::len),
            Some(2),
            "first next() must consume only one row of values"
        );

        assert_next_row_values(&mut result_set, "r2c1", "r2c2").await?;
        assert!(
            result_set.inner.current_values.is_none(),
            "exhausted chunk must be released immediately"
        );

        assert_next_row_values(&mut result_set, "r3c1", "r3c2").await?;
        assert!(result_set.next().await.is_none(), "expected end of stream");
        assert_eq!(
            result_set.inner.partial_result_sets_buffer.capacity(),
            0,
            "resumable multi-chunk stream must never allocate partial_result_sets_buffer"
        );
        assert_eq!(
            result_set.inner.pending_value_chunks.capacity(),
            0,
            "sequential resumable chunks must never allocate pending_value_chunks"
        );

        let mut single_last_chunk = run_mock_query(vec![PartialResultSet {
            metadata: metadata(2),
            values: vec![string_val("only1"), string_val("only2")],
            last: true,
            ..Default::default()
        }])
        .await;
        assert_eq!(
            single_last_chunk
                .inner
                .partial_result_sets_buffer
                .capacity(),
            0,
            "final chunk without resume_token must bypass partial_result_sets_buffer"
        );
        assert_next_row_values(&mut single_last_chunk, "only1", "only2").await?;
        assert!(
            single_last_chunk.next().await.is_none(),
            "expected end of stream"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn flush_buffer_drains_in_place_and_reassembles_multi_chunk_row() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: string_metadata(5),
                values: vec![string_val("r1c0"), string_val("r1c1_part1")],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("_part2")],
                chunked_value: true,
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("_part3"), string_val("r1c2")],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![
                    string_val("r1c3"),
                    string_val("r1c4"),
                    string_val("r2c0"),
                    string_val("r2c1"),
                    string_val("r2c2"),
                    string_val("r2c3"),
                    string_val("r2c4"),
                ],
                resume_token: b"flush-token".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![],
                resume_token: b"final-token".to_vec(),
                last: true,
                ..Default::default()
            },
        ])
        .await;

        let first_row = result_set
            .next()
            .await
            .expect("expected first reassembled row")?;
        let first_values: Vec<String> = (0..5)
            .map(|index| first_row.get::<String>(index))
            .collect::<Result<_, _>>()?;
        assert_eq!(
            first_values,
            vec!["r1c0", "r1c1_part1_part2_part3", "r1c2", "r1c3", "r1c4"]
        );
        assert!(
            result_set.inner.partial_result_sets_buffer.is_empty(),
            "buffer must be empty after flush"
        );
        assert!(
            result_set.inner.partial_result_sets_buffer.capacity() > 0,
            "flush_buffer must drain in place instead of freeing the buffer"
        );
        assert!(
            result_set.inner.pending_value_chunks.is_empty(),
            "flushed chunks must be promoted into current_values as they are consumed"
        );
        assert_eq!(
            result_set
                .inner
                .current_values
                .as_ref()
                .map(ExactSizeIterator::len),
            Some(5),
            "second row from the flushing chunk must remain lazy until next() is called"
        );

        let second_row = result_set.next().await.expect("expected second row")?;
        let second_values: Vec<String> = (0..5)
            .map(|index| second_row.get::<String>(index))
            .collect::<Result<_, _>>()?;
        assert_eq!(second_values, vec!["r2c0", "r2c1", "r2c2", "r2c3", "r2c4"]);
        assert!(result_set.next().await.is_none(), "expected end of stream");

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn row_spanning_chunks_survives_stream_retry() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        let first_attempt = adapt(vec![
            Ok(PartialResultSet {
                metadata: string_metadata(3),
                values: vec![string_val("r1c0"), string_val("r1c1")],
                resume_token: b"tok-1".to_vec(),
                ..Default::default()
            }),
            // Buffered without a resume token; must be discarded on retry without
            // corrupting `partial_row` already collected from the committed chunk.
            Ok(PartialResultSet {
                values: vec![string_val("stale_r1c2")],
                ..Default::default()
            }),
            Err(Status::unavailable("transient error mid-row")),
        ]);
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(move |request| {
                assert!(request.into_inner().resume_token.is_empty());
                Ok(Response::from(first_attempt))
            });

        let second_attempt = adapt(vec![Ok(PartialResultSet {
            values: vec![
                string_val("r1c2"),
                string_val("r2c0"),
                string_val("r2c1"),
                string_val("r2c2"),
            ],
            resume_token: b"tok-2".to_vec(),
            last: true,
            ..Default::default()
        })]);
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(move |request| {
                assert_eq!(request.into_inner().resume_token, b"tok-1");
                Ok(Response::from(second_attempt))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT a, b, c")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut result_set = transaction.execute_query(statement).await?;

        let first_row = result_set.next().await.expect("expected first row")?;
        assert_eq!(first_row.get::<String>(0)?, "r1c0");
        assert_eq!(first_row.get::<String>(1)?, "r1c1");
        assert_eq!(first_row.get::<String>(2)?, "r1c2");

        let second_row = result_set.next().await.expect("expected second row")?;
        assert_eq!(second_row.get::<String>(0)?, "r2c0");
        assert_eq!(second_row.get::<String>(1)?, "r2c1");
        assert_eq!(second_row.get::<String>(2)?, "r2c2");

        assert!(result_set.next().await.is_none(), "expected end of stream");
        Ok(())
    }

    #[tokio_test_no_panics]
    async fn flush_buffer_error_clears_remaining_buffered_chunks() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            // Populates `partial_row` (1 of 2 columns) before the buffered chunks arrive.
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("p0")],
                resume_token: b"tok-0".to_vec(),
                ..Default::default()
            },
            // Flushed into `current_values`.
            PartialResultSet {
                values: vec![string_val("p1")],
                ..Default::default()
            },
            // Flushed into `pending_value_chunks` with a pending `chunked_value`.
            PartialResultSet {
                values: vec![string_val("a"), string_val("b")],
                chunked_value: true,
                ..Default::default()
            },
            // Triggers an incompatible merge mid-flush while the next chunk is still buffered.
            PartialResultSet {
                values: vec![Value {
                    kind: Some(Kind::BoolValue(true)),
                }],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("unprocessed_1"), string_val("unprocessed_2")],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("c"), string_val("d")],
                resume_token: b"flush-token".to_vec(),
                last: true,
                ..Default::default()
            },
        ])
        .await;

        assert_stream_error(
            &mut result_set,
            "Incompatible types for merging chunked values",
        )
        .await;
        assert!(
            result_set.inner.partial_result_sets_buffer.is_empty(),
            "remaining buffered chunks must be cleared after a mid-flush error"
        );
        assert_eq!(
            result_set.inner.partial_result_sets_buffer.capacity(),
            0,
            "partial_result_sets_buffer backing allocation must be released on terminal error"
        );
        assert!(
            result_set.inner.current_values.is_none(),
            "current_values must be cleared after a mid-flush error"
        );
        assert!(
            result_set.inner.pending_value_chunks.is_empty(),
            "pending_value_chunks must be cleared after a mid-flush error"
        );
        assert_eq!(
            result_set.inner.pending_value_chunks.capacity(),
            0,
            "pending_value_chunks backing allocation must be released on terminal error"
        );
        assert!(
            result_set.inner.partial_row.is_empty(),
            "partial_row must be cleared after a mid-flush error"
        );
        assert_eq!(
            result_set.inner.partial_row.capacity(),
            0,
            "partial_row backing allocation must be released on terminal error"
        );
        assert!(
            result_set.inner.chunked_value.is_none(),
            "chunked_value must be cleared after a mid-flush error"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn cancelling_next_mid_row_preserves_partial_row() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let (sender, receiver) = mpsc::channel(4);
        sender
            .send(Ok(PartialResultSet {
                metadata: string_metadata(3),
                values: vec![string_val("r1c0"), string_val("r1c1")],
                resume_token: b"tok-1".to_vec(),
                ..Default::default()
            }))
            .await?;

        mock.expect_execute_streaming_sql()
            .times(1)
            .return_once(move |_request| Ok(Response::from(receiver)));
        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();
        let mut result_set = transaction.execute_query("SELECT a, b, c").await?;

        {
            let mut pending_next = pin!(result_set.next());
            let mut context = Context::from_waker(Waker::noop());
            assert!(
                pending_next.as_mut().poll(&mut context).is_pending(),
                "next() should be pending while waiting for the rest of the row"
            );
        }
        assert!(
            result_set.inner.current_values.is_none(),
            "first chunk values must have moved into partial_row"
        );
        assert_eq!(
            result_set.inner.partial_row.len(),
            2,
            "partial_row must retain the two values already read"
        );

        sender
            .send(Ok(PartialResultSet {
                values: vec![string_val("r1c2")],
                resume_token: b"tok-2".to_vec(),
                last: true,
                ..Default::default()
            }))
            .await?;
        drop(sender);

        let row = result_set.next().await.expect("expected resumed row")?;
        assert_eq!(row.get::<String>(0)?, "r1c0");
        assert_eq!(row.get::<String>(1)?, "r1c1");
        assert_eq!(row.get::<String>(2)?, "r1c2");
        assert!(result_set.next().await.is_none(), "expected end of stream");

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn resumable_chunks_straddling_row_boundary_never_allocate_pending_queue()
    -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("r1c1"), string_val("r1c2"), string_val("r2c1")],
                resume_token: b"tok-1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("r2c2"), string_val("r3c1"), string_val("r3c2")],
                resume_token: b"tok-2".to_vec(),
                last: true,
                ..Default::default()
            },
        ])
        .await;

        assert_next_row_values(&mut result_set, "r1c1", "r1c2").await?;
        assert!(
            result_set.inner.partial_row.is_empty(),
            "partial_row must remain empty after a complete in-chunk row"
        );
        assert_next_row_values(&mut result_set, "r2c1", "r2c2").await?;
        assert!(
            result_set.inner.partial_row.is_empty(),
            "partial_row must be empty after completing the cross-chunk row"
        );
        assert_next_row_values(&mut result_set, "r3c1", "r3c2").await?;
        assert!(result_set.next().await.is_none(), "expected end of stream");
        assert_eq!(
            result_set.inner.pending_value_chunks.capacity(),
            0,
            "sequential resumable chunks straddling a row must never allocate pending_value_chunks"
        );
        assert_eq!(
            result_set.inner.partial_result_sets_buffer.capacity(),
            0,
            "resumable chunks must never allocate partial_result_sets_buffer"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn empty_intermediate_chunk_preserves_pending_chunked_value() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("r1c1"), string_val("hello-")],
                chunked_value: true,
                resume_token: b"tok-1".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![],
                chunked_value: false,
                resume_token: b"tok-2".to_vec(),
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("world")],
                resume_token: b"tok-3".to_vec(),
                last: true,
                ..Default::default()
            },
        ])
        .await;

        assert_next_row_values(&mut result_set, "r1c1", "hello-world").await?;
        assert!(result_set.next().await.is_none(), "expected end of stream");

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn final_unresumable_chunk_flushes_full_buffer() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: string_metadata(1),
                values: vec![string_val("r1")],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("r2")],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("r3")],
                last: true,
                ..Default::default()
            },
        ])
        .await;
        result_set.set_max_buffered_partial_result_sets(2);

        let mut rows = Vec::new();
        while let Some(row) = result_set.next().await {
            rows.push(row?.get::<String>(0)?);
        }
        assert_eq!(rows, vec!["r1", "r2", "r3"]);
        assert!(
            result_set.inner.partial_result_sets_buffer.is_empty(),
            "full buffer must be flushed when final unresumable chunk arrives"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn duplicate_metadata_rejected_after_buffer_overflow() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("r1c1"), string_val("r1c2")],
                ..Default::default()
            },
            PartialResultSet {
                values: vec![string_val("r2c1")],
                ..Default::default()
            },
            PartialResultSet {
                metadata: metadata(0),
                values: vec![],
                last: true,
                ..Default::default()
            },
        ])
        .await;
        result_set.set_max_buffered_partial_result_sets(1);

        assert_next_row_values(&mut result_set, "r1c1", "r1c2").await?;
        assert_stream_error(
            &mut result_set,
            "Additional metadata after first result set",
        )
        .await;

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn duplicate_metadata_rejected_before_buffer_overflow() -> anyhow::Result<()> {
        let mut result_set = run_mock_query(vec![
            PartialResultSet {
                metadata: metadata(2),
                values: vec![string_val("r1c1"), string_val("r1c2")],
                ..Default::default()
            },
            PartialResultSet {
                metadata: metadata(3),
                values: vec![string_val("r2c1"), string_val("r2c2"), string_val("r2c3")],
                last: true,
                ..Default::default()
            },
        ])
        .await;

        assert_stream_error(
            &mut result_set,
            "Additional metadata after first result set",
        )
        .await;

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn chunked_value_survives_stream_retry_discarding_stale_buffered_chunk()
    -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        let first_attempt = adapt(vec![
            Ok(PartialResultSet {
                metadata: string_metadata(2),
                values: vec![string_val("r1c0"), string_val("hello-")],
                chunked_value: true,
                resume_token: b"tok-1".to_vec(),
                ..Default::default()
            }),
            // Buffered without a resume token; must be discarded on retry without
            // mutating the committed `chunked_value`.
            Ok(PartialResultSet {
                values: vec![string_val("stale-suffix")],
                ..Default::default()
            }),
            Err(Status::unavailable("transient error mid-chunked-value")),
        ]);
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(move |request| {
                assert!(request.into_inner().resume_token.is_empty());
                Ok(Response::from(first_attempt))
            });

        let second_attempt = adapt(vec![Ok(PartialResultSet {
            values: vec![string_val("world"), string_val("r2c0"), string_val("r2c1")],
            resume_token: b"tok-2".to_vec(),
            last: true,
            ..Default::default()
        })]);
        mock.expect_execute_streaming_sql()
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(move |request| {
                assert_eq!(request.into_inner().resume_token, b"tok-1");
                Ok(Response::from(second_attempt))
            });

        mock.expect_create_session().returning(|_| {
            Ok(Response::new(Session {
                name: "session".to_string(),
                multiplexed: true,
                ..Default::default()
            }))
        });

        let (address, _server) = start("127.0.0.1:0", mock).await?;
        let client = Spanner::builder()
            .with_endpoint(address)
            .with_credentials(Anonymous::new().build())
            .build()
            .await?;
        let db_client = client.database_client("db").build().await?;
        let transaction = db_client.single_use().build();
        let mut mock_backoff = MockBackoffPolicy::new();
        mock_backoff
            .expect_on_failure()
            .returning(|_| Duration::from_nanos(1));
        let statement = Statement::builder("SELECT a, b")
            .with_backoff_policy(mock_backoff)
            .build();
        let mut result_set = transaction.execute_query(statement).await?;

        let first_row = result_set.next().await.expect("expected first row")?;
        assert_eq!(first_row.get::<String>(0)?, "r1c0");
        assert_eq!(first_row.get::<String>(1)?, "hello-world");

        let second_row = result_set.next().await.expect("expected second row")?;
        assert_eq!(second_row.get::<String>(0)?, "r2c0");
        assert_eq!(second_row.get::<String>(1)?, "r2c1");

        assert!(result_set.next().await.is_none(), "expected end of stream");
        Ok(())
    }
}
