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
use crate::model::{CacheUpdate, MultiplexedSessionPrecommitToken, ResultSetStats};
use crate::precommit::PrecommitTokenTracker;
use crate::read_only_transaction::{AbortedInfo, AbortedState, ReadContextTransactionSelector};
use crate::result_set_metadata::ResultSetMetadata;
use crate::retry_policy::{SpannerRetryPolicy, StreamIdempotency, backoff_stream_retry};
use crate::row::Row;
use crate::server_streaming::stream::PartialResultSetStream;
use bytes::Bytes;
use gaxi::prost::FromProto;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
use google_cloud_gax::options::RequestOptions as GaxRequestOptions;
use google_cloud_gax::retry_policy::RetryPolicyExt;
use http::HeaderMap;
use prost_types::Value;
use prost_types::value::Kind;
use std::collections::VecDeque;
use std::mem::take;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::time::timeout;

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
    stream: Option<PartialResultSetStream>,
    buffered_values: VecDeque<Value>,
    chunked: bool,
    seen_last: bool,
    ready_rows: VecDeque<Row>,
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
    affinity: Arc<TransactionAffinity>,
    affinity_configured: bool,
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
        let mut result_set = Self::new(params);
        if let Err(error) = result_set.init_stream().await {
            result_set.record_if_aborted(&error);
            result_set.record_current_attempt(Some(&error));
            result_set.record_operation_complete(Some(&error));
            return Err(error);
        }
        Ok(result_set)
    }

    /// Creates a new result set.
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
        let affinity_configured = affinity.is_some();
        let affinity = affinity.unwrap_or_else(|| Arc::new(TransactionAffinity::new_read_only()));

        Self {
            stream: None,
            buffered_values: VecDeque::new(),
            chunked: false,
            seen_last: false,
            ready_rows: VecDeque::new(),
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
            affinity_configured,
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
            .o11y
            .record_attempt(self.method_name, elapsed, error, Some(&self.headers));
    }

    fn record_operation_complete(&mut self, error: Option<&crate::Error>) {
        if self.operation_recorded {
            return;
        }
        self.operation_recorded = true;
        let elapsed = self.operation_start_time.elapsed();
        self.client
            .o11y
            .record_operation(self.method_name, elapsed, error);
    }

    fn record_error_and_return(&mut self, error: crate::Error) -> Option<crate::Result<Row>> {
        self.seen_last = true;
        self.stream = None;
        self.ready_rows.clear();
        self.buffered_values.clear();
        self.chunked = false;
        self.last_resume_token = Bytes::new();
        self.partial_result_sets_buffer.clear();
        self.safe_to_retry = false;
        self.record_current_attempt(Some(&error));
        self.record_operation_complete(Some(&error));
        Some(Err(error))
    }

    async fn init_stream(&mut self) -> crate::Result<()> {
        if let Err(error) = self.restart_stream().await {
            self.handle_stream_error(error).await?;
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
                    self.handle_stream_error(e).await?;
                }
                None => {
                    let err = internal_error("Query stream ended without metadata or error");
                    self.handle_stream_error(err).await?;
                }
            }
        }
    }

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
        self.local_metadata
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
        self.stats.as_ref()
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
        self.stats.as_ref().and_then(|s| {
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
        loop {
            if let Some(row) = self.ready_rows.pop_front() {
                return Some(Ok(row));
            }

            if self.seen_last {
                let stream = self.stream.take();
                if let Some(handle) = &self.tokio_handle
                    && let Some(stream) = stream
                {
                    drain_stream_in_background(handle, stream);
                }
                if let Err(error) = self.validate_stream_termination() {
                    return self.record_error_and_return(error);
                }
                self.record_current_attempt(None);
                self.record_operation_complete(None);
                return None;
            }

            if let Some(info) = self.aborted_info() {
                return self.record_error_and_return(info.to_error());
            }

            let Some(stream) = &mut self.stream else {
                return None;
            };

            let stream_result = stream.next_message().await;

            let result = match stream_result {
                Some(Ok(partial_result_set)) => self.handle_partial_result_set(partial_result_set),
                // Keep stream recovery state out of the future for each row.
                Some(Err(stream_error)) => Box::pin(self.handle_stream_error(stream_error)).await,
                None => self.handle_stream_end(),
            };

            if let Err(error) = result {
                return self.record_error_and_return(error);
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

impl ResultSet {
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

        let cache_update = partial_result_set
            .cache_update
            .take()
            .and_then(|cache_update| FromProto::<CacheUpdate>::cnv(cache_update).ok());
        self.client.observe_cache_update(cache_update);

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
            (Some(_), Some(m)) if self.last_resume_token.is_empty() => {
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
        if !partial_result_set.resume_token.is_empty() {
            self.last_resume_token = partial_result_set.resume_token.clone();
            self.safe_to_retry = true;
            self.partial_result_sets_buffer
                .push_back(partial_result_set);
            self.flush_buffer()?;
            return Ok(());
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

        if self.seen_last {
            self.flush_buffer()?;
        }

        Ok(())
    }

    fn handle_metadata(&mut self, mut m: v1::ResultSetMetadata) -> crate::Result<()> {
        let transaction = m.transaction.take();
        let meta = ResultSetMetadata::new(Some(m));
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
            // with the new error and the loop repeats, passing it through `backoff_stream_retry`
            // and applying backoff for each subsequent attempt.
            loop {
                // Restarting a stream with a valid resume token or before any rows were yielded
                // is idempotent.
                match backoff_stream_retry(
                    &mut self.gax_options,
                    self.operation_start_time,
                    &mut self.retry_count,
                    StreamIdempotency::from(self.safe_to_retry),
                    e,
                )
                .await
                {
                    Ok(()) => {
                        // Clear the buffer and restart the stream using the last
                        // resume_token that we have seen.
                        self.partial_result_sets_buffer.clear();

                        match self.restart_stream().await {
                            Ok(()) => return Ok(()),
                            Err(restart_error) => {
                                self.record_if_aborted(&restart_error);
                                e = restart_error;
                            }
                        }
                    }
                    Err(terminal_error) => {
                        e = terminal_error;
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
        if self.chunked {
            return Err(internal_error("Stream ended with chunked_value=true"));
        }
        if !self.buffered_values.is_empty() {
            return Err(internal_error("Stream ended before row is complete"));
        }
        Ok(())
    }

    fn flush_buffer(&mut self) -> crate::Result<()> {
        let mut buffer_to_flush = take(&mut self.partial_result_sets_buffer);
        while let Some(partial_result_set) = buffer_to_flush.pop_front() {
            self.process_partial_result_set(partial_result_set)?;
        }
        Ok(())
    }

    fn process_partial_result_set(
        &mut self,
        partial_result_set: PartialResultSet,
    ) -> crate::Result<()> {
        let PartialResultSet {
            stats,
            values,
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

        if values.is_empty() {
            return Ok(());
        }
        let metadata = self
            .local_metadata
            .as_ref()
            .expect("metadata is guaranteed on initialized ResultSet");
        if metadata.column_types.is_empty() {
            return Err(internal_error(
                "PartialResultSet contained values but no column metadata was provided",
            ));
        }

        let mut values_iter = values.into_iter();
        if self.chunked
            && let Some(last_val) = self.buffered_values.back_mut()
            && let Some(first_new) = values_iter.next()
        {
            merge_values(last_val, first_new)?;
        }

        self.buffered_values.extend(values_iter);
        self.chunked = chunked_value;

        let column_count = metadata.column_types.len();
        self.ready_rows
            .reserve(self.buffered_values.len() / column_count);
        while self.buffered_values.len() >= column_count {
            if self.buffered_values.len() == column_count && self.chunked {
                break;
            }

            let row_values: Vec<crate::value::Value> = self
                .buffered_values
                .drain(..column_count)
                .map(crate::value::Value)
                .collect();
            self.ready_rows.push_back(Row {
                values: row_values,
                metadata: metadata.clone(),
            });
        }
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

        self.attempt_start_time = Instant::now();
        self.attempt_recorded = false;
        self.headers.clear();

        let affinity_target =
            if self.affinity_configured || self.affinity.pinned_entry_id().is_some() {
                Some(&*self.affinity)
            } else {
                None
            };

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
                    self.gax_options.clone(),
                    affinity_target,
                );
                self.gax_options = builder.options().clone();
                builder.send().await
            }
            StreamOperation::Read(req) => {
                req.resume_token = self.last_resume_token.clone();
                let builder = self.client.streaming_read(
                    req.clone(),
                    self.gax_options.clone(),
                    affinity_target,
                );
                self.gax_options = builder.options().clone();
                builder.send().await
            }
        };
        let stream = match stream_result {
            Ok(s) => s,
            Err(e) => {
                self.record_current_attempt(Some(&e));
                return Err(e);
            }
        };
        self.headers = stream.headers().clone();
        self.stream = Some(stream);
        Ok(())
    }

    /// Returns a reference to the transaction affinity handle attached to this result set.
    #[allow(dead_code)]
    pub(crate) fn affinity(&self) -> &TransactionAffinity {
        &self.affinity
    }
}

impl Drop for ResultSet {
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
        // To prevent this, we drain the remaining trailers asynchronously in a background task.
        // Note: We only do this if seen_last is true, to prevent a background task from potentially
        // iterating through a large number of partial results.
        if self.seen_last
            && let Some(handle) = &self.tokio_handle
            && let Some(s) = self.stream.take()
        {
            drain_stream_in_background(handle, s);
        }
    }
}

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
    pub(crate) fn set_max_buffered_partial_result_sets(&mut self, limit: usize) {
        self.max_buffered_partial_result_sets = limit;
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
    use crate::statement::Statement;
    use crate::test::create_unavailable_status;
    use crate::transaction::BeginTransactionOption;
    use crate::transaction_retry_policy::is_aborted;
    use anyhow::Result;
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
    use std::time::Duration;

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
            result_set.seen_last,
            "seen_last must be true after terminal error"
        );
        assert!(
            result_set.stream.is_none(),
            "stream must be dropped after terminal error"
        );
        assert!(result_set.ready_rows.is_empty(), "ready_rows must be empty");
        assert!(
            result_set.buffered_values.is_empty(),
            "buffered_values must be empty"
        );
        assert!(!result_set.chunked, "chunked must be false");
        assert!(
            result_set.partial_result_sets_buffer.is_empty(),
            "partial_result_sets_buffer must be empty"
        );
        assert!(
            result_set.last_resume_token.is_empty(),
            "last_resume_token must be empty"
        );
        assert!(!result_set.safe_to_retry, "safe_to_retry must be false");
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
            rs.gax_options.retry_policy().is_some(),
            "Default retry policy should be applied"
        );
        assert!(
            rs.gax_options.backoff_policy().is_some(),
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
    async fn result_set_retry_exhausted_on_attempt_limit() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Err(Status::unavailable("handshake transient failure")));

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

        let statement = Statement::builder("SELECT 1")
            .with_retry_policy(SpannerRetryPolicy::new().with_attempt_limit(1))
            .build();
        let result: crate::Result<ResultSet> = transaction.execute_query(statement).await;

        assert!(
            result.is_err(),
            "execute_query must fail when retry attempt limit of 1 is exhausted"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_retry_exhausted_on_time_limit() -> anyhow::Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        mock.expect_execute_streaming_sql()
            .once()
            .in_sequence(&mut sequence)
            .returning(|_| Err(Status::unavailable("handshake transient failure")));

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

        // An expired time limit of 1ns ensures the operation start time is immediately exhausted
        let statement = Statement::builder("SELECT 1")
            .with_retry_policy(SpannerRetryPolicy::new().with_time_limit(Duration::from_nanos(1)))
            .build();
        let result: crate::Result<ResultSet> = transaction.execute_query(statement).await;

        assert!(
            result.is_err(),
            "execute_query must fail when retry time limit is exhausted"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn test_result_set_restart_send_retry_recovers() -> anyhow::Result<()> {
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
    async fn result_set_restart_permanent_error_fails_immediately() -> Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        // 1. Initial call returns row1, then encounters a transient error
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

        // 2. Restart attempt fails with permanent error (PermissionDenied)
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_request| Err(Status::permission_denied("table access revoked")));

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

        let request = ReadRequest::builder("table", vec!["id", "name"])
            .with_keys(KeySet::all())
            .build();
        let mut stream: ResultSet = transaction.execute_read(request).await?;

        let row1 = stream.next().await.expect("row1")?;
        assert_eq!(
            row1.raw_values()[0].as_str(),
            Some("row1"),
            "first row value should match 'row1'"
        );

        // Next poll triggers reconnect which fails with PermissionDenied; must fail immediately
        let result = stream.next().await;
        assert!(
            result.is_some(),
            "must return Some error when restart encounters permanent failure"
        );
        let error = result.expect("some").expect_err("must be error");
        assert!(
            error.to_string().contains("table access revoked"),
            "expected 'table access revoked', got: {error}"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_midstream_retry_exhausted_on_time_limit() -> Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        // 1. Initial call returns row1, then encounters a transient error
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

        let request = ReadRequest::builder("table", vec!["id", "name"])
            .with_keys(KeySet::all())
            .with_retry_policy(SpannerRetryPolicy::new().with_time_limit(Duration::from_nanos(1)))
            .build();
        let mut stream: ResultSet = transaction.execute_read(request).await?;

        let row1 = stream.next().await.expect("row1")?;
        assert_eq!(
            row1.raw_values()[0].as_str(),
            Some("row1"),
            "first row value should match 'row1'"
        );

        // Next poll triggers reconnect, but time limit is already exhausted
        let result = stream.next().await;
        assert!(
            result.is_some(),
            "must return Some error when time limit is exhausted during restart"
        );
        let error = result.expect("some").expect_err("must be error");
        assert!(
            error.to_string().contains("connection reset mid-stream"),
            "expected 'connection reset mid-stream', got: {error}"
        );

        Ok(())
    }

    #[tokio_test_no_panics]
    async fn result_set_restart_respects_server_retry_info() -> Result<()> {
        let mut mock = MockSpanner::new();
        let mut sequence = Sequence::new();

        // 1. Initial call returns row1, then encounters a transient error with RetryInfo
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
                    Err(create_unavailable_status(Duration::from_nanos(1))),
                ]);
                Ok(Response::from(stream))
            });

        // 2. Restart attempt succeeds and yields row2
        mock.expect_streaming_read()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_request| {
                let stream = adapt([Ok(PartialResultSet {
                    values: vec![string_val("row2"), string_val("c")],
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
        let transaction = db_client.single_use().build();

        let request = ReadRequest::builder("table", vec!["id", "name"])
            .with_keys(KeySet::all())
            .build();
        let mut stream: ResultSet = transaction.execute_read(request).await?;

        let row1 = stream.next().await.expect("row1")?;
        assert_eq!(
            row1.raw_values()[0].as_str(),
            Some("row1"),
            "first row value should match 'row1'"
        );

        let row2 = stream.next().await.expect("row2 after restart")?;
        assert_eq!(
            row2.raw_values()[0].as_str(),
            Some("row2"),
            "second row value should match 'row2'"
        );

        assert!(
            stream.next().await.is_none(),
            "stream must end after all rows yielded"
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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        db_client.o11y = Arc::new(o11y);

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
        assert!(!result_set.attempt_recorded);
        assert!(!result_set.operation_recorded);

        // Second item encounters the Aborted stream error
        let second_result = result_set
            .next()
            .await
            .expect("stream should yield error result");
        assert!(second_result.is_err(), "expected error result");
        assert!(
            result_set.attempt_recorded,
            "attempt must be recorded after stream error"
        );
        assert!(
            result_set.operation_recorded,
            "operation must be recorded after stream error"
        );
        assert!(result_set.seen_last, "stream must be marked seen_last");
        assert!(result_set.stream.is_none(), "stream must be fused to None");

        // Third poll on fused stream returns None
        let third_poll = result_set.next().await;
        assert!(
            third_poll.is_none(),
            "subsequent poll on fused stream must return None"
        );
        assert!(
            result_set.attempt_recorded,
            "attempt_recorded must remain true and not be reset"
        );
        assert!(
            result_set.operation_recorded,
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

        result_set.aborted_state = AbortedState::new();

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
        result_set.record_if_aborted(&aborted_error);

        let restart_result = result_set.restart_stream().await;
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
}
