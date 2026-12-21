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

//! Client-scoped cache for bucket metadata (`project_number` and `location`).
//!
//! Lookups are non-blocking: a cold miss spawns a single background fetch per
//! bucket and returns [`LookupResult::InFlight`] immediately. Callers can
//! re-check [`BucketMetadataCache::peek`] when a request finishes.

use crate::retry_policy::RetryableErrors;
use google_cloud_gax::error::Error;
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::retry_policy::RetryPolicy;
use google_cloud_gax::retry_result::RetryResult;
use google_cloud_gax::retry_state::RetryState;
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::AbortHandle;

/// Prefix required on bucket resource names accepted by the cache.
const BUCKET_NAME_PREFIX: &str = "projects/_/buckets/";

/// Default maximum number of cached buckets per client.
///
/// Caps memory at a few megabytes while leaving at least 9,984 evictable slots
/// when all 16 in-flight permits are pinned.
pub(crate) const DEFAULT_CAPACITY: usize = 10_000;

/// Maximum concurrent background `GetBucket` fetches per client.
///
/// Capped at 16 to avoid opening 32+ HTTP/1.1 TLS sockets or consuming roughly
/// one-third of a 1-vCPU gRPC ~100-stream budget, while giving 2x the headroom
/// of 8.
pub(crate) const MAX_IN_FLIGHT_FETCHES: usize = 16;

/// Lower bound for jittered cooldowns, in milliseconds.
const COOLDOWN_MIN_MS: u64 = 10_000;

/// Inclusive span (`max - min`) for jittered cooldowns, in milliseconds.
const COOLDOWN_SPAN_MS: u64 = 20_000;

/// Normalized location used for dual-region, multi-region, and fallback entries.
const GLOBAL_LOCATION: &str = "global";

/// Raw bucket fields returned by a metadata fetcher.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FetchedBucket {
    /// Owning project number, or a v2 `projects/{number}` resource string.
    pub(crate) project_number: Option<String>,
    /// Raw bucket location from GCS metadata (for example `"US-EAST1"`).
    pub(crate) location: String,
    /// Raw bucket location type from GCS metadata (for example `"region"`).
    pub(crate) location_type: String,
}

/// Resolved bucket metadata stored in a `Ready` or `PermanentFallback` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BucketInfo {
    /// Owning project number, or `None` when callers should use `projects/_`.
    pub(crate) project_number: Option<String>,
    /// Normalized lowercase location or `"global"`.
    pub(crate) location: String,
}

impl BucketInfo {
    /// Converts raw `GetBucket` metadata into normalized [`BucketInfo`].
    pub(crate) fn from_fetched(fetched: FetchedBucket) -> Self {
        Self {
            project_number: normalize_project_number(fetched.project_number.as_deref()),
            location: normalize_location(&fetched.location_type, &fetched.location),
        }
    }

    /// Returns the fallback metadata used for permanent client-default `403`s.
    pub(crate) fn permanent_fallback() -> Self {
        Self {
            project_number: None,
            location: GLOBAL_LOCATION.to_string(),
        }
    }

    /// Returns the project path segment (`"{number}"` or `"_"`).
    pub(crate) fn project_segment(&self) -> &str {
        self.project_number.as_deref().unwrap_or("_")
    }
}

/// Result of a non-blocking [`BucketMetadataCache::lookup`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LookupResult {
    /// Metadata is already known (`Ready` or `PermanentFallback`).
    Known(BucketInfo),
    /// A background fetch is running; callers can re-check via
    /// [`BucketMetadataCache::peek`] when the foreground request completes.
    InFlight,
    /// Metadata is unavailable without an active fetch (cooldown, missing
    /// requester-pays quota project, semaphore saturation, outside a Tokio
    /// runtime, or an unparsable bucket name). Callers should use `projects/_`
    /// and omit `location`.
    Fallback,
}

/// Fetches raw bucket metadata asynchronously for a single bucket ID.
pub(crate) trait BucketMetadataFetcher: Send + Sync + 'static {
    /// Issues a `GetBucket` lookup for `bucket_id` with an optional per-call
    /// `quota_project`.
    ///
    /// Returns an owned `'static` future so callers do not hold a strong
    /// reference to [`BucketMetadataCache`] across `.await`.
    fn fetch(
        &self,
        bucket_id: String,
        quota_project: Option<String>,
    ) -> Pin<Box<dyn Future<Output = crate::Result<FetchedBucket>> + Send + 'static>>;
}

impl<F, Fut> BucketMetadataFetcher for F
where
    F: Fn(String, Option<String>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = crate::Result<FetchedBucket>> + Send + 'static,
{
    fn fetch(
        &self,
        bucket_id: String,
        quota_project: Option<String>,
    ) -> Pin<Box<dyn Future<Output = crate::Result<FetchedBucket>> + Send + 'static>> {
        Box::pin((self)(bucket_id, quota_project))
    }
}

/// Clock source used for cooldown timestamps.
type ClockFn = Arc<dyn Fn() -> Instant + Send + Sync>;

/// Parses a GCS bucket ID from a `projects/_/buckets/{id}` resource name.
///
/// Strips only the `"projects/_/buckets/"` prefix and requires the remainder to
/// be non-empty and free of `'/'`.
pub(crate) fn parse_bucket_id(raw: &str) -> Option<&str> {
    let id = raw.strip_prefix(BUCKET_NAME_PREFIX)?;
    if id.is_empty() || id.contains('/') {
        return None;
    }
    Some(id)
}

/// Normalizes GCS bucket `location_type` and `location` into a telemetry region.
///
/// Regional and Rapid zonal buckets (`"region"` or `"zone"`, ASCII
/// case-insensitive) with a non-empty location lowercase the location directly
/// without splitting on `'-'`, preserving multi-segment TPC regions such as
/// `"u-france-east1"`. Dual-region, multi-region, and empty or unknown values
/// map to `"global"`.
pub(crate) fn normalize_location(location_type: &str, location: &str) -> String {
    if (location_type.eq_ignore_ascii_case("region") || location_type.eq_ignore_ascii_case("zone"))
        && !location.is_empty()
    {
        location.to_ascii_lowercase()
    } else {
        GLOBAL_LOCATION.to_string()
    }
}

/// Normalizes a raw `project_number` field.
///
/// Missing, empty, `"0"`, `"_"`, and malformed values map to `None` so callers
/// fall back to `projects/_`.
fn normalize_project_number(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    let id = raw.strip_prefix("projects/").unwrap_or(raw);
    if id.is_empty() || id == "0" || id == "_" || id.contains('/') {
        return None;
    }
    Some(id.to_string())
}

/// Reports whether a foreground GCS error indicates that the bucket itself was
/// not found (as opposed to an object not found).
pub(crate) fn is_bucket_not_found(err: &Error) -> bool {
    let is_not_found = err.http_status_code() == Some(404)
        || err.status().is_some_and(|s| s.code == Code::NotFound);
    if !is_not_found {
        return false;
    }

    let message = match err
        .status()
        .map(|s| s.message.as_str())
        .filter(|m| !m.is_empty())
    {
        Some(msg) => std::borrow::Cow::Borrowed(msg),
        None => match err.http_payload() {
            Some(payload) => String::from_utf8_lossy(payload),
            None => return false,
        },
    };

    let lower = message.trim().to_ascii_lowercase();
    // GCS bucket names cannot contain spaces or colons, so object-not-found
    // errors ("No such object: <bucket>/<object>") never match even when the
    // object name contains bucket-error phrases.
    if lower.contains("no such object:") {
        return false;
    }
    if lower.contains("bucket not found") || lower.contains("bucket does not exist") {
        return true;
    }
    let trimmed = lower.trim_end_matches('.');
    trimmed.starts_with("bucket ") && trimmed.ends_with(" not found")
}

/// Returns a jittered cooldown duration in `10..=30s` using `std` SipHash.
fn jittered_cooldown(salt: u64) -> Duration {
    static HASHER_STATE: LazyLock<RandomState> = LazyLock::new(RandomState::new);
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut hasher = HASHER_STATE.build_hasher();
    hasher.write_u64(salt);
    hasher.write_u64(seq);
    let offset_ms = hasher.finish() % (COOLDOWN_SPAN_MS + 1);
    Duration::from_millis(COOLDOWN_MIN_MS + offset_ms)
}

/// Arena node backing [`BoundedLruMap`].
struct Node<V> {
    key: Arc<str>,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
    pinned: bool,
}

/// `O(1)` bounded LRU map backed by a `HashMap`, arena `Vec`, and freelist.
///
/// Pinned entries stay out of the evictable doubly-linked list so LRU eviction
/// always pops `tail` in `O(1)` without ever evicting pinned entries.
struct BoundedLruMap<V> {
    capacity: usize,
    index: HashMap<Arc<str>, usize>,
    nodes: Vec<Option<Node<V>>>,
    freelist: Vec<usize>,
    /// Most-recently-used evictable (unpinned) node.
    head: Option<usize>,
    /// Least-recently-used evictable (unpinned) node.
    tail: Option<usize>,
}

impl<V> BoundedLruMap<V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            index: HashMap::new(),
            nodes: Vec::new(),
            freelist: Vec::new(),
            head: None,
            tail: None,
        }
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    fn get(&self, key: &str) -> Option<&V> {
        let &idx = self.index.get(key)?;
        self.nodes
            .get(idx)
            .and_then(Option::as_ref)
            .map(|n| &n.value)
    }

    fn get_mut(&mut self, key: &str) -> Option<&mut V> {
        let &idx = self.index.get(key)?;
        self.nodes
            .get_mut(idx)
            .and_then(Option::as_mut)
            .map(|n| &mut n.value)
    }

    fn get_mut_and_touch(&mut self, key: &str) -> Option<&mut V> {
        let &idx = self.index.get(key)?;
        self.touch(idx);
        self.nodes
            .get_mut(idx)
            .and_then(Option::as_mut)
            .map(|n| &mut n.value)
    }

    fn can_insert_new(&self) -> bool {
        self.capacity > 0 && (self.index.len() < self.capacity || self.tail.is_some())
    }

    fn insert(&mut self, key: &str, value: V, pinned: bool) -> Result<Option<V>, V> {
        if let Some(&idx) = self.index.get(key) {
            let was_pinned = self
                .nodes
                .get(idx)
                .and_then(Option::as_ref)
                .is_some_and(|n| n.pinned);
            let old = self
                .nodes
                .get_mut(idx)
                .and_then(Option::as_mut)
                .map(|n| std::mem::replace(&mut n.value, value));
            match (was_pinned, pinned) {
                (false, true) => self.pin_idx(idx),
                (true, false) => self.unpin_idx(idx),
                (false, false) => self.touch(idx),
                (true, true) => {}
            }
            return Ok(old);
        }

        if self.capacity == 0 {
            return Err(value);
        }
        if self.index.len() >= self.capacity && self.evict_lru().is_none() {
            return Err(value);
        }

        let idx = match self.freelist.pop() {
            Some(free_idx) => free_idx,
            None => {
                let next_idx = self.nodes.len();
                self.nodes.push(None);
                next_idx
            }
        };

        let shared_key: Arc<str> = Arc::from(key);
        self.nodes[idx] = Some(Node {
            key: Arc::clone(&shared_key),
            value,
            prev: None,
            next: None,
            pinned,
        });
        self.index.insert(shared_key, idx);
        if !pinned {
            self.push_front(idx);
        }
        Ok(None)
    }

    fn remove(&mut self, key: &str) -> Option<V> {
        let idx = self.index.remove(key)?;
        let was_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_some_and(|n| n.pinned);
        if !was_pinned {
            self.unlink(idx);
        }
        let node = self.nodes.get_mut(idx).and_then(Option::take)?;
        self.freelist.push(idx);
        Some(node.value)
    }

    fn unpin(&mut self, key: &str) {
        if let Some(&idx) = self.index.get(key) {
            self.unpin_idx(idx);
        }
    }

    fn values(&self) -> impl Iterator<Item = &V> {
        self.nodes
            .iter()
            .filter_map(|slot| slot.as_ref().map(|n| &n.value))
    }

    fn evict_lru(&mut self) -> Option<(Arc<str>, V)> {
        // Invariant: `tail` only points to an unpinned node.
        let idx = self.tail?;
        self.unlink(idx);
        let node = self.nodes.get_mut(idx).and_then(Option::take)?;
        self.index.remove(node.key.as_ref());
        self.freelist.push(idx);
        Some((node.key, node.value))
    }

    fn touch(&mut self, idx: usize) {
        let is_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_none_or(|n| n.pinned);
        if is_pinned || self.head == Some(idx) {
            return;
        }
        self.unlink(idx);
        self.push_front(idx);
    }

    fn pin_idx(&mut self, idx: usize) {
        let is_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_none_or(|n| n.pinned);
        if is_pinned {
            return;
        }
        self.unlink(idx);
        if let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) {
            node.pinned = true;
        }
    }

    fn unpin_idx(&mut self, idx: usize) {
        let is_pinned = self
            .nodes
            .get(idx)
            .and_then(Option::as_ref)
            .is_some_and(|n| n.pinned);
        if !is_pinned {
            return;
        }
        if let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) {
            node.pinned = false;
        }
        self.push_front(idx);
    }

    fn unlink(&mut self, idx: usize) {
        let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) else {
            return;
        };
        let prev = node.prev.take();
        let next = node.next.take();
        match prev {
            Some(p) => {
                if let Some(prev_node) = self.nodes.get_mut(p).and_then(Option::as_mut) {
                    prev_node.next = next;
                }
            }
            None => self.head = next,
        }
        match next {
            Some(n) => {
                if let Some(next_node) = self.nodes.get_mut(n).and_then(Option::as_mut) {
                    next_node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, idx: usize) {
        let old_head = self.head;
        if let Some(node) = self.nodes.get_mut(idx).and_then(Option::as_mut) {
            node.prev = None;
            node.next = old_head;
        }
        match old_head {
            Some(h) => {
                if let Some(head_node) = self.nodes.get_mut(h).and_then(Option::as_mut) {
                    head_node.prev = Some(idx);
                }
            }
            None => self.tail = Some(idx),
        }
        self.head = Some(idx);
    }
}

/// Slot payload paired with its monotonic generation token.
struct CacheEntry {
    generation: u64,
    state: EntryState,
}

/// State machine variants for a cached bucket.
enum EntryState {
    InFlight {
        // Populated immediately after `handle.spawn()` outside the mutex so a
        // shutting-down runtime dropping the future synchronously cannot
        // self-deadlock on `self.inner`.
        abort_handle: Option<AbortHandle>,
        from_negative_no_quota: bool,
    },
    Ready(BucketInfo),
    PermanentFallback,
    Cooldown {
        until: Instant,
    },
    NotFoundCooldown {
        until: Instant,
    },
    NegativeNoQuotaProject {
        retry_after: Option<Instant>,
    },
}

struct CacheState {
    entries: BoundedLruMap<CacheEntry>,
    next_generation: u64,
}

impl CacheState {
    fn new(capacity: usize) -> Self {
        Self {
            entries: BoundedLruMap::new(capacity),
            next_generation: 1,
        }
    }

    fn allocate_generation(&mut self) -> u64 {
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        generation
    }

    fn collect_in_flight_handles(&self) -> Vec<AbortHandle> {
        let mut handles = Vec::new();
        for entry in self.entries.values() {
            if let EntryState::InFlight {
                abort_handle: Some(handle),
                ..
            } = &entry.state
            {
                handles.push(handle.clone());
            }
        }
        handles
    }
}

/// Outcome of attaching a spawned task's [`AbortHandle`] in Lock 2.
enum AttachOutcome {
    Attached,
    AlreadyKnown(BucketInfo),
    Abort,
}

/// Action decided under the cache lock during [`BucketMetadataCache::lookup`].
enum LookupDecision {
    Return(LookupResult),
    Spawn {
        from_negative_no_quota: bool,
        remove_if_unspawnable: bool,
    },
}

/// Drop guard held by each background fetch task.
///
/// If the task panics or is aborted before calling [`Self::complete`], dropping
/// this guard transitions the matching generation slot to a jittered cooldown
/// when the client is still alive, or skips updating when the client is
/// shutting down.
struct ScopedInFlight {
    cache: Weak<BucketMetadataCache>,
    bucket_id: String,
    generation: u64,
    // Dropped after `Drop::drop` finishes updating the slot so active pinned
    // `InFlight` entries never exceed `MAX_IN_FLIGHT_FETCHES`.
    _permit: OwnedSemaphorePermit,
    completed: bool,
}

impl ScopedInFlight {
    fn complete(mut self, quota_project_was_set: bool, result: crate::Result<FetchedBucket>) {
        self.completed = true;
        if let Some(cache) = self.cache.upgrade() {
            cache.finish_fetch(
                &self.bucket_id,
                self.generation,
                quota_project_was_set,
                result,
            );
        }
    }
}

impl Drop for ScopedInFlight {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let Some(cache) = self.cache.upgrade() else {
            return;
        };
        cache.on_task_aborted(&self.bucket_id, self.generation);
    }
}

/// Client-scoped cache for bucket metadata (`project_number` and `location`).
pub(crate) struct BucketMetadataCache {
    inner: Mutex<CacheState>,
    in_flight_permits: Arc<Semaphore>,
    fetcher: Arc<dyn BucketMetadataFetcher>,
    clock: ClockFn,
}

impl fmt::Debug for BucketMetadataCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            inner,
            in_flight_permits,
            fetcher: _,
            clock: _,
        } = self;
        let len = inner.lock().ok().map(|state| state.entries.len());
        f.debug_struct("BucketMetadataCache")
            .field("entries", &len)
            .field("available_permits", &in_flight_permits.available_permits())
            .finish_non_exhaustive()
    }
}

impl Drop for BucketMetadataCache {
    fn drop(&mut self) {
        let handles = if let Ok(state) = self.inner.lock() {
            state.collect_in_flight_handles()
        } else {
            Vec::new()
        };
        for handle in handles {
            handle.abort();
        }
    }
}

impl BucketMetadataCache {
    /// Creates a cache with [`DEFAULT_CAPACITY`] and the system monotonic clock.
    pub(crate) fn new(fetcher: impl BucketMetadataFetcher) -> Arc<Self> {
        Self::with_capacity_and_clock(DEFAULT_CAPACITY, fetcher, Arc::new(Instant::now))
    }

    /// Creates a cache with a custom capacity and clock.
    pub(crate) fn with_capacity_and_clock(
        capacity: usize,
        fetcher: impl BucketMetadataFetcher,
        clock: ClockFn,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(CacheState::new(capacity)),
            in_flight_permits: Arc::new(Semaphore::new(MAX_IN_FLIGHT_FETCHES)),
            fetcher: Arc::new(fetcher),
            clock,
        })
    }

    /// Looks up cached metadata for `raw_bucket`, spawning at most one
    /// background fetch on a miss.
    ///
    /// Never blocks on network I/O and never panics, even outside a Tokio
    /// runtime or if the internal lock is poisoned.
    pub(crate) fn lookup(
        self: &Arc<Self>,
        raw_bucket: &str,
        quota_project: Option<&str>,
    ) -> LookupResult {
        let Some(bucket_id) = parse_bucket_id(raw_bucket) else {
            return LookupResult::Fallback;
        };

        let (handle, permit, generation) = {
            let Ok(mut state) = self.inner.lock() else {
                return LookupResult::Fallback;
            };
            let now = (self.clock)();

            let decision = match state.entries.get_mut_and_touch(bucket_id) {
                Some(entry) => match &entry.state {
                    EntryState::Ready(info) => {
                        LookupDecision::Return(LookupResult::Known(info.clone()))
                    }
                    EntryState::PermanentFallback => LookupDecision::Return(LookupResult::Known(
                        BucketInfo::permanent_fallback(),
                    )),
                    EntryState::InFlight { .. } => LookupDecision::Return(LookupResult::InFlight),
                    EntryState::Cooldown { until } | EntryState::NotFoundCooldown { until } => {
                        if now < *until {
                            LookupDecision::Return(LookupResult::Fallback)
                        } else {
                            LookupDecision::Spawn {
                                from_negative_no_quota: false,
                                remove_if_unspawnable: true,
                            }
                        }
                    }
                    EntryState::NegativeNoQuotaProject { retry_after } => {
                        if quota_project.is_none() || retry_after.is_some_and(|until| now < until) {
                            LookupDecision::Return(LookupResult::Fallback)
                        } else {
                            LookupDecision::Spawn {
                                from_negative_no_quota: true,
                                remove_if_unspawnable: false,
                            }
                        }
                    }
                },
                None => LookupDecision::Spawn {
                    from_negative_no_quota: false,
                    remove_if_unspawnable: false,
                },
            };

            let (from_negative_no_quota, remove_if_unspawnable) = match decision {
                LookupDecision::Return(result) => return result,
                LookupDecision::Spawn {
                    from_negative_no_quota,
                    remove_if_unspawnable,
                } => (from_negative_no_quota, remove_if_unspawnable),
            };

            let existing = state.entries.get(bucket_id).is_some();
            if !existing && !state.entries.can_insert_new() {
                return LookupResult::Fallback;
            }
            let Ok(handle) = Handle::try_current() else {
                if remove_if_unspawnable {
                    state.entries.remove(bucket_id);
                }
                return LookupResult::Fallback;
            };
            let Ok(permit) = Arc::clone(&self.in_flight_permits).try_acquire_owned() else {
                if remove_if_unspawnable {
                    state.entries.remove(bucket_id);
                }
                return LookupResult::Fallback;
            };

            let generation = state.allocate_generation();
            let entry = CacheEntry {
                generation,
                state: EntryState::InFlight {
                    abort_handle: None,
                    from_negative_no_quota,
                },
            };
            if state.entries.insert(bucket_id, entry, true).is_err() {
                return LookupResult::Fallback;
            }
            (handle, permit, generation)
        };

        let weak_cache = Arc::downgrade(self);
        let bucket_owned = bucket_id.to_string();
        let quota_owned = quota_project.map(str::to_owned);
        let quota_project_was_set = quota_owned.is_some();

        // Construct the guard before spawning so even an abort before the first
        // poll runs `ScopedInFlight::drop`. Spawn outside `self.inner` because
        // `Handle::spawn` on a shutting-down runtime drops the future
        // synchronously on this thread. The task is client-scoped and
        // intentionally detached from any single request span.
        let guard = ScopedInFlight {
            cache: Weak::clone(&weak_cache),
            bucket_id: bucket_owned.clone(),
            generation,
            _permit: permit,
            completed: false,
        };
        let join_handle = handle.spawn(async move {
            let fut = {
                let Some(cache) = weak_cache.upgrade() else {
                    return;
                };
                cache.fetcher.fetch(bucket_owned, quota_owned)
            };
            let result = fut.await;
            guard.complete(quota_project_was_set, result);
        });

        let abort_handle = join_handle.abort_handle();
        let attach = if let Ok(mut state) = self.inner.lock() {
            match state.entries.get_mut(bucket_id) {
                Some(entry) if entry.generation == generation => match &mut entry.state {
                    EntryState::InFlight {
                        abort_handle: slot, ..
                    } => {
                        *slot = Some(abort_handle);
                        AttachOutcome::Attached
                    }
                    EntryState::Ready(info) => AttachOutcome::AlreadyKnown(info.clone()),
                    EntryState::PermanentFallback => {
                        AttachOutcome::AlreadyKnown(BucketInfo::permanent_fallback())
                    }
                    EntryState::Cooldown { .. }
                    | EntryState::NotFoundCooldown { .. }
                    | EntryState::NegativeNoQuotaProject { .. } => AttachOutcome::Abort,
                },
                _ => AttachOutcome::Abort,
            }
        } else {
            AttachOutcome::Abort
        };

        match attach {
            AttachOutcome::Attached => LookupResult::InFlight,
            AttachOutcome::AlreadyKnown(info) => LookupResult::Known(info),
            AttachOutcome::Abort => {
                join_handle.abort();
                LookupResult::Fallback
            }
        }
    }

    /// Reads already-resolved metadata without triggering a background fetch.
    ///
    /// Safe to call inside `Drop` implementations (including span backfill):
    /// never blocks on I/O and never panics on a poisoned lock.
    pub(crate) fn peek(&self, raw_bucket: &str) -> Option<BucketInfo> {
        let bucket_id = parse_bucket_id(raw_bucket)?;
        let state = self.inner.lock().ok()?;
        match &state.entries.get(bucket_id)?.state {
            EntryState::Ready(info) => Some(info.clone()),
            EntryState::PermanentFallback => Some(BucketInfo::permanent_fallback()),
            EntryState::InFlight { .. }
            | EntryState::Cooldown { .. }
            | EntryState::NotFoundCooldown { .. }
            | EntryState::NegativeNoQuotaProject { .. } => None,
        }
    }

    /// Updates cache state after a foreground data-plane RPC returns an error.
    ///
    /// When `err` matches [`is_bucket_not_found`]:
    /// - `Ready` is evicted back to `Absent` with an advanced generation token
    ///   so recreated buckets refetch immediately.
    /// - `InFlight`, `Cooldown`, `PermanentFallback`, and
    ///   `NegativeNoQuotaProject` transition to `NotFoundCooldown` with a new
    ///   generation token (and any active `InFlight` fetch is aborted),
    ///   preventing stale pre-deletion `200 OK` resurrection and repeated
    ///   `GetBucket` storms on nonexistent buckets while [`Self::on_foreground_success`]
    ///   still restores immediate refetch on recreation.
    pub(crate) fn on_foreground_error(&self, raw_bucket: &str, err: &Error) {
        if !is_bucket_not_found(err) {
            return;
        }
        let Some(bucket_id) = parse_bucket_id(raw_bucket) else {
            return;
        };
        let abort_handle = {
            let Ok(mut state) = self.inner.lock() else {
                return;
            };
            let evict_to_absent = match state.entries.get(bucket_id).map(|e| &e.state) {
                None | Some(EntryState::NotFoundCooldown { .. }) => return,
                Some(EntryState::Ready(_)) => true,
                Some(
                    EntryState::InFlight { .. }
                    | EntryState::PermanentFallback
                    | EntryState::Cooldown { .. }
                    | EntryState::NegativeNoQuotaProject { .. },
                ) => false,
            };
            let new_generation = state.allocate_generation();
            if evict_to_absent {
                state.entries.remove(bucket_id);
                None
            } else {
                let until = (self.clock)() + jittered_cooldown(new_generation);
                let old_handle = if let Some(entry) = state.entries.get_mut(bucket_id) {
                    entry.generation = new_generation;
                    let prev =
                        std::mem::replace(&mut entry.state, EntryState::NotFoundCooldown { until });
                    match prev {
                        EntryState::InFlight { abort_handle, .. } => abort_handle,
                        _ => None,
                    }
                } else {
                    None
                };
                state.entries.unpin(bucket_id);
                old_handle
            }
        };
        if let Some(handle) = abort_handle {
            handle.abort();
        }
    }

    /// Clears a `NotFoundCooldown` entry immediately when a foreground call on
    /// `raw_bucket` succeeds.
    pub(crate) fn on_foreground_success(&self, raw_bucket: &str) {
        let Some(bucket_id) = parse_bucket_id(raw_bucket) else {
            return;
        };
        let Ok(mut state) = self.inner.lock() else {
            return;
        };
        if matches!(
            state.entries.get(bucket_id).map(|e| &e.state),
            Some(EntryState::NotFoundCooldown { .. })
        ) {
            state.entries.remove(bucket_id);
            state.allocate_generation();
        }
    }

    fn finish_fetch(
        &self,
        bucket_id: &str,
        generation: u64,
        quota_project_was_set: bool,
        result: crate::Result<FetchedBucket>,
    ) {
        let unexpected_err = {
            let Ok(mut state) = self.inner.lock() else {
                return;
            };
            let Some(entry) = state.entries.get_mut(bucket_id) else {
                return;
            };
            if entry.generation != generation {
                return;
            }
            let EntryState::InFlight {
                from_negative_no_quota,
                ..
            } = entry.state
            else {
                return;
            };

            let (next_state, unexpected_err) = match result {
                Ok(fetched) => (EntryState::Ready(BucketInfo::from_fetched(fetched)), None),
                Err(err) => {
                    let until = (self.clock)() + jittered_cooldown(generation);
                    classify_fetch_error(err, quota_project_was_set, from_negative_no_quota, until)
                }
            };
            entry.state = next_state;
            state.entries.unpin(bucket_id);
            unexpected_err
        };

        if let Some(err) = unexpected_err {
            tracing::debug!(
                error = %err,
                "unexpected non-retryable GetBucket error; entering cooldown"
            );
        }
    }

    fn on_task_aborted(&self, bucket_id: &str, generation: u64) {
        let Ok(mut state) = self.inner.lock() else {
            return;
        };
        let Some(entry) = state.entries.get_mut(bucket_id) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        let EntryState::InFlight {
            from_negative_no_quota,
            ..
        } = entry.state
        else {
            return;
        };

        let until = (self.clock)() + jittered_cooldown(generation);
        entry.state = if from_negative_no_quota {
            EntryState::NegativeNoQuotaProject {
                retry_after: Some(until),
            }
        } else {
            EntryState::Cooldown { until }
        };
        state.entries.unpin(bucket_id);
    }
}

/// Maps a failed background `GetBucket` error to the next [`EntryState`].
///
/// Returns an unexpected non-retryable [`Error`] separately so the caller can
/// log it after dropping the cache mutex.
fn classify_fetch_error(
    err: Error,
    quota_project_was_set: bool,
    from_negative_no_quota: bool,
    cooldown_until: Instant,
) -> (EntryState, Option<Error>) {
    let http_code = err.http_status_code();
    let rpc_code = err.status().map(|s| s.code);

    if http_code == Some(404) || rpc_code == Some(Code::NotFound) {
        return (
            EntryState::NotFoundCooldown {
                until: cooldown_until,
            },
            None,
        );
    }

    if from_negative_no_quota {
        return (
            EntryState::NegativeNoQuotaProject {
                retry_after: Some(cooldown_until),
            },
            None,
        );
    }

    if http_code == Some(403) || rpc_code == Some(Code::PermissionDenied) {
        let state = if quota_project_was_set {
            EntryState::Cooldown {
                until: cooldown_until,
            }
        } else {
            EntryState::PermanentFallback
        };
        return (state, None);
    }

    if http_code == Some(400)
        || matches!(
            rpc_code,
            Some(Code::InvalidArgument | Code::FailedPrecondition)
        )
    {
        let state = if quota_project_was_set {
            EntryState::Cooldown {
                until: cooldown_until,
            }
        } else {
            EntryState::NegativeNoQuotaProject { retry_after: None }
        };
        return (state, None);
    }

    if http_code == Some(401) || rpc_code == Some(Code::Unauthenticated) {
        return (
            EntryState::Cooldown {
                until: cooldown_until,
            },
            None,
        );
    }

    let unexpected_err = match RetryableErrors.on_error(&RetryState::new(true), err) {
        RetryResult::Continue(_) | RetryResult::Exhausted(_) => None,
        RetryResult::Permanent(err) => Some(err),
    };
    (
        EntryState::Cooldown {
            until: cooldown_until,
        },
        unexpected_err,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use google_cloud_gax::error::CredentialsError;
    use google_cloud_gax::error::rpc::Status;
    use http::HeaderMap;
    use std::collections::{HashSet, VecDeque};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use test_case::test_case;
    use tokio::sync::{Barrier, Notify, watch};

    static_assertions::assert_impl_all!(BucketMetadataCache: Send, Sync);

    /// Deterministic clock for cooldown tests without real sleeps.
    #[derive(Clone)]
    struct FakeClock {
        base: Instant,
        offset_ms: Arc<AtomicU64>,
    }

    impl FakeClock {
        fn new() -> Self {
            Self {
                base: Instant::now(),
                offset_ms: Arc::new(AtomicU64::new(0)),
            }
        }

        fn advance(&self, delta: Duration) {
            let ms = u64::try_from(delta.as_millis()).expect("delta fits in u64 ms");
            self.offset_ms.fetch_add(ms, Ordering::SeqCst);
        }

        fn clock_fn(&self) -> ClockFn {
            let base = self.base;
            let offset_ms = Arc::clone(&self.offset_ms);
            Arc::new(move || base + Duration::from_millis(offset_ms.load(Ordering::SeqCst)))
        }
    }

    /// Waits until all background fetch tasks have dropped their permits and
    /// finished updating the cache state.
    async fn drain_in_flight(cache: &BucketMetadataCache) {
        let permits = cache
            .in_flight_permits
            .acquire_many(MAX_IN_FLIGHT_FETCHES as u32)
            .await
            .expect("semaphore never closes");
        drop(permits);
    }

    fn bucket_name(id: &str) -> String {
        format!("{BUCKET_NAME_PREFIX}{id}")
    }

    fn sample_fetched(project: Option<&str>, location: &str, location_type: &str) -> FetchedBucket {
        FetchedBucket {
            project_number: project.map(str::to_owned),
            location: location.to_string(),
            location_type: location_type.to_string(),
        }
    }

    fn grpc_error(code: Code, message: &str) -> Error {
        Error::service(Status::default().set_code(code).set_message(message))
    }

    fn http_error(code: u16, body: &'static str) -> Error {
        Error::http(code, HeaderMap::new(), Bytes::from_static(body.as_bytes()))
    }

    fn service_http_error(code: Code, http_code: u16, message: &str) -> Error {
        Error::service_with_http_metadata(
            Status::default().set_code(code).set_message(message),
            Some(http_code),
            None,
        )
    }

    fn assert_lru_invariants<V>(map: &BoundedLruMap<V>) {
        assert!(map.index.len() <= map.capacity);
        assert_eq!(map.index.len() + map.freelist.len(), map.nodes.len());

        let mut live_indices = HashSet::new();
        let mut pinned_indices = HashSet::new();
        for (key, &idx) in &map.index {
            assert!(live_indices.insert(idx), "duplicate index {idx}");
            let node = map.nodes[idx].as_ref().expect("indexed slot must be Some");
            assert_eq!(&node.key, key);
            assert!(
                Arc::ptr_eq(&node.key, key),
                "node and index must share one Arc<str> allocation"
            );
            if node.pinned {
                assert_eq!(node.prev, None, "pinned node must have prev=None");
                assert_eq!(node.next, None, "pinned node must have next=None");
                pinned_indices.insert(idx);
            }
        }

        for &free_idx in &map.freelist {
            assert!(map.nodes[free_idx].is_none(), "freelist slot must be None");
            assert!(!live_indices.contains(&free_idx));
        }

        let mut forward = Vec::new();
        let mut cur = map.head;
        let mut prev = None;
        while let Some(idx) = cur {
            let node = map.nodes[idx].as_ref().expect("list node must be Some");
            assert!(!node.pinned, "pinned node must not be in evictable list");
            assert_eq!(node.prev, prev);
            forward.push(idx);
            assert!(
                forward.len() <= map.index.len(),
                "cycle detected in forward LRU walk"
            );
            prev = Some(idx);
            cur = node.next;
        }
        assert_eq!(prev, map.tail);

        let mut backward = Vec::new();
        let mut cur = map.tail;
        let mut next = None;
        while let Some(idx) = cur {
            let node = map.nodes[idx].as_ref().expect("list node must be Some");
            assert_eq!(node.next, next);
            backward.push(idx);
            assert!(
                backward.len() <= map.index.len(),
                "cycle detected in backward LRU walk"
            );
            next = Some(idx);
            cur = node.prev;
        }
        assert_eq!(next, map.head);
        backward.reverse();
        assert_eq!(forward, backward);
        assert_eq!(forward.len() + pinned_indices.len(), map.index.len());
    }

    // --- Parsing, location normalization, and 404 matching ---

    #[test_case("projects/_/buckets/my-bucket", Some("my-bucket"); "valid standard bucket")]
    #[test_case("projects/_/buckets/a.b_c-1", Some("a.b_c-1"); "valid punctuation")]
    #[test_case("projects/_/buckets/", None; "empty bucket id")]
    #[test_case("projects/_/buckets/my-bucket/extra", None; "nested slash")]
    #[test_case("projects/_/buckets/my-bucket/", None; "trailing slash")]
    #[test_case("projects/123456/buckets/my-bucket", None; "numeric project prefix rejected")]
    #[test_case("projects/my-project/buckets/my-bucket", None; "named project prefix rejected")]
    #[test_case("my-bucket", None; "bare bucket name")]
    #[test_case("", None; "empty input")]
    #[test_case("//storage.googleapis.com/projects/_/buckets/my-bucket", None; "full resource url")]
    fn test_parse_bucket_id(raw: &str, want: Option<&str>) {
        // Act & Assert.
        assert_eq!(parse_bucket_id(raw), want);
    }

    #[test_case("region", "US-EAST1", "us-east1"; "region uppercase")]
    #[test_case("REGION", "us-central1", "us-central1"; "region type uppercase")]
    #[test_case("zone", "US-EAST1", "us-east1"; "rapid zone uppercase")]
    #[test_case("Zone", "us-west1", "us-west1"; "rapid zone mixed case")]
    #[test_case("region", "u-france-east1", "u-france-east1"; "tpc three segment lowercase")]
    #[test_case("region", "U-FRANCE-EAST1", "u-france-east1"; "tpc three segment uppercase")]
    #[test_case("zone", "u-germany-central1", "u-germany-central1"; "tpc zonal region")]
    #[test_case("dual-region", "NAM4", "global"; "dual region maps to global")]
    #[test_case("multi-region", "US", "global"; "multi region maps to global")]
    #[test_case("MULTI-REGION", "EU", "global"; "multi region uppercase maps to global")]
    #[test_case("region", "", "global"; "region with empty location")]
    #[test_case("zone", "", "global"; "zone with empty location")]
    #[test_case("", "us-east1", "global"; "empty location type")]
    #[test_case("unknown", "us-east1", "global"; "unknown location type")]
    fn test_normalize_location(location_type: &str, location: &str, want: &str) {
        // Act & Assert.
        assert_eq!(normalize_location(location_type, location), want);
    }

    #[test_case(
        grpc_error(Code::NotFound, "Bucket not found: projects/_/buckets/b"),
        true;
        "grpc arm 1 bucket not found"
    )]
    #[test_case(
        http_error(404, "Bucket not found"),
        true;
        "http arm 1 bucket not found"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "The specified bucket does not exist."),
        true;
        "grpc arm 2 bucket does not exist"
    )]
    #[test_case(
        http_error(
            404,
            r#"{"error":{"code":404,"message":"The specified bucket does not exist."}}"#,
        ),
        true;
        "http json payload arm 2 bucket does not exist"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "Bucket my-bucket not found"),
        true;
        "grpc arm 3 bucket name not found"
    )]
    #[test_case(
        service_http_error(Code::NotFound, 404, "Bucket my-bucket not found."),
        true;
        "service http arm 3 trailing period"
    )]
    #[test_case(
        service_http_error(Code::Unknown, 404, "Bucket 'my-bucket' not found"),
        true;
        "json v1 unknown code 404 quoted bucket name"
    )]
    #[test_case(
        http_error(404, "  Bucket my-bucket not found  "),
        true;
        "http arm 3 trimmed whitespace"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/not found"),
        false;
        "object 404 with not found suffix must not match"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/logs/bucket not found"),
        false;
        "object 404 with bucket not found in object name must not match"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/logs/bucket does not exist"),
        false;
        "object 404 with bucket does not exist in object name must not match"
    )]
    #[test_case(
        http_error(
            404,
            r#"{"error":{"code":404,"message":"No such object: my-bucket/logs/bucket not found"}}"#,
        ),
        false;
        "http json object 404 with bucket not found in object name must not match"
    )]
    #[test_case(
        service_http_error(
            Code::Unknown,
            404,
            "No such object: my-bucket/logs/bucket does not exist",
        ),
        false;
        "json v1 object 404 with bucket does not exist in object name must not match"
    )]
    #[test_case(
        http_error(404, "No such object: my-bucket/not found"),
        false;
        "http object 404 with not found suffix must not match"
    )]
    #[test_case(
        grpc_error(Code::NotFound, "No such object: my-bucket/file.txt"),
        false;
        "standard object 404"
    )]
    #[test_case(
        grpc_error(Code::NotFound, ""),
        false;
        "empty not found message"
    )]
    #[test_case(
        grpc_error(Code::PermissionDenied, "Bucket not found"),
        false;
        "non 404 permission denied ignored"
    )]
    #[test_case(
        http_error(500, "The specified bucket does not exist."),
        false;
        "non 404 http 500 ignored"
    )]
    #[test_case(
        Error::timeout("deadline exceeded"),
        false;
        "timeout error ignored"
    )]
    fn test_is_bucket_not_found(err: Error, want: bool) {
        // Act & Assert.
        assert_eq!(is_bucket_not_found(&err), want);
    }

    #[test]
    fn test_jittered_cooldown_bounds_and_variance() {
        // Arrange.
        let min = Duration::from_secs(10);
        let max = Duration::from_secs(30);
        let mut seen = HashSet::new();

        // Act.
        for salt in 0..200_u64 {
            let d = jittered_cooldown(salt);
            assert!(d >= min && d <= max, "out of bounds: {d:?}");
            seen.insert(d);
        }

        // Assert.
        assert!(seen.len() > 10, "expected jitter variance, got {seen:?}");
    }

    // --- BoundedLruMap O(1) capacity, eviction order, and pinning ---

    #[test]
    fn test_bounded_lru_capacity_10000_eviction_and_pinning() {
        // Arrange: 16 pinned inserted first, then 9,984 unpinned (total 10,000).
        let mut map = BoundedLruMap::new(DEFAULT_CAPACITY);
        for i in 0..MAX_IN_FLIGHT_FETCHES {
            assert!(map.insert(&format!("pinned-{i}"), i, true).is_ok());
        }
        let unpinned_count = DEFAULT_CAPACITY - MAX_IN_FLIGHT_FETCHES;
        for i in 0..unpinned_count {
            assert!(map.insert(&format!("ready-{i}"), i, false).is_ok());
        }
        assert_eq!(map.len(), DEFAULT_CAPACITY);
        assert_lru_invariants(&map);

        // Touch `ready-0` so `ready-1` becomes the least-recently-used evictable entry.
        assert_eq!(map.get_mut_and_touch("ready-0"), Some(&mut 0));

        // Act: insert the 10,001st bucket.
        assert!(map.insert("bucket-10001", 10_001, false).is_ok());

        // Assert: capacity stays 10,000, all 16 pinned and `ready-0` survive,
        // and `ready-1` was evicted.
        assert_eq!(map.len(), DEFAULT_CAPACITY);
        for i in 0..MAX_IN_FLIGHT_FETCHES {
            assert_eq!(map.get(&format!("pinned-{i}")), Some(&i));
        }
        assert_eq!(map.get("ready-0"), Some(&0));
        assert_eq!(map.get("ready-1"), None);
        assert_eq!(map.get("bucket-10001"), Some(&10_001));
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_pin_unpin_freelist_and_all_pinned() {
        // Arrange: capacity 3 with 2 pinned slots and 1 evictable slot.
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1, true).is_ok());
        assert!(map.insert("b", 2, true).is_ok());
        assert!(map.insert("c", 3, false).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: pinning `c` leaves zero evictable slots, so inserting `d` fails safely.
        assert_eq!(map.insert("c", 30, true), Ok(Some(3)));
        assert!(!map.can_insert_new());
        assert_eq!(map.insert("d", 4, false), Err(4));
        assert_lru_invariants(&map);

        // Unpin `a`, then insert `d`: `a` is evicted and its arena slot is reused via freelist.
        map.unpin("a");
        assert!(map.can_insert_new());
        assert!(map.insert("d", 4, false).is_ok());
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("d"), Some(&4));
        assert_eq!(map.nodes.len(), 3, "freelist should reuse freed arena slot");
        assert_lru_invariants(&map);

        // Remove pinned `b` and unpinned `d`, verifying freelist tracks both.
        assert_eq!(map.remove("b"), Some(2));
        assert_eq!(map.remove("d"), Some(4));
        assert_eq!(map.len(), 1);
        assert_eq!(map.freelist.len(), 2);
        assert_lru_invariants(&map);
    }

    #[test]
    fn test_bounded_lru_unlink_head_and_middle_nodes() {
        // Arrange: 3 unpinned nodes ordered MRU -> LRU as c -> b -> a.
        let mut map = BoundedLruMap::new(3);
        assert!(map.insert("a", 1, false).is_ok());
        assert!(map.insert("b", 2, false).is_ok());
        assert!(map.insert("c", 3, false).is_ok());
        assert_lru_invariants(&map);

        // Act & Assert: touch middle node `b` (unlinks with both prev and next),
        // giving b -> c -> a.
        assert_eq!(map.get_mut_and_touch("b"), Some(&mut 2));
        assert_lru_invariants(&map);

        // Remove middle node `c` (unlinks with both prev and next), giving b -> a.
        assert_eq!(map.remove("c"), Some(3));
        assert_lru_invariants(&map);

        // Re-insert `d` as head (d -> b -> a), then remove head `d` (unlinks
        // with prev = None and next = Some), leaving b -> a.
        assert!(map.insert("d", 4, false).is_ok());
        assert_lru_invariants(&map);
        assert_eq!(map.remove("d"), Some(4));
        assert_lru_invariants(&map);

        // Re-insert `e` (e -> b -> a), then insert `f` to verify `a` is LRU.
        assert!(map.insert("e", 5, false).is_ok());
        assert!(map.insert("f", 6, false).is_ok());
        assert_eq!(map.get("a"), None);
        assert_eq!(map.get("b"), Some(&2));
        assert_eq!(map.get("e"), Some(&5));
        assert_eq!(map.get("f"), Some(&6));
        assert_lru_invariants(&map);
    }

    #[tokio::test]
    async fn test_cache_capacity_10000_with_in_flight_pinning() {
        // Arrange: pin 15 InFlight buckets first, then fill 9,985 Ready buckets
        // directly, touch `ready-0`, and trigger bucket 10,001 via `lookup`.
        let (gate_tx, gate_rx) = watch::channel(false);
        let started = Arc::new(AtomicUsize::new(0));
        let started_for_fetcher = Arc::clone(&started);
        let cache = BucketMetadataCache::new(move |_bucket_id, _quota| {
            let mut gate = gate_rx.clone();
            let started = Arc::clone(&started_for_fetcher);
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                let _ = gate.wait_for(|&open| open).await;
                Ok(sample_fetched(Some("12345"), "US-EAST1", "region"))
            }
        });

        for i in 0..15 {
            assert_eq!(
                cache.lookup(&bucket_name(&format!("inflight-{i}")), None),
                LookupResult::InFlight
            );
        }

        {
            let mut state = cache.inner.lock().expect("lock unpoisoned");
            for i in 0..(DEFAULT_CAPACITY - 15) {
                let generation = state.allocate_generation();
                let entry = CacheEntry {
                    generation,
                    state: EntryState::Ready(BucketInfo {
                        project_number: Some(i.to_string()),
                        location: "us-east1".to_string(),
                    }),
                };
                assert!(
                    state
                        .entries
                        .insert(&format!("ready-{i}"), entry, false)
                        .is_ok()
                );
            }
            assert_eq!(state.entries.len(), DEFAULT_CAPACITY);
        }

        // Touch `ready-0` so `ready-1` becomes LRU.
        assert!(matches!(
            cache.lookup(&bucket_name("ready-0"), None),
            LookupResult::Known(_)
        ));

        // Act: lookup bucket 10,001 (takes the 16th permit and evicts `ready-1`).
        assert_eq!(
            cache.lookup(&bucket_name("bucket-10001"), None),
            LookupResult::InFlight
        );

        // Assert: capacity stays 10,000, `ready-1` evicted, `ready-0` and all
        // 15 earlier `InFlight` buckets remain intact.
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert_eq!(state.entries.len(), DEFAULT_CAPACITY);
            assert!(state.entries.get("ready-1").is_none());
            assert!(state.entries.get("ready-0").is_some());
            assert!(state.entries.get("bucket-10001").is_some());
            for i in 0..15 {
                assert!(
                    matches!(
                        state
                            .entries
                            .get(&format!("inflight-{i}"))
                            .map(|e| &e.state),
                        Some(EntryState::InFlight { .. })
                    ),
                    "inflight-{i} must stay pinned"
                );
            }
            assert_lru_invariants(&state.entries);
        }

        gate_tx.send_replace(true);
        drain_in_flight(&cache).await;
        assert_eq!(started.load(Ordering::SeqCst), 16);
    }

    // --- Singleflight, Semaphore(16), and outside-Tokio behavior ---

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_atomic_singleflight_50_concurrent_cold_calls() {
        // Arrange.
        let calls = Arc::new(AtomicUsize::new(0));
        let (gate_tx, gate_rx) = watch::channel(false);
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::new(move |bucket_id, _quota| {
            let calls = Arc::clone(&calls_for_fetcher);
            let mut gate = gate_rx.clone();
            async move {
                assert_eq!(bucket_id, "hot-bucket");
                calls.fetch_add(1, Ordering::SeqCst);
                let _ = gate.wait_for(|&open| open).await;
                Ok(sample_fetched(Some("999"), "US-WEST1", "region"))
            }
        });

        let n = 50;
        let barrier = Arc::new(Barrier::new(n));
        let mut tasks = Vec::with_capacity(n);

        // Act: 50 tasks hit the cold bucket simultaneously.
        for _ in 0..n {
            let cache = Arc::clone(&cache);
            let barrier = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                cache.lookup("projects/_/buckets/hot-bucket", None)
            }));
        }

        for task in tasks {
            let result = task.await.expect("task should not panic");
            assert_eq!(result, LookupResult::InFlight);
        }

        gate_tx.send_replace(true);
        drain_in_flight(&cache).await;

        // Assert: exactly 1 fetch ran and subsequent lookups return Ready.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let want = BucketInfo {
            project_number: Some("999".to_string()),
            location: "us-west1".to_string(),
        };
        assert_eq!(
            cache.peek("projects/_/buckets/hot-bucket"),
            Some(want.clone())
        );
        assert_eq!(
            cache.lookup("projects/_/buckets/hot-bucket", None),
            LookupResult::Known(want)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_semaphore_16_saturation_leaves_excess_absent() {
        // Arrange.
        let calls = Arc::new(AtomicUsize::new(0));
        let (gate_tx, gate_rx) = watch::channel(false);
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::new(move |_bucket_id, _quota| {
            let calls = Arc::clone(&calls_for_fetcher);
            let mut gate = gate_rx.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let _ = gate.wait_for(|&open| open).await;
                Ok(sample_fetched(Some("42"), "US-EAST1", "region"))
            }
        });

        // Act: fill all 16 permits.
        for i in 0..MAX_IN_FLIGHT_FETCHES {
            assert_eq!(
                cache.lookup(&bucket_name(&format!("b-{i}")), None),
                LookupResult::InFlight
            );
        }

        // Assert: 17th bucket saturates semaphore and stays Absent.
        assert_eq!(
            cache.lookup(&bucket_name("b-16"), None),
            LookupResult::Fallback
        );
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert!(state.entries.get("b-16").is_none());
        }

        // Release all 16 fetches, then verify `b-16` succeeds on retry.
        gate_tx.send_replace(true);
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), MAX_IN_FLIGHT_FETCHES);

        assert_eq!(
            cache.lookup(&bucket_name("b-16"), None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), MAX_IN_FLIGHT_FETCHES + 1);
        assert_eq!(
            cache.peek(&bucket_name("b-16")),
            Some(BucketInfo {
                project_number: Some("42".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[test]
    fn test_outside_tokio_runtime_is_safe_and_leaves_absent() {
        // Arrange.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::new(move |_bucket_id, _quota| {
            let calls = Arc::clone(&calls_for_fetcher);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(sample_fetched(Some("77"), "US-EAST1", "region"))
            }
        });

        // Act: call lookup with no active Tokio runtime.
        let result = cache.lookup("projects/_/buckets/no-rt", None);

        // Assert: safe fallback, zero fetches, slot stays Absent.
        assert_eq!(result, LookupResult::Fallback);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert!(state.entries.get("no-rt").is_none());
        }

        // Verify a later call inside a Tokio runtime succeeds.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime builds");
        rt.block_on(async {
            assert_eq!(
                cache.lookup("projects/_/buckets/no-rt", None),
                LookupResult::InFlight
            );
            drain_in_flight(&cache).await;
            assert_eq!(
                cache.peek("projects/_/buckets/no-rt"),
                Some(BucketInfo {
                    project_number: Some("77".to_string()),
                    location: "us-east1".to_string(),
                })
            );
        });
    }

    // --- Monotonic u64 generation ABA guard ---

    #[tokio::test]
    async fn test_aba_guard_ignores_stale_200_after_foreground_404_eviction() {
        // Arrange: start a slow InFlight fetch for `recreated`.
        let clock = FakeClock::new();
        let started = Arc::new(Notify::new());
        let started_for_fetcher = Arc::clone(&started);
        let (gate_tx, gate_rx) = watch::channel(false);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, _quota| {
                let started = Arc::clone(&started_for_fetcher);
                let mut gate = gate_rx.clone();
                async move {
                    started.notify_one();
                    let _ = gate.wait_for(|&open| open).await;
                    Ok(sample_fetched(Some("111"), "US-EAST1", "region"))
                }
            },
            clock.clock_fn(),
        );

        assert_eq!(
            cache.lookup("projects/_/buckets/recreated", None),
            LookupResult::InFlight
        );
        started.notified().await;
        let old_gen = {
            let state = cache.inner.lock().expect("lock unpoisoned");
            state
                .entries
                .get("recreated")
                .expect("in-flight entry exists")
                .generation
        };

        // Act: foreground bucket-404 moves InFlight to NotFoundCooldown with an
        // advanced generation and aborts the slow task immediately while
        // `gate_tx` is still `false`.
        cache.on_foreground_error(
            "projects/_/buckets/recreated",
            &grpc_error(Code::NotFound, "Bucket recreated not found"),
        );
        tokio::time::timeout(Duration::from_secs(2), drain_in_flight(&cache))
            .await
            .expect("foreground bucket-404 must abort InFlight task and release permit");
        assert_eq!(
            cache.in_flight_permits.available_permits(),
            MAX_IN_FLIGHT_FETCHES
        );

        // Stale pre-deletion 200 OK arriving during NotFoundCooldown is ignored.
        cache.finish_fetch(
            "recreated",
            old_gen,
            false,
            Ok(sample_fetched(Some("111"), "US-EAST1", "region")),
        );
        assert_eq!(cache.peek("projects/_/buckets/recreated"), None);
        assert_eq!(
            cache.lookup("projects/_/buckets/recreated", None),
            LookupResult::Fallback
        );

        // Foreground success clears NotFoundCooldown back to Absent (advancing gen).
        cache.on_foreground_success("projects/_/buckets/recreated");

        // Stale pre-deletion 200 OK arriving while Absent does NOT resurrect.
        cache.finish_fetch(
            "recreated",
            old_gen,
            false,
            Ok(sample_fetched(Some("111"), "US-EAST1", "region")),
        );
        assert_eq!(cache.peek("projects/_/buckets/recreated"), None);
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert!(state.entries.get("recreated").is_none());
            assert!(state.next_generation > old_gen);
        }

        // Start a new fetch (new_gen) and verify stale old_gen is still ignored.
        assert_eq!(
            cache.lookup("projects/_/buckets/recreated", None),
            LookupResult::InFlight
        );
        let new_gen = {
            let state = cache.inner.lock().expect("lock unpoisoned");
            state
                .entries
                .get("recreated")
                .expect("second in-flight entry exists")
                .generation
        };
        assert!(new_gen > old_gen);

        cache.finish_fetch(
            "recreated",
            old_gen,
            false,
            Ok(sample_fetched(Some("111"), "US-EAST1", "region")),
        );
        assert_eq!(cache.peek("projects/_/buckets/recreated"), None);

        // Finish new_gen with fresh metadata, then verify stale gen, 401, 503,
        // and object-404 never overwrite or evict Ready.
        cache.finish_fetch(
            "recreated",
            new_gen,
            false,
            Ok(sample_fetched(Some("222"), "EUROPE-WEST1", "region")),
        );
        let want_new = BucketInfo {
            project_number: Some("222".to_string()),
            location: "europe-west1".to_string(),
        };
        assert_eq!(
            cache.peek("projects/_/buckets/recreated"),
            Some(want_new.clone())
        );

        cache.finish_fetch(
            "recreated",
            new_gen,
            false,
            Err(grpc_error(Code::Unauthenticated, "expired token")),
        );
        cache.finish_fetch(
            "recreated",
            new_gen,
            false,
            Err(http_error(503, "backend unavailable")),
        );
        cache.on_foreground_error(
            "projects/_/buckets/recreated",
            &grpc_error(Code::NotFound, "No such object: recreated/not found"),
        );
        assert_eq!(cache.peek("projects/_/buckets/recreated"), Some(want_new));

        gate_tx.send_replace(true);
        drain_in_flight(&cache).await;
    }

    // --- Weak shutdown abort, task panic, external abort, poisoned Mutex ---

    #[tokio::test]
    async fn test_cache_drop_aborts_in_flight_immediately_without_cooldown() {
        // Arrange: fetcher installs a drop probe and awaits `pending()`.
        struct DropProbe {
            dropped: Arc<AtomicBool>,
            notify: Arc<Notify>,
        }
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
                self.notify.notify_one();
            }
        }

        let started = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let drop_notify = Arc::new(Notify::new());

        let started_for_fetcher = Arc::clone(&started);
        let dropped_for_fetcher = Arc::clone(&dropped);
        let drop_notify_for_fetcher = Arc::clone(&drop_notify);

        let cache = BucketMetadataCache::new(move |_bucket_id, _quota| {
            let started = Arc::clone(&started_for_fetcher);
            let dropped = Arc::clone(&dropped_for_fetcher);
            let drop_notify = Arc::clone(&drop_notify_for_fetcher);
            async move {
                let _probe = DropProbe {
                    dropped,
                    notify: drop_notify,
                };
                started.notify_one();
                std::future::pending::<crate::Result<FetchedBucket>>().await
            }
        });

        let weak = Arc::downgrade(&cache);
        assert_eq!(
            cache.lookup("projects/_/buckets/hanging", None),
            LookupResult::InFlight
        );
        started.notified().await;

        // Act: drop the last Arc<BucketMetadataCache>.
        drop(cache);

        // Assert: Weak upgrade fails immediately (no reference cycle) and the
        // pending fetch future is aborted promptly.
        assert!(weak.upgrade().is_none());
        tokio::time::timeout(Duration::from_secs(2), drop_notify.notified())
            .await
            .expect("cache drop should abort in-flight task promptly");
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_task_panic_while_alive_transitions_to_cooldown() {
        // Arrange: first call panics; second call succeeds.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, _quota| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        panic!("simulated fetcher panic");
                    }
                    Ok(sample_fetched(Some("555"), "US-EAST1", "region"))
                }
            },
            clock.clock_fn(),
        );

        // Act: trigger panicking fetch and wait for ScopedInFlight::drop.
        assert_eq!(
            cache.lookup("projects/_/buckets/panicky", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        // Assert: entry is in 10..=30s Cooldown (no retry at +9s, retries at +31s).
        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/panicky", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/panicky", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.peek("projects/_/buckets/panicky"),
            Some(BucketInfo {
                project_number: Some("555".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_task_aborted_while_alive_transitions_to_cooldown() {
        // Arrange: first call starts, hangs, and is externally aborted; second succeeds.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let calls_for_fetcher = Arc::clone(&calls);
        let started_for_fetcher = Arc::clone(&started);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, _quota| {
                let calls = Arc::clone(&calls_for_fetcher);
                let started = Arc::clone(&started_for_fetcher);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        started.notify_one();
                        return std::future::pending::<crate::Result<FetchedBucket>>().await;
                    }
                    Ok(sample_fetched(Some("888"), "US-CENTRAL1", "region"))
                }
            },
            clock.clock_fn(),
        );

        assert_eq!(
            cache.lookup("projects/_/buckets/aborted", None),
            LookupResult::InFlight
        );
        started.notified().await;

        // Act: abort the running task while the client is still alive.
        let abort_handle = {
            let state = cache.inner.lock().expect("lock unpoisoned");
            match &state.entries.get("aborted").expect("entry exists").state {
                EntryState::InFlight {
                    abort_handle: Some(abort_handle),
                    ..
                } => abort_handle.clone(),
                _ => panic!("expected InFlight with abort handle"),
            }
        };
        abort_handle.abort();
        drain_in_flight(&cache).await;

        // Assert: transitioned to 10..=30s Cooldown, then recovers after 31s.
        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/aborted", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/aborted", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.peek("projects/_/buckets/aborted"),
            Some(BucketInfo {
                project_number: Some("888".to_string()),
                location: "us-central1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_task_aborted_before_first_poll_transitions_to_cooldown() {
        // Arrange: abort the spawned task before it has a chance to poll once.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, _quota| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(sample_fetched(Some("889"), "US-EAST1", "region"))
                }
            },
            clock.clock_fn(),
        );

        assert_eq!(
            cache.lookup("projects/_/buckets/pre-poll", None),
            LookupResult::InFlight
        );

        // Act: abort immediately before yielding to the runtime.
        let abort_handle = {
            let state = cache.inner.lock().expect("lock unpoisoned");
            match &state.entries.get("pre-poll").expect("entry exists").state {
                EntryState::InFlight {
                    abort_handle: Some(abort_handle),
                    ..
                } => abort_handle.clone(),
                _ => panic!("expected InFlight with abort handle"),
            }
        };
        abort_handle.abort();
        drain_in_flight(&cache).await;

        // Assert: ScopedInFlight::drop still ran and moved the slot to Cooldown.
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/pre-poll", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/pre-poll", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            cache.peek("projects/_/buckets/pre-poll"),
            Some(BucketInfo {
                project_number: Some("889".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[test]
    fn test_lookup_during_closed_tokio_runtime_does_not_deadlock() {
        // Arrange: enter a runtime handle after shutting down the runtime so
        // `Handle::try_current()` succeeds while `handle.spawn()` drops the
        // future synchronously on the calling thread.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime builds");
        let handle = rt.handle().clone();
        rt.shutdown_background();

        let cache = BucketMetadataCache::new(|_bucket_id, _quota| async {
            Ok(sample_fetched(Some("1"), "US-EAST1", "region"))
        });

        // Act.
        let result = {
            let _entered = handle.enter();
            cache.lookup("projects/_/buckets/closing", None)
        };

        // Assert: returns Fallback without deadlocking, no zombie InFlight,
        // and all semaphore permits are released.
        assert_eq!(result, LookupResult::Fallback);
        assert_eq!(
            cache.in_flight_permits.available_permits(),
            MAX_IN_FLIGHT_FETCHES
        );
        let state = cache.inner.lock().expect("lock unpoisoned");
        assert!(matches!(
            state.entries.get("closing").map(|e| &e.state),
            Some(EntryState::Cooldown { .. })
        ));
        assert_lru_invariants(&state.entries);
    }

    #[test]
    fn test_poisoned_mutex_never_panics() {
        // Arrange: poison the internal mutex from another thread.
        let cache = BucketMetadataCache::new(|_bucket_id, _quota| async {
            Ok(sample_fetched(Some("1"), "US-EAST1", "region"))
        });
        let cache_for_thread = Arc::clone(&cache);
        let res = std::thread::spawn(move || {
            let _guard = cache_for_thread.inner.lock().expect("lock unpoisoned");
            panic!("intentional poison");
        })
        .join();
        assert!(res.is_err());

        // Act & Assert: all operations and Drop succeed without panicking.
        assert_eq!(
            cache.lookup("projects/_/buckets/any", None),
            LookupResult::Fallback
        );
        assert_eq!(cache.peek("projects/_/buckets/any"), None);
        cache.on_foreground_error(
            "projects/_/buckets/any",
            &grpc_error(Code::NotFound, "Bucket not found"),
        );
        cache.on_foreground_success("projects/_/buckets/any");
        let debug = format!("{cache:?}");
        assert!(debug.contains("BucketMetadataCache"), "{debug}");
        drop(cache);
    }

    // --- State machine transitions ---

    #[test_case(Some("123456"), Some("123456"), "123456"; "numeric project number")]
    #[test_case(Some("projects/123456"), Some("123456"), "123456"; "v2 project resource")]
    #[test_case(None, None, "_"; "missing project number")]
    #[test_case(Some(""), None, "_"; "empty project number")]
    #[test_case(Some("0"), None, "_"; "zero project number")]
    #[test_case(Some("_"), None, "_"; "wildcard project number")]
    #[test_case(Some("projects/0"), None, "_"; "v2 zero project number")]
    #[test_case(Some("projects/_"), None, "_"; "v2 wildcard project number")]
    fn test_bucket_info_project_number_normalization(
        raw: Option<&str>,
        want_project: Option<&str>,
        want_segment: &str,
    ) {
        // Arrange & Act.
        let info = BucketInfo::from_fetched(sample_fetched(raw, "US-EAST1", "region"));

        // Assert.
        assert_eq!(info.project_number.as_deref(), want_project);
        assert_eq!(info.project_segment(), want_segment);
        assert_eq!(info.location, "us-east1");
    }

    #[tokio::test]
    async fn test_403_client_default_enters_permanent_fallback_without_retries() {
        // Arrange: test both HTTP 403 and gRPC PermissionDenied.
        let clock = FakeClock::new();
        for (label, err_factory) in [
            (
                "http 403",
                (|| http_error(403, "Forbidden")) as fn() -> Error,
            ),
            (
                "grpc permission denied",
                (|| grpc_error(Code::PermissionDenied, "denied")) as fn() -> Error,
            ),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let calls_for_fetcher = Arc::clone(&calls);
            let cache = BucketMetadataCache::with_capacity_and_clock(
                DEFAULT_CAPACITY,
                move |_bucket_id, _quota| {
                    let calls = Arc::clone(&calls_for_fetcher);
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Err(err_factory())
                    }
                },
                clock.clock_fn(),
            );

            // Act.
            assert_eq!(
                cache.lookup("projects/_/buckets/forbidden", None),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;

            // Assert: PermanentFallback returns projects/_ + "global", zero retries.
            let want = BucketInfo {
                project_number: None,
                location: "global".to_string(),
            };
            assert_eq!(
                cache.peek("projects/_/buckets/forbidden"),
                Some(want.clone()),
                "{label}"
            );
            clock.advance(Duration::from_secs(3600));
            assert_eq!(
                cache.lookup("projects/_/buckets/forbidden", None),
                LookupResult::Known(want.clone()),
                "{label}"
            );
            assert_eq!(
                cache.lookup("projects/_/buckets/forbidden", Some("billing-a")),
                LookupResult::Known(want),
                "{label}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1, "{label}");
        }
    }

    #[tokio::test]
    async fn test_403_per_call_quota_project_enters_cooldown_not_permanent_fallback() {
        // Arrange: per-call quota_project fails with 403; later client-default succeeds.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, quota: Option<String>| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if quota.is_some() {
                        Err(grpc_error(Code::PermissionDenied, "bad billing project"))
                    } else {
                        Ok(sample_fetched(Some("321"), "US-EAST1", "region"))
                    }
                }
            },
            clock.clock_fn(),
        );

        // Act.
        assert_eq!(
            cache.lookup("projects/_/buckets/shared", Some("bad-billing")),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        // Assert: location omitted (peek is None), stays in cooldown at +9s,
        // then recovers with client-default credentials after +31s.
        assert_eq!(cache.peek("projects/_/buckets/shared"), None);
        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/shared", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/shared", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.peek("projects/_/buckets/shared"),
            Some(BucketInfo {
                project_number: Some("321".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_400_client_default_enters_negative_no_quota_project_with_rate_limited_retries() {
        // Arrange: client-default 400 (InvalidArgument / FailedPrecondition / HTTP 400),
        // followed by a failed per-call retry, then a succeeding per-call retry.
        for (label, first_err) in [
            (
                "http 400",
                (|| http_error(400, "requester pays")) as fn() -> Error,
            ),
            (
                "grpc invalid argument",
                (|| grpc_error(Code::InvalidArgument, "missing user project")) as fn() -> Error,
            ),
            (
                "grpc failed precondition",
                (|| grpc_error(Code::FailedPrecondition, "requester pays")) as fn() -> Error,
            ),
        ] {
            let clock = FakeClock::new();
            let calls = Arc::new(AtomicUsize::new(0));
            let calls_for_fetcher = Arc::clone(&calls);
            let cache = BucketMetadataCache::with_capacity_and_clock(
                DEFAULT_CAPACITY,
                move |_bucket_id, quota: Option<String>| {
                    let calls = Arc::clone(&calls_for_fetcher);
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        match quota.as_deref() {
                            None => Err(first_err()),
                            Some("bad-billing") => {
                                Err(grpc_error(Code::PermissionDenied, "denied"))
                            }
                            Some("good-billing") => {
                                Ok(sample_fetched(Some("777"), "U-FRANCE-EAST1", "region"))
                            }
                            other => panic!("unexpected quota_project {other:?}"),
                        }
                    }
                },
                clock.clock_fn(),
            );

            // Step 1: client-default 400 -> NegativeNoQuotaProject { retry_after: None }.
            assert_eq!(
                cache.lookup("projects/_/buckets/reqpays", None),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;
            assert_eq!(cache.peek("projects/_/buckets/reqpays"), None, "{label}");

            // Step 2: subsequent client-default calls never retry, even after +1h.
            clock.advance(Duration::from_secs(3600));
            assert_eq!(
                cache.lookup("projects/_/buckets/reqpays", None),
                LookupResult::Fallback,
                "{label}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1, "{label}");

            // Step 3: first per-call quota_project retries immediately, fails ->
            // sets retry_after: Some(10..=30s).
            assert_eq!(
                cache.lookup("projects/_/buckets/reqpays", Some("bad-billing")),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;
            assert_eq!(calls.load(Ordering::SeqCst), 2, "{label}");

            // Step 4: rate-limited at +9s for another per-call quota_project.
            clock.advance(Duration::from_secs(9));
            assert_eq!(
                cache.lookup("projects/_/buckets/reqpays", Some("good-billing")),
                LookupResult::Fallback,
                "{label}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 2, "{label}");

            // Step 5: at +31s, client-default STILL never retries.
            clock.advance(Duration::from_secs(22));
            assert_eq!(
                cache.lookup("projects/_/buckets/reqpays", None),
                LookupResult::Fallback,
                "{label}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 2, "{label}");

            // Step 6: at +31s, per-call quota_project retries and reaches Ready.
            assert_eq!(
                cache.lookup("projects/_/buckets/reqpays", Some("good-billing")),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;
            assert_eq!(calls.load(Ordering::SeqCst), 3, "{label}");
            assert_eq!(
                cache.peek("projects/_/buckets/reqpays"),
                Some(BucketInfo {
                    project_number: Some("777".to_string()),
                    location: "u-france-east1".to_string(),
                }),
                "{label}"
            );
        }
    }

    #[tokio::test]
    async fn test_400_per_call_quota_project_enters_cooldown() {
        // Arrange: cold lookup with bad per-call quota_project fails with 400.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, quota: Option<String>| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    if quota.is_some() {
                        Err(http_error(400, "invalid userProject"))
                    } else {
                        Ok(sample_fetched(Some("654"), "US-EAST1", "zone"))
                    }
                }
            },
            clock.clock_fn(),
        );

        // Act.
        assert_eq!(
            cache.lookup("projects/_/buckets/normal", Some("invalid-proj")),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        // Assert: cooldown at +9s, then client-default (`None`) CAN retry at +31s.
        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/normal", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/normal", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.peek("projects/_/buckets/normal"),
            Some(BucketInfo {
                project_number: Some("654".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_401_and_retryable_errors_enter_cooldown() {
        // Arrange: cover 401, Unauthenticated, 503, 429, 408, Unavailable,
        // ResourceExhausted, timeout, IO, connect, transient credentials, and
        // an unexpected non-retryable deserialization error.
        type ErrorFactory = fn() -> Error;
        let error_cases: Vec<(&str, ErrorFactory)> = vec![
            ("http 401", || http_error(401, "unauthenticated")),
            ("grpc unauthenticated", || {
                grpc_error(Code::Unauthenticated, "invalid token")
            }),
            ("http 503", || http_error(503, "service unavailable")),
            ("http 429", || http_error(429, "too many requests")),
            ("http 408", || http_error(408, "request timeout")),
            ("grpc unavailable", || {
                grpc_error(Code::Unavailable, "unavailable")
            }),
            ("grpc resource exhausted", || {
                grpc_error(Code::ResourceExhausted, "quota")
            }),
            ("timeout", || Error::timeout("deadline")),
            ("io", || Error::io("connection reset")),
            ("connect", || Error::connect("dns failed")),
            ("transient credentials", || {
                Error::authentication(CredentialsError::from_msg(true, "retryable auth"))
            }),
            ("unexpected deser", || Error::deser("malformed payload")),
        ];

        for (label, make_err) in error_cases {
            let clock = FakeClock::new();
            let responses = Arc::new(Mutex::new(VecDeque::from([
                Err(make_err()),
                Ok(sample_fetched(Some("101"), "US-EAST1", "region")),
            ])));
            let responses_for_fetcher = Arc::clone(&responses);
            let cache = BucketMetadataCache::with_capacity_and_clock(
                DEFAULT_CAPACITY,
                move |_bucket_id, _quota| {
                    let responses = Arc::clone(&responses_for_fetcher);
                    async move {
                        responses
                            .lock()
                            .expect("lock unpoisoned")
                            .pop_front()
                            .expect("queued response")
                    }
                },
                clock.clock_fn(),
            );

            // Act: first call hits the error.
            assert_eq!(
                cache.lookup("projects/_/buckets/transient", None),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;

            // Assert: location omitted, held in cooldown at +9s, recovers at +31s.
            assert_eq!(cache.peek("projects/_/buckets/transient"), None, "{label}");
            clock.advance(Duration::from_secs(9));
            assert_eq!(
                cache.lookup("projects/_/buckets/transient", None),
                LookupResult::Fallback,
                "{label}"
            );

            clock.advance(Duration::from_secs(22));
            assert_eq!(
                cache.lookup("projects/_/buckets/transient", None),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;
            assert_eq!(
                cache.peek("projects/_/buckets/transient"),
                Some(BucketInfo {
                    project_number: Some("101".to_string()),
                    location: "us-east1".to_string(),
                }),
                "{label}"
            );
        }
    }

    #[tokio::test]
    async fn test_get_bucket_404_not_found_cooldown_cleared_on_foreground_success() {
        // Arrange: first GetBucket returns 404; second returns 200 OK.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, _quota| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        Err(grpc_error(Code::NotFound, "Bucket not found"))
                    } else {
                        Ok(sample_fetched(Some("4040"), "US-EAST1", "region"))
                    }
                }
            },
            clock.clock_fn(),
        );

        // Act: initial cold lookup hits GetBucket 404 -> NotFoundCooldown.
        assert_eq!(
            cache.lookup("projects/_/buckets/missing", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(cache.peek("projects/_/buckets/missing"), None);

        // Foreground 404 must NOT clear NotFoundCooldown (prevents GetBucket storm).
        cache.on_foreground_error(
            "projects/_/buckets/missing",
            &grpc_error(Code::NotFound, "Bucket missing not found"),
        );
        clock.advance(Duration::from_secs(5));
        assert_eq!(
            cache.lookup("projects/_/buckets/missing", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Foreground success clears NotFoundCooldown immediately (advancing gen)
        // before the 10..=30s window expires.
        let gen_before = {
            let state = cache.inner.lock().expect("lock unpoisoned");
            state.next_generation
        };
        cache.on_foreground_success("projects/_/buckets/missing");
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert!(state.entries.get("missing").is_none());
            assert!(state.next_generation > gen_before);
        }

        // Assert: next lookup immediately re-fetches and transitions to Ready.
        assert_eq!(
            cache.lookup("projects/_/buckets/missing", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.peek("projects/_/buckets/missing"),
            Some(BucketInfo {
                project_number: Some("4040".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_not_found_cooldown_expires_naturally_without_foreground_success() {
        // Arrange.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, _quota| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        Err(http_error(404, "The specified bucket does not exist."))
                    } else {
                        Ok(sample_fetched(None, "US", "multi-region"))
                    }
                }
            },
            clock.clock_fn(),
        );

        // Act.
        assert_eq!(
            cache.lookup("projects/_/buckets/later", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/later", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/later", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        // Assert.
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            cache.peek("projects/_/buckets/later"),
            Some(BucketInfo {
                project_number: None,
                location: "global".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_ready_evicted_on_foreground_bucket_404_and_refetched() {
        // Arrange: bucket is recreated in a new project and region.
        let responses = Arc::new(Mutex::new(VecDeque::from([
            Ok(sample_fetched(Some("100"), "US-EAST1", "region")),
            Ok(sample_fetched(Some("200"), "EU", "multi-region")),
        ])));
        let responses_for_fetcher = Arc::clone(&responses);
        let cache = BucketMetadataCache::new(move |_bucket_id, _quota| {
            let responses = Arc::clone(&responses_for_fetcher);
            async move {
                responses
                    .lock()
                    .expect("lock unpoisoned")
                    .pop_front()
                    .expect("queued response")
            }
        });

        assert_eq!(
            cache.lookup("projects/_/buckets/rebuilt", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(
            cache.peek("projects/_/buckets/rebuilt"),
            Some(BucketInfo {
                project_number: Some("100".to_string()),
                location: "us-east1".to_string(),
            })
        );

        // Object-404 whose object name embeds bucket-error phrases must NOT evict Ready.
        const OBJ_JSON_404: &str = concat!(
            r#"{"error":{"code":404,"#,
            r#""message":"No such object: rebuilt/logs/bucket does not exist"}}"#,
        );
        for obj_err in [
            grpc_error(
                Code::NotFound,
                "No such object: rebuilt/logs/bucket not found",
            ),
            http_error(404, OBJ_JSON_404),
        ] {
            cache.on_foreground_error("projects/_/buckets/rebuilt", &obj_err);
            assert_eq!(
                cache.peek("projects/_/buckets/rebuilt"),
                Some(BucketInfo {
                    project_number: Some("100".to_string()),
                    location: "us-east1".to_string(),
                })
            );
        }

        // Act: foreground bucket-not-found evicts Ready back to Absent.
        let gen_before = {
            let state = cache.inner.lock().expect("lock unpoisoned");
            state.next_generation
        };
        cache.on_foreground_error(
            "projects/_/buckets/rebuilt",
            &http_error(404, "The specified bucket does not exist."),
        );
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert!(state.entries.get("rebuilt").is_none());
            assert!(state.next_generation > gen_before);
        }

        // Assert: next lookup re-fetches and caches the recreated metadata.
        assert_eq!(
            cache.lookup("projects/_/buckets/rebuilt", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(
            cache.peek("projects/_/buckets/rebuilt"),
            Some(BucketInfo {
                project_number: Some("200".to_string()),
                location: "global".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_negative_no_quota_project_panic_preserves_retry_after_and_blocks_none() {
        // Arrange: client-default 400 -> NegativeNoQuotaProject, then a per-call
        // retry panics, then a later per-call retry succeeds.
        let clock = FakeClock::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |_bucket_id, quota: Option<String>| {
                let calls = Arc::clone(&calls_for_fetcher);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    match quota.as_deref() {
                        None => Err(http_error(400, "requester pays")),
                        Some("panic-billing") => panic!("simulated panic on per-call retry"),
                        Some("good-billing") => {
                            Ok(sample_fetched(Some("909"), "US-EAST1", "region"))
                        }
                        other => panic!("unexpected quota {other:?}"),
                    }
                }
            },
            clock.clock_fn(),
        );

        // Act.
        assert_eq!(
            cache.lookup("projects/_/buckets/reqpays-panic", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        assert_eq!(
            cache.lookup("projects/_/buckets/reqpays-panic", Some("panic-billing")),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        // Assert: rate-limited at +9s, client-default still blocked at +31s,
        // per-call succeeds at +31s.
        clock.advance(Duration::from_secs(9));
        assert_eq!(
            cache.lookup("projects/_/buckets/reqpays-panic", Some("good-billing")),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        clock.advance(Duration::from_secs(22));
        assert_eq!(
            cache.lookup("projects/_/buckets/reqpays-panic", None),
            LookupResult::Fallback
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        assert_eq!(
            cache.lookup("projects/_/buckets/reqpays-panic", Some("good-billing")),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(
            cache.peek("projects/_/buckets/reqpays-panic"),
            Some(BucketInfo {
                project_number: Some("909".to_string()),
                location: "us-east1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn test_invalid_bucket_names_fallback_without_fetching() {
        // Arrange.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_fetcher = Arc::clone(&calls);
        let cache = BucketMetadataCache::new(move |_bucket_id, _quota| {
            let calls = Arc::clone(&calls_for_fetcher);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(sample_fetched(Some("1"), "US-EAST1", "region"))
            }
        });

        // Act & Assert.
        for bad in [
            "",
            "bare-bucket",
            "projects/12345/buckets/my-bucket",
            "projects/_/buckets/",
            "projects/_/buckets/a/b",
        ] {
            assert_eq!(cache.lookup(bad, None), LookupResult::Fallback, "{bad}");
            assert_eq!(cache.peek(bad), None, "{bad}");
            cache.on_foreground_error(bad, &grpc_error(Code::NotFound, "Bucket not found"));
            cache.on_foreground_success(bad);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_foreground_404_moves_non_ready_entries_to_not_found_cooldown() {
        // Arrange: seed Cooldown (503), PermanentFallback (403), and
        // NegativeNoQuotaProject (400), then hit foreground bucket-404 on each.
        type ErrorFactory = fn() -> Error;
        let cases: [(&str, ErrorFactory); 3] = [
            ("cooldown", || http_error(503, "unavailable")),
            ("permanent fallback", || http_error(403, "forbidden")),
            ("negative no quota", || http_error(400, "requester pays")),
        ];

        for (label, first_err) in cases {
            let clock = FakeClock::new();
            let calls = Arc::new(AtomicUsize::new(0));
            let calls_for_fetcher = Arc::clone(&calls);
            let cache = BucketMetadataCache::with_capacity_and_clock(
                DEFAULT_CAPACITY,
                move |_bucket_id, _quota| {
                    let calls = Arc::clone(&calls_for_fetcher);
                    async move {
                        let n = calls.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            Err(first_err())
                        } else {
                            Ok(sample_fetched(Some("4242"), "US-EAST1", "region"))
                        }
                    }
                },
                clock.clock_fn(),
            );

            assert_eq!(
                cache.lookup("projects/_/buckets/non-ready", None),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1, "{label}");

            // Act: foreground bucket-404 transitions to NotFoundCooldown instead
            // of Absent, preventing immediate GetBucket storms.
            let gen_before = {
                let state = cache.inner.lock().expect("lock unpoisoned");
                state.next_generation
            };
            cache.on_foreground_error(
                "projects/_/buckets/non-ready",
                &grpc_error(Code::NotFound, "Bucket non-ready not found"),
            );
            {
                let state = cache.inner.lock().expect("lock unpoisoned");
                assert!(state.next_generation > gen_before, "{label}");
                assert!(
                    matches!(
                        state.entries.get("non-ready").map(|e| &e.state),
                        Some(EntryState::NotFoundCooldown { .. })
                    ),
                    "{label}"
                );
            }

            // Assert: lookup stays Fallback during cooldown (no refetch storm),
            // and on_foreground_success clears it immediately for 0 ms recovery.
            assert_eq!(
                cache.lookup("projects/_/buckets/non-ready", None),
                LookupResult::Fallback,
                "{label}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1, "{label}");

            cache.on_foreground_success("projects/_/buckets/non-ready");
            assert_eq!(
                cache.lookup("projects/_/buckets/non-ready", None),
                LookupResult::InFlight,
                "{label}"
            );
            drain_in_flight(&cache).await;
            assert_eq!(calls.load(Ordering::SeqCst), 2, "{label}");
            assert_eq!(
                cache.peek("projects/_/buckets/non-ready"),
                Some(BucketInfo {
                    project_number: Some("4242".to_string()),
                    location: "us-east1".to_string(),
                }),
                "{label}"
            );
        }
    }

    #[tokio::test]
    async fn test_expired_cooldown_vs_negative_no_quota_under_saturation_and_capacity() {
        // Arrange: create a cache with 1 expired Cooldown entry and 1
        // NegativeNoQuotaProject entry, then saturate all 16 permits.
        let clock = FakeClock::new();
        let (gate_tx, gate_rx) = watch::channel(false);
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |bucket_id: String, _quota| {
                let mut gate = gate_rx.clone();
                async move {
                    match bucket_id.as_str() {
                        "expired-cd" => Err(http_error(503, "transient")),
                        "neg-no-quota" => Err(http_error(400, "requester pays")),
                        _ => {
                            let _ = gate.wait_for(|&open| open).await;
                            Ok(sample_fetched(Some("1"), "US-EAST1", "region"))
                        }
                    }
                }
            },
            clock.clock_fn(),
        );

        assert_eq!(
            cache.lookup("projects/_/buckets/expired-cd", None),
            LookupResult::InFlight
        );
        assert_eq!(
            cache.lookup("projects/_/buckets/neg-no-quota", None),
            LookupResult::InFlight
        );
        drain_in_flight(&cache).await;

        // Expire the Cooldown entry, then occupy all 16 permits.
        clock.advance(Duration::from_secs(31));
        for i in 0..MAX_IN_FLIGHT_FETCHES {
            assert_eq!(
                cache.lookup(&bucket_name(&format!("busy-{i}")), None),
                LookupResult::InFlight
            );
        }

        // Act: lookup both under semaphore saturation.
        assert_eq!(
            cache.lookup("projects/_/buckets/expired-cd", None),
            LookupResult::Fallback
        );
        assert_eq!(
            cache.lookup("projects/_/buckets/neg-no-quota", Some("billing-a")),
            LookupResult::Fallback
        );

        // Assert: expired Cooldown was removed to Absent, while
        // NegativeNoQuotaProject was preserved.
        {
            let state = cache.inner.lock().expect("lock unpoisoned");
            assert!(state.entries.get("expired-cd").is_none());
            assert!(matches!(
                state.entries.get("neg-no-quota").map(|e| &e.state),
                Some(EntryState::NegativeNoQuotaProject { retry_after: None })
            ));
        }

        gate_tx.send_replace(true);
        drain_in_flight(&cache).await;

        // Verify small-capacity all-pinned cache hits `!can_insert_new()` safely.
        let (pin_tx, pin_rx) = watch::channel(false);
        let tiny = BucketMetadataCache::with_capacity_and_clock(
            2,
            move |_bucket_id, _quota| {
                let mut gate = pin_rx.clone();
                async move {
                    let _ = gate.wait_for(|&open| open).await;
                    Ok(sample_fetched(Some("1"), "US-EAST1", "region"))
                }
            },
            clock.clock_fn(),
        );
        assert_eq!(
            tiny.lookup("projects/_/buckets/p1", None),
            LookupResult::InFlight
        );
        assert_eq!(
            tiny.lookup("projects/_/buckets/p2", None),
            LookupResult::InFlight
        );
        assert_eq!(
            tiny.lookup("projects/_/buckets/p3", None),
            LookupResult::Fallback
        );
        assert_eq!(
            tiny.in_flight_permits.available_permits(),
            MAX_IN_FLIGHT_FETCHES - 2
        );
        pin_tx.send_replace(true);
        drain_in_flight(&tiny).await;
    }

    #[test]
    fn test_expired_cooldown_removed_outside_tokio_while_negative_no_quota_preserved() {
        // Arrange: seed an expired Cooldown and a NegativeNoQuotaProject inside
        // a temporary runtime, then test lookups after exiting the runtime.
        let clock = FakeClock::new();
        let cache = BucketMetadataCache::with_capacity_and_clock(
            DEFAULT_CAPACITY,
            move |bucket_id: String, _quota| async move {
                if bucket_id == "expired-cd" {
                    Err(http_error(503, "transient"))
                } else {
                    Err(http_error(400, "requester pays"))
                }
            },
            clock.clock_fn(),
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime builds");
        rt.block_on(async {
            assert_eq!(
                cache.lookup("projects/_/buckets/expired-cd", None),
                LookupResult::InFlight
            );
            assert_eq!(
                cache.lookup("projects/_/buckets/neg-no-quota", None),
                LookupResult::InFlight
            );
            drain_in_flight(&cache).await;
        });
        drop(rt);
        clock.advance(Duration::from_secs(31));

        // Act: lookup outside any Tokio runtime.
        assert_eq!(
            cache.lookup("projects/_/buckets/expired-cd", None),
            LookupResult::Fallback
        );
        assert_eq!(
            cache.lookup("projects/_/buckets/neg-no-quota", Some("billing-a")),
            LookupResult::Fallback
        );

        // Assert: expired Cooldown cleaned to Absent; NegativeNoQuotaProject kept.
        let state = cache.inner.lock().expect("lock unpoisoned");
        assert!(state.entries.get("expired-cd").is_none());
        assert!(matches!(
            state.entries.get("neg-no-quota").map(|e| &e.state),
            Some(EntryState::NegativeNoQuotaProject { retry_after: None })
        ));
    }
}
