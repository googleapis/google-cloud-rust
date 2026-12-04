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

//! The token cache

use crate::Result;
use crate::credentials::{CacheableResource, EntityTag};
use crate::errors;
use crate::token::{CachedTokenProvider, Token, TokenProvider};
use http::Extensions;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio::time::{Duration, Instant, sleep};

type TokenState = Option<Result<(Token, EntityTag)>>;

// Different MDS(Metadata Service) backends have different policies to
// determine when to refresh a token. Most MDS' refresh token 5 mins before
// expiry, except for Serverless which refresh tokens 4 mins before
// expiry. So we are using 4 mins as the staleness limit for our refresh logic.
const NORMAL_REFRESH_SLACK: Duration = Duration::from_secs(240);
const SHORT_REFRESH_SLACK: Duration = Duration::from_secs(10);

#[derive(Debug)]
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug)]
struct RefreshHandle {
    rx_token: watch::Receiver<TokenState>,
    _abort_guard: AbortOnDrop,
}

struct TokenCacheInner {
    token_provider: Arc<dyn TokenProvider>,
    refresh_task: Mutex<Option<RefreshHandle>>,
}

impl std::fmt::Debug for TokenCacheInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenCacheInner")
            .field("refresh_task", &self.refresh_task)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TokenCache {
    inner: Arc<TokenCacheInner>,
}

impl TokenCache {
    pub(crate) fn new<T>(inner: T) -> Self
    where
        T: TokenProvider + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(TokenCacheInner {
                token_provider: Arc::new(inner),
                refresh_task: Mutex::new(None),
            }),
        }
    }

    fn spawn_refresh_handle(&self) -> RefreshHandle {
        let (tx_token, rx_token) = watch::channel::<TokenState>(None);
        let handle =
            tokio::spawn(refresh_task(self.inner.token_provider.clone(), tx_token)).abort_handle();
        RefreshHandle {
            rx_token,
            _abort_guard: AbortOnDrop(handle),
        }
    }

    fn receiver(&self) -> (watch::Receiver<TokenState>, bool) {
        let mut guard = self
            .inner
            .refresh_task
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(handle) = guard.as_ref() {
            return (handle.rx_token.clone(), false);
        }
        let handle = self.spawn_refresh_handle();
        let rx = handle.rx_token.clone();
        *guard = Some(handle);
        (rx, true)
    }

    fn respawn_if_same(
        &self,
        dead_rx: &watch::Receiver<TokenState>,
    ) -> watch::Receiver<TokenState> {
        let mut guard = self
            .inner
            .refresh_task
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(handle) = guard.as_ref()
            && !handle.rx_token.same_channel(dead_rx)
        {
            return handle.rx_token.clone();
        }
        let handle = self.spawn_refresh_handle();
        let rx = handle.rx_token.clone();
        let old_handle = guard.replace(handle);
        drop(guard);
        drop(old_handle);
        rx
    }

    async fn latest_token_and_entity_tag(&self) -> Result<(Token, EntityTag)> {
        let (mut rx, spawned) = self.receiver();
        // Use `has_changed().is_err()` rather than `is_closed()` (added after the
        // workspace's minimum `tokio` version); it checks whether all senders have
        // been dropped without mutating `rx`'s seen version.
        let closed_before_read = !spawned && rx.has_changed().is_err();
        if let Some(result) = usable_token(rx.borrow_and_update().clone(), closed_before_read) {
            return result;
        }

        if closed_before_read {
            rx = self.respawn_if_same(&rx);
            // If another caller already respawned and the new task has already
            // published a usable result, return it instead of waiting for a
            // subsequent refresh.
            if let Some(result) = usable_token(rx.borrow_and_update().clone(), false) {
                return result;
            }
        }

        wait_for_next_token(rx).await
    }
}

#[async_trait::async_trait]
impl CachedTokenProvider for TokenCache {
    async fn token(&self, extensions: Extensions) -> Result<CacheableResource<Token>> {
        let (data, entity_tag) = self.latest_token_and_entity_tag().await?;
        match extensions.get::<EntityTag>() {
            Some(tag) if entity_tag.eq(tag) => Ok(CacheableResource::NotModified),
            _ => Ok(CacheableResource::New { entity_tag, data }),
        }
    }
}

fn usable_token(
    token_state: TokenState,
    closed_before_read: bool,
) -> Option<Result<(Token, EntityTag)>> {
    match token_state {
        Some(Ok((token, tag))) => match token.expires_at {
            None => Some(Ok((token, tag))),
            Some(e) if e < Instant::now() => None,
            Some(_) => Some(Ok((token, tag))),
        },
        // `refresh_task` only exits intentionally on permanent errors. A closed
        // channel holding a transient error means the task terminated abnormally
        // (e.g., runtime shutdown) and should be respawned.
        Some(Err(e)) if closed_before_read && e.is_transient() => None,
        // An error in the result is still a valid result to propagate to the client library.
        Some(Err(e)) => Some(Err(e)),
        None => None,
    }
}

async fn wait_for_next_token(
    mut rx_token: watch::Receiver<TokenState>,
) -> Result<(Token, EntityTag)> {
    rx_token
        .changed()
        .await
        .map_err(|_| errors::non_retryable_from_str("token refresh task exited unexpectedly"))?;
    let token_result = rx_token.borrow().clone();

    token_result.unwrap_or_else(|| {
        Err(errors::non_retryable_from_str(
            "token refresh channel updated without a token",
        ))
    })
}

fn current_expiration(tx_token: &watch::Sender<TokenState>) -> Option<Instant> {
    tx_token
        .borrow()
        .as_ref()
        .and_then(|r| r.as_ref().ok())
        .and_then(|(token, _)| token.expires_at)
}

async fn refresh_task<T>(token_provider: Arc<T>, tx_token: watch::Sender<TokenState>)
where
    T: TokenProvider + ?Sized + Send + Sync + 'static,
{
    loop {
        if tx_token.receiver_count() == 0 {
            // If there are no receivers, we can terminate the loop early.
            return;
        }
        let (expires_at, tagged) = match token_provider.token().await {
            // The easy case, we got a new valid token, that is handled in the body of the loop. The
            // errors are handled here.
            Ok(token) => (token.expires_at, Ok((token, EntityTag::new()))),
            Err(e) if !e.is_transient() => {
                // This is a permanent error. The loop needs to terminate, but first wait until the
                // current token expires (if applicable) before setting the result.
                //
                // If the error was misclassified as permanent, that is a bug in the retry policy
                // and better fixed there than implemented as a workaround here.
                if let Some(deadline) = current_expiration(&tx_token) {
                    tokio::time::sleep_until(deadline).await;
                }
                let _ = tx_token.send(Some(Err(e)));
                return;
            }
            Err(e) => {
                // On transient errors, even if the retry policy is exhausted, we want to continue
                // running this retry loop.
                //
                // Stopping the loop may leave the credentials in an unrecoverable state (see
                // #4541). We considered using a notification to wake up the next time a caller
                // wants to retrieve a token, but that seemed prone to deadlocks. We may implement
                // this as an improvement (#4593).
                let short = Instant::now() + SHORT_REFRESH_SLACK;
                // We need to sleep until the current token expires or the next short refresh slack,
                // whichever happens first.
                //
                // We need to publish the error if the current token expired, or there was no prior
                // token.
                match current_expiration(&tx_token) {
                    None => {
                        // There is no cached token, replace the cache with the error.
                        let _ = tx_token.send(Some(Err(e)));
                    }
                    Some(d) if d < Instant::now() => {
                        // Already expired, replace the cached token with the error.
                        let _ = tx_token.send(Some(Err(e)));
                    }
                    Some(d) if d < short => {
                        // First, wait until it expires, then replace the cached token with the
                        // error, and then continue sleeping.
                        tokio::time::sleep_until(d).await;
                        let _ = tx_token.send(Some(Err(e)));
                    }
                    Some(_d) => {
                        // The current token is valid and will not expire before the next refresh
                        // attempt, leave it as-is.
                    }
                }
                tokio::time::sleep_until(short).await;
                continue;
            }
        };

        let _ = tx_token.send(Some(tagged));

        let Some(expiry) = expires_at else {
            // If there is no expiry, the token is valid forever, so no need to refresh
            // TODO(#1553): Validate that all auth backends provide expiry and make expiry not optional.
            break;
        };

        let time_until_expiry = expiry.checked_duration_since(Instant::now());
        match time_until_expiry {
            Some(time) if time > NORMAL_REFRESH_SLACK => {
                sleep(time - NORMAL_REFRESH_SLACK).await;
            }
            _ => {
                // If expiry is less than 4 mins (or already expired), try to refresh every 10 seconds.
                // This is to handle cases where MDS **repeatedly** returns about-to-expire or expired tokens.
                sleep(SHORT_REFRESH_SLACK).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::token::tests::MockTokenProvider;
    use google_cloud_gax::error::CredentialsError;
    use std::ops::{Add, Sub};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::{Duration, Instant};

    static TOKEN_VALID_DURATION: Duration = Duration::from_secs(3600);
    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    fn get_cached_token(cache: CacheableResource<Token>) -> Result<Token> {
        match cache {
            CacheableResource::New { data, .. } => Ok(data),
            CacheableResource::NotModified => Err(CredentialsError::from_msg(
                false,
                "Expecting token to be present.",
            )),
        }
    }

    fn retryable_from_str<T: Into<String>>(message: T) -> CredentialsError {
        CredentialsError::from_msg(true, message)
    }

    #[tokio::test]
    async fn initial_token_success() -> TestResult {
        let expected = Token {
            token: "test-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: None,
            metadata: None,
        };
        let expected_clone = expected.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(expected_clone));

        let cache = TokenCache::new(mock);

        let mut extensions = Extensions::new();
        let cached_token = cache.token(extensions.clone()).await.unwrap();
        let (actual, entity_tag) = match cached_token {
            CacheableResource::New { entity_tag, data } => (data, entity_tag),
            CacheableResource::NotModified => unreachable!("expecting new headers"),
        };

        assert_eq!(actual, expected);

        // Verify that we use the cached token instead of making a new request
        // to the mock token provider.
        let actual = get_cached_token(cache.token(Extensions::new()).await.unwrap())?;
        assert_eq!(actual, expected);

        // Verify that we return no token if extension is provided.
        extensions.insert(entity_tag);

        let cached_token = cache.token(extensions).await?;

        match cached_token {
            CacheableResource::New { .. } => unreachable!("expecting new headers"),
            CacheableResource::NotModified => CacheableResource::<Token>::NotModified,
        };
        Ok(())
    }

    #[tokio::test]
    async fn initial_token_failure() {
        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .returning(|| Err(errors::non_retryable_from_str("fail")));

        let cache = TokenCache::new(mock);
        let result = cache.token(Extensions::new()).await;
        assert!(result.is_err(), "{result:?}");

        // Verify that a new request is made to the mock token provider when we
        // don't have a valid token.
        let result = cache.token(Extensions::new()).await;
        assert!(result.is_err(), "{result:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn expired_token_success() -> TestResult {
        let now = Instant::now();

        let initial = Token {
            token: "initial-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + TOKEN_VALID_DURATION),
            metadata: None,
        };
        let initial_clone = initial.clone();

        let refresh = Token {
            token: "refreshed-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 2 * TOKEN_VALID_DURATION),
            metadata: None,
        };
        let refresh_clone = refresh.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(initial_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(refresh_clone));

        // fetch an initial token
        let cache = TokenCache::new(mock);
        let actual = get_cached_token(cache.token(Extensions::new()).await.unwrap())?;
        assert_eq!(actual, initial);

        // wait long enough for the token to be expired
        // token should be waiting until the new token is available
        let sleep = TOKEN_VALID_DURATION.add(Duration::from_secs(100));
        tokio::time::advance(sleep).await;

        // make sure this is the new token
        let actual = get_cached_token(cache.token(Extensions::new()).await.unwrap())?;
        assert_eq!(actual, refresh);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn expired_token_failure() -> TestResult {
        let now = Instant::now();

        let initial = Token {
            token: "initial-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + TOKEN_VALID_DURATION),
            metadata: None,
        };
        let initial_clone = initial.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(initial_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Err(errors::non_retryable_from_str("fail")));

        // fetch an initial token
        let cache = TokenCache::new(mock);
        let actual = get_cached_token(cache.token(Extensions::new()).await.unwrap())?;
        assert_eq!(actual, initial);

        // wait long enough for the token to be expired
        let sleep = TOKEN_VALID_DURATION.add(Duration::from_secs(100));
        tokio::time::advance(sleep).await;

        // make sure we return the error, not the expired token
        let result = cache.token(Extensions::new()).await;
        assert!(result.is_err(), "{result:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn token_cache_multiple_requests_existing_valid_token() -> TestResult {
        let now = Instant::now();

        let token = Token {
            token: "initial-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token_clone = token.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(1).return_once(|| Ok(token_clone));

        // fetch an initial token
        let cache = TokenCache::new(mock);
        let actual = get_cached_token(cache.token(Extensions::new()).await.unwrap())?;
        assert_eq!(actual, token);

        // Spawn N tasks, all asking for a token at once.
        let tasks = (0..1000)
            .map(|_| {
                let cache_clone = cache.clone();
                tokio::spawn(async move { cache_clone.token(Extensions::new()).await })
            })
            .collect::<Vec<_>>();

        // Wait for the N token requests to complete, verifying the returned token.
        for task in tasks {
            let actual = task.await??;
            assert_eq!(get_cached_token(actual)?, token);
        }
        Ok(())
    }

    #[test_case::test_case(Duration::ZERO; "already_expired")]
    #[test_case::test_case(SHORT_REFRESH_SLACK / 2; "less_than_short_slack")]
    #[test_case::test_case(SHORT_REFRESH_SLACK; "equal_to_short_slack")]
    #[tokio::test(start_paused = true)]
    async fn refresh_task_expired_token_loop(initial_ttl: Duration) {
        let now = Instant::now();

        let token1 = Token {
            token: "token1".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + initial_ttl),
            metadata: None,
        };
        let token1_clone = token1.clone();

        let token2 = Token {
            token: "token2".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token2_clone = token2.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token1_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token2_clone));

        let (tx, mut rx) = watch::channel::<Option<Result<(Token, EntityTag)>>>(None);

        tokio::spawn(async move {
            refresh_task(Arc::new(mock), tx).await;
        });

        rx.changed().await.unwrap();
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1);

        // Advance time by less than SHORT_REFRESH_SLACK; the refresh task must
        // sleep rather than busy-looping.
        tokio::time::advance(SHORT_REFRESH_SLACK / 2).await;
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1);

        // Advance past SHORT_REFRESH_SLACK; now the refresh task should fetch token2.
        tokio::time::advance(SHORT_REFRESH_SLACK).await;
        rx.changed().await.unwrap();
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token2);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_permanent_failure_preserves_valid_token() {
        let now = Instant::now();
        let token = Token {
            token: "test-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 3 * NORMAL_REFRESH_SLACK),
            metadata: None,
        };
        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(1).return_once({
            let c = token.clone();
            move || Ok(c.clone())
        });
        // Refresh at T - NORMAL_REFRESH_SLACK fails with a permatransient error.
        mock.expect_token()
            .times(1..)
            .returning(|| Err(errors::non_retryable_from_str("uh oh")));

        let cache = TokenCache::new(mock);
        let got = cache.token(Extensions::new()).await;
        assert!(
            matches!(
                got.as_ref(),
                Ok(CacheableResource::New {
                    entity_tag: _,
                    data: t
                }) if t == &token
            ),
            "{got:?}"
        );

        // Advance past the refresh point. The original token is still valid for ~NORMAL_REFRESH_SLACK.
        tokio::time::sleep(2 * NORMAL_REFRESH_SLACK + SHORT_REFRESH_SLACK).await;
        let got = cache.token(Extensions::new()).await;
        assert!(got.is_ok(), "{got:?}");

        // Advance past the expiration point. The original token cannot work and this should return
        // the permanent error.
        tokio::time::sleep(NORMAL_REFRESH_SLACK + SHORT_REFRESH_SLACK).await;
        let got = cache.token(Extensions::new()).await;
        assert!(got.is_err(), "{got:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_transient_failure_preserves_valid_token() {
        let now = Instant::now();
        let token = Token {
            token: "test-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 3 * NORMAL_REFRESH_SLACK),
            metadata: None,
        };
        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(1).return_once({
            let c = token.clone();
            move || Ok(c.clone())
        });
        // Refresh at T - NORMAL_REFRESH_SLACK fails with a transient error.
        mock.expect_token()
            .times(1..)
            .returning(|| Err(retryable_from_str("try again")));

        let cache = TokenCache::new(mock);
        let got = cache.token(Extensions::new()).await;
        assert!(
            matches!(
                got.as_ref(),
                Ok(CacheableResource::New {
                    entity_tag: _,
                    data: t
                }) if t == &token
            ),
            "{got:?}"
        );

        // Advance past the refresh point; the original token is still valid for ~NORMAL_REFRESH_SLACK.
        tokio::time::sleep(2 * NORMAL_REFRESH_SLACK + SHORT_REFRESH_SLACK).await;

        // This should succeed. The error was transient and the token has not expired.
        let got = cache.token(Extensions::new()).await;
        assert!(got.is_ok(), "{got:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_task_loop() {
        let now = Instant::now();

        let token1 = Token {
            token: "token1".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token1_clone = token1.clone();

        let token2 = Token {
            token: "token2".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 2 * TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token2_clone = token2.clone();

        let token3 = Token {
            token: "token3".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 3 * TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token3_clone = token3.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token1_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token2_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token3_clone));

        let (tx, mut rx) = watch::channel::<Option<Result<(Token, EntityTag)>>>(None);

        // check that channel has None before refresh task starts
        let actual = rx.borrow().clone();
        assert!(actual.is_none(), "{actual:?}");

        tokio::spawn(async move {
            refresh_task(Arc::new(mock), tx).await;
        });

        rx.changed().await.unwrap();
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1.clone());

        // Validate that it is the same token before it is stale
        let sleep = Duration::from_secs(120);
        tokio::time::advance(sleep).await;
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1.clone());

        // time machine takes execution to 3 minutes before expiry
        tokio::time::advance(TOKEN_VALID_DURATION.sub(Duration::from_secs(300))).await;

        rx.changed().await.unwrap();

        // validate that the token changed less than 4 mins before expiry
        assert!(Instant::now() < now + TOKEN_VALID_DURATION);
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token2);

        // wait long enough for the token to be expired
        // Adding 500 secs to account for the time manipulation above
        let sleep = TOKEN_VALID_DURATION.add(Duration::from_secs(500));
        tokio::time::advance(sleep).await;

        rx.changed().await.unwrap();
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token3);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_task_loop_less_expiry() {
        let now = Instant::now();

        let token1 = Token {
            token: "token1".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + Duration::from_secs(120)),
            metadata: None,
        };
        let token1_clone = token1.clone();
        let token1_clone2 = token1.clone();

        let token2 = Token {
            token: "token2".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 2 * TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token2_clone = token2.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token1_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token1_clone2));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token2_clone));

        let (tx, mut rx) = watch::channel::<Option<Result<(Token, EntityTag)>>>(None);

        // check that channel has None before refresh task starts
        let actual = rx.borrow().clone();
        assert!(actual.is_none(), "{actual:?}");

        tokio::spawn(async move {
            refresh_task(Arc::new(mock), tx).await;
        });

        rx.changed().await.unwrap();
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1);

        // time machine forwards time by 10 secs
        tokio::time::advance(Duration::from_secs(10)).await;

        // validate that the same token is obtained and it was
        // attempted to be refreshed within 10ish seconds
        assert!(Instant::now() < now + Duration::from_secs(11));
        rx.changed().await.unwrap();
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1);

        // time machine forwards time by 100 secs
        tokio::time::advance(Duration::from_secs(100)).await;

        rx.changed().await.unwrap();

        // validate that the token was refreshed within 10ish seconds
        // before expiry
        assert!(Instant::now() < now + Duration::from_secs(111));
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token2);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_task_loop_long_expiry_waits_long_time_before_refresh() {
        let now = Instant::now();

        let token1 = Token {
            token: "token1".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 3 * NORMAL_REFRESH_SLACK),
            metadata: None,
        };
        let token1_clone = token1.clone();

        let token2 = Token {
            token: "token2".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 2 * TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token2_clone = token2.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token1_clone));

        mock.expect_token()
            .times(1)
            .return_once(|| Ok(token2_clone));

        let (tx, mut rx) = watch::channel::<Option<Result<(Token, EntityTag)>>>(None);

        // check that channel has None before refresh task starts
        let actual = rx.borrow().clone();
        assert!(actual.is_none(), "{actual:?}");

        tokio::spawn(async move {
            refresh_task(Arc::new(mock), tx).await;
        });

        rx.changed().await.unwrap();

        tokio::time::advance(NORMAL_REFRESH_SLACK).await;

        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1);

        tokio::time::advance(NORMAL_REFRESH_SLACK).await;
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token1);

        tokio::time::advance(2 * NORMAL_REFRESH_SLACK).await;
        let (actual, ..) = rx.borrow().clone().unwrap().unwrap();
        assert_eq!(actual, token2);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_task_sleeps_on_transient_error_and_recovers_on_next_loop() -> TestResult {
        const TEST_INTERVAL: Duration = Duration::from_secs(60);
        let now = Instant::now();
        // Simulate a token provider that first returns token1, then returns a transient error, and then returns token2.
        //
        // The expected behavior is to return token1 until it expires. Then the transient error,
        // and then token2.
        let start_returning_error = now + TEST_INTERVAL;
        let first_token_expires = now + 2 * TEST_INTERVAL;
        let start_returning_second_token = now + 3 * TEST_INTERVAL;
        let second_token_expires = now + 4 * TEST_INTERVAL;

        let token1 = Token {
            token: "token-1".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(first_token_expires),
            metadata: None,
        };
        let token2 = Token {
            token: "token-2".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(second_token_expires),
            metadata: None,
        };

        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(3..).returning({
            let t1 = token1.clone();
            let t2 = token2.clone();
            move || {
                if Instant::now() < start_returning_error {
                    return Ok(t1.clone());
                }
                if Instant::now() < start_returning_second_token {
                    return Err(CredentialsError::from_msg(true, "transient error"));
                }
                Ok(t2.clone())
            }
        });

        let cache = TokenCache::new(mock);

        let got = cache.token(Extensions::new()).await;
        assert!(
            matches!(got.as_ref(), Ok(CacheableResource::New { data: t, .. }) if t == &token1),
            "{got:?}"
        );

        // Advance time to the point where the token provider starts returning errors.
        tokio::time::sleep_until(start_returning_error + Duration::from_secs(1)).await;

        // The token is not expired yet, so it should succeed.
        let got = cache.token(Extensions::new()).await;
        assert!(
            matches!(got.as_ref(), Ok(CacheableResource::New { data: t, .. }) if t == &token1),
            "{got:?}"
        );

        // Advance time to the point where the token is expired and the token provider is
        // still returning errors.
        tokio::time::sleep_until(first_token_expires + Duration::from_secs(1)).await;
        let got = cache.token(Extensions::new()).await;
        assert!(
            matches!(got.as_ref(), Err(e) if e.is_transient()),
            "{got:?}"
        );

        // Advance time to the point where the token is expired and the token provider is
        // still returning errors.
        tokio::time::sleep_until(start_returning_second_token + Duration::from_secs(1)).await;
        let got = cache.token(Extensions::new()).await;
        assert!(
            matches!(got.as_ref(), Ok(CacheableResource::New { data: t, .. }) if t == &token2),
            "{got:?}"
        );

        Ok(())
    }

    #[derive(Clone, Debug)]
    struct FakeTokenProvider {
        result: Result<Token>,
        calls: Arc<Mutex<i32>>,
    }

    impl FakeTokenProvider {
        pub fn new(result: Result<Token>) -> Self {
            FakeTokenProvider {
                result,
                calls: Arc::new(Mutex::new(0)),
            }
        }

        pub fn calls(&self) -> i32 {
            *self.calls.lock().unwrap()
        }
    }

    #[async_trait::async_trait]
    impl TokenProvider for FakeTokenProvider {
        async fn token(&self) -> Result<Token> {
            // We give enough time for a thundering herd to pile up, while
            // waiting for a change notification from the watch channel.
            sleep(Duration::from_millis(50)).await;

            // Track how many calls were made to the inner token provider.
            *self.calls.lock().unwrap() += 1;

            // Return the result.
            self.result.clone()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn no_initial_token_thundering_herd_success() -> TestResult {
        let token = Token {
            token: "delayed-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(Instant::now() + TOKEN_VALID_DURATION),
            metadata: None,
        };

        let tp = FakeTokenProvider::new(Ok(token.clone()));

        let cache = TokenCache::new(tp.clone());

        // Spawn N tasks, all asking for a token at once.
        let tasks = (0..100)
            .map(|_| {
                let cache_clone = cache.clone();
                tokio::spawn(async move { cache_clone.token(Extensions::new()).await })
            })
            .collect::<Vec<_>>();

        // Wait for the N token requests to complete, verifying the returned token.
        for task in tasks {
            let actual = task.await??;
            assert_eq!(get_cached_token(actual)?, token);
        }

        let calls = tp.calls();
        // We expect one call to be made to the inner token provider. But if the
        // 100 tasks take longer than 50ms to launch, we may see multiple.
        assert!(calls < 10, "calls to inner token provider: {calls}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn no_initial_token_thundering_herd_failure_shares_error() -> TestResult {
        let err = Err(errors::non_retryable_from_str("epic fail"));

        let tp = FakeTokenProvider::new(err);

        let cache = TokenCache::new(tp.clone());

        // Spawn N tasks, all asking for a token at once.
        let tasks = (0..100)
            .map(|_| {
                let cache_clone = cache.clone();
                tokio::spawn(async move { cache_clone.token(Extensions::new()).await })
            })
            .collect::<Vec<_>>();

        // Wait for the N token requests to complete, verifying the returned error.
        for task in tasks {
            let actual = task.await?;
            assert!(actual.is_err(), "{actual:?}");
            let e = format!("{}", actual.unwrap_err());
            assert!(e.contains("epic fail"), "{e}");
        }

        let calls = tp.calls();
        // We expect one call to be made to the inner token provider. But if the
        // 100 tasks take longer than 50ms to launch, we may see multiple.
        assert!(calls < 10, "calls to inner token provider: {calls}");
        Ok(())
    }

    #[tokio::test]
    async fn debug_token_cache() -> TestResult {
        let mut mock_provider = MockTokenProvider::new();
        mock_provider.expect_token().return_const(Ok(Token {
            token: "test-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: None,
            metadata: None,
        }));

        let cache = TokenCache::new(mock_provider);
        let debug_output = format!("{cache:?}");

        assert!(debug_output.contains("TokenCache"), "{debug_output}");
        assert!(debug_output.contains("refresh_task"), "{debug_output}");

        let _ = cache.token(Extensions::new()).await?;
        let debug_output = format!("{cache:?}");
        assert!(debug_output.contains("rx_token"), "{debug_output}");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_token_cache_stops_refresh_task() -> TestResult {
        let now = Instant::now();
        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);

        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(1).returning(move || {
            let _keep_alive = &sentinel;
            Ok(Token {
                token: "initial-token".to_string(),
                token_type: "Bearer".to_string(),
                expires_at: Some(now + TOKEN_VALID_DURATION),
                metadata: None,
            })
        });

        let cache = TokenCache::new(mock);
        let cache_clone = cache.clone();
        let _ = cache.token(Extensions::new()).await?;

        // Dropping one clone keeps the refresh task alive while another clone exists.
        drop(cache);
        tokio::task::yield_now().await;
        assert!(
            weak_sentinel.upgrade().is_some(),
            "refresh task should stay alive while a TokenCache clone exists"
        );

        // Dropping the last clone aborts the refresh task immediately without waiting for expiry.
        drop(cache_clone);
        tokio::task::yield_now().await;
        assert!(
            weak_sentinel.upgrade().is_none(),
            "refresh task should be aborted and drop its TokenProvider immediately"
        );

        // Advancing past expiry must not trigger another token() call (enforced by .times(1)).
        tokio::time::advance(2 * TOKEN_VALID_DURATION).await;
        tokio::task::yield_now().await;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn new_does_not_fetch_token_eagerly() {
        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(0);

        let cache = TokenCache::new(mock);
        tokio::task::yield_now().await;
        tokio::time::advance(2 * TOKEN_VALID_DURATION).await;
        tokio::task::yield_now().await;
        drop(cache);
    }

    #[test]
    fn new_works_without_tokio_runtime() {
        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(0);

        let cache = TokenCache::new(mock);
        drop(cache);
    }

    #[tokio::test]
    async fn dropping_unused_token_cache_drops_provider() {
        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);

        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(0).returning(move || {
            let _keep_alive = &sentinel;
            unreachable!("token() should never be called")
        });

        let cache = TokenCache::new(mock);
        let cache_clone = cache.clone();

        drop(cache);
        assert!(
            weak_sentinel.upgrade().is_some(),
            "provider should stay alive while a TokenCache clone exists"
        );

        drop(cache_clone);
        assert!(
            weak_sentinel.upgrade().is_none(),
            "provider should be dropped when the last unused TokenCache clone is dropped"
        );
    }

    #[test]
    fn debug_omits_token_provider() {
        #[derive(Debug)]
        struct SecretTokenProvider {
            #[allow(dead_code)]
            client_secret: &'static str,
        }

        #[async_trait::async_trait]
        impl TokenProvider for SecretTokenProvider {
            async fn token(&self) -> Result<Token> {
                unreachable!("token() should not be called")
            }
        }

        let cache = TokenCache::new(SecretTokenProvider {
            client_secret: "super-secret-value",
        });
        let debug_output = format!("{cache:?}");
        assert!(
            !debug_output.contains("super-secret-value"),
            "Debug output must not leak TokenProvider fields: {debug_output}"
        );
    }

    #[test]
    fn token_cache_is_send_and_sync() {
        static_assertions::assert_impl_all!(TokenCache: Send, Sync);
        fn assert_send<F: std::future::Future + Send>(_: F) {}
        let cache = TokenCache::new(MockTokenProvider::new());
        assert_send(cache.token(Extensions::new()));
    }

    #[test]
    fn runtime_drop_and_reuse_respawns_refresh_task() -> TestResult {
        let sentinel = Arc::new(());
        let weak_sentinel = Arc::downgrade(&sentinel);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_mock = calls.clone();

        let mut mock = MockTokenProvider::new();
        mock.expect_token().times(2).returning(move || {
            let _keep_alive = &sentinel;
            let call = calls_for_mock.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                Ok(Token {
                    token: "rt1-token".to_string(),
                    token_type: "Bearer".to_string(),
                    expires_at: Some(
                        Instant::now()
                            .checked_sub(Duration::from_secs(1))
                            .expect("monotonic clock should be past 1s"),
                    ),
                    metadata: None,
                })
            } else {
                Ok(Token {
                    token: "rt2-token".to_string(),
                    token_type: "Bearer".to_string(),
                    expires_at: Some(Instant::now() + TOKEN_VALID_DURATION),
                    metadata: None,
                })
            }
        });

        // Build TokenCache outside any Tokio runtime.
        let cache = TokenCache::new(mock);

        // Fetch initial token in rt1, then drop rt1 (killing the refresh task).
        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        let token1 = get_cached_token(rt1.block_on(cache.token(Extensions::new()))?)?;
        assert_eq!(token1.token, "rt1-token");
        drop(rt1);

        // Reuse the same TokenCache in rt2 with concurrent callers; token1 is
        // already expired so it must respawn a single refresh task and cleanly
        // abort it when TokenCache is dropped.
        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        rt2.block_on(async move {
            let (r1, r2) = tokio::join!(
                cache.token(Extensions::new()),
                cache.token(Extensions::new()),
            );
            assert_eq!(get_cached_token(r1?)?.token, "rt2-token");
            assert_eq!(get_cached_token(r2?)?.token, "rt2-token");
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert!(
                weak_sentinel.upgrade().is_some(),
                "respawned refresh task should stay alive while TokenCache exists"
            );

            drop(cache);
            tokio::task::yield_now().await;
            assert!(
                weak_sentinel.upgrade().is_none(),
                "respawned refresh task should be aborted when TokenCache is dropped"
            );
            TestResult::Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn runtime_drop_after_transient_error_recovers() -> TestResult {
        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Err(retryable_from_str("transient failure")));
        mock.expect_token().times(1).return_once(|| {
            Ok(Token {
                token: "recovered-token".to_string(),
                token_type: "Bearer".to_string(),
                expires_at: None,
                metadata: None,
            })
        });

        let cache = TokenCache::new(mock);

        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        let err = rt1
            .block_on(cache.token(Extensions::new()))
            .expect_err("expected transient error in rt1");
        assert!(err.is_transient(), "{err:?}");
        drop(rt1);

        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        let token = get_cached_token(rt2.block_on(cache.token(Extensions::new()))?)?;
        assert_eq!(token.token, "recovered-token");
        Ok(())
    }

    #[test]
    fn runtime_drop_after_permanent_error_does_not_respawn() -> TestResult {
        let mut mock = MockTokenProvider::new();
        mock.expect_token()
            .times(1)
            .return_once(|| Err(errors::non_retryable_from_str("permanent failure")));

        let cache = TokenCache::new(mock);

        let rt1 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        let err1 = rt1
            .block_on(cache.token(Extensions::new()))
            .expect_err("expected permanent error in rt1");
        assert!(!err1.is_transient(), "{err1:?}");
        drop(rt1);

        // Reusing the cache in rt2 must return the cached permanent error without
        // respawning or calling the provider again (enforced by `.times(1)`).
        let rt2 = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        let err2 = rt2
            .block_on(cache.token(Extensions::new()))
            .expect_err("expected cached permanent error in rt2");
        assert!(!err2.is_transient(), "{err2:?}");
        assert!(
            format!("{err2}").contains("permanent failure"),
            "unexpected error: {err2}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn respawn_if_same_deduplicates_concurrent_callers() -> TestResult {
        let calls = Arc::new(AtomicUsize::new(0));
        let recovered = Token {
            token: "single-respawn-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: None,
            metadata: None,
        };
        let provider = PanickingTokenProvider {
            calls: calls.clone(),
            responses: vec![None, Some(Ok(recovered.clone()))],
        };

        let cache = TokenCache::new(provider);

        // First call panics, leaving the stored channel closed.
        assert!(cache.token(Extensions::new()).await.is_err());
        let (dead_rx, spawned) = cache.receiver();
        assert!(!spawned);
        assert!(dead_rx.has_changed().is_err());

        // Simulate two callers that both observed `dead_rx` before either acquired
        // the mutex: the first spawns a fresh task, and the second hits the
        // `!same_channel(dead_rx)` path and reuses the newly spawned channel.
        let rx_first = cache.respawn_if_same(&dead_rx);
        let rx_second = cache.respawn_if_same(&dead_rx);
        assert!(!rx_first.same_channel(&dead_rx));
        assert!(rx_first.same_channel(&rx_second));

        let got = get_cached_token(cache.token(Extensions::new()).await?)?;
        assert_eq!(got, recovered);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[derive(Debug)]
    struct PanickingTokenProvider {
        calls: Arc<AtomicUsize>,
        responses: Vec<Option<Result<Token>>>,
    }

    #[async_trait::async_trait]
    impl TokenProvider for PanickingTokenProvider {
        async fn token(&self) -> Result<Token> {
            let idx = self.calls.fetch_add(1, Ordering::SeqCst);
            match self.responses.get(idx).and_then(|r| r.as_ref()) {
                Some(res) => res.clone(),
                None => panic!("simulated provider panic #{idx}"),
            }
        }
    }

    #[tokio::test]
    async fn panicking_provider_returns_error_and_recovers() -> TestResult {
        let calls = Arc::new(AtomicUsize::new(0));
        let recovered = Token {
            token: "recovered-after-panic".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: None,
            metadata: None,
        };

        let provider = PanickingTokenProvider {
            calls: calls.clone(),
            responses: vec![None, None, Some(Ok(recovered.clone()))],
        };

        let cache = TokenCache::new(provider);

        // Concurrent callers waiting when the refresh task panics must receive
        // an error rather than panicking, without triggering duplicate spawns.
        let (r1, r2) = tokio::join!(
            cache.token(Extensions::new()),
            cache.token(Extensions::new()),
        );
        assert!(r1.is_err(), "{r1:?}");
        assert!(r2.is_err(), "{r2:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // A subsequent call respawns once; if the provider panics again, it must
        // return an error rather than spinning in an infinite respawn loop.
        let r3 = cache.token(Extensions::new()).await;
        assert!(r3.is_err(), "{r3:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Once the provider stops panicking, a subsequent call recovers cleanly.
        let r4 = get_cached_token(cache.token(Extensions::new()).await?)?;
        assert_eq!(r4, recovered);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Further calls reuse the recovered cached token.
        let r5 = get_cached_token(cache.token(Extensions::new()).await?)?;
        assert_eq!(r5, recovered);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn background_refresh_panic_preserves_valid_token_and_recovers() -> TestResult {
        let now = Instant::now();
        let token1 = Token {
            token: "initial-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + TOKEN_VALID_DURATION),
            metadata: None,
        };
        let token2 = Token {
            token: "recovered-token".to_string(),
            token_type: "Bearer".to_string(),
            expires_at: Some(now + 2 * TOKEN_VALID_DURATION),
            metadata: None,
        };

        let calls = Arc::new(AtomicUsize::new(0));
        let provider = PanickingTokenProvider {
            calls: calls.clone(),
            responses: vec![Some(Ok(token1.clone())), None, Some(Ok(token2.clone()))],
        };

        let cache = TokenCache::new(provider);
        let got = get_cached_token(cache.token(Extensions::new()).await?)?;
        assert_eq!(got, token1);

        // Advance past the proactive refresh window (causing the background refresh
        // task to panic), while token1 is still valid.
        tokio::time::sleep(TOKEN_VALID_DURATION - NORMAL_REFRESH_SLACK + SHORT_REFRESH_SLACK).await;
        let got = get_cached_token(cache.token(Extensions::new()).await?)?;
        assert_eq!(got, token1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Advance past token1 expiration; TokenCache should respawn and fetch token2.
        tokio::time::sleep(NORMAL_REFRESH_SLACK).await;
        let got = get_cached_token(cache.token(Extensions::new()).await?)?;
        assert_eq!(got, token2);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        Ok(())
    }
}
