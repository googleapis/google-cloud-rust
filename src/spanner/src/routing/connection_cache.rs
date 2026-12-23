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

//! Thread-safe cache of Spanner server node connections for location-aware routing.

use crate::ClientBuilderResult;
use crate::client::Channel;
use crate::omni::TlsConfig;
use crate::routing::server_connection::ServerConnection;
use gaxi::grpc::tonic::transport::ClientTlsConfig;
use gaxi::options::ClientConfig;
use google_cloud_gax::client_builder::Error as BuilderError;
use http::uri::Scheme;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tokio::sync::OnceCell;
use url::{Host, Url};

const SCHEME_HTTP: &str = "http";
const SCHEME_HTTPS: &str = "https";

/// Cache for server connections used in location-aware routing.
///
/// Stores and manages [`ServerConnection`] instances such that repeated calls with the same address
/// return the same connection wrapper.
///
/// # Thread Safety
///
/// This cache is thread-safe and allows concurrent lookups across multiple operations.
#[derive(Debug)]
pub(crate) struct ConnectionCache {
    default_connection: ServerConnection,
    default_key: String,
    servers: RwLock<HashMap<String, Arc<OnceCell<ServerConnection>>>>,
}

impl ConnectionCache {
    /// Creates a new `ConnectionCache` with the specified default fallback connection.
    pub(crate) fn new(default_connection: ServerConnection) -> Self {
        debug_assert!(
            default_connection.is_default(),
            "default connection provided to ConnectionCache must have is_default == true"
        );
        let default_cell = Arc::new(OnceCell::from(default_connection.clone()));
        let mut cache = Self {
            default_connection,
            default_key: String::new(),
            servers: RwLock::new(HashMap::new()),
        };
        let key = cache.cache_key(cache.default_connection.address());
        cache.default_key = key.clone();
        cache
            .servers
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, default_cell);
        cache
    }

    /// Acquires a shared read lock on cached server connections, recovering from lock poisoning via `into_inner()`.
    ///
    /// # Poison Recovery Rationale
    /// `servers` stores an in-memory `HashMap<String, Arc<OnceCell<ServerConnection>>>`. The standard
    /// collection remains memory-safe and structurally sound in Rust even if an earlier thread panicked.
    /// Individual connections are wrapped in `Arc<OnceCell<ServerConnection>>`, where asynchronous connection
    /// dialing occurs inside the cell without holding the collection write lock. Any partially inserted or
    /// failed entry is safely resolved or evicted on subsequent connection lookups. Recovering via
    /// `into_inner()` prevents an isolated panic during connection establishment or eviction from permanently
    /// freezing the connection cache and crashing all subsequent client operations.
    fn read_servers(
        &self,
    ) -> RwLockReadGuard<'_, HashMap<String, Arc<OnceCell<ServerConnection>>>> {
        self.servers.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Acquires an exclusive write lock on cached server connections, recovering from lock poisoning via `into_inner()`.
    ///
    /// # Poison Recovery Rationale
    /// See [`read_servers`](Self::read_servers).
    fn write_servers(
        &self,
    ) -> RwLockWriteGuard<'_, HashMap<String, Arc<OnceCell<ServerConnection>>>> {
        self.servers.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns a reference to the default fallback server connection.
    pub(crate) fn default_connection(&self) -> &ServerConnection {
        &self.default_connection
    }

    /// Returns whether the default connection uses plaintext (HTTP).
    fn default_is_plaintext(&self) -> bool {
        if let Some(scheme) = endpoint_scheme(self.default_connection.address()) {
            return scheme == Scheme::HTTP;
        }
        is_loopback_address(self.default_connection.address())
    }

    /// Returns the effective scheme (`"http"` or `"https"`) for an address in the context of this cache.
    fn effective_scheme(&self, address: &str) -> &'static str {
        match endpoint_scheme(address) {
            Some(scheme) if scheme == Scheme::HTTP => SCHEME_HTTP,
            Some(_) => SCHEME_HTTPS,
            None if self.default_is_plaintext() => SCHEME_HTTP,
            None => SCHEME_HTTPS,
        }
    }

    /// Derives the canonical cache lookup key for an address, including the effective scheme
    /// and lowercase normalized host:port.
    fn cache_key(&self, address: &str) -> String {
        let scheme = self.effective_scheme(address);
        let trimmed = address.trim();
        let Some(url) = parse_endpoint_url(address, scheme) else {
            return format!("{scheme}://{}", trimmed.to_ascii_lowercase());
        };
        let Some(host) = url.host_str() else {
            return format!("{scheme}://{}", trimmed.to_ascii_lowercase());
        };
        if let Some(port) = url.port_or_known_default() {
            return format!("{scheme}://{}:{port}", host.to_ascii_lowercase());
        }
        format!("{scheme}://{}", host.to_ascii_lowercase())
    }

    /// Returns whether the given address matches the default connection address.
    pub(crate) fn is_default_address(&self, address: &str) -> bool {
        if address == self.default_connection.address() {
            return true;
        }
        self.default_key == self.cache_key(address)
    }

    /// Returns a cached connection for the given address without creating it if missing.
    ///
    /// This method is used by location-aware routing to avoid foreground connection creation on the
    /// hot RPC request path.
    pub(crate) fn get_if_present(&self, address: &str) -> Option<ServerConnection> {
        if self.is_default_address(address) {
            return Some(self.default_connection.clone());
        }
        let key = self.cache_key(address);
        let guard = self.read_servers();
        guard.get(&key).and_then(|cell| cell.get().cloned())
    }

    /// Returns a cached connection for the given address, creating and caching a new connection
    /// asynchronously if needed.
    pub(crate) async fn get(
        &self,
        address: &str,
        config: &ClientConfig,
    ) -> ClientBuilderResult<ServerConnection> {
        if self.is_default_address(address) {
            return Ok(self.default_connection.clone());
        }

        let key = self.cache_key(address);
        let cell = {
            let guard = self.read_servers();
            if let Some(cell) = guard.get(&key) {
                if let Some(connection) = cell.get() {
                    return Ok(connection.clone());
                }
                Arc::clone(cell)
            } else {
                drop(guard);
                let mut guard = self.write_servers();
                Arc::clone(
                    guard
                        .entry(key.clone())
                        .or_insert_with(|| Arc::new(OnceCell::new())),
                )
            }
        };

        // Guard against leaving an uninitialized entry in the cache if connection
        // creation fails, panics, or is cancelled at an await point.
        let cleanup_guard = UninitializedCellGuard {
            cache: self,
            key: &key,
            cell: Some(cell),
        };

        let connection = cleanup_guard
            .cell()
            .get_or_try_init(|| async {
                let endpoint_config = prepare_routed_endpoint_config(
                    config,
                    self.default_connection.address(),
                    address,
                )?;
                let channel = Channel::create(endpoint_config, 0).await?;
                Ok(ServerConnection::new(address.to_string(), channel))
            })
            .await?
            .clone();

        Ok(connection)
    }

    /// Removes an uninitialized `OnceCell` entry from `self.servers` if it matches `cell` and no
    /// other callers are currently awaiting its initialization.
    ///
    /// This prevents failed connection establishment attempts and cancelled futures from leaving
    /// dead uninitialized entries in the cache while preserving entries that have already been
    /// initialized, replaced by a concurrent operation, or are currently being initialized by
    /// another concurrent caller.
    fn remove_uninitialized(&self, key: &str, cell: Arc<OnceCell<ServerConnection>>) {
        if cell.get().is_some() {
            return;
        }
        let mut guard = self.write_servers();
        let Some(existing) = guard.get(key) else {
            return;
        };
        if !Arc::ptr_eq(existing, &cell) || existing.get().is_some() {
            return;
        }
        // Explicitly drop our owned reference while holding the write lock.
        // If no other concurrent caller holds a reference, only `existing` in `self.servers` remains.
        drop(cell);
        if Arc::strong_count(existing) == 1 && existing.get().is_none() {
            guard.remove(key);
        }
    }

    /// Evicts a server connection from the cache.
    ///
    /// If `address` matches the default connection's address, this method does nothing and returns
    /// `false`. Otherwise, returns `true` if a connection was removed from the cache.
    pub(crate) fn evict(&self, address: &str) -> bool {
        if self.is_default_address(address) {
            return false;
        }
        let key = self.cache_key(address);
        let mut guard = self.write_servers();
        guard.remove(&key).is_some()
    }
}

/// RAII guard that removes an uninitialized `OnceCell` from `ConnectionCache::servers` if dropped
/// before initialization succeeds (e.g. on channel creation error or future cancellation).
struct UninitializedCellGuard<'a> {
    cache: &'a ConnectionCache,
    key: &'a str,
    cell: Option<Arc<OnceCell<ServerConnection>>>,
}

impl UninitializedCellGuard<'_> {
    fn cell(&self) -> &OnceCell<ServerConnection> {
        self.cell
            .as_deref()
            .expect("uninitialized cell guard must contain cell")
    }
}

impl Drop for UninitializedCellGuard<'_> {
    fn drop(&mut self) {
        let Some(cell) = self.cell.take() else {
            return;
        };
        if cell.get().is_none() {
            self.cache.remove_uninitialized(self.key, cell);
        }
    }
}

/// Parses an endpoint address into a [`Url`], supplying `default_scheme` if none is present
/// and handling bracketed or bare IPv6 addresses.
fn parse_endpoint_url(address: &str, default_scheme: &str) -> Option<Url> {
    let trimmed = address.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(IpAddr::V6(ipv6)) = trimmed.parse::<IpAddr>() {
        return Url::parse(&format!("{default_scheme}://[{ipv6}]")).ok();
    }
    let url = if trimmed.contains("://") {
        Url::parse(trimmed).ok()?
    } else {
        Url::parse(&format!("{default_scheme}://{trimmed}")).ok()?
    };
    url.has_host().then_some(url)
}

/// Extracts the hostname (domain or IP address) from an endpoint address.
///
/// Supports addresses with or without schemes, as well as bracketed or bare IPv6 addresses:
/// - `"spanner.googleapis.com:443"` -> `"spanner.googleapis.com"`
/// - `"https://omni.spanner.internal:8443"` -> `"omni.spanner.internal"`
/// - `"[::1]:8443"` -> `"::1"`
/// - `"::1"` -> `"::1"`
/// - `"2001:db8::1"` -> `"2001:db8::1"`
fn extract_host(address: &str) -> Option<String> {
    let url = parse_endpoint_url(address, SCHEME_HTTP)?;
    match url.host()? {
        Host::Domain(domain) => Some(domain.to_ascii_lowercase()),
        Host::Ipv4(ip) => Some(ip.to_string()),
        Host::Ipv6(ip) => Some(ip.to_string()),
    }
}

/// Returns the scheme (e.g. `http` or `https`) if explicitly specified in the endpoint string.
fn endpoint_scheme(endpoint: &str) -> Option<Scheme> {
    let url = Url::parse(endpoint.trim()).ok()?;
    if !url.has_host() {
        return None;
    }
    match url.scheme() {
        SCHEME_HTTP => Some(Scheme::HTTP),
        SCHEME_HTTPS => Some(Scheme::HTTPS),
        _ => None,
    }
}

/// Constructs the dial URI string for Tonic using the appropriate scheme.
fn dial_endpoint(routed_address: &str, is_plaintext: bool) -> String {
    let scheme = if is_plaintext {
        SCHEME_HTTP
    } else {
        SCHEME_HTTPS
    };
    let trimmed = routed_address.trim();
    if let Some((_existing_scheme, authority_and_path)) = trimmed.split_once("://") {
        return format!("{scheme}://{authority_and_path}");
    }
    format!("{scheme}://{trimmed}")
}

/// Returns whether an address points to a local loopback host (e.g. emulator or local test server).
fn is_loopback_address(address: &str) -> bool {
    let Some(host) = extract_host(address) else {
        return false;
    };
    let host = host.trim_end_matches('.');
    if host.eq_ignore_ascii_case("localhost") || host.ends_with(".localhost") {
        return true;
    }
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Prepares a [`ClientConfig`] for dialing a routed tablet server endpoint.
///
/// Ensures that:
/// 1. The routed endpoint URI has an appropriate scheme (`https://` or `http://`), which Tonic requires.
/// 2. Transport security is strictly inherited from the parent client: a routed endpoint cannot downgrade
///    a TLS-configured connection to plaintext HTTP (preventing token exfiltration over cleartext).
/// 3. TLS certificate verification (and SNI for DNS hostnames) stays pinned to an explicit
///    [`TlsConfig::domain_name_override`] or to the default service host (including IP literals)
///    when TLS is enabled. When only a raw [`ClientTlsConfig`] extension is configured without an
///    active [`TlsConfig`], its `domain_name` is pinned to the default service host; configure
///    [`TlsConfig::with_domain_name_override`] to specify an explicit server-name override.
/// 4. Any parent TLS configuration is stripped only when dialing an explicitly plaintext parent client (e.g. emulator).
///
/// # Errors
/// Returns a transport builder error when TLS is enabled and neither a non-empty
/// [`TlsConfig::domain_name_override`] nor an extractable default endpoint host is available.
pub(crate) fn prepare_routed_endpoint_config(
    config: &ClientConfig,
    default_address: &str,
    routed_address: &str,
) -> ClientBuilderResult<ClientConfig> {
    // Determine whether this connection is plaintext or TLS.
    // Transport security is inherited from the parent client configuration:
    // a dynamic routed address cannot downgrade a TLS-secured client to plaintext HTTP.
    // Plaintext is only permitted if the parent client itself was explicitly configured for plaintext
    // (e.g. local emulator on loopback or explicit HTTP endpoint).
    let explicit_parent_scheme = endpoint_scheme(default_address)
        .or_else(|| config.endpoint.as_deref().and_then(endpoint_scheme));

    let parent_is_plaintext = match explicit_parent_scheme {
        Some(scheme) => scheme == Scheme::HTTP,
        None => {
            let no_tls_configured = config.extensions.get::<TlsConfig>().is_none()
                && config.extensions.get::<ClientTlsConfig>().is_none();

            no_tls_configured
                && (is_loopback_address(default_address)
                    || config.endpoint.as_deref().is_some_and(is_loopback_address))
        }
    };

    let is_plaintext =
        parent_is_plaintext && endpoint_scheme(routed_address) != Some(Scheme::HTTPS);

    if is_plaintext {
        let mut endpoint_config = config.clone();
        endpoint_config.endpoint = Some(dial_endpoint(routed_address, true));
        // Strip any TLS configuration when dialing a plaintext endpoint to prevent GAX from
        // rejecting the connection with "cannot configure TLS on non-HTTPS endpoint".
        endpoint_config.extensions.remove::<TlsConfig>();
        endpoint_config.extensions.remove::<ClientTlsConfig>();
        return Ok(endpoint_config);
    }

    let (updated_omni_tls, tonic_tls) = resolve_routed_tls(config, default_address)?;

    let mut endpoint_config = config.clone();
    endpoint_config.endpoint = Some(dial_endpoint(routed_address, false));
    if let Some(omni_tls) = updated_omni_tls {
        endpoint_config.extensions.insert(omni_tls);
    }
    endpoint_config.extensions.insert(tonic_tls);

    Ok(endpoint_config)
}

/// Resolves the TLS configuration to attach to a routed endpoint.
///
/// Returns an optional updated [`TlsConfig`] (only when a new or newly pinned `TlsConfig`
/// must be inserted into the routed endpoint's extensions) together with the [`ClientTlsConfig`]
/// that enforces certificate verification against the pinned server identity.
fn resolve_routed_tls(
    config: &ClientConfig,
    default_address: &str,
) -> ClientBuilderResult<(Option<TlsConfig>, ClientTlsConfig)> {
    // Active `TlsConfig` (custom certificates or explicit domain override) takes precedence,
    // matching `Factory::build`.
    if let Some(omni_tls) = config.extensions.get::<TlsConfig>()
        && (omni_tls.has_custom_certificates() || omni_tls.domain_name_override().is_some())
    {
        return resolve_omni_routed_tls(omni_tls, default_address);
    }

    // Without an active `TlsConfig`, pin verification to the default endpoint host (DNS or IP).
    let default_host =
        extract_host(default_address).ok_or_else(missing_tls_server_identity_error)?;

    // Preserve any pre-configured raw `ClientTlsConfig` (e.g. custom CA or client identity)
    // while pinning its server verification name to `default_host`.
    if let Some(existing_tonic_tls) = config.extensions.get::<ClientTlsConfig>() {
        return Ok((None, existing_tonic_tls.clone().domain_name(default_host)));
    }

    // Default TLS path: create a `TlsConfig` pinned to `default_host` using enabled root CAs.
    let omni_tls = TlsConfig::new().with_domain_name_override(default_host);
    let tonic_tls = to_pinned_tonic_tls(&omni_tls);
    Ok((Some(omni_tls), tonic_tls))
}

/// Resolves a routed [`ClientTlsConfig`] from an active [`TlsConfig`].
///
/// Keeps a valid explicit `domain_name_override` untouched (avoiding certificate clones),
/// rejects an empty or whitespace-only override, and otherwise pins the config to the
/// default endpoint host.
fn resolve_omni_routed_tls(
    omni_tls: &TlsConfig,
    default_address: &str,
) -> ClientBuilderResult<(Option<TlsConfig>, ClientTlsConfig)> {
    if let Some(domain_override) = omni_tls.domain_name_override() {
        if domain_override.trim().is_empty() {
            return Err(missing_tls_server_identity_error());
        }
        return Ok((None, to_pinned_tonic_tls(omni_tls)));
    }

    let default_host =
        extract_host(default_address).ok_or_else(missing_tls_server_identity_error)?;
    let updated_omni_tls = omni_tls.clone().with_domain_name_override(default_host);
    let tonic_tls = to_pinned_tonic_tls(&updated_omni_tls);
    Ok((Some(updated_omni_tls), tonic_tls))
}

/// Converts a [`TlsConfig`] that already has `domain_name_override` set into a [`ClientTlsConfig`].
fn to_pinned_tonic_tls(omni_tls: &TlsConfig) -> ClientTlsConfig {
    omni_tls
        .to_tonic_client_tls_config()
        .expect("TlsConfig with domain_name_override always converts to ClientTlsConfig")
}

/// Returns the builder error emitted when TLS is enabled without a verifiable server identity.
fn missing_tls_server_identity_error() -> BuilderError {
    BuilderError::transport(
        "cannot determine TLS server identity for routed endpoint: configure a default endpoint with a host or set a non-empty TLS domain name override",
    )
}

#[cfg(test)]
impl ConnectionCache {
    /// Returns the number of cached server connections (including the default connection).
    pub(crate) fn len(&self) -> usize {
        let guard = self.read_servers();
        guard.values().filter(|cell| cell.get().is_some()).count()
    }

    /// Returns whether the cache is empty.
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clears all cached server connections while preserving the default fallback connection.
    pub(crate) fn clear(&self) {
        let mut guard = self.write_servers();
        guard.retain(|key, _| key == &self.default_key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::omni::InstanceType;
    use crate::test::test_client_config;
    use gaxi::grpc::tonic::transport::{Certificate, Identity};
    use http::HeaderMap;
    use http::header::{AUTHORIZATION, HeaderValue};
    use std::error::Error as _;
    use std::fmt::Debug;
    use std::future::pending;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Barrier;
    use std::thread;
    use tokio::spawn;
    use tokio::sync::{Barrier as AsyncBarrier, oneshot};

    #[derive(Debug)]
    struct DummyStub;
    impl crate::generated::gapic_dataplane::stub::Spanner for DummyStub {}

    fn create_test_connection(address: &str) -> ServerConnection {
        let channel = Channel::new_for_test(DummyStub);
        ServerConnection::new(address.to_string(), channel)
    }

    fn create_default_test_connection(address: &str) -> ServerConnection {
        let channel = Channel::new_for_test(DummyStub);
        ServerConnection::new_default(address.to_string(), channel)
    }

    fn assert_pinned_tonic_tls_domain(
        endpoint_config: &ClientConfig,
        expected_domain: &str,
        context: &str,
    ) {
        let tonic_tls = endpoint_config
            .extensions
            .get::<ClientTlsConfig>()
            .expect("ClientTlsConfig must be present in extensions");
        let debug_output = format!("{tonic_tls:?}");
        let expected_fragment = format!("domain: Some({expected_domain:?})");
        assert!(
            debug_output.contains(&expected_fragment),
            "expected '{expected_fragment}' in ClientTlsConfig debug output for {context}, got: {debug_output}"
        );
    }

    fn assert_missing_tls_identity_error<T: Debug>(result: ClientBuilderResult<T>, context: &str) {
        let Err(error) = result else {
            panic!("expected missing TLS server identity error for {context}, got: {result:?}");
        };
        assert!(
            error.is_transport(),
            "expected transport builder error for {context}, got: {error:?}"
        );
        let source_message = error
            .source()
            .expect("transport builder error must include source cause")
            .to_string();
        assert!(
            source_message.contains("TLS server identity"),
            "expected descriptive TLS server identity source error for {context}, got: {source_message}"
        );
    }

    fn custom_tonic_tls_config() -> ClientTlsConfig {
        ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(SAMPLE_CA_PEM))
            .identity(Identity::from_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM))
    }

    fn assert_tonic_tls_credentials(
        endpoint_config: &ClientConfig,
        expect_custom_ca: bool,
        expect_client_identity: bool,
        context: &str,
    ) {
        let tonic_tls = endpoint_config
            .extensions
            .get::<ClientTlsConfig>()
            .expect("ClientTlsConfig must be present in extensions");
        let debug_output = format!("{tonic_tls:?}");
        if expect_custom_ca {
            assert!(
                debug_output.contains("certs: [Certificate"),
                "custom CA certificates must be configured for {context}, got: {debug_output}"
            );
            assert!(
                !debug_output.contains("with_native_roots: true")
                    && !debug_output.contains("with_webpki_roots: true"),
                "custom CA trust store must not be widened to system/WebPKI roots for {context}, got: {debug_output}"
            );
        } else {
            assert!(
                debug_output.contains("certs: []"),
                "no custom CA certificates should be present for {context}, got: {debug_output}"
            );
            assert!(
                debug_output.contains("with_native_roots: true")
                    || debug_output.contains("with_webpki_roots: true"),
                "enabled root certificates must be configured when no custom CA is provided for {context}, got: {debug_output}"
            );
        }
        if expect_client_identity {
            assert!(
                debug_output.contains("identity: Some("),
                "client mTLS identity must be configured for {context}, got: {debug_output}"
            );
        } else {
            assert!(
                debug_output.contains("identity: None"),
                "client mTLS identity must be absent for {context}, got: {debug_output}"
            );
        }
    }

    fn assert_custom_tonic_tls_preserved(endpoint_config: &ClientConfig, context: &str) {
        assert_tonic_tls_credentials(endpoint_config, true, true, context);
    }

    #[test]
    fn traits() {
        static_assertions::assert_impl_all!(ConnectionCache: Send, Sync, Debug);
    }

    #[tokio::test]
    async fn connection_cache_recovers_from_poisoned_write_lock() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        let tablet_connection = create_test_connection("10.0.0.1:15000");
        {
            let mut guard = cache.write_servers();
            let cell = Arc::new(OnceCell::new());
            let _ = cell.set(tablet_connection.clone());
            guard.insert(cache.cache_key(tablet_connection.address()), cell);
        }
        assert_eq!(
            cache.len(),
            2,
            "cache should contain default and tablet connection"
        );

        // Intentionally poison the servers RwLock by panicking while holding an exclusive write lock.
        let panic_result = catch_unwind(AssertUnwindSafe(|| {
            let _guard = cache.servers.write().expect("lock servers for panic test");
            panic!("deliberately poisoning write lock for test");
        }));
        assert!(panic_result.is_err(), "catch_unwind must capture panic");
        assert!(
            cache.servers.is_poisoned(),
            "servers RwLock must be poisoned after write lock panic"
        );

        // Verify that get_if_present recovers seamlessly via into_inner().
        assert!(
            cache.get_if_present("spanner.googleapis.com:443").is_some(),
            "get_if_present must return default connection despite poisoned lock"
        );
        let retrieved = cache
            .get_if_present("10.0.0.1:15000")
            .expect("get_if_present must return tablet connection despite poisoned lock");
        assert_eq!(
            retrieved.address(),
            "10.0.0.1:15000",
            "retrieved connection address must match"
        );

        // Verify that get() recovers seamlessly on poisoned lock for both default and cached endpoints.
        let client_config = test_client_config();
        let default_retrieved = cache
            .get("spanner.googleapis.com:443", &client_config)
            .await
            .expect("get must return default connection despite poisoned lock");
        assert_eq!(
            default_retrieved.address(),
            "spanner.googleapis.com:443",
            "default connection address must match"
        );

        let tablet_retrieved = cache
            .get("10.0.0.1:15000", &client_config)
            .await
            .expect("get must return cached tablet connection despite poisoned lock");
        assert_eq!(
            tablet_retrieved.address(),
            "10.0.0.1:15000",
            "cached tablet connection address must match"
        );

        // Verify that get() write-lock miss path recovers on poisoned lock when inserting a new OnceCell.
        let invalid_address = "invalid host:not a port";
        let miss_result = cache.get(invalid_address, &client_config).await;
        assert!(
            miss_result.is_err(),
            "miss path must attempt connection creation and return error for invalid address"
        );

        assert_eq!(
            cache.len(),
            2,
            "cache len must return 2 despite poisoned lock"
        );
        assert!(
            !cache.is_empty(),
            "cache must not be empty despite poisoned lock"
        );

        // Verify that evict recovers and removes the connection under poisoned lock.
        assert!(
            cache.evict("10.0.0.1:15000"),
            "evict must return true when removing connection on poisoned lock"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache len must be 1 after eviction on poisoned lock"
        );
        assert!(
            cache.get_if_present("10.0.0.1:15000").is_none(),
            "evicted connection must not be present"
        );

        // Verify that clear() recovers on poisoned lock.
        cache.clear();
        assert_eq!(
            cache.len(),
            1,
            "cache clear must retain default connection on poisoned lock"
        );
    }

    #[test]
    fn connection_cache_default_connection_and_get_if_present() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection.clone());

        assert_eq!(
            cache.len(),
            1,
            "cache should contain only default connection on creation"
        );
        assert!(!cache.is_empty(), "cache should not be empty");
        assert_eq!(
            cache.default_connection().address(),
            "spanner.googleapis.com:443",
            "default connection address should match"
        );
        assert!(
            cache.is_default_address("spanner.googleapis.com:443"),
            "must return true for default address"
        );
        assert!(
            !cache.is_default_address("10.0.0.1:15000"),
            "must return false for non-default address"
        );

        let cached_default = cache
            .get_if_present("spanner.googleapis.com:443")
            .expect("default connection should be in cache");
        assert_eq!(
            cached_default.address(),
            "spanner.googleapis.com:443",
            "cached connection address should match"
        );

        assert!(
            cache.get_if_present("10.0.0.1:15000").is_none(),
            "un-cached tablet connection should return None"
        );
    }

    #[test]
    fn connection_cache_eviction_and_protection_of_default() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        // Manually insert a tablet connection into the cache for testing eviction.
        let tablet_connection = create_test_connection("10.0.0.1:15000");
        {
            let mut guard = cache.write_servers();
            let cell = Arc::new(OnceCell::new());
            let _ = cell.set(tablet_connection.clone());
            guard.insert(cache.cache_key(tablet_connection.address()), cell);
        }
        assert_eq!(
            cache.len(),
            2,
            "cache should contain default and tablet connections"
        );

        // Evicting the default connection should be ignored.
        assert!(
            !cache.evict("spanner.googleapis.com:443"),
            "evicting default connection should return false"
        );
        assert_eq!(
            cache.len(),
            2,
            "default connection must not be evicted from cache"
        );

        // Evicting a normal tablet connection should succeed.
        assert!(
            cache.evict("10.0.0.1:15000"),
            "evicting tablet connection should return true"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache should only retain default connection after tablet eviction"
        );
        assert!(
            cache.get_if_present("10.0.0.1:15000").is_none(),
            "evicted tablet connection should not be found in cache"
        );

        // Evicting an address not present in the cache should return false.
        assert!(
            !cache.evict("unknown:15000"),
            "evicting address not present in cache must return false"
        );
    }

    #[test]
    fn connection_cache_clear_preserves_default() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        {
            let mut guard = cache.write_servers();
            let cell1 = Arc::new(OnceCell::new());
            let _ = cell1.set(create_test_connection("10.0.0.1:15000"));
            guard.insert(cache.cache_key("10.0.0.1:15000"), cell1);

            let cell2 = Arc::new(OnceCell::new());
            let _ = cell2.set(create_test_connection("10.0.0.2:15000"));
            guard.insert(cache.cache_key("10.0.0.2:15000"), cell2);
        }
        assert_eq!(
            cache.len(),
            3,
            "cache should contain default and 2 tablet connections"
        );

        cache.clear();
        assert_eq!(
            cache.len(),
            1,
            "cache clear must retain only default connection"
        );
        assert_eq!(
            cache.default_connection().address(),
            "spanner.googleapis.com:443",
            "default connection address must remain preserved"
        );
        assert!(
            cache.get_if_present("spanner.googleapis.com:443").is_some(),
            "default connection should still be present in cache"
        );
        assert!(
            cache.get_if_present("10.0.0.1:15000").is_none(),
            "first tablet connection should be cleared from cache"
        );
        assert!(
            cache.get_if_present("10.0.0.2:15000").is_none(),
            "second tablet connection should be cleared from cache"
        );
    }

    #[test]
    fn connection_cache_concurrent_access() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let worker_count = 10;
        let iterations = 100;
        let barrier = Barrier::new(worker_count);

        thread::scope(|scope| {
            for _ in 0..worker_count {
                scope.spawn(|| {
                    barrier.wait();
                    for _ in 0..iterations {
                        assert!(
                            cache.get_if_present("spanner.googleapis.com:443").is_some(),
                            "concurrent lookup for default connection must succeed"
                        );
                        assert!(
                            !cache.evict("spanner.googleapis.com:443"),
                            "concurrent eviction of default connection must return false"
                        );
                    }
                });
            }
        });

        assert_eq!(
            cache.len(),
            1,
            "cache length must remain 1 after concurrent lookups"
        );
    }

    #[tokio::test]
    async fn connection_cache_get_cached() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let config = test_client_config();

        let connection = cache
            .get("spanner.googleapis.com:443", &config)
            .await
            .expect("cached default connection");
        assert_eq!(
            connection.address(),
            "spanner.googleapis.com:443",
            "retrieved connection address must match default"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache length should remain 1 after get of default connection"
        );
    }

    #[tokio::test]
    async fn connection_cache_concurrent_get_stampede_prevention() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let config = test_client_config();

        let mut handles = Vec::new();
        for _ in 0..10 {
            let cache_clone = Arc::clone(&cache);
            let config_clone = config.clone();
            handles.push(tokio::spawn(async move {
                cache_clone
                    .get("http://10.0.0.1:15000", &config_clone)
                    .await
                    .expect("should obtain connection")
            }));
        }

        let mut results = Vec::new();
        for handle in handles {
            results.push(handle.await.expect("task should complete"));
        }

        for connection in &results {
            assert_eq!(
                connection.address(),
                "http://10.0.0.1:15000",
                "connection address must match requested endpoint"
            );
        }
        assert_eq!(
            cache.len(),
            2,
            "cache length must be 2 after stampede prevention (default + 1 tablet)"
        );
    }

    #[test]
    fn connection_cache_uninitialized_cell_not_counted_in_len() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        assert_eq!(cache.len(), 1, "cache should initially have 1 connection");
        assert!(!cache.is_empty(), "cache should not be empty");

        {
            let mut guard = cache.write_servers();
            guard.insert(cache.cache_key("10.0.0.1:15000"), Arc::new(OnceCell::new()));
        }

        assert_eq!(
            cache.len(),
            1,
            "uninitialized OnceCell must not be counted in cache length"
        );
        assert!(!cache.is_empty(), "cache should not be empty");
        assert!(
            cache.get_if_present("10.0.0.1:15000").is_none(),
            "uninitialized OnceCell must not be returned by get_if_present"
        );
    }

    #[test]
    fn connection_cache_evict_uninitialized_cell() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        {
            let mut guard = cache.write_servers();
            guard.insert(cache.cache_key("10.0.0.1:15000"), Arc::new(OnceCell::new()));
        }

        assert_eq!(
            cache.len(),
            1,
            "cache length should be 1 before evicting uninitialized cell"
        );
        assert!(
            cache.evict("10.0.0.1:15000"),
            "evict should return true when removing uninitialized cell"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache length should remain 1 after evicting uninitialized cell"
        );
        assert!(
            cache.get_if_present("10.0.0.1:15000").is_none(),
            "evicted uninitialized cell should not be present"
        );
    }

    #[test]
    fn extract_host() {
        assert_eq!(
            super::extract_host("spanner.googleapis.com:443"),
            Some("spanner.googleapis.com".to_string()),
            "should extract host by stripping port"
        );
        assert_eq!(
            super::extract_host("SPANNER.GOOGLEAPIS.COM:443"),
            Some("spanner.googleapis.com".to_string()),
            "should lowercase extracted domain host"
        );
        assert_eq!(
            super::extract_host("spanner.googleapis.com"),
            Some("spanner.googleapis.com".to_string()),
            "host without port should remain unchanged"
        );
        assert_eq!(
            super::extract_host("https://spanner.googleapis.com:443/"),
            Some("spanner.googleapis.com".to_string()),
            "should strip scheme and port"
        );
        assert_eq!(
            super::extract_host("https://spanner.googleapis.com:443/some/path?query=1#frag"),
            Some("spanner.googleapis.com".to_string()),
            "should ignore path, query and fragment"
        );
        assert_eq!(
            super::extract_host("[::1]:8443"),
            Some("::1".to_string()),
            "should extract IPv6 address from bracketed host:port"
        );
        assert_eq!(
            super::extract_host("[::1]"),
            Some("::1".to_string()),
            "should extract IPv6 address from bracketed host without port"
        );
        assert_eq!(
            super::extract_host("::1"),
            Some("::1".to_string()),
            "should extract bare IPv6 address without port or brackets"
        );
        assert_eq!(
            super::extract_host("2001:db8::1"),
            Some("2001:db8::1".to_string()),
            "should extract unbracketed IPv6 address"
        );
        assert_eq!(
            super::extract_host("http://[2001:db8::1]:8443"),
            Some("2001:db8::1".to_string()),
            "should extract full IPv6 address from URI"
        );
        assert_eq!(
            super::extract_host("omni.spanner.internal/"),
            Some("omni.spanner.internal".to_string()),
            "should strip trailing slash when extracting host"
        );
        assert_eq!(
            super::extract_host("omni.spanner.internal/path"),
            Some("omni.spanner.internal".to_string()),
            "should strip path when extracting host"
        );
        assert_eq!(
            super::extract_host(""),
            None,
            "empty address should return None"
        );
        assert_eq!(
            super::extract_host("   "),
            None,
            "whitespace address should return None"
        );
        assert_eq!(
            super::extract_host("10.0.0.1:8443"),
            Some("10.0.0.1".to_string()),
            "should extract IPv4 host from host:port"
        );
        assert_eq!(
            super::extract_host("10.0.0.1"),
            Some("10.0.0.1".to_string()),
            "should extract bare IPv4 host"
        );
        assert_eq!(
            super::extract_host(":8080"),
            None,
            "port without host should return None"
        );
        assert_eq!(
            super::extract_host("http://"),
            None,
            "scheme without host should return None"
        );
        assert_eq!(
            super::extract_host("http://:8080"),
            None,
            "scheme with empty host should return None"
        );
    }

    #[test]
    fn is_loopback_address() {
        assert!(
            super::is_loopback_address("localhost:9010"),
            "localhost with port must be loopback"
        );
        assert!(
            super::is_loopback_address("LOCALHOST:9010"),
            "uppercase localhost must be loopback"
        );
        assert!(
            super::is_loopback_address("http://localhost:9010/"),
            "localhost URI must be loopback"
        );
        assert!(
            super::is_loopback_address("127.0.0.1:9010"),
            "127.0.0.1 must be loopback"
        );
        assert!(
            super::is_loopback_address("127.0.0.2:9010"),
            "127.0.0.2 in loopback subnet must be loopback"
        );
        assert!(
            super::is_loopback_address("[::1]:9010"),
            "bracketed IPv6 ::1 must be loopback"
        );
        assert!(
            super::is_loopback_address("::1"),
            "bare IPv6 ::1 must be loopback"
        );
        assert!(
            super::is_loopback_address("test.localhost:8080"),
            "subdomain of .localhost must be loopback"
        );
        assert!(
            super::is_loopback_address("localhost.:9010"),
            "localhost with trailing dot must be loopback"
        );
        assert!(
            super::is_loopback_address("test.localhost.:8080"),
            "subdomain of .localhost with trailing dot must be loopback"
        );
        assert!(
            !super::is_loopback_address("localhost.example.com:9010"),
            "domain ending with example.com must not be loopback"
        );
        assert!(
            !super::is_loopback_address("notlocalhost:9010"),
            "notlocalhost must not be loopback"
        );
        assert!(
            !super::is_loopback_address("spanner.googleapis.com:443"),
            "spanner remote endpoint must not be loopback"
        );
        assert!(
            !super::is_loopback_address("10.0.0.1:15000"),
            "private IP must not be loopback"
        );
        assert!(
            !super::is_loopback_address(""),
            "empty address must not be loopback"
        );
        assert!(
            !super::is_loopback_address(":8080"),
            "port without host must not be loopback"
        );
    }

    #[test]
    fn is_default_address() {
        let default_connection = create_default_test_connection("https://omni.example.com:8443/");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            cache.is_default_address("https://omni.example.com:8443/"),
            "should match exact default connection address"
        );
        assert!(
            cache.is_default_address("  https://omni.example.com:8443/  "),
            "should match address with leading and trailing whitespace"
        );
        assert!(
            cache.is_default_address("omni.example.com:8443"),
            "should match normalized address without scheme and trailing slash"
        );
        assert!(
            cache.is_default_address("OMNI.EXAMPLE.COM:8443"),
            "should match case-insensitively"
        );
        assert!(
            !cache.is_default_address("http://omni.example.com:8443/"),
            "should not match when scheme differs (http vs https)"
        );
        assert!(
            !cache.is_default_address("10.0.0.1:8443"),
            "should not match different tablet address"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_standard_tls() {
        let config = test_client_config();
        let default_address = "omni.spanner.internal:8443";
        let routed_address = "10.0.0.1:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for hostname default");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.1:8443"),
            "routed endpoint dial URI must use https scheme"
        );

        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "omni.spanner.internal",
            "standard TLS hostname default",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_omni_mtls() {
        let mut config = test_client_config();
        let omni_tls = TlsConfig::new()
            .with_root_certificate_pem(b"test ca pem")
            .with_client_certificate_pem(b"test client cert", b"test client key");
        config.extensions.insert(omni_tls);

        let default_address = "omni.spanner.internal:8443";
        let routed_address = "10.0.0.2:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for omni mTLS");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.2:8443"),
            "routed endpoint dial URI must use https scheme"
        );
        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "omni.spanner.internal",
            "mTLS with custom root CA",
        );

        let updated_omni_tls = endpoint_config
            .extensions
            .get::<TlsConfig>()
            .expect("TlsConfig must be retained in extensions");
        assert_eq!(
            updated_omni_tls.domain_name_override(),
            Some("omni.spanner.internal"),
            "domain name override must be derived from default endpoint host and carried over"
        );
        assert_eq!(
            updated_omni_tls.client_certificate(),
            Some(b"test client cert".as_slice()),
            "client certificate must be preserved in carried over TlsConfig"
        );
        assert_eq!(
            updated_omni_tls.client_private_key(),
            Some(b"test client key".as_slice()),
            "client private key must be preserved in carried over TlsConfig"
        );
        assert_eq!(
            updated_omni_tls.root_certificate(),
            Some(b"test ca pem".as_slice()),
            "root certificate CA must be preserved in carried over TlsConfig"
        );
    }

    const SAMPLE_CA_PEM: &[u8] = include_bytes!("../../../../testdata/tls/ca_cert.pem");
    const SAMPLE_CERT_PEM: &[u8] = include_bytes!("../../../../testdata/tls/server_cert.pem");
    const SAMPLE_KEY_PEM: &[u8] = include_bytes!("../../../../testdata/tls/server_key.pem");

    #[tokio::test]
    async fn connection_cache_get_creates_and_caches_routed_endpoint_with_omni_mtls() {
        let default_connection =
            create_default_test_connection("https://omni.spanner.internal:8443");
        let cache = ConnectionCache::new(default_connection);

        let mut config = test_client_config();
        let omni_tls = TlsConfig::new()
            .with_root_certificate_pem(SAMPLE_CA_PEM)
            .with_client_certificate_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM);
        config.extensions.insert(omni_tls);

        let routed_address = "10.0.0.2:8443";
        let connection = cache
            .get(routed_address, &config)
            .await
            .expect("cache.get should succeed constructing routed connection with mTLS");

        assert_eq!(
            connection.address(),
            routed_address,
            "created connection address must match requested routed address"
        );
        assert_eq!(
            cache.len(),
            2,
            "cache should now contain default connection and the newly created routed connection"
        );
        assert!(
            cache.get_if_present(routed_address).is_some(),
            "get_if_present should return the newly created connection"
        );
    }

    #[tokio::test]
    async fn connection_cache_get_creates_and_caches_routed_endpoint_with_client_tls_config() {
        let default_connection =
            create_default_test_connection("https://spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let mut config = test_client_config();
        config
            .extensions
            .insert(ClientTlsConfig::new().with_enabled_roots());

        let routed_address = "10.0.0.2:15000";
        let connection = cache
            .get(routed_address, &config)
            .await
            .expect("cache.get should succeed constructing routed connection with ClientTlsConfig");

        assert_eq!(
            connection.address(),
            routed_address,
            "created connection address must match requested routed address"
        );
        assert_eq!(
            cache.len(),
            2,
            "cache should contain default connection and newly created routed connection"
        );
        assert!(
            cache.get_if_present(routed_address).is_some(),
            "get_if_present should return the newly created connection"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_omni_mtls_client_identity_without_ca() {
        let mut config = test_client_config();
        let omni_tls =
            TlsConfig::new().with_client_certificate_pem(b"test client cert", b"test client key");
        config.extensions.insert(omni_tls);

        let default_address = "omni.spanner.internal:8443";
        let routed_address = "10.0.0.2:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for client identity mTLS");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.2:8443"),
            "routed endpoint dial URI must use https scheme"
        );

        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "omni.spanner.internal",
            "mTLS client identity without custom CA",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_omni_tls_existing_domain_override() {
        let mut config = test_client_config();
        let omni_tls = TlsConfig::new()
            .with_root_certificate_pem(b"test ca pem")
            .with_domain_name_override("custom.spanner.domain");
        config.extensions.insert(omni_tls);

        let default_address = "omni.spanner.internal:8443";
        let routed_address = "10.0.0.2:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should preserve existing domain override");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.2:8443"),
            "routed endpoint dial URI must use https scheme"
        );

        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "custom.spanner.domain",
            "omni TLS with existing domain override",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_existing_client_tls_config() {
        let mut config = test_client_config();
        config
            .extensions
            .insert(ClientTlsConfig::new().with_enabled_roots());

        let default_address = "omni.spanner.internal:8443";
        let routed_address = "10.0.0.3:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed with ClientTlsConfig");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.3:8443"),
            "routed endpoint dial URI must use https scheme"
        );

        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "omni.spanner.internal",
            "existing ClientTlsConfig",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_existing_client_tls_config_domain_pinning()
    -> ClientBuilderResult<()> {
        struct TestCase {
            default_address: &'static str,
            routed_address: &'static str,
            expected_endpoint: &'static str,
            expected_domain: &'static str,
            description: &'static str,
        }

        let test_cases = [
            TestCase {
                default_address: "spanner.googleapis.com:443",
                routed_address: "10.0.0.1:15000",
                expected_endpoint: "https://10.0.0.1:15000",
                expected_domain: "spanner.googleapis.com",
                description: "production Spanner domain is pinned to default host",
            },
            TestCase {
                default_address: "https://spanner.googleapis.com:443",
                routed_address: "10.0.0.1:15000",
                expected_endpoint: "https://10.0.0.1:15000",
                expected_domain: "spanner.googleapis.com",
                description: "production Spanner domain with https scheme is pinned",
            },
            TestCase {
                default_address: "127.0.0.1:8443",
                routed_address: "10.0.0.1:8443",
                expected_endpoint: "https://10.0.0.1:8443",
                expected_domain: "127.0.0.1",
                description: "IPv4 literal default address pins verification to default IPv4",
            },
            TestCase {
                default_address: "https://127.0.0.1:8443",
                routed_address: "attacker.example:8443",
                expected_endpoint: "https://attacker.example:8443",
                expected_domain: "127.0.0.1",
                description: "IPv4 literal with https scheme pins routed hostname to default IPv4",
            },
            TestCase {
                default_address: "https://198.51.100.1:8443",
                routed_address: "203.0.113.55:8443",
                expected_endpoint: "https://203.0.113.55:8443",
                expected_domain: "198.51.100.1",
                description: "IPv4 literal with https scheme pins routed IPv4 to default IPv4",
            },
            TestCase {
                default_address: "[::1]:8443",
                routed_address: "[2001:db8::1]:8443",
                expected_endpoint: "https://[2001:db8::1]:8443",
                expected_domain: "::1",
                description: "IPv6 literal default address pins verification to unbracketed IPv6",
            },
            TestCase {
                default_address: "https://[::1]:8443",
                routed_address: "attacker.example:8443",
                expected_endpoint: "https://attacker.example:8443",
                expected_domain: "::1",
                description: "IPv6 literal with https scheme pins routed hostname to default IPv6",
            },
            TestCase {
                default_address: "2001:db8::1",
                routed_address: "[2001:db8::2]:8443",
                expected_endpoint: "https://[2001:db8::2]:8443",
                expected_domain: "2001:db8::1",
                description: "bare IPv6 default address pins routed IPv6 to default IPv6",
            },
            TestCase {
                default_address: "https://[::ffff:192.0.2.1]:8443",
                routed_address: "attacker.example:8443",
                expected_endpoint: "https://attacker.example:8443",
                expected_domain: "::ffff:192.0.2.1",
                description: "IPv4-mapped IPv6 default address pins routed hostname to unbracketed IPv6",
            },
        ];

        for test_case in test_cases {
            let mut config = test_client_config();
            config.extensions.insert(custom_tonic_tls_config());

            let endpoint_config = prepare_routed_endpoint_config(
                &config,
                test_case.default_address,
                test_case.routed_address,
            )?;

            assert_eq!(
                endpoint_config.endpoint.as_deref(),
                Some(test_case.expected_endpoint),
                "routed endpoint dial URI mismatch for test case: {}",
                test_case.description
            );
            assert!(
                endpoint_config.extensions.get::<TlsConfig>().is_none(),
                "TlsConfig must not be inserted when only ClientTlsConfig was configured: {}",
                test_case.description
            );
            assert_pinned_tonic_tls_domain(
                &endpoint_config,
                test_case.expected_domain,
                test_case.description,
            );
            assert_custom_tonic_tls_preserved(&endpoint_config, test_case.description);
        }
        Ok(())
    }

    #[test]
    fn prepare_routed_endpoint_config_prevents_plaintext_downgrade_when_parent_has_tls() {
        let mut config = test_client_config();
        let omni_tls = TlsConfig::new().with_root_certificate_pem(b"test ca pem");
        config.extensions.insert(omni_tls);
        config
            .extensions
            .insert(ClientTlsConfig::new().with_enabled_roots());

        let default_address = "omni.spanner.internal:8443";
        let routed_address = "http://10.0.0.1:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should keep TLS enabled");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.1:8443"),
            "routed endpoint dial URI must use https scheme when parent has TLS"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_some(),
            "ClientTlsConfig must NOT be stripped when parent has TLS"
        );
        assert!(
            endpoint_config.extensions.get::<TlsConfig>().is_some(),
            "TlsConfig must NOT be stripped when parent has TLS"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_default_production_schemeless_prevents_downgrade() {
        let config = test_client_config();
        let default_address = "spanner.googleapis.com:443";
        let routed_address = "http://10.0.0.1:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should prevent plaintext downgrade");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.1:8443"),
            "routed endpoint dial URI must use https scheme when parent is production Spanner"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_some(),
            "ClientTlsConfig must be configured when parent is production Spanner"
        );
        assert!(
            endpoint_config.extensions.get::<TlsConfig>().is_some(),
            "TlsConfig must be configured when parent is production Spanner"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_explicit_https_default_prevents_downgrade() {
        let config = test_client_config();
        let default_address = "https://spanner.googleapis.com:443";
        let routed_address = "http://10.0.0.1:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should prevent https downgrade");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.1:8443"),
            "routed endpoint dial URI must use https scheme when parent explicitly specifies https"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_some(),
            "ClientTlsConfig must be configured when parent explicitly specifies https"
        );
        assert!(
            endpoint_config.extensions.get::<TlsConfig>().is_some(),
            "TlsConfig must be configured when parent explicitly specifies https"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_plaintext_parent_strips_tls() {
        let mut config = test_client_config();
        config.endpoint = Some("http://127.0.0.1:9010".to_string());
        let omni_tls = TlsConfig::new().with_root_certificate_pem(b"test ca pem");
        config.extensions.insert(omni_tls);
        config
            .extensions
            .insert(ClientTlsConfig::new().with_enabled_roots());

        let default_address = "http://127.0.0.1:9010";
        let routed_address = "http://127.0.0.1:9020";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for plaintext parent");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://127.0.0.1:9020"),
            "routed endpoint dial URI must use http scheme when parent is plaintext"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_none(),
            "ClientTlsConfig must be stripped from extensions for plaintext parent"
        );
        assert!(
            endpoint_config.extensions.get::<TlsConfig>().is_none(),
            "TlsConfig must be stripped from extensions for plaintext parent"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_fallback_to_config_endpoint_http_scheme() {
        let mut config = test_client_config();
        config.endpoint = Some("http://custom-proxy:9010".to_string());
        let default_address = "custom-proxy:9010";
        let routed_address = "10.0.0.1:9020";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should inherit http scheme from config");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://10.0.0.1:9020"),
            "routed endpoint dial URI must use http when config.endpoint specifies http scheme"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_fallback_to_config_endpoint_loopback() {
        let mut config = test_client_config();
        config.endpoint = Some("127.0.0.1:9010".to_string());
        let default_address = "custom-emulator-host:9010";
        let routed_address = "127.0.0.1:9020";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should inherit plaintext for loopback");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://127.0.0.1:9020"),
            "routed endpoint dial URI must use http when config.endpoint is loopback"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_plaintext_preserves_non_tls_extensions() {
        #[derive(Debug, PartialEq, Eq)]
        struct CustomExtension(u64);

        let mut config = test_client_config();
        config.endpoint = Some("http://127.0.0.1:9010".to_string());
        config.extensions.insert(InstanceType::Omni);
        config.extensions.insert(CustomExtension(42));
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer test-token"));
        config.extensions.insert(headers);
        config
            .extensions
            .insert(TlsConfig::new().with_root_certificate_pem(b"test ca"));
        config
            .extensions
            .insert(ClientTlsConfig::new().with_enabled_roots());

        let default_address = "http://127.0.0.1:9010";
        let routed_address = "http://127.0.0.1:9020";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for plaintext parent");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://127.0.0.1:9020"),
            "routed endpoint dial URI must use http scheme"
        );
        assert_eq!(
            endpoint_config.extensions.get::<InstanceType>(),
            Some(&InstanceType::Omni),
            "InstanceType extension must be preserved when dialing plaintext"
        );
        assert_eq!(
            endpoint_config.extensions.get::<CustomExtension>(),
            Some(&CustomExtension(42)),
            "arbitrary non-TLS extensions must be preserved when dialing plaintext"
        );
        assert!(
            endpoint_config.extensions.get::<HeaderMap>().is_some(),
            "HeaderMap extension must be preserved when dialing plaintext"
        );
        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_none(),
            "ClientTlsConfig must be stripped from extensions for plaintext endpoint"
        );
        assert!(
            endpoint_config.extensions.get::<TlsConfig>().is_none(),
            "TlsConfig must be stripped from extensions for plaintext endpoint"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_schemeless_localhost_plaintext() {
        let mut config = test_client_config();
        config.endpoint = Some("localhost:9010".to_string());

        let default_address = "localhost:9010";
        let routed_address = "127.0.0.1:9010";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for localhost endpoint");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://127.0.0.1:9010"),
            "schemeless localhost endpoint must dial over http"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_none(),
            "ClientTlsConfig must NOT be present for schemeless localhost endpoint"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_schemeless_ipv6_loopback_plaintext() {
        let mut config = test_client_config();
        config.endpoint = Some("[::1]:9010".to_string());

        let default_address = "[::1]:9010";
        let routed_address = "[::1]:9011";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for IPv6 loopback");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://[::1]:9011"),
            "schemeless IPv6 loopback endpoint must dial over http"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_none(),
            "ClientTlsConfig must NOT be present for schemeless IPv6 loopback endpoint"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_localhost_with_tls_not_plaintext() {
        let mut config = test_client_config();
        config.endpoint = Some("localhost:9010".to_string());
        config
            .extensions
            .insert(TlsConfig::new().with_root_certificate_pem(b"test ca pem"));

        let default_address = "localhost:9010";
        let routed_address = "127.0.0.1:9010";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should preserve TLS on localhost");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://127.0.0.1:9010"),
            "endpoint must dial over https when TLS is explicitly configured on loopback"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_some(),
            "ClientTlsConfig must be present when TLS is explicitly configured"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_tls_without_override_rejects_unextractable_default_host() {
        let mut config = test_client_config();
        config
            .extensions
            .insert(TlsConfig::new().with_root_certificate_pem(b"test ca pem"));

        let default_address = "";
        let routed_address = "10.0.0.1:8443";

        let result = prepare_routed_endpoint_config(&config, default_address, routed_address);
        assert_missing_tls_identity_error(
            result,
            "TlsConfig without domain override and unextractable default host",
        );
    }

    #[tokio::test]
    async fn connection_cache_get_default_address_bypasses_init() {
        let default_connection =
            create_default_test_connection("https://omni.spanner.internal:8443/");
        let cache = ConnectionCache::new(default_connection.clone());
        let config = test_client_config();

        let connection = cache
            .get("omni.spanner.internal:8443", &config)
            .await
            .expect("should obtain default connection");

        assert_eq!(
            connection.address(),
            "https://omni.spanner.internal:8443/",
            "address must match default connection"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache length should remain 1 without adding duplicates"
        );
        assert!(
            cache.get_if_present("omni.spanner.internal:8443").is_some(),
            "get_if_present should match default connection with normalized address"
        );
    }

    #[test]
    fn connection_cache_get_if_present_default_address_normalization() {
        let default_connection =
            create_default_test_connection("https://omni.spanner.internal:8443/");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            cache
                .get_if_present("https://omni.spanner.internal:8443/")
                .is_some(),
            "should match exact default address"
        );
        assert!(
            cache.get_if_present("omni.spanner.internal:8443").is_some(),
            "should match default address without scheme and trailing slash"
        );
        assert!(
            cache
                .get_if_present("HTTPS://OMNI.SPANNER.INTERNAL:8443/")
                .is_some(),
            "should match default address with uppercase scheme and domain"
        );
        assert!(
            cache
                .get_if_present("http://omni.spanner.internal:8443/")
                .is_none(),
            "should not match default address when scheme differs"
        );
    }

    #[test]
    fn connection_cache_evict_default_address_protection_with_normalization() {
        let default_connection =
            create_default_test_connection("https://omni.spanner.internal:8443/");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            !cache.evict("omni.spanner.internal:8443"),
            "evicting normalized default address must return false"
        );
        assert!(
            !cache.evict("HTTPS://OMNI.SPANNER.INTERNAL:8443/"),
            "evicting uppercase default address must return false"
        );
        assert_eq!(
            cache.len(),
            1,
            "default connection must not be evicted from cache"
        );
        assert!(
            cache.get_if_present("omni.spanner.internal:8443").is_some(),
            "default connection should still be present in cache"
        );
    }

    #[test]
    fn connection_cache_tablet_lookup_and_evict_normalization() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        let tablet_connection = create_test_connection("https://Tablet.Omni.Internal:8443/");
        {
            let mut guard = cache.write_servers();
            let cell = Arc::new(OnceCell::new());
            let _ = cell.set(tablet_connection.clone());
            guard.insert(cache.cache_key(tablet_connection.address()), cell);
        }

        assert!(
            cache.get_if_present("tablet.omni.internal:8443").is_some(),
            "get_if_present should find tablet connection with lowercase address without scheme"
        );
        assert!(
            cache
                .get_if_present("HTTPS://TABLET.OMNI.INTERNAL:8443/")
                .is_some(),
            "get_if_present should find tablet connection with uppercase address with scheme"
        );
        assert!(
            cache
                .get_if_present("http://tablet.omni.internal:8443")
                .is_none(),
            "get_if_present should not find tablet connection when scheme differs (http vs https)"
        );

        assert!(
            cache.evict("tablet.omni.internal:8443"),
            "evict should succeed using normalized address"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache should only contain default connection after evicting tablet"
        );
        assert!(
            cache.get_if_present("tablet.omni.internal:8443").is_none(),
            "tablet connection should no longer be present in cache"
        );
    }

    #[tokio::test]
    async fn connection_cache_get_tablet_prevents_duplicate_connections() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let config = test_client_config();

        let connection1 = cache
            .get("10.0.0.1:15000", &config)
            .await
            .expect("should obtain tablet connection");
        let connection2 = cache
            .get("https://10.0.0.1:15000", &config)
            .await
            .expect("should obtain existing tablet connection with scheme");

        assert_eq!(
            connection1.address(),
            "10.0.0.1:15000",
            "first connection retains initial address"
        );
        assert_eq!(
            cache.len(),
            2,
            "cache length must be 2 (default + 1 tablet) without duplicates"
        );
        assert_eq!(
            connection1.address(),
            connection2.address(),
            "repeated get with normalized address returns the same cached connection"
        );
    }

    #[tokio::test]
    async fn connection_cache_get_tablet_different_scheme_creates_separate_connections() {
        let default_connection = create_default_test_connection("http://localhost:9010");
        let cache = ConnectionCache::new(default_connection);
        let mut config = test_client_config();
        config.endpoint = Some("http://localhost:9010".to_string());

        let tls_connection = cache
            .get("https://127.0.0.1:15000", &config)
            .await
            .expect("should obtain TLS tablet connection");
        let plaintext_connection = cache
            .get("http://127.0.0.1:15000", &config)
            .await
            .expect("should obtain plaintext tablet connection");

        assert_eq!(
            tls_connection.address(),
            "https://127.0.0.1:15000",
            "TLS connection address matches request"
        );
        assert_eq!(
            plaintext_connection.address(),
            "http://127.0.0.1:15000",
            "plaintext connection address matches request"
        );
        assert_eq!(
            cache.len(),
            3,
            "cache length must be 3 (default + TLS tablet + plaintext tablet)"
        );
    }

    #[test]
    fn connection_cache_schemeless_default_rejects_http() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            cache.is_default_address("spanner.googleapis.com:443"),
            "schemeless default address matches itself"
        );
        assert!(
            cache.is_default_address("https://spanner.googleapis.com:443"),
            "default address matches https explicitly"
        );
        assert!(
            !cache.is_default_address("http://spanner.googleapis.com:443"),
            "http scheme must not match TLS default connection"
        );
    }

    #[tokio::test]
    async fn connection_cache_get_channel_create_error_propagates_and_retries() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let config = test_client_config();

        // An invalid address with illegal characters causes Channel::create to fail.
        let invalid_address = "invalid host:not a port";
        let result1 = cache.get(invalid_address, &config).await;
        assert!(
            result1.is_err(),
            "channel creation with invalid address must return an error"
        );
        assert_eq!(
            cache.len(),
            1,
            "failed channel creation must not increase cached connections count"
        );
        assert!(
            cache.get_if_present(invalid_address).is_none(),
            "uninitialized cell must not be returned by get_if_present"
        );
        assert!(
            cache
                .read_servers()
                .get(&cache.cache_key(invalid_address))
                .is_none(),
            "uninitialized cell must be removed from servers map on channel creation error"
        );

        // Retrying the lookup runs initialization again rather than returning a cached error.
        let result2 = cache.get(invalid_address, &config).await;
        assert!(
            result2.is_err(),
            "retry of failed connection creation should attempt again and propagate the error"
        );
        assert_eq!(
            cache.len(),
            1,
            "cache length must still be 1 after retry failure"
        );
        assert!(
            cache
                .read_servers()
                .get(&cache.cache_key(invalid_address))
                .is_none(),
            "uninitialized cell must not remain in servers map after retry failure"
        );
    }

    #[tokio::test]
    async fn connection_cache_remove_uninitialized_preserves_initialized_cell() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        let connection = create_test_connection(address);
        cell.set(connection).expect("initialize cell");

        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        // Attempting to remove the initialized cell must be a no-op.
        cache.remove_uninitialized(&key, cell);

        assert!(
            cache.read_servers().get(&key).is_some(),
            "remove_uninitialized must not remove an initialized cell"
        );
        assert_eq!(
            cache.len(),
            2,
            "cache length must still count initialized cell"
        );
    }

    #[tokio::test]
    async fn connection_cache_remove_uninitialized_preserves_replaced_cell() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let old_cell = Arc::new(OnceCell::new());
        let new_cell = Arc::new(OnceCell::new());

        // Cache currently holds new_cell under key.
        cache
            .write_servers()
            .insert(key.clone(), Arc::clone(&new_cell));

        // Calling remove_uninitialized with old_cell must NOT remove new_cell (Arc::ptr_eq mismatch).
        cache.remove_uninitialized(&key, old_cell);

        assert!(
            cache.read_servers().get(&key).is_some(),
            "remove_uninitialized must not remove a cell with a different Arc pointer"
        );
        assert!(
            Arc::ptr_eq(
                cache.read_servers().get(&key).expect("entry must exist"),
                &new_cell
            ),
            "servers map must still contain new_cell"
        );
    }

    #[tokio::test]
    async fn connection_cache_cleanup_guard_preserves_cell_for_concurrent_waiters() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        // Simulate two concurrent tasks in flight by creating two guards for the same cell.
        let first_guard = UninitializedCellGuard {
            cache: &cache,
            key: &key,
            cell: Some(Arc::clone(&cell)),
        };
        let second_guard = UninitializedCellGuard {
            cache: &cache,
            key: &key,
            cell: Some(cell),
        };

        // Dropping first_guard while second_guard is in flight must NOT remove cell from servers map.
        drop(first_guard);
        assert!(
            cache.read_servers().get(&key).is_some(),
            "dropping one guard must preserve cell while another waiter is in flight"
        );

        // Once cell is initialized by the remaining waiter, dropping second_guard must preserve it.
        let connection = create_test_connection(address);
        second_guard
            .cell()
            .set(connection)
            .expect("initialize cell from remaining waiter");
        drop(second_guard);

        assert!(
            cache.read_servers().get(&key).is_some(),
            "initialized cell must remain in servers map after last guard drops"
        );
        assert!(
            cache.get_if_present(address).is_some(),
            "initialized connection must be accessible via get_if_present"
        );
    }

    #[tokio::test]
    async fn connection_cache_cleanup_guard_removes_cell_when_all_waiters_fail() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        let first_guard = UninitializedCellGuard {
            cache: &cache,
            key: &key,
            cell: Some(Arc::clone(&cell)),
        };
        let second_guard = UninitializedCellGuard {
            cache: &cache,
            key: &key,
            cell: Some(cell),
        };

        // First guard drops on failure or cancellation while second guard is still awaiting.
        drop(first_guard);
        assert!(
            cache.read_servers().get(&key).is_some(),
            "cell must remain in servers map while second_guard is still in flight"
        );

        // Second guard also drops on failure or cancellation without initializing.
        drop(second_guard);
        assert!(
            cache.read_servers().get(&key).is_none(),
            "uninitialized cell must be removed from servers map when all guards drop"
        );
    }

    #[tokio::test]
    async fn connection_cache_uninitialized_cell_guard_drop_on_future_cancellation() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        let cache_clone = Arc::clone(&cache);
        let key_clone = key.clone();

        let (started_sender, started_receiver) = oneshot::channel();

        let cancellation_task = tokio::spawn(async move {
            let _guard = UninitializedCellGuard {
                cache: &cache_clone,
                key: &key_clone,
                cell: Some(cell),
            };
            let _ = started_sender.send(());
            // Suspend indefinitely to simulate a stalled connection attempt.
            pending::<()>().await;
        });

        // Await confirmation that the guard was constructed and task suspended.
        started_receiver
            .await
            .expect("task must start and enter pending");

        // Abort the task to trigger future cancellation at the .await point.
        cancellation_task.abort();
        let _ = cancellation_task.await;

        assert!(
            cache.read_servers().get(&key).is_none(),
            "uninitialized cell must be removed when future is cancelled at an await point"
        );
    }

    #[tokio::test]
    async fn connection_cache_concurrent_callers_clean_up_on_failure() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let config = Arc::new(test_client_config());
        let invalid_address = "invalid host:not a port";
        let key = cache.cache_key(invalid_address);

        let mut tasks = Vec::new();
        for _ in 0..5 {
            let cache_clone = Arc::clone(&cache);
            let config_clone = Arc::clone(&config);
            tasks.push(tokio::spawn(async move {
                cache_clone.get(invalid_address, &config_clone).await
            }));
        }

        for task in tasks {
            let result = task.await.expect("task must join");
            assert!(result.is_err(), "connection creation must fail");
        }

        assert!(
            cache.read_servers().get(&key).is_none(),
            "uninitialized cell must be removed from servers map after all concurrent attempts fail"
        );
    }

    #[tokio::test]
    async fn connection_cache_concurrent_cancellation_cleans_up_uninitialized_cell() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        let mut tasks = Vec::new();
        let mut receivers = Vec::new();

        for _ in 0..5 {
            let cache_clone = Arc::clone(&cache);
            let key_clone = key.clone();
            let cell_clone = Arc::clone(&cell);
            let (started_sender, started_receiver) = oneshot::channel();
            receivers.push(started_receiver);

            tasks.push(tokio::spawn(async move {
                let _guard = UninitializedCellGuard {
                    cache: &cache_clone,
                    key: &key_clone,
                    cell: Some(cell_clone),
                };
                let _ = started_sender.send(());
                pending::<()>().await;
            }));
        }

        for receiver in receivers {
            receiver.await.expect("task must start and enter pending");
        }

        drop(cell);

        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }

        assert!(
            cache.read_servers().get(&key).is_none(),
            "uninitialized cell must be removed after all concurrent tasks are cancelled"
        );
    }

    #[tokio::test]
    async fn connection_cache_cancelled_leader_preserves_cell_for_successful_waiter() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        let cache_clone = Arc::clone(&cache);
        let key_clone = key.clone();
        let leader_cell = Arc::clone(&cell);
        let waiter_cell = Arc::clone(&cell);
        drop(cell);

        let (started_sender, started_receiver) = oneshot::channel();
        let leader_task = tokio::spawn(async move {
            let _guard = UninitializedCellGuard {
                cache: &cache_clone,
                key: &key_clone,
                cell: Some(leader_cell),
            };
            let _ = started_sender.send(());
            pending::<()>().await;
        });

        started_receiver
            .await
            .expect("leader must start and enter pending");

        let waiter_guard = UninitializedCellGuard {
            cache: &cache,
            key: &key,
            cell: Some(waiter_cell),
        };

        leader_task.abort();
        let _ = leader_task.await;

        assert!(
            cache.read_servers().get(&key).is_some(),
            "cell must remain in cache while waiter is still in flight"
        );

        let connection = create_test_connection(address);
        waiter_guard
            .cell()
            .set(connection)
            .expect("initialize cell from waiter");
        drop(waiter_guard);

        assert!(
            cache.read_servers().get(&key).is_some(),
            "initialized cell must remain in cache after waiter completes"
        );
        assert!(
            cache.get_if_present(address).is_some(),
            "connection must be accessible via get_if_present"
        );
    }

    #[tokio::test]
    async fn connection_cache_remove_uninitialized_preserves_concurrently_initialized_cell() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        // Simulate cell initialized while cell reference count is 2 (guard + cache).
        let connection = create_test_connection(address);
        cell.set(connection).expect("initialize cell");

        // remove_uninitialized must not evict the cell even though drop(cell) leaves strong_count == 1.
        cache.remove_uninitialized(&key, cell);

        assert!(
            cache.read_servers().get(&key).is_some(),
            "initialized cell must remain in servers map"
        );
        assert!(
            cache.get_if_present(address).is_some(),
            "connection must remain accessible via get_if_present"
        );
    }

    #[tokio::test]
    async fn connection_cache_uninitialized_guard_drop_after_explicit_eviction() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        let guard = UninitializedCellGuard {
            cache: &cache,
            key: &key,
            cell: Some(cell),
        };

        // Explicit eviction removes the key before guard drops.
        assert!(cache.evict(address), "address must be evicted");

        // Dropping guard when key is already absent must be a safe no-op.
        drop(guard);

        assert!(
            cache.read_servers().get(&key).is_none(),
            "key must remain absent after guard drops"
        );
    }

    #[tokio::test]
    async fn connection_cache_uninitialized_cell_removed_on_panic() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let address = "10.0.0.1:15000";
        let key = cache.cache_key(address);

        let cell = Arc::new(OnceCell::new());
        cache.write_servers().insert(key.clone(), Arc::clone(&cell));

        let cache_clone = Arc::clone(&cache);
        let key_clone = key.clone();

        let panic_result = catch_unwind(AssertUnwindSafe(|| {
            let _guard = UninitializedCellGuard {
                cache: &cache_clone,
                key: &key_clone,
                cell: Some(cell),
            };
            panic!("simulated panic during channel creation");
        }));

        assert!(panic_result.is_err(), "task must have panicked");
        assert!(
            cache.read_servers().get(&key).is_none(),
            "uninitialized cell must be removed from servers map following panic unwinding"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_remote_http_default_propagates_plaintext() {
        let mut config = test_client_config();
        config.endpoint = Some("http://remote.spanner.internal:8080".to_string());

        let default_address = "http://remote.spanner.internal:8080";
        let routed_address = "10.0.0.1:8080";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should propagate plaintext http");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://10.0.0.1:8080"),
            "remote http default endpoint must propagate plaintext http scheme to routed endpoint"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_none(),
            "ClientTlsConfig must NOT be present when default uses http"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_localhost_uppercase_schemeless_plaintext() {
        let mut config = test_client_config();
        config.endpoint = Some("LOCALHOST:9010".to_string());

        let default_address = "LOCALHOST:9010";
        let routed_address = "127.0.0.1:9010";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should succeed for localhost endpoint");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("http://127.0.0.1:9010"),
            "uppercase LOCALHOST default endpoint must dial routed loopback over http"
        );

        assert!(
            endpoint_config
                .extensions
                .get::<ClientTlsConfig>()
                .is_none(),
            "ClientTlsConfig must NOT be present for uppercase LOCALHOST endpoint"
        );
    }

    #[test]
    fn connection_cache_default_port_normalization() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            cache.is_default_address("https://spanner.googleapis.com"),
            "default address with port 443 must match https address without port"
        );
        assert!(
            cache.is_default_address("https://spanner.googleapis.com:443"),
            "default address must match https address with explicit port 443"
        );
        assert!(
            cache
                .get_if_present("https://spanner.googleapis.com")
                .is_some(),
            "get_if_present should find default connection using normalized port 443"
        );
    }

    #[test]
    fn connection_cache_with_plaintext_default_propagates_http() {
        let default_connection =
            create_default_test_connection("http://remote.spanner.internal:8080");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            cache.default_is_plaintext(),
            "default connection with explicit http scheme must be detected as plaintext"
        );
        assert_eq!(
            cache.effective_scheme("10.0.0.1:8080"),
            "http",
            "effective scheme for tablet must inherit http from default connection"
        );
        assert_eq!(
            cache.cache_key("10.0.0.1:8080"),
            "http://10.0.0.1:8080",
            "cache key for tablet must use http scheme"
        );
    }

    #[test]
    fn connection_cache_with_loopback_default_propagates_http() {
        let default_connection = create_default_test_connection("localhost:9010");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            cache.default_is_plaintext(),
            "schemeless localhost default connection must be detected as plaintext"
        );
        assert_eq!(
            cache.effective_scheme("127.0.0.1:9010"),
            "http",
            "effective scheme for tablet must inherit http from loopback default"
        );
        assert_eq!(
            cache.cache_key("127.0.0.1:9010"),
            "http://127.0.0.1:9010",
            "cache key for tablet must use http scheme"
        );
    }

    #[test]
    fn connection_cache_with_loopback_https_default_preserves_tls() {
        let default_connection = create_default_test_connection("https://localhost:9010");
        let cache = ConnectionCache::new(default_connection);

        assert!(
            !cache.default_is_plaintext(),
            "https localhost default connection must NOT be detected as plaintext"
        );
        assert_eq!(
            cache.effective_scheme("127.0.0.1:9010"),
            "https",
            "effective scheme for tablet must inherit https from https loopback default"
        );
        assert_eq!(
            cache.cache_key("127.0.0.1:9010"),
            "https://127.0.0.1:9010",
            "cache key for tablet must use https scheme"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_ip_default_host_pins_domain() {
        let mut config = test_client_config();
        let omni_tls = TlsConfig::new().with_root_certificate_pem(b"test ca pem");
        config.extensions.insert(omni_tls);

        let default_address = "10.0.0.1:8443";
        let routed_address = "10.0.0.2:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should pin IP default host");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.2:8443"),
            "routed endpoint dial URI must use https scheme"
        );
        let updated_omni_tls = endpoint_config
            .extensions
            .get::<TlsConfig>()
            .expect("TlsConfig must be retained in extensions");
        assert_eq!(
            updated_omni_tls.domain_name_override(),
            Some("10.0.0.1"),
            "TlsConfig domain_name_override must be pinned to IP default host"
        );
        assert_eq!(
            updated_omni_tls.root_certificate(),
            Some(b"test ca pem".as_slice()),
            "root certificate must be preserved when pinning IP default host"
        );
        assert_pinned_tonic_tls_domain(&endpoint_config, "10.0.0.1", "IPv4 default with TlsConfig");
    }

    #[test]
    fn prepare_routed_endpoint_config_localhost_with_client_tls_config_not_plaintext() {
        let mut config = test_client_config();
        config.endpoint = Some("localhost:9010".to_string());
        config
            .extensions
            .insert(ClientTlsConfig::new().with_enabled_roots());

        let default_address = "localhost:9010";
        let routed_address = "127.0.0.1:9010";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should preserve TLS on localhost");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://127.0.0.1:9010"),
            "endpoint must dial over https when ClientTlsConfig is explicitly configured on loopback"
        );

        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "localhost",
            "localhost with ClientTlsConfig",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_explicit_https_routed_address() {
        let mut config = test_client_config();
        config.endpoint = Some("http://localhost:9010".to_string());

        let default_address = "http://localhost:9010";
        let routed_address = "https://10.0.0.1:8443";

        let endpoint_config =
            prepare_routed_endpoint_config(&config, default_address, routed_address)
                .expect("prepare_routed_endpoint_config should honor explicit https upgrade");

        assert_eq!(
            endpoint_config.endpoint.as_deref(),
            Some("https://10.0.0.1:8443"),
            "explicit https routed address must force https dial scheme even if default is http"
        );
        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "localhost",
            "explicit https routed upgrade from http default",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_rejects_unextractable_default_host_without_tls() {
        let config = test_client_config();
        let default_address = "";
        let routed_address = "10.0.0.1:8443";

        let result = prepare_routed_endpoint_config(&config, default_address, routed_address);
        assert_missing_tls_identity_error(
            result,
            "unextractable default host without TLS extensions",
        );
    }

    #[test]
    fn endpoint_scheme() {
        assert_eq!(
            super::endpoint_scheme("http://localhost:9010"),
            Some(Scheme::HTTP),
            "http URL scheme"
        );
        assert_eq!(
            super::endpoint_scheme("https://spanner.googleapis.com"),
            Some(Scheme::HTTPS),
            "https URL scheme"
        );
        assert_eq!(
            super::endpoint_scheme("HTTP://LOCALHOST:9010"),
            Some(Scheme::HTTP),
            "uppercase http scheme"
        );
        assert_eq!(
            super::endpoint_scheme("HTTPS://SPANNER.GOOGLEAPIS.COM"),
            Some(Scheme::HTTPS),
            "uppercase https scheme"
        );
        assert_eq!(
            super::endpoint_scheme("spanner.googleapis.com:443"),
            None,
            "schemeless host:port"
        );
        assert_eq!(
            super::endpoint_scheme("localhost:9010"),
            None,
            "schemeless localhost"
        );
        assert_eq!(
            super::endpoint_scheme("[::1]:8443"),
            None,
            "schemeless IPv6"
        );
        assert_eq!(super::endpoint_scheme(""), None, "empty string");
        assert_eq!(
            super::endpoint_scheme("ftp://example.com"),
            None,
            "non-http/https scheme"
        );
    }

    #[test]
    fn dial_endpoint() {
        assert_eq!(
            super::dial_endpoint("10.0.0.1:15000", true),
            "http://10.0.0.1:15000",
            "plaintext dial endpoint without scheme"
        );
        assert_eq!(
            super::dial_endpoint("10.0.0.1:15000", false),
            "https://10.0.0.1:15000",
            "TLS dial endpoint without scheme"
        );
        assert_eq!(
            super::dial_endpoint("https://10.0.0.1:15000", true),
            "http://10.0.0.1:15000",
            "plaintext dial endpoint replacing existing https"
        );
        assert_eq!(
            super::dial_endpoint("http://10.0.0.1:15000", false),
            "https://10.0.0.1:15000",
            "TLS dial endpoint replacing existing http"
        );
    }

    #[test]
    fn connection_cache_bare_ipv6_normalization() {
        let default_connection = create_default_test_connection("https://[::1]:443");
        let cache = ConnectionCache::new(default_connection);

        assert_eq!(
            cache.cache_key("::1"),
            "https://[::1]:443",
            "bare unbracketed IPv6 must normalize to bracketed IPv6 with port"
        );
        assert_eq!(
            cache.cache_key("[::1]"),
            "https://[::1]:443",
            "bracketed IPv6 without port must normalize with default port"
        );
        assert!(
            cache.is_default_address("::1"),
            "bare IPv6 ::1 must match default address https://[::1]:443"
        );

        let plaintext_cache =
            ConnectionCache::new(create_default_test_connection("http://[::1]:80"));
        assert_eq!(
            plaintext_cache.cache_key("::1"),
            "http://[::1]:80",
            "bare unbracketed IPv6 on plaintext cache must normalize to http port 80"
        );
        assert!(
            plaintext_cache.is_default_address("::1"),
            "bare IPv6 ::1 must match default address http://[::1]:80"
        );
    }

    #[test]
    fn connection_cache_key_unknown_scheme_fallback() {
        let default_connection = create_default_test_connection("spanner.googleapis.com:443");
        let cache = ConnectionCache::new(default_connection);

        assert_eq!(
            cache.cache_key("custom://myhost"),
            "https://myhost",
            "URL with unknown scheme and no default port formats host"
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_pins_identity_across_extension_modes()
    -> ClientBuilderResult<()> {
        let root_ca = b"test root ca".as_slice();
        let client_certificate = b"test client certificate".as_slice();
        let client_private_key = b"test client private key".as_slice();

        let extension_modes: [(&str, Option<TlsConfig>, bool); 7] = [
            ("no TLS extension", None, false),
            ("empty TlsConfig", Some(TlsConfig::new()), false),
            (
                "TlsConfig with custom root CA",
                Some(TlsConfig::new().with_root_certificate_pem(root_ca)),
                false,
            ),
            (
                "TlsConfig with client identity",
                Some(
                    TlsConfig::new()
                        .with_client_certificate_pem(client_certificate, client_private_key),
                ),
                false,
            ),
            (
                "TlsConfig with full mTLS",
                Some(
                    TlsConfig::new()
                        .with_root_certificate_pem(root_ca)
                        .with_client_certificate_pem(client_certificate, client_private_key),
                ),
                false,
            ),
            (
                "both TlsConfig and ClientTlsConfig",
                Some(TlsConfig::new().with_root_certificate_pem(root_ca)),
                true,
            ),
            ("raw ClientTlsConfig only", None, true),
        ];

        let address_cases = [
            (
                "https://spanner.googleapis.com:443",
                "10.0.0.2:15000",
                "https://10.0.0.2:15000",
                "spanner.googleapis.com",
            ),
            (
                "HTTPS://OMNI.SPANNER.INTERNAL:8443",
                "attacker.example:443",
                "https://attacker.example:443",
                "omni.spanner.internal",
            ),
            (
                "https://198.51.100.1:443",
                "attacker.example:443",
                "https://attacker.example:443",
                "198.51.100.1",
            ),
            (
                "https://198.51.100.1:443",
                "203.0.113.55:443",
                "https://203.0.113.55:443",
                "198.51.100.1",
            ),
            (
                "10.0.0.1:8443",
                "attacker.example:8443",
                "https://attacker.example:8443",
                "10.0.0.1",
            ),
            (
                "https://[2001:db8::1]:8443",
                "attacker.example:8443",
                "https://attacker.example:8443",
                "2001:db8::1",
            ),
            (
                "https://[2001:db8::1]:8443",
                "[2001:db8::2]:8443",
                "https://[2001:db8::2]:8443",
                "2001:db8::1",
            ),
            (
                "[2001:db8::1]:8443",
                "[2001:db8::2]:8443",
                "https://[2001:db8::2]:8443",
                "2001:db8::1",
            ),
            (
                "2001:db8::1",
                "attacker.example:8443",
                "https://attacker.example:8443",
                "2001:db8::1",
            ),
            (
                "https://[::ffff:192.0.2.1]:8443",
                "attacker.example:8443",
                "https://attacker.example:8443",
                "::ffff:192.0.2.1",
            ),
            (
                "https://127.0.0.1:8443",
                "localhost:8443",
                "https://localhost:8443",
                "127.0.0.1",
            ),
            (
                "https://[::1]:8443",
                "localhost:8443",
                "https://localhost:8443",
                "::1",
            ),
            (
                "http://127.0.0.1:9010",
                "https://attacker.example:443",
                "https://attacker.example:443",
                "127.0.0.1",
            ),
            (
                "http://[::1]:9010",
                "https://attacker.example:443",
                "https://attacker.example:443",
                "::1",
            ),
        ];

        for (mode_name, omni_tls, include_tonic_tls) in extension_modes {
            for (default_address, routed_address, expected_endpoint, expected_host) in address_cases
            {
                let mut config = test_client_config();
                if let Some(ref tls_config) = omni_tls {
                    config.extensions.insert(tls_config.clone());
                }
                if include_tonic_tls {
                    config.extensions.insert(custom_tonic_tls_config());
                }

                let context = format!("{mode_name} ({default_address} -> {routed_address})");
                let endpoint_config =
                    prepare_routed_endpoint_config(&config, default_address, routed_address)?;

                assert_eq!(
                    endpoint_config.endpoint.as_deref(),
                    Some(expected_endpoint),
                    "dial URI mismatch for {context}"
                );
                assert_pinned_tonic_tls_domain(&endpoint_config, expected_host, &context);

                if omni_tls.is_none() && include_tonic_tls {
                    assert!(
                        endpoint_config.extensions.get::<TlsConfig>().is_none(),
                        "TlsConfig must remain absent for {context}"
                    );
                    assert_custom_tonic_tls_preserved(&endpoint_config, &context);
                    continue;
                }

                let stored_omni_tls = endpoint_config
                    .extensions
                    .get::<TlsConfig>()
                    .expect("TlsConfig must be stored in extensions");
                assert_eq!(
                    stored_omni_tls.domain_name_override(),
                    Some(expected_host),
                    "TlsConfig domain_name_override mismatch for {context}"
                );
                let expected_omni_tls = omni_tls.as_ref();
                assert_eq!(
                    stored_omni_tls.root_certificate(),
                    expected_omni_tls.and_then(TlsConfig::root_certificate),
                    "root certificate mismatch for {context}"
                );
                assert_eq!(
                    stored_omni_tls.client_certificate(),
                    expected_omni_tls.and_then(TlsConfig::client_certificate),
                    "client certificate mismatch for {context}"
                );
                assert_eq!(
                    stored_omni_tls.client_private_key(),
                    expected_omni_tls.and_then(TlsConfig::client_private_key),
                    "client private key mismatch for {context}"
                );
                assert_tonic_tls_credentials(
                    &endpoint_config,
                    expected_omni_tls
                        .and_then(TlsConfig::root_certificate)
                        .is_some(),
                    expected_omni_tls
                        .and_then(TlsConfig::client_certificate)
                        .is_some(),
                    &context,
                );
            }
        }
        Ok(())
    }

    #[test]
    fn prepare_routed_endpoint_config_preserves_explicit_omni_domain_override()
    -> ClientBuilderResult<()> {
        let root_ca = b"test root ca".as_slice();
        let default_addresses = [
            "https://omni.spanner.internal:8443",
            "https://10.0.0.1:8443",
            "https://[2001:db8::1]:8443",
            "",
        ];
        let domain_overrides = ["custom.spanner.domain", "192.0.2.10", "2001:db8::10"];

        for maybe_root_ca in [None, Some(root_ca)] {
            for include_tonic_tls in [false, true] {
                for default_address in default_addresses {
                    for domain_override in domain_overrides {
                        let mut config = test_client_config();
                        let mut omni_tls =
                            TlsConfig::new().with_domain_name_override(domain_override);
                        if let Some(ca_pem) = maybe_root_ca {
                            omni_tls = omni_tls.with_root_certificate_pem(ca_pem);
                        }
                        config.extensions.insert(omni_tls);
                        if include_tonic_tls {
                            config.extensions.insert(custom_tonic_tls_config());
                        }

                        let context = format!(
                            "default={default_address:?}, override={domain_override:?}, custom_ca={}, tonic_tls={include_tonic_tls}",
                            maybe_root_ca.is_some()
                        );
                        let endpoint_config = prepare_routed_endpoint_config(
                            &config,
                            default_address,
                            "attacker.example:443",
                        )?;
                        assert_eq!(
                            endpoint_config.endpoint.as_deref(),
                            Some("https://attacker.example:443"),
                            "dial URI mismatch for {context}"
                        );
                        let stored_omni_tls = endpoint_config
                            .extensions
                            .get::<TlsConfig>()
                            .expect("TlsConfig must be preserved in extensions");
                        assert_eq!(
                            stored_omni_tls.domain_name_override(),
                            Some(domain_override),
                            "explicit domain_name_override must be preserved for {context}"
                        );
                        assert_eq!(
                            stored_omni_tls.root_certificate(),
                            maybe_root_ca,
                            "root certificate must be preserved for {context}"
                        );
                        assert_pinned_tonic_tls_domain(&endpoint_config, domain_override, &context);
                        assert_tonic_tls_credentials(
                            &endpoint_config,
                            maybe_root_ca.is_some(),
                            false,
                            &context,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn prepare_routed_endpoint_config_empty_omni_tls_preserves_custom_client_tls_config()
    -> ClientBuilderResult<()> {
        let mut config = test_client_config();
        config.extensions.insert(TlsConfig::new());
        config.extensions.insert(custom_tonic_tls_config());

        for (default_address, expected_host) in [
            (
                "https://omni.spanner.internal:8443",
                "omni.spanner.internal",
            ),
            ("https://10.0.0.1:8443", "10.0.0.1"),
            ("https://[2001:db8::1]:8443", "2001:db8::1"),
        ] {
            let context = format!("empty TlsConfig + custom ClientTlsConfig ({default_address})");
            let endpoint_config =
                prepare_routed_endpoint_config(&config, default_address, "attacker.example:443")?;
            assert_eq!(
                endpoint_config.endpoint.as_deref(),
                Some("https://attacker.example:443"),
                "dial URI mismatch for {context}"
            );
            assert_pinned_tonic_tls_domain(&endpoint_config, expected_host, &context);
            assert_custom_tonic_tls_preserved(&endpoint_config, &context);
        }
        Ok(())
    }

    #[test]
    fn prepare_routed_endpoint_config_raw_client_tls_config_overwrites_domain_with_default_host()
    -> ClientBuilderResult<()> {
        let mut config = test_client_config();
        config
            .extensions
            .insert(custom_tonic_tls_config().domain_name("custom.spanner.domain"));

        let endpoint_config = prepare_routed_endpoint_config(
            &config,
            "https://10.0.0.1:8443",
            "attacker.example:443",
        )?;
        assert_pinned_tonic_tls_domain(
            &endpoint_config,
            "10.0.0.1",
            "raw ClientTlsConfig domain_name pinned to default host",
        );
        assert_custom_tonic_tls_preserved(
            &endpoint_config,
            "raw ClientTlsConfig preserves certs and identity when domain_name is pinned",
        );
        Ok(())
    }

    #[test]
    fn prepare_routed_endpoint_config_rejects_missing_tls_server_identity() {
        let unextractable_defaults = [
            "",
            "   ",
            "\t\n",
            ":8080",
            "https://",
            "https://:8443",
            "https://[fe80::1%25eth0]:8443",
        ];
        let extension_modes: [(&str, Option<TlsConfig>, bool); 6] = [
            ("no TLS extension", None, false),
            ("empty TlsConfig", Some(TlsConfig::new()), false),
            (
                "empty TlsConfig and custom ClientTlsConfig",
                Some(TlsConfig::new()),
                true,
            ),
            (
                "TlsConfig with custom root CA",
                Some(TlsConfig::new().with_root_certificate_pem(b"test ca pem")),
                false,
            ),
            (
                "both TlsConfig and ClientTlsConfig",
                Some(TlsConfig::new().with_root_certificate_pem(b"test ca pem")),
                true,
            ),
            ("raw ClientTlsConfig only", None, true),
        ];

        for (mode_name, omni_tls, include_tonic_tls) in extension_modes {
            for default_address in unextractable_defaults {
                let mut config = test_client_config();
                if let Some(ref tls_config) = omni_tls {
                    config.extensions.insert(tls_config.clone());
                }
                if include_tonic_tls {
                    config.extensions.insert(custom_tonic_tls_config());
                }
                let context = format!("{mode_name}, default={default_address:?}");
                let result = prepare_routed_endpoint_config(
                    &config,
                    default_address,
                    "attacker.example:443",
                );
                assert_missing_tls_identity_error(result, &context);
            }
        }

        // Unextractable default_address still fails closed even when config.endpoint carries a host.
        let mut config_with_endpoint = test_client_config();
        config_with_endpoint.endpoint = Some("https://spanner.googleapis.com:443".to_string());
        let result =
            prepare_routed_endpoint_config(&config_with_endpoint, "", "attacker.example:443");
        assert_missing_tls_identity_error(
            result,
            "empty default_address with populated config.endpoint",
        );
    }

    #[test]
    fn prepare_routed_endpoint_config_rejects_empty_or_whitespace_domain_override() {
        let default_addresses = [
            "https://spanner.googleapis.com:443",
            "https://10.0.0.1:8443",
            "https://[2001:db8::1]:8443",
            "",
        ];
        let invalid_overrides = ["", " ", "   ", "\t\r\n"];

        for with_custom_ca in [false, true] {
            for include_tonic_tls in [false, true] {
                for default_address in default_addresses {
                    for domain_override in invalid_overrides {
                        let mut config = test_client_config();
                        let mut omni_tls =
                            TlsConfig::new().with_domain_name_override(domain_override);
                        if with_custom_ca {
                            omni_tls = omni_tls.with_root_certificate_pem(b"test ca pem");
                        }
                        config.extensions.insert(omni_tls);
                        if include_tonic_tls {
                            config
                                .extensions
                                .insert(ClientTlsConfig::new().with_enabled_roots());
                        }
                        let context = format!(
                            "default={default_address:?}, override={domain_override:?}, custom_ca={with_custom_ca}, tonic_tls={include_tonic_tls}"
                        );
                        let result = prepare_routed_endpoint_config(
                            &config,
                            default_address,
                            "10.0.0.2:8443",
                        );
                        assert_missing_tls_identity_error(result, &context);
                    }
                }
            }
        }
    }

    #[test]
    fn prepare_routed_endpoint_config_plaintext_strips_empty_domain_override()
    -> ClientBuilderResult<()> {
        let mut config = test_client_config();
        config.endpoint = Some("http://127.0.0.1:9010".to_string());
        config
            .extensions
            .insert(TlsConfig::new().with_domain_name_override("   "));

        for default_address in ["http://127.0.0.1:9010", ""] {
            let endpoint_config =
                prepare_routed_endpoint_config(&config, default_address, "http://127.0.0.1:9020")?;

            assert_eq!(
                endpoint_config.endpoint.as_deref(),
                Some("http://127.0.0.1:9020"),
                "plaintext parent must still dial over http (default={default_address:?})"
            );
            assert!(
                endpoint_config.extensions.get::<TlsConfig>().is_none(),
                "TlsConfig must be stripped for plaintext parent (default={default_address:?})"
            );
            assert!(
                endpoint_config
                    .extensions
                    .get::<ClientTlsConfig>()
                    .is_none(),
                "ClientTlsConfig must be stripped for plaintext parent (default={default_address:?})"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn connection_cache_get_accepts_pinned_ipv4_and_ipv6_default_endpoints()
    -> ClientBuilderResult<()> {
        let test_cases = [
            ("https://10.0.0.1:8443", "tablet.example:8443"),
            ("https://10.0.0.1:8443", "10.0.0.2:8443"),
            ("https://[2001:db8::1]:8443", "tablet.example:8443"),
            ("https://[2001:db8::1]:8443", "[2001:db8::2]:8443"),
            ("https://[::ffff:192.0.2.1]:8443", "tablet.example:8443"),
        ];
        let tls_modes = [
            ("default roots", None, false),
            (
                "omni mTLS",
                Some(
                    TlsConfig::new()
                        .with_root_certificate_pem(SAMPLE_CA_PEM)
                        .with_client_certificate_pem(SAMPLE_CERT_PEM, SAMPLE_KEY_PEM),
                ),
                false,
            ),
            ("raw ClientTlsConfig", None, true),
            (
                "empty TlsConfig + raw ClientTlsConfig",
                Some(TlsConfig::new()),
                true,
            ),
        ];

        for (mode_name, omni_tls, include_tonic_tls) in tls_modes {
            for (default_address, routed_address) in test_cases {
                let default_connection = create_default_test_connection(default_address);
                let cache = ConnectionCache::new(default_connection);
                let mut config = test_client_config();
                if let Some(ref tls_config) = omni_tls {
                    config.extensions.insert(tls_config.clone());
                }
                if include_tonic_tls {
                    config.extensions.insert(custom_tonic_tls_config());
                }

                let connection = cache.get(routed_address, &config).await?;
                assert_eq!(
                    connection.address(),
                    routed_address,
                    "cached connection address mismatch for {default_address} -> {routed_address} ({mode_name})"
                );
                assert_eq!(
                    cache.len(),
                    2,
                    "cache should hold default and routed connection for {default_address} -> {routed_address} ({mode_name})"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn connection_cache_get_rejects_malformed_domain_overrides() {
        for invalid_override in [" custom.spanner.domain ", "[2001:db8::1]"] {
            let default_connection = create_default_test_connection("https://10.0.0.1:8443");
            let cache = ConnectionCache::new(default_connection);
            let mut config = test_client_config();
            config
                .extensions
                .insert(TlsConfig::new().with_domain_name_override(invalid_override));

            let routed_address = "attacker.example:443";
            let result = cache.get(routed_address, &config).await;
            let Err(error) = result else {
                panic!(
                    "expected ConnectionCache::get to reject malformed override {invalid_override:?}"
                );
            };
            assert!(
                error.is_transport(),
                "expected transport error for malformed override {invalid_override:?}, got: {error:?}"
            );
            assert_eq!(
                cache.len(),
                1,
                "malformed override {invalid_override:?} must not populate cache"
            );
            assert_eq!(
                cache.read_servers().len(),
                1,
                "uninitialized cell must be evicted for malformed override {invalid_override:?}"
            );
        }
    }

    #[tokio::test]
    async fn connection_cache_get_fails_closed_and_evicts_cell_when_tls_identity_missing() {
        let cases: [(&str, &str, Option<TlsConfig>, bool); 4] = [
            ("unextractable default without TLS", "", None, false),
            (
                "whitespace TlsConfig override with IPv4 default",
                "https://10.0.0.1:8443",
                Some(TlsConfig::new().with_domain_name_override("   ")),
                false,
            ),
            (
                "unextractable default with raw ClientTlsConfig",
                "",
                None,
                true,
            ),
            (
                "unextractable default with empty TlsConfig and raw ClientTlsConfig",
                "",
                Some(TlsConfig::new()),
                true,
            ),
        ];

        for (description, default_address, omni_tls, include_tonic_tls) in cases {
            let default_connection = create_default_test_connection(default_address);
            let cache = ConnectionCache::new(default_connection);
            let mut config = test_client_config();
            if let Some(tls_config) = omni_tls {
                config.extensions.insert(tls_config);
            }
            if include_tonic_tls {
                config.extensions.insert(custom_tonic_tls_config());
            }

            let routed_address = "attacker.example:443";
            let result = cache.get(routed_address, &config).await;
            assert_missing_tls_identity_error(result, description);
            assert_eq!(
                cache.len(),
                1,
                "only the default connection may remain cached for {description}"
            );
            assert_eq!(
                cache.read_servers().len(),
                1,
                "uninitialized OnceCell must be evicted on error for {description}"
            );
            assert!(
                cache.get_if_present(routed_address).is_none(),
                "rejected routed endpoint must not appear in cache for {description}"
            );
        }
    }

    #[tokio::test]
    async fn connection_cache_get_concurrent_waiters_clean_up_on_missing_tls_identity() {
        let default_connection = create_default_test_connection("");
        let cache = Arc::new(ConnectionCache::new(default_connection));
        let config = Arc::new(test_client_config());
        let barrier = Arc::new(AsyncBarrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let cache = Arc::clone(&cache);
            let config = Arc::clone(&config);
            let barrier = Arc::clone(&barrier);
            handles.push(spawn(async move {
                barrier.wait().await;
                cache.get("attacker.example:443", &config).await
            }));
        }

        for handle in handles {
            let result = handle
                .await
                .expect("concurrent get task must complete without panicking");
            assert_missing_tls_identity_error(result, "concurrent waiter missing TLS identity");
        }
        assert_eq!(
            cache.len(),
            1,
            "only the default connection may remain cached after concurrent failures"
        );
        assert_eq!(
            cache.read_servers().len(),
            1,
            "all uninitialized OnceCell references must be cleaned up after concurrent failures"
        );
    }
}
