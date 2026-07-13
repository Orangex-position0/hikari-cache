use crate::cache::Cache;
use crate::cache::singleflight::SingleFlight;
use crate::error::CacheError;
use crate::getter::Getter;
use crate::http::client::CacheClient;
use crate::peer::PeerPicker;
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::RwLock;

/// Cache group configuration.
#[derive(Clone)]
pub struct CacheGroupConfig {
    /// TTL for cached null values.
    pub null_cache_ttl: Duration,
    /// TTL for normal values.
    pub cache_ttl: Duration,
    /// Async refresh-ahead window.
    pub refresh_ahead_window: Duration,
}

impl Default for CacheGroupConfig {
    fn default() -> Self {
        Self {
            null_cache_ttl: Duration::from_secs(30),
            cache_ttl: Duration::from_secs(60),
            refresh_ahead_window: Duration::from_secs(10),
        }
    }
}

/// Cache group — the core orchestration component.
pub struct CacheGroup<C: Cache> {
    name: String,
    cache: Arc<tokio::sync::RwLock<C>>,
    getter: Arc<dyn Getter>,
    singleflight: SingleFlight<Option<Bytes>, CacheError>,
    config: CacheGroupConfig,
    // Decides which node owns a key.
    peers: Option<Arc<dyn PeerPicker>>,
    http_client: Option<Arc<CacheClient>>,
}

impl<C: Cache + 'static> Clone for CacheGroup<C> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            cache: Arc::clone(&self.cache),
            getter: Arc::clone(&self.getter),
            singleflight: self.singleflight.clone(),
            config: self.config.clone(),
            peers: self.peers.clone(),
            http_client: self.http_client.clone(),
        }
    }
}

/// Result of a peer fetch: lets the caller branch cleanly between a "peer hit" and a "local load".
enum PeerFetch {
    /// Do not use a peer: no peers configured, the key is owned locally, or the peer is unreachable (warning already logged).
    LocalFallback,
    /// The peer returned a result (Some = has a value, None = owner confirms the key does not exist).
    Remote(Option<Bytes>),
}

impl<C: Cache + 'static> CacheGroup<C> {
    pub fn new(
        name: impl Into<String>,
        cache: C,
        getter: Arc<dyn Getter>,
        config: CacheGroupConfig,
    ) -> Self {
        Self {
            name: name.into(),
            cache: Arc::new(RwLock::new(cache)),
            getter,
            singleflight: SingleFlight::new(),
            config,
            peers: None,
            http_client: None,
        }
    }

    /// get cache by key
    pub async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
        // 1. read lock and get cache
        {
            let cache = self.cache.read().await;
            if let Some(entry) = cache.get(key) {
                let now = Instant::now();
                let ttl_remaining = entry.expire_at.saturating_duration_since(now);

                if ttl_remaining > Duration::ZERO {
                    let refresh_threshold = self
                        .config
                        .cache_ttl
                        .saturating_sub(self.config.refresh_ahead_window);
                    let elapsed = self.config.cache_ttl.saturating_sub(ttl_remaining);

                    if elapsed >= refresh_threshold && entry.value.is_some() {
                        // Within the refresh-ahead window, trigger an async refresh.
                        self.spawn_refresh(key.to_string());
                    }

                    return Ok(entry.value);
                }
            }
        }

        // 2. Cache miss: singleflight coalesces the load (try the peer first, fall back to the local getter).
        //
        // - pick_peer returns Some(url): the key belongs to a remote peer; fetch from it and return
        //   directly on success, without writing the local cache (this node is not the owner, which
        //   avoids divergence with the peer's state).
        // - pick_peer returns None: this node is the owner; load via the local getter and write the local cache.
        // - Peer fetch failed (unreachable): fall back to loading via the local getter.
        let this = self.clone();
        self.singleflight
            .do_call(key, || async move {
                // 2a. Try fetching from the peer; on a hit (including an owner miss) return directly, otherwise fall back.
                if let PeerFetch::Remote(value) = this.fetch_from_peer(key).await {
                    return Ok(value);
                }
                // 2b. Local owner load: getter + write the local cache.
                let value = this.getter.get(key).await?;
                let ttl = match &value {
                    Some(_) => this.config.cache_ttl,
                    None => this.config.null_cache_ttl,
                };
                let cache = this.cache.write().await;
                cache.set(key, value.clone(), ttl);
                Ok(value)
            })
            .await
    }

    /// Attempts to fetch a cached value from a peer node.
    ///
    /// Returns [`PeerFetch`]: `LocalFallback` when no peers are configured, the key is owned
    /// locally, or the peer is unreachable (warning already logged), so the caller can fall back
    /// to a local load; `Remote` on a peer hit (including an owner-confirmed miss).
    async fn fetch_from_peer(&self, key: &str) -> PeerFetch {
        let peer_url = self.peers.as_ref().and_then(|picker| picker.pick_peer(key));
        if let Some(peer_url) = peer_url
            && let Some(client) = self.http_client.as_ref()
        {
            return match client.get_from(&peer_url, &self.name, key).await {
                Ok(value) => PeerFetch::Remote(value),
                Err(e) => {
                    tracing::warn!(
                        peer = %peer_url,
                        group = %self.name,
                        error = %e,
                        "failed to fetch cache from peer, using local fallback"
                    );
                    PeerFetch::LocalFallback
                }
            };
        }
        PeerFetch::LocalFallback
    }

    /// Spawns a background task to refresh the cached value by key
    fn spawn_refresh(&self, key: String) {
        let cache = Arc::clone(&self.cache);
        let getter = Arc::clone(&self.getter);
        let sf = self.singleflight.clone();
        let cache_ttl = self.config.cache_ttl;
        let null_cache_ttl = self.config.null_cache_ttl;

        tokio::spawn(async move {
            let result = sf
                .do_call(&format!("refresh:{}", key), || {
                    let getter = Arc::clone(&getter);
                    let key = key.clone();
                    async move { getter.get(&key).await }
                })
                .await;

            if let Ok(value) = result {
                let ttl = match &value {
                    Some(_) => cache_ttl,
                    None => null_cache_ttl,
                };
                let cache = cache.write().await;
                cache.set(&key, value, ttl);
            }
        });
    }

    pub fn set_peers(&mut self, peers: Arc<dyn PeerPicker>, http_client: Arc<CacheClient>) {
        self.peers = Some(peers);
        self.http_client = Some(http_client);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{Cache, CacheEntry};
    use crate::getter::Getter;
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    /// Mock cache for testing (HashMap-backed).
    struct MockCache {
        data: std::sync::RwLock<HashMap<String, (Option<Bytes>, Instant)>>,
    }

    impl MockCache {
        fn new() -> Self {
            Self {
                data: std::sync::RwLock::new(HashMap::new()),
            }
        }
    }

    impl Cache for MockCache {
        fn get(&self, key: &str) -> Option<CacheEntry> {
            let data = self.data.read().unwrap();
            data.get(key).and_then(|(value, expire_at)| {
                if Instant::now() < *expire_at {
                    Some(CacheEntry {
                        value: value.clone(),
                        expire_at: *expire_at,
                    })
                } else {
                    None
                }
            })
        }

        fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration) {
            let mut data = self.data.write().unwrap();
            data.insert(key.to_string(), (value, Instant::now() + ttl));
        }
    }

    /// Mock getter for testing.
    struct MockGetter {
        data: HashMap<String, Bytes>,
        call_count: AtomicUsize,
    }

    impl MockGetter {
        fn new(data: HashMap<String, Bytes>) -> Self {
            Self {
                data,
                call_count: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl Getter for MockGetter {
        async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
            self.call_count.fetch_add(1, Ordering::SeqCst);
            Ok(self.data.get(key).cloned())
        }
    }

    /// PeerPicker for testing: returns a fixed URL for every key (simulates a key that always belongs to some peer).
    struct StaticPicker {
        url: String,
    }

    impl PeerPicker for StaticPicker {
        fn pick_peer(&self, _key: &str) -> Option<String> {
            Some(self.url.clone())
        }
    }

    /// Creates a CacheGroup for testing, returning (group, getter) so call_count can be verified.
    fn create_test_group(
        cache_data: HashMap<String, Bytes>,
    ) -> (CacheGroup<MockCache>, Arc<MockGetter>) {
        create_test_group_with_config(cache_data, CacheGroupConfig::default())
    }

    /// Creates a CacheGroup for testing with a custom config.
    fn create_test_group_with_config(
        cache_data: HashMap<String, Bytes>,
        config: CacheGroupConfig,
    ) -> (CacheGroup<MockCache>, Arc<MockGetter>) {
        let cache = MockCache::new();
        let getter = Arc::new(MockGetter::new(cache_data));
        let group = CacheGroup::new("test", cache, getter.clone(), config);
        (group, getter)
    }

    #[tokio::test]
    async fn should_return_value_on_cache_miss_then_hit() {
        let mut data = HashMap::new();
        data.insert("k1".to_string(), Bytes::from("v1"));
        let (group, _getter) = create_test_group(data);

        let result = group.get("k1").await.unwrap();
        assert_eq!(result, Some(Bytes::from("v1")));

        let result = group.get("k1").await.unwrap();
        assert_eq!(result, Some(Bytes::from("v1")));
    }

    #[tokio::test]
    async fn should_not_call_getter_on_cache_hit() {
        let mut data = HashMap::new();
        data.insert("k2".to_string(), Bytes::from("v2"));
        let (group, getter) = create_test_group(data);

        let _ = group.get("k2").await.unwrap();
        let _ = group.get("k2").await.unwrap();

        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_cache_null_value_to_prevent_penetration() {
        let (group, getter) = create_test_group(HashMap::new());

        let result = group.get("nonexistent").await.unwrap();
        assert_eq!(result, None);

        let result = group.get("nonexistent").await.unwrap();
        assert_eq!(result, None);

        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_coalesce_concurrent_requests() {
        let mut data = HashMap::new();
        data.insert("k3".to_string(), Bytes::from("v3"));
        let (group, getter) = create_test_group(data);

        let mut handles = Vec::new();
        for _ in 0..10 {
            let group = group.clone();
            handles.push(tokio::spawn(async move { group.get("k3").await }));
        }

        for handle in handles {
            let result = handle.await.unwrap().unwrap();
            assert_eq!(result, Some(Bytes::from("v3")));
        }

        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn should_return_error_when_getter_fails() {
        struct FailGetter;

        #[async_trait]
        impl Getter for FailGetter {
            async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
                Err(CacheError::GetterError("db down".to_string()))
            }
        }

        let cache = MockCache::new();
        let getter = Arc::new(FailGetter);
        let config = CacheGroupConfig::default();
        let group = CacheGroup::new("fail_test", cache, getter, config);

        let result = group.get("any_key").await;
        assert!(result.is_err());
    }

    // --- Checklist #3: when the getter fails, all waiters receive the same error. ---

    #[tokio::test]
    async fn should_propagate_error_to_all_waiters() {
        struct SlowFailGetter {
            call_count: AtomicUsize,
        }

        #[async_trait]
        impl Getter for SlowFailGetter {
            async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
                self.call_count.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                Err(CacheError::GetterError("db down".to_string()))
            }
        }

        let cache = MockCache::new();
        let getter = Arc::new(SlowFailGetter {
            call_count: AtomicUsize::new(0),
        });
        let config = CacheGroupConfig::default();
        let group = CacheGroup::new("error_test", cache, getter.clone(), config);

        let mut handles = Vec::new();
        for _ in 0..10 {
            let group = group.clone();
            handles.push(tokio::spawn(async move { group.get("key").await }));
        }

        for handle in handles {
            let result = handle.await.unwrap();
            assert!(result.is_err());
        }

        // 10 concurrent requests trigger only 1 getter call.
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);
    }

    // --- Checklist #3: errors are not cached; retries re-load from the source. ---

    #[tokio::test]
    async fn should_not_cache_error_value() {
        struct CountingFailGetter {
            call_count: AtomicUsize,
        }

        #[async_trait]
        impl Getter for CountingFailGetter {
            async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
                self.call_count.fetch_add(1, Ordering::SeqCst);
                Err(CacheError::GetterError("db down".to_string()))
            }
        }

        let cache = MockCache::new();
        let getter = Arc::new(CountingFailGetter {
            call_count: AtomicUsize::new(0),
        });
        let config = CacheGroupConfig::default();
        let group = CacheGroup::new("no_cache_err", cache, getter.clone(), config);

        // First request fails.
        assert!(group.get("key").await.is_err());
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // Error is not cached; the second request loads from the source again.
        assert!(group.get("key").await.is_err());
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    // --- Checklist #5: a cached null value expires after null_cache_ttl. ---

    #[tokio::test]
    async fn should_re_fetch_after_null_cache_ttl_expires() {
        let config = CacheGroupConfig {
            null_cache_ttl: Duration::from_millis(50),
            ..Default::default()
        };
        let (group, getter) = create_test_group_with_config(HashMap::new(), config);

        // First time: getter returns Ok(None); the null value is cached with a 50ms TTL.
        assert_eq!(group.get("missing").await.unwrap(), None);
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // Within the TTL: cache hit, no source load.
        assert_eq!(group.get("missing").await.unwrap(), None);
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // Wait for the null-value cache to expire.
        tokio::time::sleep(Duration::from_millis(60)).await;

        // After expiry: load from the source again.
        assert_eq!(group.get("missing").await.unwrap(), None);
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    // --- Checklist #6: an async refresh is triggered within the refresh-ahead window. ---

    #[tokio::test]
    async fn should_trigger_async_refresh_when_in_refresh_window() {
        let mut data = HashMap::new();
        data.insert("k".to_string(), Bytes::from("v"));

        let config = CacheGroupConfig {
            cache_ttl: Duration::from_millis(100),
            null_cache_ttl: Duration::from_millis(30),
            refresh_ahead_window: Duration::from_millis(60),
        };
        let (group, getter) = create_test_group_with_config(data, config);

        // Initial load.
        assert_eq!(group.get("k").await.unwrap(), Some(Bytes::from("v")));
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 1);

        // Sleep 50ms to enter the refresh-ahead window.
        // ttl_remaining = 50ms, elapsed = 50ms, threshold = 100 - 60 = 40ms.
        // elapsed(50) >= threshold(40) -> triggers a refresh.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // The request returns the stale value (without waiting for the refresh).
        assert_eq!(group.get("k").await.unwrap(), Some(Bytes::from("v")));

        // Wait for the background async refresh to finish.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // The getter is called again (the refresh).
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    // --- Checklist #7: requests are not blocked during an async refresh. ---

    #[tokio::test]
    async fn should_not_block_requests_during_async_refresh() {
        let mut data = HashMap::new();
        data.insert("k".to_string(), Bytes::from("v"));

        let config = CacheGroupConfig {
            cache_ttl: Duration::from_millis(100),
            null_cache_ttl: Duration::from_millis(30),
            refresh_ahead_window: Duration::from_millis(60),
        };
        let (group, _getter) = create_test_group_with_config(data, config);

        // Initial load.
        group.get("k").await.unwrap();

        // Enter the refresh-ahead window.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Concurrent burst: all requests should return the stale value immediately, not blocked by the refresh.
        let mut handles = Vec::new();
        for _ in 0..10 {
            let group = group.clone();
            handles.push(tokio::spawn(async move {
                let start = Instant::now();
                let result = group.get("k").await;
                (result, start.elapsed())
            }));
        }

        for handle in handles {
            let (result, elapsed) = handle.await.unwrap();
            assert_eq!(result.unwrap(), Some(Bytes::from("v")));
            assert!(
                elapsed < Duration::from_millis(50),
                "request blocked for {:?}, expected < 50ms",
                elapsed
            );
        }
    }

    // --- Checklist #8: different keys execute independently at the group level. ---

    #[tokio::test]
    async fn should_execute_different_keys_independently() {
        let mut data = HashMap::new();
        data.insert("a".to_string(), Bytes::from("va"));
        data.insert("b".to_string(), Bytes::from("vb"));

        let (group, getter) = create_test_group(data);

        let g1 = group.clone();
        let g2 = group.clone();

        let h1 = tokio::spawn(async move { g1.get("a").await });
        let h2 = tokio::spawn(async move { g2.get("b").await });

        assert_eq!(h1.await.unwrap().unwrap(), Some(Bytes::from("va")));
        assert_eq!(h2.await.unwrap().unwrap(), Some(Bytes::from("vb")));

        // The two keys each load from the source once, independently.
        assert_eq!(getter.call_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn should_fetch_from_peer_on_cache_miss() {
        use crate::http::server::{CacheState, MockCacheGroup, build_router};

        // Given: start a mock peer server and pre-populate key1=value1 in test_group.
        let mut groups = HashMap::new();
        let peer_group = MockCacheGroup::new();
        peer_group.put("key1", Bytes::from("value1")).await;
        groups.insert("test_group".to_string(), Arc::new(peer_group));
        let app = build_router(CacheState::new(groups));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        // Given: the local CacheGroup cache is empty and the local getter has no data.
        let getter = Arc::new(MockGetter::new(HashMap::new()));
        let mut group = CacheGroup::new(
            "test_group",
            MockCache::new(),
            getter.clone(),
            CacheGroupConfig::default(),
        );

        // Configure the PeerPicker: always route keys to the mock peer (simulates keys not owned locally).
        group.set_peers(
            Arc::new(StaticPicker {
                url: peer_url.clone(),
            }),
            Arc::new(CacheClient::new(&peer_url)),
        );

        // When: query a key that misses locally but exists on the peer.
        let result = group.get("key1").await.unwrap();

        // Then: should be fetched from the peer and returned, without falling back to the local getter.
        assert_eq!(result, Some(Bytes::from("value1")));
        assert_eq!(
            getter.call_count.load(Ordering::SeqCst),
            0,
            "the local getter must not be called on a peer hit"
        );
    }

    #[tokio::test]
    async fn should_fallback_to_local_getter_when_peer_unreachable() {
        // Given: the local getter has data and the peer points at a port with no listener (simulates unreachable).
        let mut data = HashMap::new();
        data.insert("key1".to_string(), Bytes::from("from_getter"));
        let getter = Arc::new(MockGetter::new(data));
        let mut group = CacheGroup::new(
            "test_group",
            MockCache::new(),
            getter.clone(),
            CacheGroupConfig::default(),
        );

        group.set_peers(
            Arc::new(StaticPicker {
                url: "http://127.0.0.1:1".into(),
            }),
            Arc::new(CacheClient::new("http://127.0.0.1:1")),
        );

        // When: the peer is unreachable, should fall back to loading via the local getter.
        let result = group.get("key1").await.unwrap();

        // Then: returns the local getter's value and the getter is called once (confirms the fallback happened).
        assert_eq!(result, Some(Bytes::from("from_getter")));
        assert_eq!(
            getter.call_count.load(Ordering::SeqCst),
            1,
            "should fall back to loading via the local getter when the peer is unreachable"
        );
    }

    #[tracing_test::traced_test]
    #[tokio::test]
    async fn should_log_warning_when_peer_unreachable() {
        // Given: the peer points at an unreachable address and the local getter provides fallback data.
        let mut data = HashMap::new();
        data.insert("key1".to_string(), Bytes::from("from_getter"));
        let getter = Arc::new(MockGetter::new(data));
        let mut group = CacheGroup::new(
            "test_group",
            MockCache::new(),
            getter,
            CacheGroupConfig::default(),
        );

        group.set_peers(
            Arc::new(StaticPicker {
                url: "http://127.0.0.1:1".into(),
            }),
            Arc::new(CacheClient::new("http://127.0.0.1:1")),
        );

        // When: trigger one unreachable-peer fallback.
        let _ = group.get("key1").await.unwrap();

        // Then: the fallback path should emit a warning log.
        assert!(
            logs_contain("fallback"),
            "an unreachable-peer fallback should log a warning containing 'fallback'"
        );
    }
}
