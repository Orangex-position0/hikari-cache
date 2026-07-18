use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::RwLock;

use crate::cache::{
    stats::{CacheStats, HotKeyTracker},
    ttl::TtlCache,
};

pub mod lru;
pub mod metrics;
pub mod singleflight;
pub mod stats;
pub mod tiny_lfu;
pub mod ttl;

/// Default sliding-window size for hot-key detection.
const DEFAULT_HOT_WINDOW: Duration = Duration::from_secs(10);
/// A key is treated as "hot" once its in-window access count exceeds this threshold.
const DEFAULT_HOT_THRESHOLD: u64 = 100;
/// Refresh the hot-keys Gauge after this many gets, so the O(n) window scan
/// stays amortized cheap instead of running on every single get.
const HOT_KEY_SAMPLE_INTERVAL: u64 = 100;

/// Concurrency safe cache wrapper around [`TtlCache`].
///
/// use RwLock to wrapper [`TtlCache`] for concurrent access.
pub struct ConcurrentCache<V> {
    inner: RwLock<TtlCache<V>>,
    stats: CacheStats,
    hot_tracker: HotKeyTracker,
    /// Gets counted since the last hot-key Gauge refresh; sampled every
    /// HOT_KEY_SAMPLE_INTERVAL accesses to bound the sampling cost.
    access_since_sample: AtomicU64,
}

impl<V: Clone + Send + Sync> ConcurrentCache<V> {
    /// create a concurrent cache with the given capacity
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(TtlCache::new(capacity)),
            stats: CacheStats::default(),
            hot_tracker: HotKeyTracker::new(DEFAULT_HOT_WINDOW, DEFAULT_HOT_THRESHOLD),
            access_since_sample: AtomicU64::new(0),
        }
    }

    /// create a concurrent cache with the given capacity and default TTL
    pub fn with_ttl(capacity: usize, default_ttl: Option<Duration>) -> Self {
        Self {
            inner: RwLock::new(TtlCache::with_ttl(capacity, default_ttl)),
            stats: CacheStats::default(),
            hot_tracker: HotKeyTracker::new(DEFAULT_HOT_WINDOW, DEFAULT_HOT_THRESHOLD),
            access_since_sample: AtomicU64::new(0),
        }
    }

    /// get the value and its expiry for the specified key (async write lock for lazy expiry)
    pub async fn get_with_expiry(&self, key: &str) -> Option<(V, Instant)> {
        let start = Instant::now();

        let result = self.inner.write().await.get(key);

        // Update hit/miss counters and the metrics exporter.
        match &result {
            Some(_) => {
                self.stats.record_hit();
                crate::cache::metrics::record_cache_hit();
            }
            None => {
                self.stats.record_miss();
                crate::cache::metrics::record_cache_miss();
            }
        }

        // Track per-key access frequency for hot-key detection.
        self.hot_tracker.record_access(key);

        // Record this GET's latency on the latency histogram.
        crate::cache::metrics::record_get_duration(start.elapsed());

        // Throttled hot-key sampling: refreshing the Gauge scans every key's
        // sliding window, so run it only every N accesses, not on every get.
        if self
            .access_since_sample
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(HOT_KEY_SAMPLE_INTERVAL)
        {
            self.refresh_hot_keys_gauge();
        }

        result
    }

    /// get the value for the specified key (async read lock)
    pub async fn get(&self, key: &str) -> Option<V> {
        self.get_with_expiry(key).await.map(|(v, _)| v)
    }

    /// insert or update the value for the specified key (async write lock)
    pub async fn put(&self, key: &str, value: V) {
        let evicted = self.inner.write().await.put(key, value);
        self.record_eviction_if_any(evicted);
    }

    /// insert or update the value for the specified key with a custom TTL (async write lock)
    pub async fn put_with_ttl(&self, key: &str, value: V, ttl: Duration) {
        let evicted = self.inner.write().await.put_with_ttl(key, value, ttl);
        self.record_eviction_if_any(evicted);
    }

    /// Record a capacity-driven eviction on both the in-memory stats and the
    /// metrics exporter. `evicted` carries the LRU victim returned by the
    /// underlying cache when a new key pushes it over capacity.
    fn record_eviction_if_any(&self, evicted: Option<V>) {
        if evicted.is_some() {
            self.stats.record_eviction();
            crate::cache::metrics::record_cache_eviction("lru");
        }
    }

    /// Number of keys currently classified as hot (in-window accesses >= threshold).
    pub fn hot_keys_count(&self) -> usize {
        self.hot_tracker.hot_keys_count()
    }

    /// Recompute the hot-key count and push it to the hot-keys Gauge.
    /// Called on a throttled cadence from `get`; callers may also invoke it
    /// directly to force an immediate refresh.
    pub fn refresh_hot_keys_gauge(&self) {
        let count = self.hot_keys_count() as u64;
        crate::cache::metrics::update_hot_keys_count(count);
    }

    /// remove the entry for the specified key (async write lock)
    pub async fn remove(&self, key: &str) -> Option<V> {
        self.inner.write().await.remove(key)
    }

    /// returns the current number of cache entries (async read lock)
    pub async fn len(&self) -> usize {
        self.inner.read().await.len()
    }

    /// whether the cache is empty (async read lock)
    pub async fn is_empty(&self) -> bool {
        self.inner.read().await.is_empty()
    }
}

pub struct CacheEntry {
    pub value: Option<Bytes>,
    pub expire_at: Instant,
}

/// Abstraction for a cache backend used by [`crate::group::CacheGroup`].
#[async_trait]
pub trait Cache: Send + Sync {
    /// get cache
    async fn get(&self, key: &str) -> Option<CacheEntry>;
    /// set cache
    async fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration);
}

/// `ConcurrentCache<Option<Bytes>>` is the production cache backend for `CacheGroup`.
///
/// The value is `Option<Bytes>` so a cache miss can be stored as `None` (null cache, used by
/// `CacheGroup` to prevent cache penetration); `get` forwards the stored value verbatim into
/// `CacheEntry.value`.
#[async_trait]
impl Cache for ConcurrentCache<Option<Bytes>> {
    async fn get(&self, key: &str) -> Option<CacheEntry> {
        self.get_with_expiry(key)
            .await
            .map(|(value, expire_at)| CacheEntry { value, expire_at })
    }

    async fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration) {
        self.put_with_ttl(key, value, ttl).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Duration as TokioDuration, sleep};

    #[tokio::test]
    async fn should_work_as_concurrent_cache() {
        let cache = ConcurrentCache::with_ttl(10, Some(TokioDuration::from_secs(60)));

        cache.put("key1", 100).await;
        assert_eq!(cache.get("key1").await, Some(100));
        assert_eq!(cache.len().await, 1);
    }

    #[tokio::test]
    async fn should_be_shared_across_tasks() {
        // verify multiple concurrent tasks can safely access the same cache
        use std::sync::Arc;
        let cache = Arc::new(ConcurrentCache::new(100));

        let mut handles = Vec::new();
        for i in 0..10 {
            let cache_clone = Arc::clone(&cache);
            handles.push(tokio::spawn(async move {
                let key = format!("key-{}", i);
                cache_clone.put(&key, i).await;
                let val = cache_clone.get(&key).await;
                assert_eq!(val, Some(i));
            }));
        }

        for handle in handles {
            handle.await.expect("task should complete successfully");
        }

        assert_eq!(cache.len().await, 10);
    }

    #[tokio::test]
    async fn should_expire_entries_in_concurrent_context() {
        let cache = ConcurrentCache::with_ttl(10, Some(TokioDuration::from_millis(50)));

        cache.put("key", "value".to_string()).await;

        sleep(TokioDuration::from_millis(100)).await;

        assert!(cache.get("key").await.is_none());
    }

    #[tokio::test]
    async fn should_record_hit_and_miss_stats_on_get() {
        let cache = ConcurrentCache::with_ttl(10, Some(TokioDuration::from_secs(60)));

        cache.put("hit-key", 1).await;
        // Hit: an existing key increments the hits counter.
        assert!(cache.get("hit-key").await.is_some());
        // Miss: an absent key increments the misses counter.
        assert!(cache.get("missing-key").await.is_none());

        assert_eq!(cache.stats.hits(), 1);
        assert_eq!(cache.stats.misses(), 1);
    }

    #[tokio::test]
    async fn should_record_eviction_when_capacity_exceeded() {
        let cache = ConcurrentCache::with_ttl(2, Some(TokioDuration::from_secs(60)));

        cache.put("a", 1).await;
        cache.put("b", 2).await;
        // Capacity is 2; a third distinct key evicts the LRU victim ("a").
        cache.put("c", 3).await;

        assert_eq!(cache.stats.evictions(), 1);
    }

    #[tokio::test]
    async fn should_count_hot_key_after_repeated_gets() {
        let cache = ConcurrentCache::with_ttl(10, Some(TokioDuration::from_secs(60)));
        cache.put("hot", 1).await;

        // Each get records an access for the key. DEFAULT_HOT_THRESHOLD is 100,
        // so 101 gets push "hot" over the threshold and mark it as hot.
        for _ in 0..101 {
            let _ = cache.get("hot").await;
        }

        assert_eq!(cache.hot_keys_count(), 1);
    }

    // ---- Cache trait contract tests for ConcurrentCache<Option<Bytes>> ----
    //
    // ConcurrentCache also has inherent `get`/`put`; route through `&dyn Cache` to
    // exercise the trait impl (the contract CacheGroup depends on), not the inherent methods.

    #[tokio::test]
    async fn should_roundtrip_value_through_cache_trait() {
        let cache: ConcurrentCache<Option<Bytes>> = ConcurrentCache::new(10);
        let backend: &dyn Cache = &cache;

        backend
            .set("k", Some(Bytes::from("v")), Duration::from_secs(60))
            .await;

        let entry = backend
            .get("k")
            .await
            .expect("entry should exist after set");
        assert_eq!(entry.value, Some(Bytes::from("v")));
    }

    #[tokio::test]
    async fn should_return_none_after_ttl_expires_via_trait() {
        let cache: ConcurrentCache<Option<Bytes>> = ConcurrentCache::new(10);
        let backend: &dyn Cache = &cache;

        backend
            .set("k", Some(Bytes::from("v")), Duration::from_millis(50))
            .await;

        sleep(Duration::from_millis(100)).await;

        assert!(backend.get("k").await.is_none());
    }

    #[tokio::test]
    async fn should_expose_expire_at_within_ttl_for_refresh_ahead() {
        let cache: ConcurrentCache<Option<Bytes>> = ConcurrentCache::new(10);
        let backend: &dyn Cache = &cache;

        backend
            .set("k", Some(Bytes::from("v")), Duration::from_secs(60))
            .await;

        let entry = backend.get("k").await.expect("entry should exist");
        let remaining = entry.expire_at.saturating_duration_since(Instant::now());

        // ttl is 60s with ±10% jitter and the entry was just set, so the remaining
        // TTL exposed via CacheEntry.expire_at must sit in the jitter band — this
        // is what CacheGroup consumes to drive refresh-ahead.
        assert!(
            remaining > Duration::from_secs(50) && remaining < Duration::from_secs(70),
            "remaining ttl should be in the ±10% jitter band, got {:?}",
            remaining
        );
    }

    #[tokio::test]
    async fn should_record_hit_and_miss_on_trait_get() {
        let cache: ConcurrentCache<Option<Bytes>> = ConcurrentCache::new(10);
        let backend: &dyn Cache = &cache;

        backend
            .set("hit", Some(Bytes::from("v")), Duration::from_secs(60))
            .await;

        assert!(backend.get("hit").await.is_some());
        assert!(backend.get("miss").await.is_none());

        assert_eq!(cache.stats.hits(), 1);
        assert_eq!(cache.stats.misses(), 1);
    }
}
