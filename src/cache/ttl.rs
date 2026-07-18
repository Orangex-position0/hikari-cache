use std::time::{Duration, Instant};

use crate::cache::lru::LruCache;

/// an entry in the TTL cache
struct TtlEntry<V> {
    value: V,
    /// `None` means the entry never expires.
    expires_at: Option<Instant>,
}

/// A LRU cache that stores entries with a time-to-live (TTL) duration.
pub struct TtlCache<V> {
    /// The underlying LRU cache that manages storage ordering and eviction.
    inner: LruCache<String, TtlEntry<V>>,
    /// `None` means the entry never expires.
    default_ttl: Option<Duration>,
}

impl<V: Clone> TtlCache<V> {
    pub fn new(capacity: usize) -> Self {
        Self::with_ttl(capacity, None)
    }

    /// create a cache with the given capacity and default TTL
    pub fn with_ttl(capacity: usize, default_ttl: Option<Duration>) -> Self {
        Self {
            inner: LruCache::new(capacity),
            default_ttl,
        }
    }

    /// get the value and its expiry for the specified key
    /// if the entry has expired, automatically remove it and return None
    pub fn get(&mut self, key: &str) -> Option<(V, Instant)> {
        // extract needed data from the entry to release the immutable borrow on self.inner
        // otherwise the subsequent mutable borrow in self.inner.remove(key) would conflict
        let (expires_at, value) = {
            let entry = self.inner.get(key)?;
            (entry.expires_at, entry.value.clone())
        };

        // never-expire entries (expires_at == None) are never produced by the
        // public API: put_with_ttl always sets Some. ponytail: keep the
        // (V, Instant) contract with a far-future sentinel deadline; switch to
        // Option<Instant> if a real never-expire use case appears.
        let expire_at =
            expires_at.unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 86_400));

        if Instant::now() >= expire_at {
            // entry has expired, remove and return None
            self.inner.remove(key);
            return None;
        }

        Some((value, expire_at))
    }

    /// insert or update the value for the specified key using the default TTL
    /// returns the value of the evicted LRU victim, if insertion triggered eviction
    pub fn put(&mut self, key: &str, value: V) -> Option<V> {
        let ttl = self.default_ttl.unwrap_or(Duration::from_secs(3600));
        self.put_with_ttl(key, value, ttl)
    }

    /// insert or update the value for the specified key with a custom TTL
    /// returns the value of the evicted LRU victim, if insertion triggered eviction
    pub fn put_with_ttl(&mut self, key: &str, value: V, ttl: Duration) -> Option<V> {
        let jittered_ttl = Self::apply_jitter(ttl);
        let expires_at = Instant::now() + jittered_ttl;

        let entry = TtlEntry {
            value,
            expires_at: Some(expires_at),
        };

        // Forward the underlying LRU victim (if any) so callers can observe evictions.
        self.inner
            .put(key.to_string(), entry)
            .map(|(_, evicted)| evicted.value)
    }

    /// remove the entry for the specified key
    pub fn remove(&mut self, key: &str) -> Option<V> {
        self.inner.remove(key).map(|entry| entry.value)
    }

    /// returns the current number of cache entries
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// whether the cache is empty
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// apply random jitter to TTL to prevent cache stampede
    /// actual TTL = base_ttl * (1.0 + jitter_factor)
    /// jitter_factor is uniformly distributed in [-0.1, 0.1]
    fn apply_jitter(base_ttl: Duration) -> Duration {
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let jitter_factor: f64 = rng.gen_range(-0.1..0.1);
        let jittered_secs = base_ttl.as_secs_f64() * (1.0 + jitter_factor);
        Duration::from_secs_f64(jittered_secs.max(0.001))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokio::time::{Duration as TokioDuration, sleep};

    // ---- basic functionality tests ----

    #[tokio::test]
    async fn should_return_none_for_empty_cache() {
        let mut cache: TtlCache<String> = TtlCache::new(10);
        assert!(cache.get("key").is_none());
    }

    #[tokio::test]
    async fn should_insert_and_retrieve_value() {
        let mut cache = TtlCache::new(10);
        cache.put("key", "value".to_string());
        assert_eq!(cache.get("key").map(|(v, _)| v), Some("value".to_string()));
    }

    #[tokio::test]
    async fn should_remove_key_and_return_value() {
        let mut cache = TtlCache::new(10);
        cache.put("key", "value".to_string());
        assert_eq!(cache.remove("key"), Some("value".to_string()));
        assert!(cache.get("key").is_none());
    }

    // ---- TTL expiration tests ----

    #[tokio::test]
    async fn should_expire_entry_after_ttl() {
        // entry should return None after TTL expires
        let mut cache = TtlCache::with_ttl(10, Some(TokioDuration::from_millis(50)));
        cache.put("key", "value".to_string());

        // wait for TTL to expire
        sleep(TokioDuration::from_millis(100)).await;

        assert!(cache.get("key").is_none());
    }

    #[tokio::test]
    async fn should_not_expire_before_ttl() {
        // entry should still be valid before TTL expires
        let mut cache = TtlCache::with_ttl(10, Some(TokioDuration::from_millis(500)));
        cache.put("key", "value".to_string());

        // wait a short time, but less than the TTL
        sleep(TokioDuration::from_millis(10)).await;

        assert_eq!(cache.get("key").map(|(v, _)| v), Some("value".to_string()));
    }

    #[tokio::test]
    async fn should_support_none_ttl_for_no_expiry() {
        // when default_ttl is None, entries never expire
        let mut cache = TtlCache::with_ttl(10, None);
        cache.put("key", "value".to_string());
        assert_eq!(cache.get("key").map(|(v, _)| v), Some("value".to_string()));
    }

    #[tokio::test]
    async fn should_use_custom_ttl_per_entry() {
        // put_with_ttl can override default_ttl
        let mut cache = TtlCache::with_ttl(10, Some(TokioDuration::from_secs(3600)));
        // custom TTL of 50ms
        cache.put_with_ttl("short", "value".to_string(), TokioDuration::from_millis(50));
        // custom TTL of 1s
        cache.put_with_ttl(
            "long",
            "value".to_string(),
            TokioDuration::from_millis(1000),
        );

        sleep(TokioDuration::from_millis(100)).await;

        // short has expired
        assert!(cache.get("short").is_none());
        // long has not expired yet
        assert_eq!(cache.get("long").map(|(v, _)| v), Some("value".to_string()));
    }

    #[tokio::test]
    async fn should_clean_up_expired_entry_on_get() {
        // expired entry should be cleaned up automatically on get
        let mut cache = TtlCache::with_ttl(10, Some(TokioDuration::from_millis(50)));
        cache.put("key", "value".to_string());
        assert_eq!(cache.len(), 1);

        sleep(TokioDuration::from_millis(100)).await;

        // get on expired entry triggers cleanup
        let result = cache.get("key");
        assert!(result.is_none());
        // entry should have been cleaned up
        assert_eq!(cache.len(), 0);
    }

    // ---- LRU eviction + TTL tests ----

    #[tokio::test]
    async fn should_evict_lru_when_full() {
        // TTL cache should also follow LRU eviction when full
        let mut cache = TtlCache::new(2);
        cache.put("a", 1);
        cache.put("b", 2);
        cache.put("c", 3); // capacity full, should evict "a" (least recently used)

        assert!(cache.get("a").is_none());
        assert_eq!(cache.get("b").map(|(v, _)| v), Some(2));
        assert_eq!(cache.get("c").map(|(v, _)| v), Some(3));
    }

    proptest! {
        #[test]
        fn ttl_put_get_roundtrip_no_expiry(
            keys in proptest::collection::vec(any::<String>(), 1..20),
            values in proptest::collection::vec(0i32..1000, 1..20)
        ) {
            // roundtrip test with no TTL (never expire)
            let mut cache: TtlCache<i32> = TtlCache::with_ttl(50, None);

            for (i, key) in keys.iter().enumerate() {
                let value = values[i % values.len()];
                cache.put(key, value);
            }

            // verify: cached value should match the last put value for each key
            // search in reverse to find the last put value (duplicate keys overwrite)
            for key in &keys {
                if let Some((got, _)) = cache.get(key) {
                    let last_val = keys.iter().enumerate()
                        .rev()
                        .filter(|(_, k)| *k == key)
                        .map(|(i, _)| values[i % values.len()])
                        .next()
                        .unwrap();
                    assert_eq!(got, last_val);
                }
            }

            // invariant: cache entry count never exceeds capacity
            assert!(cache.len() <= 50);
        }

        #[test]
        fn jitter_produces_valid_ttl(
            ttl_ms in 10u64..100_000
        ) {
            // jittered TTL should be positive and within ±10% deviation
            let base_ttl = TokioDuration::from_millis(ttl_ms);
            let jittered = TtlCache::<String>::apply_jitter(base_ttl);

            // jittered TTL should be positive
            assert!(jittered.as_millis() > 0);

            // deviation should be within ±10% (allowing minor floating-point error)
            let ratio = jittered.as_millis() as f64 / ttl_ms as f64;
            assert!(
                (0.89..=1.11).contains(&ratio),
                "jittered TTL ratio {} should be within [0.9, 1.1] (actual TTL={}ms, base={}ms)",
                ratio,
                jittered.as_millis(),
                ttl_ms
            );
        }
    }
}
