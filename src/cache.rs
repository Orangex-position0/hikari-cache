use std::time::Duration;

use bytes::Bytes;
use tokio::sync::RwLock;

use crate::cache::ttl::TtlCache;

pub mod lru;
pub mod singleflight;
pub mod tiny_lfu;
pub mod ttl;

/// Concurrency safe cache wrapper around [`TtlCache`].
///
/// use RwLock to wrapper [`TtlCache`] for concurrent access.
pub struct ConcurrentCache<V> {
    inner: RwLock<TtlCache<V>>,
}

impl<V: Clone + Send + Sync> ConcurrentCache<V> {
    /// create a concurrent cache with the given capacity
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(TtlCache::new(capacity)),
        }
    }

    /// create a concurrent cache with the given capacity and default TTL
    pub fn with_ttl(capacity: usize, default_ttl: Option<Duration>) -> Self {
        Self {
            inner: RwLock::new(TtlCache::with_ttl(capacity, default_ttl)),
        }
    }

    /// get the value for the specified key (async read lock)
    pub async fn get(&self, key: &str) -> Option<V> {
        self.inner.write().await.get(key)
    }

    /// insert or update the value for the specified key (async write lock)
    pub async fn put(&self, key: &str, value: V) {
        self.inner.write().await.put(key, value);
    }

    /// insert or update the value for the specified key with a custom TTL (async write lock)
    pub async fn put_with_ttl(&self, key: &str, value: V, ttl: Duration) {
        self.inner.write().await.put_with_ttl(key, value, ttl);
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
    pub expire_at: std::time::Instant,
}

/// Abstraction for a cache
pub trait Cache: Send + Sync {
    /// get cache
    fn get(&self, key: &str) -> Option<CacheEntry>;
    /// set cache
    fn set(&self, key: &str, value: Option<Bytes>, ttl: Duration);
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
}
