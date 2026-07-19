//! Shared test helpers for integration tests.
//!
//! Provides a real `CacheGroup` backed by a shared, mutable key→value map so
//! peer nodes can be populated after construction (replacing the deleted
//! `MockCacheGroup` which let tests pre-fill a cache directly). Also hosts the
//! hit-rate helpers shared by the `cache_hit_rate` and `scan_resistance`
//! tests so both policies are driven over the exact same key sequence.

// Different integration-test binaries exercise different subsets of these
// helpers — `cache_hit_rate`/`scan_resistance` use the hit-rate helpers while
// `distributed`/`http_integration` use the group builders — so per-binary
// dead-code analysis would flag whichever subset a given binary leaves out.
#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;

use hikari_cache::cache::ConcurrentCache;
use hikari_cache::cache::lru::LruCache;
use hikari_cache::cache::tiny_lfu::TinyLfuCache;
use hikari_cache::error::CacheError;
use hikari_cache::getter::Getter;
use hikari_cache::group::{CacheGroup, CacheGroupConfig};
use hikari_cache::http::server::ServerCacheGroup;

/// Shared mutable key→value store backing a test getter.
pub type NodeData = Arc<Mutex<HashMap<String, Bytes>>>;

/// Test getter over a shared map; owners inject data by mutating the map.
pub struct SharedGetter {
    data: NodeData,
}

impl SharedGetter {
    pub fn new(data: NodeData) -> Self {
        Self { data }
    }
}

#[async_trait]
impl Getter for SharedGetter {
    async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
        Ok(self.data.lock().unwrap().get(key).cloned())
    }
}

/// Builds a real `CacheGroup` whose getter reads from the shared data map.
pub fn make_group(name: &str, data: NodeData) -> Arc<ServerCacheGroup> {
    Arc::new(CacheGroup::new(
        name,
        ConcurrentCache::new(1000),
        Arc::new(SharedGetter::new(data)),
        CacheGroupConfig::default(),
    ))
}

/// Run `keys` through an entry-based LRU and return its hit rate.
///
/// On a miss the key is inserted with a placeholder value, modeling a
/// read-through cache. Shared by the hit-rate and scan-resistance tests so
/// both policies are compared over the identical key sequence.
pub fn lru_hit_rate(keys: &[String], capacity: usize) -> f64 {
    let mut cache: LruCache<String, String> = LruCache::new(capacity);
    let mut hits = 0usize;
    for key in keys {
        if cache.get(key).is_some() {
            hits += 1;
        } else {
            cache.put(key.clone(), String::from("value"));
        }
    }
    hits as f64 / keys.len() as f64
}

/// Run `keys` through a size-based W-TinyLFU and return its hit rate.
///
/// `capacity_bytes = entries * entry_size` aligns the entry count with the
/// entry-based LRU baseline, so both policies hold the same number of entries.
pub fn tinylfu_hit_rate(keys: &[String], entries: usize, entry_size: usize) -> f64 {
    let mut cache = TinyLfuCache::<String>::new(entries * entry_size);
    let mut hits = 0usize;
    for key in keys {
        if cache.get(key).is_some() {
            hits += 1;
        } else {
            cache.put(key.clone(), String::from("value"), entry_size);
        }
    }
    hits as f64 / keys.len() as f64
}
