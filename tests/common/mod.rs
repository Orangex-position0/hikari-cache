//! Shared test helpers for integration tests.
//!
//! Provides a real `CacheGroup` backed by a shared, mutable key→value map so
//! peer nodes can be populated after construction (replacing the deleted
//! `MockCacheGroup` which let tests pre-fill a cache directly).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;

use hikari_cache::cache::ConcurrentCache;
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
