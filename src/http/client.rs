use crate::http::CacheResponse;
use bytes::Bytes;
use reqwest::Client;
use std::time::Duration;

// ===== Client error type =====

#[derive(Debug, thiserror::Error)]
pub enum CacheClientError {
    #[error("request to peer failed: {0}")]
    RequestFailed(#[from] reqwest::Error),

    #[error("peer returned non-success status code: {0}")]
    BadStatus(u16),

    #[error("failed to parse peer response")]
    ParseError,
}

// ===== HTTP client =====

// reqwest::Client is internally Arc-based, so cloning is cheap; CacheClient must be cloneable for concurrent multi-task use.
#[derive(Clone)]
pub struct CacheClient {
    base_url: String,
    http: Client,
}

impl CacheClient {
    pub fn new(base_url: &str) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(5))
            .connect_timeout(Duration::from_secs(3))
            .build()
            .expect("failed to build HTTP client");
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        }
    }

    /// Fetches a cached value from the peer at the given `base_url`.
    ///
    /// Unlike [`get`](Self::get), this method accepts any `base_url`,
    /// so it can target whichever peer the consistent hash selects; `get` uses the address bound at construction.
    pub async fn get_from(
        &self,
        base_url: &str,
        group: &str,
        key: &str,
    ) -> Result<Option<Bytes>, CacheClientError> {
        let url = format!("{}/cache/{}/{}", base_url.trim_end_matches('/'), group, key);

        let response = self.http.get(&url).send().await?;

        // check HTTP status code
        if !response.status().is_success() {
            return Err(CacheClientError::BadStatus(response.status().as_u16()));
        }

        // parse response body
        let body: CacheResponse = response
            .json()
            .await
            .map_err(|_| CacheClientError::ParseError)?;

        match body.status.as_str() {
            "hit" => {
                let value = body.value.ok_or(CacheClientError::ParseError)?;
                Ok(Some(Bytes::from(value)))
            }
            "miss" => Ok(None),
            _ => Err(CacheClientError::ParseError),
        }
    }

    /// Fetches a cached value from the peer bound at construction.
    pub async fn get(&self, group: &str, key: &str) -> Result<Option<Bytes>, CacheClientError> {
        self.get_from(&self.base_url, group, key).await
    }
}

// ===== Tests =====

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::ConcurrentCache;
    use crate::error::CacheError;
    use crate::getter::Getter;
    use crate::group::{CacheGroup, CacheGroupConfig};
    use crate::http::server::{CacheState, ServerCacheGroup, build_router};
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::Arc;

    // In-test data source backing the real CacheGroup, like a Getter over a DB.
    struct MockGetter {
        data: HashMap<String, Bytes>,
    }

    #[async_trait]
    impl Getter for MockGetter {
        async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
            Ok(self.data.get(key).cloned())
        }
    }

    // Builds a real CacheGroup serving the supplied (key, value) pairs from its getter.
    fn make_group(data: Vec<(&str, &str)>) -> Arc<ServerCacheGroup> {
        let mut map = HashMap::new();
        for (k, v) in data {
            map.insert(k.to_string(), Bytes::from(v.to_string()));
        }
        Arc::new(CacheGroup::new(
            "test_group",
            ConcurrentCache::new(100),
            Arc::new(MockGetter { data: map }),
            CacheGroupConfig::default(),
        ))
    }

    // Helper: start a real server on a random port, returning (client URL, server handle).
    async fn start_test_server() -> (String, tokio::task::JoinHandle<()>) {
        let mut groups = HashMap::new();
        let group = make_group(vec![("key1", "value1"), ("key2", "value2")]);
        groups.insert("test_group".into(), group);

        let state = CacheState::new(groups);

        let app = build_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{}", addr);

        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        (url, handle)
    }

    // Test 1: normal request — a cache hit returns Some(Bytes).
    #[tokio::test]
    async fn test_client_get_hit_returns_bytes() {
        let (url, _handle) = start_test_server().await;
        let client = CacheClient::new(&url);

        let result = client.get("test_group", "key1").await.unwrap();

        assert_eq!(result, Some(Bytes::from("value1")));
    }

    // Test 2: cache miss — a missing key returns Ok(None).
    #[tokio::test]
    async fn test_client_get_miss_returns_none() {
        let (url, _handle) = start_test_server().await;
        let client = CacheClient::new(&url);

        let result = client.get("test_group", "nonexistent").await.unwrap();

        assert_eq!(result, None);
    }

    // Test 3: unreachable peer — connection refused should return an error.
    #[tokio::test]
    async fn test_client_unreachable_peer_returns_error() {
        // Use a port guaranteed to have no server listening.
        let client = CacheClient::new("http://127.0.0.1:1");

        let result = client.get("test_group", "key1").await;

        assert!(result.is_err());
    }

    // Test 4: unknown group — server returns 404, client should return an error.
    #[tokio::test]
    async fn test_client_unknown_group_returns_error() {
        let (url, _handle) = start_test_server().await;
        let client = CacheClient::new(&url);

        let result = client.get("nonexistent_group", "key1").await;

        assert!(result.is_err());
    }
}
