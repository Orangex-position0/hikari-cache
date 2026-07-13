use crate::http::CacheResponse;
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

// ===== Cache value type (simulates CacheGroup) =====

// Simplified cache group interface for the HTTP layer.
// TODO: will be replaced with the real CacheGroup later.
#[derive(Clone, Default)]
pub struct MockCacheGroup {
    data: Arc<RwLock<HashMap<String, Bytes>>>,
}

impl MockCacheGroup {
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn get(&self, key: &str) -> Option<Bytes> {
        let data = self.data.read().await;
        data.get(key).cloned()
    }

    pub async fn put(&self, key: &str, value: Bytes) {
        self.data.write().await.insert(key.to_string(), value);
    }
}

// ===== Shared state =====

#[derive(Clone)]
pub struct CacheState {
    // group_name -> CacheGroup mapping.
    groups: Arc<RwLock<HashMap<String, Arc<MockCacheGroup>>>>,
}

impl CacheState {
    // Build shared state from a pre-populated group mapping.
    pub fn new(groups: HashMap<String, Arc<MockCacheGroup>>) -> Self {
        Self {
            groups: Arc::new(RwLock::new(groups)),
        }
    }
}

/// get cache (HTTP Handler)
pub async fn get_cache(
    State(state): State<CacheState>,
    Path((group, key)): Path<(String, String)>,
) -> impl IntoResponse {
    let groups = state.groups.read().await;
    let cache_group = match groups.get(&group) {
        Some(g) => g.clone(),
        None => return (StatusCode::NOT_FOUND, "group not found").into_response(),
    };
    drop(groups);

    match cache_group.get(&key).await {
        Some(bytes) => {
            let value = String::from_utf8_lossy(&bytes).to_string();
            (StatusCode::OK, axum::Json(CacheResponse::hit(value))).into_response()
        }
        None => (StatusCode::OK, axum::Json(CacheResponse::miss())).into_response(),
    }
}

// ===== Build the router =====

pub fn build_router(state: CacheState) -> Router {
    Router::new()
        .route("/cache/{group}/{key}", get(get_cache))
        .with_state(state)
}

// ===== Tests =====

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    // tower is declared in dev-dependencies; ServiceExt::oneshot drives the router in tests.
    use tower::ServiceExt;

    // Helper: create a router pre-populated with test data.
    async fn setup_router() -> Router {
        let mut groups = HashMap::new();

        // Create the "user_profile" group and pre-populate data.
        let group = MockCacheGroup::new();
        group.put("123", Bytes::from("alice")).await;
        group.put("456", Bytes::from("bob")).await;
        groups.insert("user_profile".into(), Arc::new(group));

        // Create the "config" group (empty).
        let config_group = MockCacheGroup::new();
        groups.insert("config".into(), Arc::new(config_group));

        let state = CacheState::new(groups);

        build_router(state)
    }

    // Test 1: cache hit — an existing key should return 200 with hit status.
    #[tokio::test]
    async fn test_cache_hit_returns_value_with_hit_status() {
        let app = setup_router().await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/cache/user_profile/123")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let resp: CacheResponse = serde_json::from_slice(&body).unwrap();

        assert_eq!(resp.status, "hit");
        assert_eq!(resp.value, Some("alice".to_string()));
    }

    // Test 2: cache miss — group exists but the key does not.
    #[tokio::test]
    async fn test_cache_miss_returns_miss_status() {
        let app = setup_router().await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/cache/user_profile/nonexistent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let resp: CacheResponse = serde_json::from_slice(&body).unwrap();

        assert_eq!(resp.status, "miss");
        assert_eq!(resp.value, None);
    }

    // Test 3: unknown group — should return 404.
    #[tokio::test]
    async fn test_unknown_group_returns_not_found() {
        let app = setup_router().await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/cache/unknown_group/some_key")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    // Test 4: hit in the second group.
    #[tokio::test]
    async fn test_hit_in_second_group() {
        let app = setup_router().await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/cache/user_profile/456")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let resp: CacheResponse = serde_json::from_slice(&body).unwrap();

        assert_eq!(resp.status, "hit");
        assert_eq!(resp.value, Some("bob".to_string()));
    }
}
