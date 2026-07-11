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

// ===== 缓存值类型（模拟 CacheGroup） =====

// 简化的缓存组接口，供 HTTP 层使用
// TODO: 后续会替换为真正的 CacheGroup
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

// ===== 共享状态 =====

#[derive(Clone)]
pub struct CacheState {
    // group_name → CacheGroup 的映射
    groups: Arc<RwLock<HashMap<String, Arc<MockCacheGroup>>>>,
}

impl CacheState {
    // 用预置的 group 映射构造共享状态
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

// ===== 构建 Router =====

pub fn build_router(state: CacheState) -> Router {
    Router::new()
        .route("/cache/{group}/{key}", get(get_cache))
        .with_state(state)
}

// ===== 测试 =====

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    // tower 仅声明在 dev-dependencies 中，ServiceExt::oneshot 用于在测试里驱动 Router
    use tower::ServiceExt;

    // 辅助函数：创建一个包含预置数据的 Router
    async fn setup_router() -> Router {
        let mut groups = HashMap::new();

        // 创建 "user_profile" 组并预置数据
        let group = MockCacheGroup::new();
        group.put("123", Bytes::from("alice")).await;
        group.put("456", Bytes::from("bob")).await;
        groups.insert("user_profile".into(), Arc::new(group));

        // 创建 "config" 组（空）
        let config_group = MockCacheGroup::new();
        groups.insert("config".into(), Arc::new(config_group));

        let state = CacheState::new(groups);

        build_router(state)
    }

    // 测试 1：缓存命中 — 已存在的 key 应返回 200 和 hit 状态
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

    // 测试 2：缓存未命中 — 组存在但 key 不存在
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

    // 测试 3：组不存在 — 应返回 404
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

    // 测试 4：第二个组中的命中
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
