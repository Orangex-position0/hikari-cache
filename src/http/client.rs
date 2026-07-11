use crate::http::CacheResponse;
use bytes::Bytes;
use reqwest::Client;
use std::time::Duration;

// ===== 客户端错误类型 =====

#[derive(Debug, thiserror::Error)]
pub enum CacheClientError {
    #[error("请求 Peer 失败: {0}")]
    RequestFailed(#[from] reqwest::Error),

    #[error("Peer 返回非成功状态码: {0}")]
    BadStatus(u16),

    #[error("Peer 响应格式解析失败")]
    ParseError,
}

// ===== HTTP 客户端 =====

// reqwest::Client 内部基于 Arc，clone 廉价；CacheClient 在多任务并发场景需可克隆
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
            .expect("构建 HTTP 客户端失败");
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        }
    }

    /// 从 Peer 拉取缓存值
    pub async fn get(&self, group: &str, key: &str) -> Result<Option<Bytes>, CacheClientError> {
        let url = format!("{}/cache/{}/{}", self.base_url, group, key);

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
}

// ===== 测试 =====

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::server::{CacheState, MockCacheGroup, build_router};
    use std::collections::HashMap;
    use std::sync::Arc;

    // 辅助函数：在随机端口上启动真实 Server，返回 (客户端地址, Server 句柄)
    async fn start_test_server() -> (String, tokio::task::JoinHandle<()>) {
        let mut groups = HashMap::new();
        let group = MockCacheGroup::new();
        group.put("key1", Bytes::from("value1")).await;
        group.put("key2", Bytes::from("value2")).await;
        groups.insert("test_group".into(), Arc::new(group));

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

    // 测试 1：正常请求 — 缓存命中时返回 Some(Bytes)
    #[tokio::test]
    async fn test_client_get_hit_returns_bytes() {
        let (url, _handle) = start_test_server().await;
        let client = CacheClient::new(&url);

        let result = client.get("test_group", "key1").await.unwrap();

        assert_eq!(result, Some(Bytes::from("value1")));
    }

    // 测试 2：缓存未命中 — key 不存在时返回 Ok(None)
    #[tokio::test]
    async fn test_client_get_miss_returns_none() {
        let (url, _handle) = start_test_server().await;
        let client = CacheClient::new(&url);

        let result = client.get("test_group", "nonexistent").await.unwrap();

        assert_eq!(result, None);
    }

    // 测试 3：Peer 不可达 — 连接拒绝时应返回错误
    #[tokio::test]
    async fn test_client_unreachable_peer_returns_error() {
        // 使用一个确定没有服务运行的端口
        let client = CacheClient::new("http://127.0.0.1:1");

        let result = client.get("test_group", "key1").await;

        assert!(result.is_err());
    }

    // 测试 4：组不存在 — Server 返回 404，Client 应返回错误
    #[tokio::test]
    async fn test_client_unknown_group_returns_error() {
        let (url, _handle) = start_test_server().await;
        let client = CacheClient::new(&url);

        let result = client.get("nonexistent_group", "key1").await;

        assert!(result.is_err());
    }
}
