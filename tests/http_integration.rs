use bytes::Bytes;
use cache_rs::http::client::CacheClient;
use cache_rs::http::server::{CacheState, MockCacheGroup, build_router};
use std::collections::HashMap;
use std::sync::Arc;

/// 在随机端口上启动 Server，返回客户端 URL
async fn start_server() -> String {
    let mut groups = HashMap::new();

    // 预置数据
    let user_group = MockCacheGroup::new();
    user_group
        .put("alice", Bytes::from("{\"name\":\"Alice\",\"age\":30}"))
        .await;
    user_group
        .put("bob", Bytes::from("{\"name\":\"Bob\",\"age\":25}"))
        .await;
    groups.insert("users".into(), Arc::new(user_group));

    let product_group = MockCacheGroup::new();
    product_group.put("sku-001", Bytes::from("Laptop")).await;
    groups.insert("products".into(), Arc::new(product_group));

    let state = CacheState::new(groups);

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("绑定端口失败");
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    format!("http://{}", addr)
}

/// 集成测试 1：完整的查询流程
#[tokio::test]
async fn test_full_query_flow() {
    let url = start_server().await;
    let client = CacheClient::new(&url);

    // 命中：查询 users 组中的 alice
    let result = client.get("users", "alice").await.expect("请求应成功");
    assert_eq!(result, Some(Bytes::from("{\"name\":\"Alice\",\"age\":30}")));

    // 命中：查询 products 组中的 sku-001
    let result = client.get("products", "sku-001").await.expect("请求应成功");
    assert_eq!(result, Some(Bytes::from("Laptop")));

    // 未命中：查询存在的组但不存在的 key
    let result = client.get("users", "charlie").await.expect("请求应成功");
    assert_eq!(result, None);

    // 组不存在
    let result = client.get("nonexistent", "key").await;
    assert!(result.is_err(), "不存在的组应返回错误");
}

/// 集成测试 2：并发请求的正确性
#[tokio::test]
async fn test_concurrent_requests() {
    let url = start_server().await;
    let client = CacheClient::new(&url);

    let mut handles = Vec::new();

    // 同时发起 10 个请求
    for i in 0..10 {
        let c = client.clone();
        let handle = tokio::spawn(async move {
            let key = if i % 2 == 0 { "alice" } else { "nonexistent" };
            c.get("users", key).await
        });
        handles.push(handle);
    }

    for handle in handles {
        let result = handle.await.unwrap();
        assert!(result.is_ok(), "所有请求都应成功（或返回有效错误）");
    }
}
