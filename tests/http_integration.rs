mod common;

use bytes::Bytes;
use hikari_cache::http::client::CacheClient;
use hikari_cache::http::server::{CacheState, ServerCacheGroup, build_router};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Builds a real CacheGroup pre-populated with the supplied (key, value) pairs.
fn make_populated_group(name: &str, entries: Vec<(&str, &str)>) -> Arc<ServerCacheGroup> {
    let mut map = HashMap::new();
    for (k, v) in entries {
        map.insert(k.to_string(), Bytes::from(v.to_string()));
    }
    common::make_group(name, Arc::new(Mutex::new(map)))
}

/// Starts a server on a random port and returns the client URL.
async fn start_server() -> String {
    let mut groups = HashMap::new();

    // Pre-populate data via the getter-backed map.
    let user_group = make_populated_group(
        "users",
        vec![
            ("alice", "{\"name\":\"Alice\",\"age\":30}"),
            ("bob", "{\"name\":\"Bob\",\"age\":25}"),
        ],
    );
    groups.insert("users".into(), user_group);

    let product_group = make_populated_group("products", vec![("sku-001", "Laptop")]);
    groups.insert("products".into(), product_group);

    let state = CacheState::new(groups);

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind port");
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    format!("http://{}", addr)
}

/// Integration test 1: the full query flow.
#[tokio::test]
async fn test_full_query_flow() {
    let url = start_server().await;
    let client = CacheClient::new(&url);

    // Hit: query "alice" in the users group.
    let result = client
        .get("users", "alice")
        .await
        .expect("request should succeed");
    assert_eq!(result, Some(Bytes::from("{\"name\":\"Alice\",\"age\":30}")));

    // Hit: query "sku-001" in the products group.
    let result = client
        .get("products", "sku-001")
        .await
        .expect("request should succeed");
    assert_eq!(result, Some(Bytes::from("Laptop")));

    // Miss: query an existing group with a non-existent key.
    let result = client
        .get("users", "charlie")
        .await
        .expect("request should succeed");
    assert_eq!(result, None);

    // Group does not exist.
    let result = client.get("nonexistent", "key").await;
    assert!(
        result.is_err(),
        "a non-existent group should return an error"
    );
}

/// Integration test 2: correctness under concurrent requests.
#[tokio::test]
async fn test_concurrent_requests() {
    let url = start_server().await;
    let client = CacheClient::new(&url);

    let mut handles = Vec::new();

    // Fire 10 requests concurrently.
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
        assert!(
            result.is_ok(),
            "all requests should succeed (or return a valid error)"
        );
    }
}
