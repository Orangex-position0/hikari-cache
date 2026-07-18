//! End-to-end integration test: multi-node consistent hashing + peer fetch.
//!
//! Every node — peers and the client — runs a real `CacheGroup` backed by
//! `ConcurrentCache<Option<Bytes>>`. Peer data comes from a shared in-memory
//! getter (`common::SharedGetter`) rather than a mock cache, so the full
//! server -> CacheGroup -> getter -> HTTP path is exercised end to end.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use hikari_cache::cache::ConcurrentCache;
use hikari_cache::consistent_hash::ConsistentHash;
use hikari_cache::error::CacheError;
use hikari_cache::getter::Getter;
use hikari_cache::group::{CacheGroup, CacheGroupConfig};
use hikari_cache::http::client::CacheClient;
use hikari_cache::http::server::{CacheState, build_router};
use hikari_cache::peer::http_picker::HttpPeerPicker;

/// Group name and virtual-node count (must match the client's HttpPeerPicker so the hash ring is identical).
const GROUP: &str = "dist";
const REPLICAS: usize = 50;

/// Local-source getter for the client node: in this test every key's owner is a remote node,
/// so a successful peer fetch never triggers the local getter.
struct NoDataGetter;

#[async_trait]
impl Getter for NoDataGetter {
    async fn get(&self, _key: &str) -> Result<Option<Bytes>, CacheError> {
        Ok(None)
    }
}

/// Starts a peer node on a random port, returning (addr, base_url, shared data map, server handle).
async fn start_node(
    group: &str,
) -> (
    String,
    String,
    common::NodeData,
    tokio::task::JoinHandle<()>,
) {
    let data: common::NodeData = Arc::new(Mutex::new(HashMap::new()));
    let cache_group = common::make_group(group, Arc::clone(&data));
    let mut groups = HashMap::new();
    groups.insert(group.to_string(), cache_group);

    let app = build_router(CacheState::new(groups));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind port");
    let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
    let base_url = format!("http://{}", addr);

    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("server exited unexpectedly");
    });

    (addr, base_url, data, handle)
}

/// Integration test: a real CacheGroup client fetches from the owner peer via consistent hashing.
#[tokio::test]
async fn should_fetch_from_owner_peer_via_consistent_hash() {
    // Arrange: start 3 peer nodes, all registered under the same group.
    let n = 3;
    let mut nodes: Vec<(
        String,
        String,
        common::NodeData,
        tokio::task::JoinHandle<()>,
    )> = Vec::new();
    for _ in 0..n {
        nodes.push(start_node(GROUP).await);
    }
    let addrs: Vec<String> = nodes.iter().map(|(a, _, _, _)| a.clone()).collect();
    let base_urls: Vec<String> = nodes.iter().map(|(_, b, _, _)| b.clone()).collect();

    // Wait for the servers to be ready.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Arrange: client = node 0; build a consistent-hash ring identical to each node's.
    let self_addr = addrs[0].clone();
    let mut ch = ConsistentHash::new(REPLICAS);
    for addr in &addrs {
        ch.add(addr);
    }

    // Arrange: configure the client CacheGroup's PeerPicker + HTTP client.
    let mut picker = HttpPeerPicker::new(self_addr.clone(), REPLICAS);
    for (i, addr) in addrs.iter().enumerate() {
        picker.add_peer(addr, &base_urls[i]);
    }
    let http_client = Arc::new(CacheClient::new(&base_urls[0]));
    let mut group = CacheGroup::new(
        GROUP,
        ConcurrentCache::new(1000),
        Arc::new(NoDataGetter),
        CacheGroupConfig::default(),
    );
    group.set_peers(Arc::new(picker), http_client);

    // Act & Assert: scan several keys; for any key whose owner is not the client, inject the
    // value into the owner's getter-backed data map — the client should route to that owner
    // via consistent hashing and fetch the value over HTTP.
    let mut verified = 0;
    for i in 0..200u32 {
        if verified >= 5 {
            break;
        }
        let key = format!("dist-key-{}", i);
        let owner = ch
            .get(&key)
            .expect("hash ring is non-empty, so an owner is always returned");
        if owner == self_addr.as_str() {
            // The key is owned by the client itself, so it would go through the local getter instead of a peer — skip.
            continue;
        }
        let owner_idx = addrs.iter().position(|a| a.as_str() == owner).unwrap();
        let value = Bytes::from(format!("owned-by-node-{}", owner_idx).into_bytes());

        // Inject data into the owner node's getter-backed map (not a mock cache).
        nodes[owner_idx]
            .2
            .lock()
            .unwrap()
            .insert(key.clone(), value.clone());

        // Client query: should route to the owner peer and fetch.
        let got = group
            .get(&key)
            .await
            .expect("query should not return an error");
        assert_eq!(
            got,
            Some(value),
            "key {} is owned by node {}, should be fetched from that peer",
            key,
            owner_idx
        );
        verified += 1;
    }

    // At least one key's owner should be a non-client node, to genuinely exercise the peer-fetch path.
    assert!(
        verified >= 1,
        "with 3 nodes there should be a key whose owner is not the client, but 0 were verified"
    );

    // Cleanup.
    for (_, _, _, handle) in nodes {
        handle.abort();
    }
}
