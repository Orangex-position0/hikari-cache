//! hikari-cache distributed node entry point.
//!
//! Starts an HTTP cache node that joins a consistent-hash cluster: it serves
//! `GET /cache/{group}/{key}` backed by a real `CacheGroup` and routes non-local
//! keys to their owner peer over HTTP.
//!
//! The data source (`DemoGetter`) is a demo placeholder so the binary can run
//! standalone. In production, depend on the library and construct `CacheGroup`
//! with your own `Getter` (DB/API client).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::net::TcpListener;

use hikari_cache::cache::ConcurrentCache;
use hikari_cache::error::CacheError;
use hikari_cache::getter::Getter;
use hikari_cache::group::{CacheGroup, CacheGroupConfig};
use hikari_cache::http::client::CacheClient;
use hikari_cache::http::server::{CacheState, build_router};
use hikari_cache::peer::http_picker::HttpPeerPicker;

/// Virtual-node replicas per real node (must match across the cluster).
const REPLICAS: usize = 50;
/// Cache group name this node serves.
const GROUP: &str = "default";
/// Per-node cache capacity.
const CACHE_CAPACITY: usize = 10_000;

/// DEMO data source: returns a predictable value per key so the binary can
/// exercise the full miss -> load -> hit -> refresh flow standalone.
///
/// DEMO ONLY — replace with your own Getter (DB/API client) in production.
struct DemoGetter;

#[async_trait]
impl Getter for DemoGetter {
    async fn get(&self, key: &str) -> Result<Option<Bytes>, CacheError> {
        Ok(Some(Bytes::from(format!("value-for-{key}"))))
    }
}

/// Parses `--addr <ip:port>` and `--peers <addr1,addr2,...>` from argv.
///
/// Returns `Err(message)` on missing/unknown arguments; the caller prints usage
/// and exits non-zero.
fn parse_args() -> Result<(String, Vec<String>), String> {
    let args: Vec<String> = std::env::args().collect();
    let mut addr: Option<String> = None;
    let mut peers: Option<Vec<String>> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => {
                i += 1;
                addr = Some(
                    args.get(i)
                        .ok_or_else(|| "--addr requires a value".to_string())?
                        .clone(),
                );
            }
            "--peers" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| "--peers requires a value".to_string())?;
                peers = Some(
                    raw.split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect(),
                );
            }
            other => return Err(format!("unknown argument: {other}")),
        }
        i += 1;
    }

    let addr = addr.ok_or_else(|| "missing required --addr <ip:port>".to_string())?;
    let peers = peers.ok_or_else(|| "missing required --peers <addr1,addr2,...>".to_string())?;
    if peers.is_empty() {
        return Err("--peers must list at least one address".to_string());
    }
    Ok((addr, peers))
}

#[tokio::main]
async fn main() {
    let (self_addr, peers) = match parse_args() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: {e}");
            eprintln!("usage: hikari-cache --addr <ip:port> --peers <addr1,addr2,...>");
            std::process::exit(1);
        }
    };

    println!(
        "hikari-cache node starting (demo getter) — self={self_addr}, peers={:?}, group={GROUP}",
        peers
    );

    // Build the cluster topology: consistent-hash ring + HTTP picker rooted at self_addr.
    let mut picker = HttpPeerPicker::new(self_addr.clone(), REPLICAS);
    for peer in &peers {
        picker.add_peer(peer, &format!("http://{peer}"));
    }

    // CacheGroup: real backend + demo getter + peer routing.
    let mut group = CacheGroup::new(
        GROUP,
        ConcurrentCache::new(CACHE_CAPACITY),
        Arc::new(DemoGetter),
        CacheGroupConfig::default(),
    );
    // CacheClient's base_url is not used for peer fetches — fetch_from_peer calls
    // get_from(explicit_url, ...); any reachable peer URL works, so use self.
    group.set_peers(
        Arc::new(picker),
        Arc::new(CacheClient::new(&format!("http://{self_addr}"))),
    );

    let mut groups = HashMap::new();
    groups.insert(GROUP.to_string(), Arc::new(group));

    // build_router lazily installs the Prometheus recorder on its first call
    // (see server::prometheus_handle). Do NOT also call install_metrics_recorder()
    // here: install_recorder() is global and a second install panics.
    let app = build_router(CacheState::new(groups));

    let listener = TcpListener::bind(&self_addr)
        .await
        .unwrap_or_else(|e| panic!("failed to bind {self_addr}: {e}"));
    println!("listening on http://{self_addr}, metrics at /metrics");

    axum::serve(listener, app)
        .await
        .expect("server exited unexpectedly");
}
