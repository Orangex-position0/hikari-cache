pub mod http_picker;

/// Peer picker trait.
///
/// Selects the target peer node based on the cache key.
pub trait PeerPicker: Send + Sync {
    /// Returns the URL of the target peer for the given key.
    ///
    /// - Returns `Some(url)` to indicate the key should be fetched from that peer.
    /// - Returns `None` to indicate the key should be served locally (no forwarding).
    fn pick_peer(&self, key: &str) -> Option<String>;
}
