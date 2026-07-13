use std::collections::HashMap;

use crate::consistent_hash::ConsistentHash;
use crate::peer::PeerPicker;

/// HTTP-based consistent-hash peer picker.
pub struct HttpPeerPicker {
    hash: ConsistentHash,
    /// Mapping of peers.
    ///
    /// - key: peer name
    /// - value: peer URL
    peers: HashMap<String, String>,
    /// Address of the current peer.
    self_addr: String,
}

impl HttpPeerPicker {
    /// Creates a new HttpPeerPicker.
    ///
    /// - `self_addr`: address of this node, in "ip:port" form.
    /// - `replicas`: number of virtual nodes per real node.
    pub fn new(self_addr: String, replicas: usize) -> Self {
        Self {
            hash: ConsistentHash::new(replicas),
            peers: HashMap::new(),
            self_addr,
        }
    }

    /// Adds a peer node.
    ///
    /// - `addr`: node address (in "ip:port" form).
    /// - `base_url`: HTTP base URL of the node (in "http://ip:port" form).
    pub fn add_peer(&mut self, addr: &str, base_url: &str) {
        self.peers.insert(addr.to_string(), base_url.to_string());
        self.hash.add(addr);
    }
}

impl PeerPicker for HttpPeerPicker {
    fn pick_peer(&self, key: &str) -> Option<String> {
        let addr = self.hash.get(key)?;

        if addr == self.self_addr {
            return None;
        }

        self.peers.get(addr).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_pick_peer_based_on_consistent_hash() {
        // Given: a picker with 3 peers.
        let mut picker = HttpPeerPicker::new("10.0.0.1:8000".into(), 50);
        picker.add_peer("10.0.0.1:8000", "http://10.0.0.1:8000");
        picker.add_peer("10.0.0.2:8000", "http://10.0.0.2:8000");
        picker.add_peer("10.0.0.3:8000", "http://10.0.0.3:8000");

        // When: look up a key.
        let peer_url = picker.pick_peer("my-key");

        // Then: should return one of the peer URLs.
        assert!(peer_url.is_some());
        let url = peer_url.unwrap();
        assert!(
            url.starts_with("http://"),
            "URL should start with http://, got: {}",
            url
        );
    }

    #[test]
    fn should_return_none_when_key_belongs_to_self() {
        // Given: a picker with only this node.
        let mut picker = HttpPeerPicker::new("10.0.0.1:8000".into(), 50);
        picker.add_peer("10.0.0.1:8000", "http://10.0.0.1:8000");

        // When: look up any key (the only node is self).
        let peer_url = picker.pick_peer("any-key");

        // Then: should return None (key is local, no forwarding).
        assert!(peer_url.is_none());
    }

    #[test]
    fn should_return_consistent_peer_for_same_key() {
        // Given
        let mut picker = HttpPeerPicker::new("10.0.0.1:8000".into(), 50);
        picker.add_peer("10.0.0.1:8000", "http://10.0.0.1:8000");
        picker.add_peer("10.0.0.2:8000", "http://10.0.0.2:8000");

        // When: look up the same key multiple times.
        let url1 = picker.pick_peer("stable-key");
        let url2 = picker.pick_peer("stable-key");

        // Then: the result should be consistent.
        assert_eq!(url1, url2);
    }
}
