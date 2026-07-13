use std::collections::BTreeMap;

use md5::{Digest, Md5};

pub struct ConsistentHash {
    /// hash ring
    ///
    /// - key: hash value
    /// - value: replica key
    ring: BTreeMap<u128, String>,
    /// Number of replicas for each key
    replicas: usize,
}

impl ConsistentHash {
    /// Creates a new empty hash ring.
    ///
    /// - `replicas`: number of virtual nodes per real node.
    pub fn new(replicas: usize) -> Self {
        Self {
            ring: BTreeMap::new(),
            replicas,
        }
    }

    /// Hashes the input and returns a u128 value.
    fn hash_key(&self, key: &str) -> u128 {
        let mut hasher = Md5::new();
        hasher.update(key.as_bytes());
        let result = hasher.finalize();
        u128::from_le_bytes(result.into())
    }

    /// Adds a real node and its virtual nodes to the hash ring.
    pub fn add(&mut self, addr: &str) {
        for i in 0..self.replicas {
            let vnode_key = format!("{}:{}", addr, i);
            let hash = self.hash_key(&vnode_key);
            self.ring.insert(hash, addr.to_string());
        }
    }

    /// Looks up the real node address that owns the given key.
    ///
    /// Searches clockwise around the ring for the first node; if none is found, wraps around to the first node.
    pub fn get(&self, key: &str) -> Option<&str> {
        if self.ring.is_empty() {
            return None;
        }

        let hash = self.hash_key(key);

        if let Some((_, addr)) = self.ring.range(hash..).next() {
            return Some(addr.as_str());
        }

        self.ring.iter().next().map(|(_, addr)| addr.as_str())
    }

    /// Removes a real node and all its virtual nodes.
    pub fn remove(&mut self, addr: &str) {
        self.ring.retain(|_, v| v != addr);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn should_return_correct_node_for_given_key() {
        // Given: a hash ring with 3 nodes.
        let mut ch = ConsistentHash::new(50);
        ch.add("10.0.0.1:8000");
        ch.add("10.0.0.2:8000");
        ch.add("10.0.0.3:8000");

        // When: query a key.
        let peer = ch.get("my-key");

        // Then: should return one of the node addresses.
        assert!(peer.is_some());
        let peer = peer.unwrap();
        // The result must be one of the three nodes.
        assert!(
            ["10.0.0.1:8000", "10.0.0.2:8000", "10.0.0.3:8000"].contains(&peer),
            "expected a registered node address, got: {}",
            peer
        );
    }

    #[test]
    fn should_return_none_when_ring_is_empty() {
        // Given: an empty hash ring.
        let ch = ConsistentHash::new(50);

        // When: query any key.
        let peer = ch.get("any-key");

        // Then: should return None.
        assert!(peer.is_none());
    }

    #[test]
    fn should_return_same_node_for_same_key() {
        // Given: a hash ring with 2 nodes.
        let mut ch = ConsistentHash::new(50);
        ch.add("10.0.0.1:8000");
        ch.add("10.0.0.2:8000");

        // When: query the same key multiple times.
        let peer1 = ch.get("stable-key");
        let peer2 = ch.get("stable-key");

        // Then: the result should be consistent.
        assert_eq!(peer1, peer2);
    }

    #[test]
    fn should_remove_node_from_ring() {
        // Given: a hash ring with 2 nodes.
        let mut ch = ConsistentHash::new(50);
        ch.add("10.0.0.1:8000");
        ch.add("10.0.0.2:8000");

        // When: remove a node.
        ch.remove("10.0.0.1:8000");

        // Then: all keys should map only to the remaining node.
        // Insert many keys to verify.
        for i in 0..1000 {
            let key = format!("key-{}", i);
            let peer = ch.get(&key).unwrap();
            assert_eq!(
                peer, "10.0.0.2:8000",
                "after removal, key {} should map to the remaining node, got: {}",
                key, peer
            );
        }
    }

    #[test]
    fn should_not_affect_other_nodes_when_removing() {
        // Given: a hash ring with 3 nodes.
        let mut ch = ConsistentHash::new(50);
        ch.add("10.0.0.1:8000");
        ch.add("10.0.0.2:8000");
        ch.add("10.0.0.3:8000");

        // Record the mapping of some keys before removal.
        let before: Vec<_> = (0..100)
            .map(|i| {
                let key = format!("key-{}", i);
                (key.clone(), ch.get(&key).unwrap().to_string())
            })
            .collect();

        // When: remove a node.
        ch.remove("10.0.0.3:8000");

        // Then: unaffected keys should keep their mapping.
        // (Only keys previously mapped to 10.0.0.3:8000 will change.)
        for (key, old_peer) in &before {
            if old_peer != "10.0.0.3:8000" {
                assert_eq!(
                    ch.get(key).unwrap(),
                    *old_peer,
                    "mapping for key {} (not on the removed node) should not change",
                    key
                );
            }
        }
    }

    #[test]
    fn should_distribute_keys_evenly() {
        // Given: 3 nodes, 50 virtual nodes each.
        let mut ch = ConsistentHash::new(50);
        ch.add("10.0.0.1:8000");
        ch.add("10.0.0.2:8000");
        ch.add("10.0.0.3:8000");

        let total_keys = 10_000;
        let expected_per_node = total_keys / 3;
        let tolerance = 0.2; // allow 20% deviation.

        let mut counts: HashMap<&str, usize> = HashMap::new();

        // When: distribute many keys at random.
        for i in 0..total_keys {
            let key = format!("key-{}", i);
            let peer = ch.get(&key).unwrap();
            *counts.entry(peer).or_insert(0) += 1;
        }

        // Then: each node's key count should fall within the expected range.
        for (peer, count) in &counts {
            let deviation =
                (*count as f64 - expected_per_node as f64).abs() / expected_per_node as f64;
            assert!(
                deviation <= tolerance,
                "node {} has {} keys, deviation {:.1}% exceeds threshold {}%",
                peer,
                count,
                deviation * 100.0,
                tolerance * 100.0
            );
        }
        // All nodes should have keys assigned.
        assert_eq!(counts.len(), 3);
    }

    /// proptest: for any key string, get must return a registered node.
    #[proptest::property_test]
    fn proptest_get_always_returns_registered_node(key: String) {
        let mut ch = ConsistentHash::new(50);
        ch.add("A");
        ch.add("B");

        if let Some(peer) = ch.get(&key) {
            assert!(peer == "A" || peer == "B");
        }
    }

    #[test]
    fn should_minimize_key_remapping_on_node_removal() {
        // Given: 3 nodes.
        let mut ch = ConsistentHash::new(50);
        ch.add("A");
        ch.add("B");
        ch.add("C");

        // Record each key's owner before removal.
        let keys: Vec<String> = (0..10_000).map(|i| format!("key-{}", i)).collect();
        let before: Vec<Option<String>> =
            keys.iter().map(|k| ch.get(k).map(String::from)).collect();

        // When: remove node C.
        ch.remove("C");

        // Then: only about 1/3 of keys should be remapped.
        let mut remapped = 0;
        for (i, old_peer) in before.iter().enumerate() {
            let new_peer = ch.get(&keys[i]).map(String::from);
            if old_peer != &new_peer {
                remapped += 1;
            }
        }

        let ratio = remapped as f64 / keys.len() as f64;
        let expected = 1.0 / 3.0;
        let tolerance = 0.1; // allow 10% error.

        assert!(
            (ratio - expected).abs() < tolerance,
            "expected about {:.1}% of keys remapped, got {:.1}%",
            expected * 100.0,
            ratio * 100.0
        );
    }

    #[test]
    fn should_minimize_key_remapping_on_node_addition() {
        // Given: 2 nodes.
        let mut ch = ConsistentHash::new(50);
        ch.add("A");
        ch.add("B");

        let keys: Vec<String> = (0..10_000).map(|i| format!("key-{}", i)).collect();
        let before: Vec<Option<String>> =
            keys.iter().map(|k| ch.get(k).map(String::from)).collect();

        // When: add node C.
        ch.add("C");

        // Then: only about 1/3 of keys should be remapped (moved from A or B to C).
        let mut remapped = 0;
        for (i, old_peer) in before.iter().enumerate() {
            let new_peer = ch.get(&keys[i]).map(String::from);
            if old_peer != &new_peer {
                remapped += 1;
            }
        }

        let ratio = remapped as f64 / keys.len() as f64;
        let expected = 1.0 / 3.0;

        assert!(
            (ratio - expected).abs() < 0.15,
            "expected about {:.1}% of keys remapped, got {:.1}%",
            expected * 100.0,
            ratio * 100.0
        );
    }
}
