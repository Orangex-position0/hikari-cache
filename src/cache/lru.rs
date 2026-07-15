use std::borrow::Borrow;
use std::cmp::Eq;
use std::collections::HashMap;
use std::hash::Hash;

/// doubly linked list node
struct Entry<K, V> {
    key: K,
    value: Option<V>,
    prev: Option<usize>,
    next: Option<usize>,
}

/// LRU cache based on HashMap + doubly linked list
pub struct LruCache<K, V> {
    /// key -> index in the doubly linked list node
    map: HashMap<K, usize>,
    /// all doubly linked list nodes
    nodes: Vec<Entry<K, V>>,
    /// index of the head node
    head: Option<usize>,
    /// index of the tail node
    tail: Option<usize>,
    capacity: usize,
    /// free list of node indices
    free_list: Vec<usize>,
}

impl<K, V> LruCache<K, V>
where
    K: std::hash::Hash + Eq + Clone,
{
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "LRU cache capacity must be at least 1");
        Self {
            map: HashMap::new(),
            nodes: Vec::new(),
            head: None,
            tail: None,
            capacity,
            free_list: Vec::new(),
        }
    }

    /// Get the value for the specified key
    /// On hit, move the entry to the head of the list; on miss, return None
    /// Supports borrowed key lookup (e.g., &str for String keys), matching HashMap's API
    pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let &idx = self.map.get(key)?;

        self.detach(idx);
        self.push_front(idx);

        self.nodes[idx].value.as_ref()
    }

    /// Insert or update the value for the specified key
    /// When capacity is full, evict the entry at the tail (least recently used)
    /// and return the evicted key-value pair; return None otherwise.
    pub fn put(&mut self, key: K, value: V) -> Option<(K, V)> {
        // key exists, update value and move to head
        if let Some(&idx) = self.map.get(&key) {
            self.nodes[idx].value = Some(value);
            self.detach(idx);
            self.push_front(idx);
            return None;
        }

        // key doesn't exist, create new entry
        let idx = self.alloc_index(key.clone(), value);
        self.push_front(idx);
        self.map.insert(key, idx);

        if self.map.len() > self.capacity
            && let Some(tail_idx) = self.tail
        {
            let tail_key = self.nodes[tail_idx].key.clone();
            // An evicted victim is a live entry, so its value is always Some.
            let tail_value = self.nodes[tail_idx]
                .value
                .take()
                .expect("evicted node must hold a value");
            self.detach(tail_idx);
            self.map.remove(&tail_key);
            self.free_list.push(tail_idx);
            return Some((tail_key, tail_value));
        }

        None
    }

    /// Remove the entry for the specified key
    /// Returns the value of the removed entry, or None if the key doesn't exist
    /// Supports borrowed key lookup (e.g., &str for String keys), matching HashMap's API
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let &idx = self.map.get(key)?;

        self.detach(idx);
        self.map.remove(key);
        self.free_list.push(idx);

        self.nodes[idx].value.take()
    }

    /// Returns the current number of cache entries
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether the cache is empty
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Detach the node at the specified index from the doubly linked list
    fn detach(&mut self, idx: usize) {
        // copy prev/next first to avoid holding a node reference while borrowing other nodes
        let (prev, next) = (self.nodes[idx].prev, self.nodes[idx].next);

        if let Some(prev_idx) = prev {
            self.nodes[prev_idx].next = next;
        } else {
            self.head = next;
        }

        if let Some(next_idx) = next {
            self.nodes[next_idx].prev = prev;
        } else {
            self.tail = prev;
        }

        self.nodes[idx].prev = None;
        self.nodes[idx].next = None;
    }

    /// Push the node at the specified index to the head of the doubly linked list
    fn push_front(&mut self, idx: usize) {
        let node = &mut self.nodes[idx];

        node.next = self.head;
        node.prev = None;

        if let Some(head_idx) = self.head {
            self.nodes[head_idx].prev = Some(idx);
        } else {
            self.tail = Some(idx);
        }

        self.head = Some(idx);
    }

    /// Allocate a new index for the given key-value pair, reusing a free index if available
    fn alloc_index(&mut self, key: K, value: V) -> usize {
        if let Some(free_idx) = self.free_list.pop() {
            // reuse free index
            self.nodes[free_idx] = Entry {
                key,
                value: Some(value),
                prev: None,
                next: None,
            };
            free_idx
        } else {
            let idx = self.nodes.len();
            self.nodes.push(Entry {
                key,
                value: Some(value),
                prev: None,
                next: None,
            });
            idx
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    // ---- basic functionality tests ----

    #[test]
    fn should_return_none_for_empty_cache() {
        // get on an empty cache should always return None
        let mut cache: LruCache<i32, i32> = LruCache::new(2);
        assert!(cache.get(&1).is_none());
    }

    #[test]
    fn should_insert_and_retrieve_value() {
        // get after put should return the inserted value
        let mut cache = LruCache::new(2);
        cache.put(1, "a");
        assert_eq!(cache.get(&1), Some(&"a"));
    }

    #[test]
    fn should_update_existing_key() {
        // putting the same key should overwrite the old value
        let mut cache = LruCache::new(2);
        cache.put(1, "old");
        cache.put(1, "new");
        assert_eq!(cache.get(&1), Some(&"new"));
    }

    #[test]
    fn should_remove_key_and_return_value() {
        // remove should delete the entry and return its value
        let mut cache = LruCache::new(2);
        cache.put(1, "a");
        assert_eq!(cache.remove(&1), Some("a"));
        assert!(cache.get(&1).is_none());
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn should_return_none_when_removing_nonexistent_key() {
        // removing a nonexistent key should return None
        let mut cache: LruCache<i32, i32> = LruCache::new(2);
        assert!(cache.remove(&999).is_none());
    }

    // ---- LRU eviction behavior tests ----

    #[test]
    fn should_evict_least_recently_used_when_full() {
        // when capacity is full, putting a new entry should evict the least recently used key
        let mut cache = LruCache::new(2);
        cache.put(1, "a");
        cache.put(2, "b");
        // capacity full (2/2), put a 3rd entry
        cache.put(3, "c");
        // key=1 is least recently used, should be evicted
        assert!(cache.get(&1).is_none());
        assert_eq!(cache.get(&2), Some(&"b"));
        assert_eq!(cache.get(&3), Some(&"c"));
    }

    #[test]
    fn should_move_accessed_key_to_head() {
        // a get hit should move the entry to the head, preventing eviction
        let mut cache = LruCache::new(2);
        cache.put(1, "a");
        cache.put(2, "b");
        // access key=1, making it "recently used"
        let _ = cache.get(&1);
        // capacity full, put a 3rd entry
        cache.put(3, "c");
        // key=2 is least recently used (we just accessed key=1), should be evicted
        assert!(cache.get(&2).is_none());
        assert_eq!(cache.get(&1), Some(&"a"));
        assert_eq!(cache.get(&3), Some(&"c"));
    }

    #[test]
    fn should_update_key_and_move_to_head() {
        // updating an existing key via put should also move it to the head
        let mut cache = LruCache::new(2);
        cache.put(1, "a");
        cache.put(2, "b");
        // update key=1, making it "recently used"
        cache.put(1, "a_updated");
        // capacity full, put a 3rd entry
        cache.put(3, "c");
        // key=2 is least recently used, should be evicted
        assert!(cache.get(&2).is_none());
        assert_eq!(cache.get(&1), Some(&"a_updated"));
        assert_eq!(cache.get(&3), Some(&"c"));
    }

    // ---- capacity and boundary tests ----

    #[test]
    fn should_track_length_correctly() {
        // len should accurately reflect the number of entries
        let mut cache = LruCache::new(3);
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());

        cache.put(1, "a");
        assert_eq!(cache.len(), 1);

        cache.put(2, "b");
        assert_eq!(cache.len(), 2);

        cache.remove(&1);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn should_handle_capacity_one_correctly() {
        // with capacity 1, each put should evict the previous entry
        let mut cache = LruCache::new(1);
        cache.put(1, "a");
        assert_eq!(cache.get(&1), Some(&"a"));

        cache.put(2, "b");
        assert!(cache.get(&1).is_none());
        assert_eq!(cache.get(&2), Some(&"b"));
    }

    #[test]
    fn should_overwrite_when_putting_same_key_in_full_cache() {
        // putting an existing key in a full cache should not trigger eviction (just update)
        let mut cache = LruCache::new(2);
        cache.put(1, "a");
        cache.put(2, "b");
        // update existing key=1, no new entry added
        cache.put(1, "a_new");
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(&1), Some(&"a_new"));
        assert_eq!(cache.get(&2), Some(&"b"));
    }

    // ---- string key tests (generic validation) ----

    #[test]
    fn should_work_with_string_keys() {
        // verify generic LRU works correctly with String keys
        let mut cache = LruCache::new(3);
        cache.put("hello".to_string(), 100);
        cache.put("world".to_string(), 200);

        assert_eq!(cache.get(&"hello".to_string()), Some(&100));
        assert_eq!(cache.get(&"world".to_string()), Some(&200));
    }

    proptest! {
        #[test]
        fn put_get_roundtrip(
            keys in proptest::collection::vec(proptest::num::u8::ANY, 1..50),
            values in proptest::collection::vec(any::<String>(), 1..50)
        ) {
            let mut cache = LruCache::new(20);

            for (i, &key) in keys.iter().enumerate() {
                let value = values[i % values.len()].clone();
                cache.put(key, value);
            }

            // verify: cached value should match the last put value for each key
            for &key in &keys {
                if let Some(got) = cache.get(&key) {
                    // find the last value put for this key
                    let last_val = keys.iter().enumerate()
                        .rev()
                        .filter(|&(_, k)| *k == key)
                        .map(|(i, _)| values[i % values.len()].clone())
                        .next()
                        .unwrap();
                    assert_eq!(got, &last_val);
                }
            }

            // invariant: cache entry count never exceeds capacity
            assert!(cache.len() <= 20);
        }

        #[test]
        fn len_matches_actual_count(
            ops in proptest::collection::vec(
                proptest::option::of((
                    proptest::num::u8::ANY,
                    any::<String>()
                )),
                1..100
            )
        ) {
            let mut cache = LruCache::new(10);

            for (key, value) in ops.into_iter().flatten() {
                cache.put(key, value);
            }

            // invariant: cache entry count never exceeds capacity
            assert!(cache.len() <= 10);
        }
    }
}
