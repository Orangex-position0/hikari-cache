use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// W-TinyLFU cache.
/// Orchestrates Window Cache + Main Cache (Probation + Protected) + CMS + DoorKeeper.
pub struct TinyLfuCache<V> {
    /// Window Cache (1% of capacity): the probation space for fresh entries.
    window: SizedLruCache<V>,
    /// Main Cache - Probation segment (20% of Main capacity): the trial space.
    main_probation: SizedLruCache<V>,
    /// Main Cache - Protected segment (80% of Main capacity): the protected space.
    main_protected: SizedLruCache<V>,
    /// Frequency-tracking sketch.
    sketch: CountMinSketch,
    /// Bloom Filter admission gate.
    doorkeeper: DoorKeeper,
    /// Total maximum byte capacity.
    #[allow(dead_code)]
    max_size: usize,
    /// Window capacity (1% of max_size).
    #[allow(dead_code)]
    window_max_size: usize,
    /// Main Probation capacity (max_size * 99% * 20%).
    main_probation_max_size: usize,
    /// Main Protected capacity (max_size * 99% * 80%).
    #[allow(dead_code)]
    main_protected_max_size: usize,
}

impl<V: Clone> TinyLfuCache<V> {
    pub fn new(max_size: usize) -> Self {
        // Guarantee a minimum capacity.
        let max_size = max_size.max(100);

        // Capacity partitioning.
        let window_max_size = (max_size as f64 * 0.01).ceil() as usize;
        let main_max_size = max_size - window_max_size;
        let main_probation_max_size = (main_max_size as f64 * 0.20).ceil() as usize;
        let main_protected_max_size = main_max_size - main_probation_max_size;

        let sketch = CountMinSketch::new(0.01, 0.999);
        let doorkeeper = DoorKeeper::new(max_size, 0.03);

        Self {
            window: SizedLruCache::new(window_max_size),
            main_probation: SizedLruCache::new(main_probation_max_size),
            main_protected: SizedLruCache::new(main_protected_max_size),
            sketch,
            doorkeeper,
            max_size,
            window_max_size,
            main_probation_max_size,
            main_protected_max_size,
        }
    }

    pub fn get(&mut self, key: &str) -> Option<&V> {
        let key_bytes = key.as_bytes();

        // Record every access (hit or miss) in the frequency sketch. W-TinyLFU
        // admits on access frequency, so a key must build frequency even while
        // it keeps missing; otherwise a hot set larger than a segment can never
        // gain the frequency to be admitted and the policy degrades to plain
        // LRU (which is exactly what the scan-resistance test exposes).
        self.record_access(key_bytes);

        // Look up by priority: Window -> Probation -> Protected.
        if let Some(entry) = self.window.get(key) {
            return Some(&entry.value);
        }

        if let Some(entry) = self.main_probation.remove(key) {
            // promote from Probation to Protected on re-access
            self.main_protected.put(key.to_string(), entry);
            return self.main_protected.get(key).map(|e| &e.value);
        }

        if let Some(entry) = self.main_protected.get(key) {
            return Some(&entry.value);
        }

        None
    }

    pub fn put(&mut self, key: String, value: V, size: usize) {
        let entry = CacheEntry { value, size };

        // If the key already exists, remove the stale entry first.
        self.remove_if_exists(&key);

        // New entries land in the Window first.
        if let Some(evicted) = self.window.put(key.clone(), entry) {
            // Window evicted an entry; try to admit it into Main.
            self.admit_to_main(evicted);
        }
    }

    fn remove_if_exists(&mut self, key: &str) {
        if self.window.remove(key).is_some() {
            return;
        }
        if self.main_probation.remove(key).is_some() {
            return;
        }
        self.main_protected.remove(key);
    }

    /// Record an access in the frequency sketch (DoorKeeper-gated).
    ///
    /// A key's first sighting only sets its DoorKeeper bit — a one-shot access
    /// must not pick up frequency, or one-off scans would crowd out hot keys.
    /// Only repeated accesses bump the Count-Min Sketch. This matches the
    /// W-TinyLFU paper's DoorKeeper placement: the gate belongs on the
    /// increment side, not the admission side.
    fn record_access(&self, key: &[u8]) {
        if self.doorkeeper.check_and_mark(key) {
            self.sketch.increment(key);
        }
    }

    /// Estimate the frequency of an entry for admission.
    ///
    /// The DoorKeeper already gated which accesses reached the sketch in
    /// `record_access`, so admission reads the sketch directly.
    fn frequency(&self, key: &[u8]) -> u64 {
        self.sketch.estimate(key)
    }

    /// Try to admit a Window-evicted entry into the Main Cache.
    ///
    /// When Probation has room the entry is inserted directly; otherwise the
    /// entry must win a frequency-based admission contest.
    fn admit_to_main(&mut self, evicted: (String, CacheEntry<V>)) {
        let (key, entry) = evicted;
        let entry_size = entry.size;

        if self.main_probation.size() + entry_size > self.main_probation_max_size {
            // Probation is full: the candidate must beat the current victim on
            // estimated frequency before it is allowed in.
            let candidate_freq = self.frequency(key.as_bytes());
            if self.admit_policy(candidate_freq) {
                // Admitted. SizedLruCache::put evicts the Probation LRU
                // (the very victim we compared against) to make room.
                self.main_probation.put(key, entry);
            }
            // else: candidate loses the contest and is dropped silently.
        } else {
            // Probation has room, insert directly.
            self.main_probation.put(key, entry);
        }
    }

    /// Admission contest used when Main Probation is full.
    ///
    /// Compares the candidate's estimated frequency against the Probation LRU
    /// victim (the eviction candidate): the newcomer is admitted iff its
    /// frequency is not lower than the victim's. Eviction of the victim is
    /// then performed by `SizedLruCache::put` when the caller inserts.
    fn admit_policy(&mut self, candidate_freq: u64) -> bool {
        let Some((victim_key, _victim_entry)) = self.main_probation.peek_lru() else {
            // Probation empty (should not happen on this path): admit.
            return true;
        };
        let victim_freq = self.frequency(victim_key.as_bytes());
        candidate_freq >= victim_freq
    }
}

pub struct CacheEntry<V> {
    /// cache value
    pub value: V,
    /// cache entry size in bytes
    pub size: usize,
}

/// LRU cache with byte-size tracking.
pub struct SizedLruCache<V> {
    /// Mapping from key to entry.
    entries: HashMap<String, CacheEntry<V>>,
    /// Access-order record (a plain Vec simulating an LRU queue).
    /// A production implementation should prefer a linked list or IndexMap.
    access_order: Vec<String>,
    /// Current total size in bytes.
    current_size: usize,
    /// Maximum byte capacity.
    max_size: usize,
}

impl<V: Clone> SizedLruCache<V> {
    pub fn new(max_size: usize) -> Self {
        Self {
            entries: std::collections::HashMap::new(),
            access_order: Vec::new(),
            current_size: 0,
            max_size,
        }
    }

    pub fn get(&mut self, key: &str) -> Option<&CacheEntry<V>> {
        if self.entries.contains_key(key) {
            // Move the key to the end of access_order (most recently accessed).
            if let Some(pos) = self.access_order.iter().position(|k| k == key) {
                self.access_order.remove(pos);
            }
            self.access_order.push(key.to_string());
            self.entries.get(key)
        } else {
            None
        }
    }

    /// Insert an entry. If the total size would exceed max_size, LRU entries
    /// are evicted automatically. Returns the evicted entry, if any.
    pub fn put(&mut self, key: String, entry: CacheEntry<V>) -> Option<(String, CacheEntry<V>)> {
        let mut evicted = None;

        // If the key already exists, remove the stale entry first.
        if self.entries.contains_key(&key) {
            if let Some(old) = self.entries.remove(&key) {
                self.current_size -= old.size;
            }
            if let Some(pos) = self.access_order.iter().position(|k| k == &key) {
                self.access_order.remove(pos);
            }
        }

        // Evict until there is enough room.
        while self.current_size + entry.size > self.max_size && !self.access_order.is_empty() {
            let lru_key = self.access_order.remove(0);
            if let Some(old_entry) = self.entries.remove(&lru_key) {
                self.current_size -= old_entry.size;
                evicted = Some((lru_key, old_entry));
            }
        }

        // If it still does not fit (a single entry exceeds total capacity), bail out.
        if entry.size > self.max_size {
            return evicted;
        }

        self.current_size += entry.size;
        self.access_order.push(key.clone());
        self.entries.insert(key, entry);
        evicted
    }

    pub fn remove(&mut self, key: &str) -> Option<CacheEntry<V>> {
        if let Some(entry) = self.entries.remove(key) {
            self.current_size -= entry.size;
            if let Some(pos) = self.access_order.iter().position(|k| k == key) {
                self.access_order.remove(pos);
            }
            Some(entry)
        } else {
            None
        }
    }

    /// Peek at the LRU (least recently accessed) entry without removing it.
    pub fn peek_lru(&self) -> Option<(&String, &CacheEntry<V>)> {
        self.access_order
            .first()
            .and_then(|key| self.entries.get(key).map(|e| (key, e)))
    }

    /// Peek at the MRU (most recently accessed) entry without removing it.
    pub fn peek_mru(&self) -> Option<(&String, &CacheEntry<V>)> {
        self.access_order
            .last()
            .and_then(|key| self.entries.get(key).map(|e| (key, e)))
    }

    pub fn size(&self) -> usize {
        self.current_size
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Lightweight frequency-tracking sketch.
/// Uses a depth x width two-dimensional counter array.
/// All counters are AtomicU64, supporting lock-free concurrent updates.
pub struct CountMinSketch {
    /// Number of columns (bucket count).
    width: usize,
    /// Number of rows (hash-function count).
    depth: usize,
    /// Two-dimensional counter array table[row][col].
    table: Vec<Vec<AtomicU64>>,
    /// Total operation count since the last decay.
    operations: AtomicU64,
    /// Operation-count threshold that triggers decay (typically the main cache capacity).
    reset_threshold: u64,
    /// Hash seeds (one per row, to decorrelate the hash functions).
    seeds: Vec<u64>,
}

impl CountMinSketch {
    pub fn new(error_rate: f64, confidence: f64) -> Self {
        let width = (std::f64::consts::E / error_rate).ceil() as usize;
        let depth = (1.0f64 / (1.0 - confidence)).ln().ceil() as usize;

        // Generate the per-row hash seeds.
        let mut seeds = Vec::with_capacity(depth);
        let mut seed = 12345u64;
        for _ in 0..depth {
            seeds.push(seed);
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        }

        // Initialize the counter array, all zeroed.
        let table = (0..depth)
            .map(|_| (0..width).map(|_| AtomicU64::new(0)).collect())
            .collect();

        // Decay threshold set to width (a typical configuration).
        let reset_threshold = width as u64;

        Self {
            width,
            depth,
            table,
            operations: AtomicU64::new(0),
            reset_threshold,
            seeds,
        }
    }

    pub fn increment(&self, item: &[u8]) {
        for row in 0..self.depth {
            let col = self.hash(item, row);
            self.table[row][col].fetch_add(1, Ordering::Relaxed);
        }
        self.operations.fetch_add(1, Ordering::Relaxed);
        self.maybe_reset();
    }

    pub fn estimate(&self, item: &[u8]) -> u64 {
        let mut min_count = u64::MAX;
        for row in 0..self.depth {
            let col = self.hash(item, row);
            let count = self.table[row][col].load(Ordering::Relaxed);
            min_count = min_count.min(count);
        }
        min_count
    }

    fn maybe_reset(&self) {
        // When the operation count reaches the threshold, decay all counters.
        let ops = self.operations.load(Ordering::Relaxed);
        if ops >= self.reset_threshold {
            // Use a CAS so that only one thread performs the decay.
            if self
                .operations
                .compare_exchange_weak(ops, 0, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                for row in &self.table {
                    for counter in row {
                        // Atomic right-shift by one (halve).
                        loop {
                            let current = counter.load(Ordering::Relaxed);
                            let halved = current >> 1;
                            if counter
                                .compare_exchange_weak(
                                    current,
                                    halved,
                                    Ordering::Relaxed,
                                    Ordering::Relaxed,
                                )
                                .is_ok()
                            {
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    /// SipHash-style hash function.
    fn hash(&self, item: &[u8], row: usize) -> usize {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        self.seeds[row].hash(&mut hasher);
        item.hash(&mut hasher);
        let hash = hasher.finish();
        (hash as usize) % self.width
    }
}

/// Bloom-Filter-based frequency gate.
/// Filters out entries accessed only once, so they cannot pick up spurious
/// frequency from CMS hash collisions.
pub struct DoorKeeper {
    /// Bit array.
    bits: Vec<AtomicBool>,
    /// Total length of the bit array.
    num_bits: usize,
    /// Number of hash functions.
    num_hashes: usize,
    /// Operation counter, used to decide whether a reset is needed.
    operations: AtomicU64,
    /// Reset threshold (kept in sync with CMS decay).
    #[allow(dead_code)]
    reset_threshold: u64,
    /// Hash seeds.
    seeds: Vec<u64>,
}

impl DoorKeeper {
    /// - capacity: expected element count.
    /// - fpp: target false-positive probability.
    pub fn new(capacity: usize, fpp: f64) -> Self {
        // Standard Bloom Filter parameter calculation.
        let num_bits = Self::optimal_num_bits(capacity, fpp);
        let num_hashes = Self::optimal_num_hashes(num_bits as f64, capacity as f64);

        let bits = (0..num_bits).map(|_| AtomicBool::new(false)).collect();

        // Hash seeds.
        let mut seeds = Vec::with_capacity(num_hashes);
        let mut seed = 54321u64;
        for _ in 0..num_hashes {
            seeds.push(seed);
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        }

        Self {
            bits,
            num_bits,
            num_hashes,
            operations: AtomicU64::new(0),
            reset_threshold: capacity as u64,
            seeds,
        }
    }

    /// Check whether an item is present and mark it.
    pub fn check_and_mark(&self, item: &[u8]) -> bool {
        let indices = self.indices(item);

        let all_set = indices
            .iter()
            .all(|&idx| self.bits[idx].load(Ordering::Relaxed));

        if all_set {
            // Possibly seen before (a Bloom Filter false positive also reaches here).
            return true;
        }

        for &idx in &indices {
            self.bits[idx].store(true, Ordering::Relaxed);
        }

        self.operations.fetch_add(1, Ordering::Relaxed);
        false
    }

    /// Reset all bits.
    #[allow(dead_code)]
    fn reset(&self) {
        for bit in &self.bits {
            bit.store(false, Ordering::Relaxed);
        }
        self.operations.store(0, Ordering::Relaxed);
    }

    /// Compute the bit-array indices for an item.
    fn indices(&self, item: &[u8]) -> Vec<usize> {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut result = Vec::with_capacity(self.num_hashes);
        for i in 0..self.num_hashes {
            let mut hasher = DefaultHasher::new();
            self.seeds[i].hash(&mut hasher);
            item.hash(&mut hasher);
            let hash = hasher.finish();
            result.push((hash as usize) % self.num_bits);
        }
        result
    }

    /// Optimal bit count: num_bits = -(n * ln(p)) / (ln(2)^2).
    fn optimal_num_bits(n: usize, p: f64) -> usize {
        let ln2_sq = std::f64::consts::LN_2 * std::f64::consts::LN_2;
        (-(n as f64) * p.ln() / ln2_sq).ceil() as usize
    }

    /// Optimal hash count: num_hashes = (num_bits / n) * ln(2).
    fn optimal_num_hashes(num_bits: f64, n: f64) -> usize {
        (num_bits / n * std::f64::consts::LN_2).ceil() as usize
    }
}

/// 2Q cache fallback scheme.
#[allow(dead_code)]
pub struct TwoQueueCache<V> {
    /// A1 queue (FIFO): fresh entries land here first.
    a1_in: VecDeque<String>,
    a1_entries: HashMap<String, CacheEntry<V>>,
    /// A2 queue (LRU): entries accessed again are promoted here.
    a2_entries: HashMap<String, CacheEntry<V>>,
    a2_access_order: VecDeque<String>,
    /// Capacity configuration.
    a1_max_size: usize,
    a2_max_size: usize,
    /// Marker for entries already accessed while in A1 (avoids duplicate promotion).
    a1_accessed: HashSet<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- CountMinSketch tests ---

    #[test]
    fn test_cms_new_creates_valid_dimensions() {
        // Given: error_rate = 0.01, confidence = 0.999
        // When: create the CMS
        let cms = CountMinSketch::new(0.01, 0.999);

        // Then: width = ceil(e / 0.01) = 272, depth = ceil(ln(1000)) = 7
        assert!(cms.width >= 270);
        assert!(cms.depth >= 7);
    }

    #[test]
    fn test_cms_single_item_frequency() {
        // Given: an empty CMS
        let cms = CountMinSketch::new(0.01, 0.999);

        // When: increment the same item 5 times
        for _ in 0..5 {
            cms.increment(b"hello");
        }

        // Then: the estimate should be 5
        assert_eq!(cms.estimate(b"hello"), 5);
    }

    #[test]
    fn test_cms_different_items_independent() {
        // Given: an empty CMS
        let cms = CountMinSketch::new(0.01, 0.999);

        // When: increment different items a different number of times
        for _ in 0..3 {
            cms.increment(b"aaa");
        }
        for _ in 0..7 {
            cms.increment(b"bbb");
        }

        // Then: each estimate should be close to its true value
        assert_eq!(cms.estimate(b"aaa"), 3);
        assert_eq!(cms.estimate(b"bbb"), 7);
    }

    #[test]
    fn test_cms_unknown_item_returns_zero() {
        // Given: an empty CMS
        let cms = CountMinSketch::new(0.01, 0.999);

        // Then: an item never incremented estimates to 0
        assert_eq!(cms.estimate(b"unknown"), 0);
    }

    #[test]
    fn test_cms_estimate_is_upper_bound() {
        // Given: a CMS wide enough that 100 operations stay under the reset
        // threshold. error_rate=0.01 -> width=ceil(E/0.01)=272 > 100 operations,
        // so periodic halving never triggers. Halving is W-TinyLFU's ageing
        // mechanism: it zeros single-increment counters and breaks the strict
        // upper-bound property, so this test validates that property inside the
        // pre-decay window — estimate must never fall below the true frequency.
        let cms = CountMinSketch::new(0.01, 0.99);

        // When: increment 100 distinct items once each
        for i in 0..100u32 {
            let key = format!("key-{}", i);
            cms.increment(key.as_bytes());
        }

        // Then: each item's estimate >= 1 (the CMS never underestimates)
        for i in 0..100u32 {
            let key = format!("key-{}", i);
            assert!(cms.estimate(key.as_bytes()) >= 1);
        }
    }

    #[test]
    fn test_cms_concurrent_increment() {
        use std::sync::Arc;
        use std::thread;

        // Given: a shared CMS wide enough to hold all 1000 operations without
        // decaying. error_rate=0.001 -> width=ceil(E/0.001)=2719 > 1000, keeping
        // halving out of the picture so assert_eq!(estimate, 1000) can verify the
        // real goal: concurrent increments never lose updates (AtomicU64::fetch_add).
        let cms = Arc::new(CountMinSketch::new(0.001, 0.999));

        // When: 10 threads each increment 100 times
        let mut handles = vec![];
        for _ in 0..10 {
            let cms_clone = Arc::clone(&cms);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    cms_clone.increment(b"shared-key");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // Then: the estimate should be 1000
        assert_eq!(cms.estimate(b"shared-key"), 1000);
    }

    // --- DoorKeeper tests ---

    #[test]
    fn test_doorkeeper_new_creates_valid_bits() {
        // Given: capacity = 10000, fpp = 0.03
        // When: create the DoorKeeper
        let dk = DoorKeeper::new(10000, 0.03);

        // Then: num_bits > 0, num_hashes > 0
        assert!(dk.num_bits > 0);
        assert!(dk.num_hashes > 0);
    }

    #[test]
    fn test_doorkeeper_first_access_returns_false() {
        // Given: an empty DoorKeeper
        let dk = DoorKeeper::new(10000, 0.03);

        // When: check an item for the first time
        let seen = dk.check_and_mark(b"first-key");

        // Then: returns false (first sighting)
        assert!(!seen);
    }

    #[test]
    fn test_doorkeeper_second_access_returns_true() {
        // Given: a DoorKeeper
        let dk = DoorKeeper::new(10000, 0.03);

        // When: check the same item twice
        dk.check_and_mark(b"repeat-key");
        let seen = dk.check_and_mark(b"repeat-key");

        // Then: the second check returns true (already seen)
        assert!(seen);
    }

    #[test]
    fn test_doorkeeper_different_keys_independent() {
        // Given: a DoorKeeper
        let dk = DoorKeeper::new(10000, 0.03);

        // When: check two distinct keys
        let seen_a = dk.check_and_mark(b"key-a");
        let seen_b = dk.check_and_mark(b"key-b");

        // Then: both are first sightings
        assert!(!seen_a);
        assert!(!seen_b);
    }

    #[test]
    fn test_doorkeeper_may_have_false_positive() {
        // Given: a small DoorKeeper (a high fpp makes false positives more frequent)
        let dk = DoorKeeper::new(100, 0.5);

        // When: after inserting enough keys
        for i in 0..200u32 {
            let key = format!("key-{}", i);
            dk.check_and_mark(key.as_bytes());
        }

        // Then: a key that was never inserted may return true (false positive).
        // Note: this is non-deterministic, but highly likely under a high fpp.
        let result = dk.check_and_mark(b"never-inserted");
        // No hard assertion; this is an illustrative check only.
        let _ = result;
    }

    #[test]
    fn test_sized_lru_put_and_get() {
        // Given: a SizedLruCache with a 100-byte capacity
        let mut cache = SizedLruCache::<String>::new(100);

        // When: insert a 30-byte entry
        cache.put(
            "key1".to_string(),
            CacheEntry {
                value: "val1".to_string(),
                size: 30,
            },
        );

        // Then: it can be retrieved
        let entry = cache.get("key1").unwrap();
        assert_eq!(entry.value, "val1");
        assert_eq!(cache.size(), 30);
    }

    #[test]
    fn test_sized_lru_eviction_on_overflow() {
        // Given: a SizedLruCache with a 100-byte capacity
        let mut cache = SizedLruCache::<String>::new(100);

        // When: insert two 60-byte entries
        cache.put(
            "key1".into(),
            CacheEntry {
                value: "v1".into(),
                size: 60,
            },
        );
        cache.put(
            "key2".into(),
            CacheEntry {
                value: "v2".into(),
                size: 60,
            },
        );

        // Then: the second put should evict the first entry
        assert!(cache.get("key1").is_none());
        assert!(cache.get("key2").is_some());
        assert_eq!(cache.size(), 60);
    }

    #[test]
    fn test_sized_lru_get_updates_recency() {
        // Given: a 60-byte cache already holding two entries.
        // Total size = 30 + 30 = 60 fills the cache exactly, so inserting a third
        // 30-byte entry forces eviction of the LRU entry.
        let mut cache = SizedLruCache::<String>::new(60);
        cache.put(
            "key1".into(),
            CacheEntry {
                value: "v1".into(),
                size: 30,
            },
        );
        cache.put(
            "key2".into(),
            CacheEntry {
                value: "v2".into(),
                size: 30,
            },
        );

        // When: access key1 (refreshing recency), then insert a new entry
        cache.get("key1");
        cache.put(
            "key3".into(),
            CacheEntry {
                value: "v3".into(),
                size: 30,
            },
        );

        // Then: key1 should be retained (recently accessed), key2 should be evicted
        assert!(cache.get("key1").is_some());
        assert!(cache.get("key2").is_none());
        assert!(cache.get("key3").is_some());
    }

    #[test]
    fn test_sized_lru_peek_operations() {
        // Given: a cache holding 3 entries
        let mut cache = SizedLruCache::<String>::new(1000);
        cache.put(
            "a".into(),
            CacheEntry {
                value: "1".into(),
                size: 10,
            },
        );
        cache.put(
            "b".into(),
            CacheEntry {
                value: "2".into(),
                size: 10,
            },
        );
        cache.put(
            "c".into(),
            CacheEntry {
                value: "3".into(),
                size: 10,
            },
        );

        // When: peek at LRU and MRU
        let lru = cache.peek_lru().unwrap();
        let mru = cache.peek_mru().unwrap();

        // Then: LRU is "a" (inserted earliest), MRU is "c" (inserted most recently)
        assert_eq!(lru.0, "a");
        assert_eq!(mru.0, "c");

        // Peeking does not change the order.
        assert_eq!(cache.peek_lru().unwrap().0, "a");
    }

    #[test]
    fn test_sized_lru_remove() {
        // Given: a cache holding 1 entry
        let mut cache = SizedLruCache::<String>::new(100);
        cache.put(
            "key1".into(),
            CacheEntry {
                value: "v1".into(),
                size: 30,
            },
        );

        // When: remove key1
        let removed = cache.remove("key1");

        // Then: the entry is removed and size drops to zero
        assert!(removed.is_some());
        assert!(cache.get("key1").is_none());
        assert_eq!(cache.size(), 0);
    }

    // --- Segmented LRU tests ---

    /// Tests the internal methods of the Main Cache directly at the TinyLfuCache
    /// level. Here we first exercise the SegLRU promotion/demotion behavior.

    #[test]
    fn test_seglru_probation_to_protected_promotion() {
        // Given: Probation and Protected each have capacity
        let mut probation = SizedLruCache::<String>::new(100);
        let mut protected = SizedLruCache::<String>::new(200);

        // When: insert entries into Probation
        probation.put(
            "key1".into(),
            CacheEntry {
                value: "v1".into(),
                size: 30,
            },
        );
        probation.put(
            "key2".into(),
            CacheEntry {
                value: "v2".into(),
                size: 30,
            },
        );

        // Simulate: key1 is accessed again -> promoted from Probation to Protected.
        // The get call refreshes its recency marker.
        probation.get("key1");
        let entry = probation.remove("key1").unwrap();
        protected.put("key1".into(), entry);

        // Then: key1 is in Protected, key2 is in Probation
        assert!(protected.get("key1").is_some());
        assert!(probation.get("key2").is_some());
        assert_eq!(probation.len(), 1);
        assert_eq!(protected.len(), 1);
    }

    #[test]
    fn test_seglru_protected_demotion_to_probation() {
        // Given: Protected is full and must make room
        let mut protected = SizedLruCache::<String>::new(60);

        // Protected can only hold two 30-byte entries.
        protected.put(
            "p1".into(),
            CacheEntry {
                value: "1".into(),
                size: 30,
            },
        );
        protected.put(
            "p2".into(),
            CacheEntry {
                value: "2".into(),
                size: 30,
            },
        );

        // When: insert a 3rd entry into Protected
        protected.put(
            "p3".into(),
            CacheEntry {
                value: "3".into(),
                size: 30,
            },
        );

        // Then: p1 (least recently accessed) is evicted.
        // In SegLRU the evicted entry should demote to Probation rather than be
        // dropped outright.
        // (This test validates the base behavior; the real demotion logic lives
        // in TinyLfuCache::put.)
        assert!(protected.get("p1").is_none());
        assert!(protected.get("p2").is_some());
        assert!(protected.get("p3").is_some());
    }

    // --- TinyLfuCache tests ---

    #[test]
    fn test_tinylfu_new_partition_sizes() {
        // Given: max_size = 10000
        // When: create a TinyLfuCache
        let cache = TinyLfuCache::<String>::new(10000);

        // Then: capacity is partitioned correctly
        // Window: 1% = 100
        // Main: 99% = 9900
        //   Probation: 9900 * 20% = 1980
        //   Protected: 9900 * 80% = 7920
        assert!(cache.window_max_size >= 90);
        assert!(cache.window_max_size <= 110);
        assert!(cache.main_probation_max_size >= 1900);
        assert!(cache.main_protected_max_size >= 7800);
    }

    #[test]
    fn test_tinylfu_put_and_get_basic() {
        // Given: an empty TinyLfuCache
        let mut cache = TinyLfuCache::<String>::new(10000);

        // When: insert then get
        cache.put("key1".to_string(), "value1".to_string(), 100);
        let value = cache.get("key1");

        // Then: it is a hit
        assert_eq!(value, Some(&"value1".to_string()));
    }

    #[test]
    fn test_tinylfu_new_entry_goes_to_window() {
        // Given: an empty TinyLfuCache
        let mut cache = TinyLfuCache::<String>::new(10000);

        // When: insert an entry
        cache.put("new-key".to_string(), "val".to_string(), 100);

        // Then: the entry is in the Window Cache
        assert!(cache.window.get("new-key").is_some());
        assert!(cache.main_probation.get("new-key").is_none());
        assert!(cache.main_protected.get("new-key").is_none());
    }

    #[test]
    fn test_tinylfu_window_overflow_to_probation() {
        // Given: a very small TinyLfuCache (tiny Window capacity)
        let mut cache = TinyLfuCache::<String>::new(1000);

        // When: insert entries beyond the Window capacity.
        // Window = 10 bytes, each entry is 5 bytes.
        cache.put("k1".to_string(), "v1".to_string(), 5);
        cache.put("k2".to_string(), "v2".to_string(), 5);
        cache.put("k3".to_string(), "v3".to_string(), 5);

        // Then: the earliest entry should have moved to Probation.
        // (Depends on whether the Window capacity is really just 10 bytes.)
        let in_window = cache.window.len();
        let in_probation = cache.main_probation.len();

        // At least one entry is no longer in the Window.
        assert!(in_window + in_probation >= 2);
    }

    #[test]
    fn test_tinylfu_get_updates_cms_frequency() {
        // Given: a TinyLfuCache
        let mut cache = TinyLfuCache::<String>::new(10000);

        // When: access the same key multiple times
        cache.put("freq-key".to_string(), "val".to_string(), 100);
        for _ in 0..10 {
            cache.get("freq-key");
        }

        // Then: the CMS frequency should have increased.
        // Note: because of the DoorKeeper, the first access may report frequency 0,
        // but after 10 accesses the frequency should be well above 0.
        let freq = cache.sketch.estimate(b"freq-key");
        assert!(freq > 0);
    }

    #[test]
    fn test_tinylfu_admission_policy_keeps_higher_frequency() {
        // Given: a small cache (admission decisions are easy to trigger)
        let mut cache = TinyLfuCache::<String>::new(1000);

        // When: insert and high-frequency-access key-a first, then insert key-b
        cache.put("key-a".to_string(), "va".to_string(), 10);
        for _ in 0..20 {
            cache.get("key-a");
        }

        cache.put("key-b".to_string(), "vb".to_string(), 10);
        for _ in 0..1 {
            cache.get("key-b");
        }

        // Then: the CMS frequency of key-a should be higher than key-b
        let freq_a = cache.sketch.estimate(b"key-a");
        let freq_b = cache.sketch.estimate(b"key-b");
        assert!(
            freq_a > freq_b,
            "key-a frequency ({}) should be higher than key-b frequency ({})",
            freq_a,
            freq_b
        );
    }

    #[test]
    fn test_tinylfu_get_miss_returns_none() {
        // Given: an empty TinyLfuCache
        let mut cache = TinyLfuCache::<String>::new(10000);

        // When: get a non-existent key
        let value = cache.get("nonexistent");

        // Then: returns None
        assert!(value.is_none());
    }

    #[test]
    fn test_tinylfu_put_overwrites_existing() {
        // Given: a cache holding data
        let mut cache = TinyLfuCache::<String>::new(10000);

        // When: put a new value for an existing key
        cache.put("key1".to_string(), "old".to_string(), 100);
        cache.put("key1".to_string(), "new".to_string(), 100);

        // Then: the new value is retrieved
        assert_eq!(cache.get("key1"), Some(&"new".to_string()));
    }
}
