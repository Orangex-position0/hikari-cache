use std::sync::RwLock;
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

/// cache statistics
pub struct CacheStats {
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl Default for CacheStats {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheStats {
    pub fn new() -> Self {
        Self {
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    /// Record a cache hit.
    pub fn record_hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a cache miss.
    pub fn record_miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a cache eviction.
    pub fn record_eviction(&self) {
        self.evictions.fetch_add(1, Ordering::Relaxed);
    }

    /// Return the current hit count.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Return the current miss count.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    /// Return the current eviction count.
    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    /// Compute the hit rate (0.0 ~ 1.0); returns 0.0 when there are no accesses.
    pub fn hit_rate(&self) -> f64 {
        let h = self.hits();
        let total = h + self.misses();
        if total == 0 {
            0.0
        } else {
            h as f64 / total as f64
        }
    }
}

struct SlidingWindowCounter {
    /// (timestamp, access delta at that instant)
    records: Vec<(Instant, u64)>,
    window_size: Duration,
}

impl SlidingWindowCounter {
    fn new(window_size: Duration) -> Self {
        Self {
            records: Vec::new(),
            window_size,
        }
    }

    fn increment(&mut self) {
        let now = Instant::now();
        if let Some((last_time, count)) = self.records.last_mut()
            && now.duration_since(*last_time) < Duration::from_millis(1)
        {
            *count += 1;
            return;
        }
        self.records.push((now, 1));
        self.cleanup();
    }

    /// Return the total count within the current window.
    fn count(&mut self) -> u64 {
        self.cleanup();
        self.records.iter().map(|(_, c)| *c).sum()
    }
    /// Drop records that fall outside the sliding window.
    fn cleanup(&mut self) {
        let cutoff = Instant::now() - self.window_size;
        self.records.retain(|(time, _)| *time >= cutoff);
    }
}

pub struct HotKeyTracker {
    /// One sliding-window counter per key.
    ///
    /// HashMap (key, SlidingWindowCounter)
    windows: RwLock<HashMap<String, SlidingWindowCounter>>,
    window_size: Duration,
    /// Hot threshold: a key is hot once its in-window access count exceeds this value.
    hot_threshold: u64,
}

impl HotKeyTracker {
    pub fn new(window_size: Duration, hot_threshold: u64) -> Self {
        Self {
            windows: RwLock::new(HashMap::new()),
            window_size,
            hot_threshold,
        }
    }

    /// Record an access for the given key, updating its sliding-window counter.
    pub fn record_access(&self, key: &str) {
        let mut windows = self.windows.write().unwrap();

        windows
            .entry(key.to_string())
            .or_insert_with(|| SlidingWindowCounter::new(self.window_size))
            .increment();
    }

    /// Return the top-n hottest keys.
    pub fn get_hot_keys(&self, top_n: usize) -> Vec<String> {
        let mut windows = self.windows.write().unwrap();

        let mut counts: Vec<(String, u64)> = windows
            .iter_mut()
            .map(|(key, counter)| (key.clone(), counter.count()))
            .filter(|(_, count)| *count >= self.hot_threshold)
            .collect();

        counts.sort_by_key(|b| std::cmp::Reverse(b.1));

        counts.into_iter().take(top_n).map(|(key, _)| key).collect()
    }

    /// Number of keys currently classified as hot (in-window access count >= threshold).
    /// Cheaper than get_hot_keys: it skips cloning keys and sorting, only counts.
    pub fn hot_keys_count(&self) -> usize {
        let mut windows = self.windows.write().unwrap();
        windows
            .iter_mut()
            .map(|(_, counter)| counter.count())
            .filter(|&c| c >= self.hot_threshold)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn should_record_hit_and_miss() {
        let stats = CacheStats::new();

        // Simulate 3 hits.
        stats.record_hit();
        stats.record_hit();
        stats.record_hit();

        // Simulate 1 miss.
        stats.record_miss();

        assert_eq!(stats.hits(), 3);
        assert_eq!(stats.misses(), 1);
    }

    #[test]
    fn should_record_eviction() {
        let stats = CacheStats::new();

        stats.record_eviction();
        stats.record_eviction();

        assert_eq!(stats.evictions(), 2);
    }

    #[test]
    fn should_calculate_hit_rate() {
        let stats = CacheStats::new();

        // 0 accesses -> hit rate is 0.
        assert_eq!(stats.hit_rate(), 0.0);

        // 3 hits / 1 miss = 75%.
        for _ in 0..3 {
            stats.record_hit();
        }
        stats.record_miss();

        assert!((stats.hit_rate() - 0.75).abs() < 1e-9);
    }

    #[test]
    fn should_be_thread_safe_under_concurrent_access() {
        let stats = Arc::new(CacheStats::new());
        let handles: Vec<_> = (0..10)
            .map(|_| {
                let s = Arc::clone(&stats);
                thread::spawn(move || {
                    for _ in 0..1000 {
                        s.record_hit();
                        s.record_miss();
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        // 10 threads x 1000 iterations = 10000.
        assert_eq!(stats.hits(), 10_000);
        assert_eq!(stats.misses(), 10_000);
    }

    #[test]
    fn sliding_window_should_count_within_window() {
        let window = Duration::from_secs(10);
        let mut counter = SlidingWindowCounter::new(window);

        // Record 5 accesses.
        for _ in 0..5 {
            counter.increment();
        }

        assert_eq!(counter.count(), 5);
    }

    #[test]
    fn sliding_window_should_expire_old_records() {
        let window = Duration::from_millis(100);
        let mut counter = SlidingWindowCounter::new(window);

        counter.increment();
        assert_eq!(counter.count(), 1);

        // Wait for the window to expire.
        std::thread::sleep(Duration::from_millis(150));

        // Expired records are cleaned up, so the count drops to 0.
        assert_eq!(counter.count(), 0);
    }

    #[test]
    fn sliding_window_should_partially_expire() {
        let window = Duration::from_millis(100);
        let mut counter = SlidingWindowCounter::new(window);

        // First access.
        counter.increment();

        std::thread::sleep(Duration::from_millis(150));

        // Second access (within the window).
        counter.increment();

        // The first access has expired; only the second one counts.
        assert_eq!(counter.count(), 1);
    }

    #[test]
    fn hot_key_tracker_should_identify_hot_keys() {
        let tracker = HotKeyTracker::new(
            Duration::from_secs(10),
            // hot_threshold: a key is hot once its in-window access count exceeds 5
            5,
        );

        // "user:1001" is accessed 10 times -> hot.
        for _ in 0..10 {
            tracker.record_access("user:1001");
        }
        // "user:1002" is accessed 3 times -> not hot.
        for _ in 0..3 {
            tracker.record_access("user:1002");
        }

        let hot_keys = tracker.get_hot_keys(10);
        assert!(hot_keys.contains(&"user:1001".to_string()));
        assert!(!hot_keys.contains(&"user:1002".to_string()));
    }

    #[test]
    fn get_hot_keys_should_return_top_n_by_frequency() {
        let tracker = HotKeyTracker::new(Duration::from_secs(10), 2);

        // Sorted by frequency: A(8) > B(5) > C(3) > D(1).
        for _ in 0..8 {
            tracker.record_access("key:A");
        }
        for _ in 0..5 {
            tracker.record_access("key:B");
        }
        for _ in 0..3 {
            tracker.record_access("key:C");
        }
        tracker.record_access("key:D");

        let top_2 = tracker.get_hot_keys(2);
        assert_eq!(top_2[0], "key:A");
        assert_eq!(top_2[1], "key:B");
        assert_eq!(top_2.len(), 2);
    }

    #[test]
    fn hot_key_tracker_should_count_hot_keys() {
        let tracker = HotKeyTracker::new(Duration::from_secs(10), 5);

        // "hot" exceeds the threshold (5) and counts as a hot key
        for _ in 0..6 {
            tracker.record_access("hot");
        }
        // "warm" stays below the threshold and must not be counted
        for _ in 0..4 {
            tracker.record_access("warm");
        }

        assert_eq!(tracker.hot_keys_count(), 1);
    }

    #[test]
    fn hot_key_tracker_should_decay_after_window_expires() {
        let tracker = HotKeyTracker::new(Duration::from_millis(100), 3);

        tracker.record_access("temp:key");

        std::thread::sleep(Duration::from_millis(150));

        // After the window expires, "temp:key" is no longer hot.
        let hot_keys = tracker.get_hot_keys(10);
        assert!(!hot_keys.contains(&"temp:key".to_string()));
    }

    #[test]
    fn hot_key_tracker_should_be_concurrent_safe() {
        let tracker = Arc::new(HotKeyTracker::new(Duration::from_secs(10), 50));

        let handles: Vec<_> = (0..4)
            .map(|i| {
                let t = Arc::clone(&tracker);
                thread::spawn(move || {
                    let key = format!("key:{}", i);
                    for _ in 0..100 {
                        t.record_access(&key);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let hot_keys = tracker.get_hot_keys(10);
        // 4 keys x 100 accesses each, all exceeding the threshold of 50.
        assert_eq!(hot_keys.len(), 4);
    }
}
