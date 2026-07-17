//! Hit-rate comparison between LRU and W-TinyLFU under a Zipf access pattern.
//!
//! Criterion measures wall-clock time, not hit rates, so it cannot assert
//! "W-TinyLFU beats LRU on hit rate" — that proof lives here. Both caches are
//! driven by the SAME fixed-seed Zipf key sequence, and we assert the
//! frequency-aware policy retains a strictly higher hit rate.

use hikari_cache::cache::lru::LruCache;
use hikari_cache::cache::tiny_lfu::TinyLfuCache;
use rand::SeedableRng;
use rand::distributions::Distribution;
use rand::rngs::StdRng;
use rand_distr::Zipf;

/// Number of distinct keys in the workload.
const DISTINCT_KEYS: usize = 1_000;
/// Total access operations in the workload.
const ACCESS_COUNT: usize = 100_000;
/// How many entries each cache may hold (10% of the keyspace).
const CACHE_ENTRIES: usize = 100;
/// Per-entry byte size used by the size-based TinyLfuCache.
///
/// With `CACHE_ENTRIES * ENTRY_SIZE` total bytes, W-TinyLFU ends up holding
/// the same entry count as the entry-based `LruCache::new(CACHE_ENTRIES)`,
/// so the comparison is on equal footing (same footprint, different policy).
const ENTRY_SIZE: usize = 100;
/// Zipf skew: higher = hotter hot-keys. 1.5 is a typical access-skew value.
const ZIPF_EXPONENT: f64 = 1.5;
/// Fixed seed keeps the workload reproducible across runs and machines.
const SEED: u64 = 42;

/// Build a fixed, reproducible Zipf-distributed key sequence.
///
/// `Zipf::new(n, s)` yields values in `1..=n` (1-indexed), so the produced
/// keys span exactly `distinct` unique values.
fn zipf_keys(count: usize, distinct: usize, exponent: f64, seed: u64) -> Vec<String> {
    let mut rng = StdRng::seed_from_u64(seed);
    let zipf = Zipf::new(distinct as u64, exponent).expect("Zipf parameters must be valid");
    (0..count)
        .map(|_| format!("key-{}", zipf.sample(&mut rng)))
        .collect()
}

/// Run `keys` through an entry-based LRU and return its hit rate.
fn lru_hit_rate(keys: &[String], capacity: usize) -> f64 {
    let mut cache: LruCache<String, String> = LruCache::new(capacity);
    let mut hits = 0usize;
    for key in keys {
        if cache.get(key).is_some() {
            hits += 1;
        } else {
            cache.put(key.clone(), String::from("value"));
        }
    }
    hits as f64 / keys.len() as f64
}

/// Run `keys` through a size-based W-TinyLFU and return its hit rate.
///
/// `capacity_bytes = entries * entry_size` aligns the entry count with the
/// LRU baseline.
fn tinylfu_hit_rate(keys: &[String], entries: usize, entry_size: usize) -> f64 {
    let mut cache = TinyLfuCache::<String>::new(entries * entry_size);
    let mut hits = 0usize;
    for key in keys {
        if cache.get(key).is_some() {
            hits += 1;
        } else {
            cache.put(key.clone(), String::from("value"), entry_size);
        }
    }
    hits as f64 / keys.len() as f64
}

#[test]
fn should_keep_higher_hit_rate_than_lru_under_zipf() {
    let keys = zipf_keys(ACCESS_COUNT, DISTINCT_KEYS, ZIPF_EXPONENT, SEED);

    let lru_rate = lru_hit_rate(&keys, CACHE_ENTRIES);
    let tinylfu_rate = tinylfu_hit_rate(&keys, CACHE_ENTRIES, ENTRY_SIZE);

    // Visible via `cargo test -- --nocapture` for human inspection.
    eprintln!("LRU hit rate:       {:.4}", lru_rate);
    eprintln!("W-TinyLFU hit rate: {:.4}", tinylfu_rate);
    eprintln!("Delta:              {:+.4}", tinylfu_rate - lru_rate);

    // Sanity: both caches must actually be serving traffic, not a no-op.
    assert!(lru_rate > 0.0, "LRU should score some hits under Zipf skew");
    assert!(
        tinylfu_rate > 0.0,
        "W-TinyLFU should score some hits under Zipf skew"
    );

    // The Phase 5 learning goal: frequency awareness beats recency-only under skew.
    assert!(
        tinylfu_rate > lru_rate,
        "expected W-TinyLFU to beat LRU under Zipf, got tinylfu={} lru={}",
        tinylfu_rate,
        lru_rate
    );
}
