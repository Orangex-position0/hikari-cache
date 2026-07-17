//! Criterion micro-benchmarks: per-operation latency of LRU vs W-TinyLFU.
//!
//! These measure the cost of a single `get` (hit) and a single `put` on a
//! pre-warmed cache. They do NOT measure hit rate — that is proven by the
//! `cache_hit_rate` integration test. W-TinyLFU pays a frequency-tracking
//! tax (Count-Min Sketch + DoorKeeper) on every access, so per-op latency is
//! expected to be higher than the O(1) LRU; this benchmark quantifies that
//! tradeoff.
//!
//! Run with: `cargo bench` (writes HTML reports under target/criterion/).

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use hikari_cache::cache::lru::LruCache;
use hikari_cache::cache::tiny_lfu::TinyLfuCache;

/// Entries pre-loaded into each cache before timing.
const WARMUP_ENTRIES: usize = 1_000;
/// Per-entry byte size for the size-based TinyLfuCache.
const ENTRY_SIZE: usize = 100;

/// Build an entry-based LRU pre-loaded with `WARMUP_ENTRIES` keys.
fn warmed_lru() -> LruCache<String, String> {
    let mut cache = LruCache::new(WARMUP_ENTRIES);
    for i in 0..WARMUP_ENTRIES {
        cache.put(format!("key-{}", i), String::from("value"));
    }
    cache
}

/// Build a size-based W-TinyLFU pre-loaded with `WARMUP_ENTRIES` keys.
fn warmed_tinylfu() -> TinyLfuCache<String> {
    let mut cache = TinyLfuCache::new(WARMUP_ENTRIES * ENTRY_SIZE);
    for i in 0..WARMUP_ENTRIES {
        cache.put(format!("key-{}", i), String::from("value"), ENTRY_SIZE);
    }
    cache
}

/// Measure single `get` (hit) latency on a warmed cache.
///
/// Both lookups hit the same hot key, so the difference isolates the
/// per-access bookkeeping cost (LRU: O(1) list splice; W-TinyLFU: CMS
/// increment across `depth` rows).
fn bench_get_hit(c: &mut Criterion) {
    let key = String::from("key-42");

    let mut group = c.benchmark_group("get_hit");

    group.bench_function("lru", |b| {
        let mut cache = warmed_lru();
        b.iter(|| black_box(cache.get(black_box(&key)).is_some()));
    });

    group.bench_function("w_tinylfu", |b| {
        let mut cache = warmed_tinylfu();
        b.iter(|| black_box(cache.get(black_box(&key)).is_some()));
    });

    group.finish();
}

/// Measure single `put` latency on a full cache (exercises eviction).
///
/// Each iteration inserts a fresh key beyond the warmed set, so every put
/// triggers eviction/admission. Key and value cloning is unavoidable since
/// both caches take owned inputs; it is identical across both arms, so the
/// relative comparison stays fair.
fn bench_put_full(c: &mut Criterion) {
    let value = String::from("value");
    // Fresh keys past the warmed range, cycled to bound allocation.
    let fresh_keys: Vec<String> = (WARMUP_ENTRIES..2 * WARMUP_ENTRIES)
        .map(|i| format!("key-{}", i))
        .collect();

    let mut group = c.benchmark_group("put_full");

    group.bench_function("lru", |b| {
        let mut cache = warmed_lru();
        let mut idx = 0usize;
        b.iter(|| {
            let key = &fresh_keys[idx];
            idx = (idx + 1) % fresh_keys.len();
            cache.put(key.clone(), value.clone());
        });
    });

    group.bench_function("w_tinylfu", |b| {
        let mut cache = warmed_tinylfu();
        let mut idx = 0usize;
        b.iter(|| {
            let key = &fresh_keys[idx];
            idx = (idx + 1) % fresh_keys.len();
            cache.put(key.clone(), value.clone(), ENTRY_SIZE);
        });
    });

    group.finish();
}

/// Measure latency of a 9:1 read/write mix on a warmed cache.
///
/// Every 10th operation writes a fresh key (exercising admission/eviction);
/// the other nine read the same hot key (a guaranteed hit). This models a
/// read-heavy workload where writes still occur often enough to keep the
/// eviction policy active. Fresh keys are pre-generated so only `clone`
/// (not `format!`) runs inside the timed loop, keeping allocation noise
/// identical across both arms.
fn bench_mixed_rw(c: &mut Criterion) {
    let read_key = String::from("key-42");
    let value = String::from("value");
    // Fresh keys past the warmed range, cycled to bound allocation.
    let fresh_keys: Vec<String> = (WARMUP_ENTRIES..2 * WARMUP_ENTRIES)
        .map(|i| format!("key-{}", i))
        .collect();

    let mut group = c.benchmark_group("mixed_rw");

    group.bench_function("lru", |b| {
        let mut cache = warmed_lru();
        let mut idx = 0usize;
        b.iter(|| {
            // 9 reads then 1 write, cycled — a 10% write ratio.
            let is_write = idx % 10 == 9;
            idx = idx.wrapping_add(1);
            if is_write {
                let key = &fresh_keys[idx % fresh_keys.len()];
                cache.put(key.clone(), value.clone());
            } else {
                black_box(cache.get(black_box(&read_key)).is_some());
            }
        });
    });

    group.bench_function("w_tinylfu", |b| {
        let mut cache = warmed_tinylfu();
        let mut idx = 0usize;
        b.iter(|| {
            let is_write = idx % 10 == 9;
            idx = idx.wrapping_add(1);
            if is_write {
                let key = &fresh_keys[idx % fresh_keys.len()];
                cache.put(key.clone(), value.clone(), ENTRY_SIZE);
            } else {
                black_box(cache.get(black_box(&read_key)).is_some());
            }
        });
    });

    group.finish();
}

criterion_group!(benches, bench_get_hit, bench_put_full, bench_mixed_rw);
criterion_main!(benches);
