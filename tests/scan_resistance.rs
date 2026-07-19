//! Scan-resistance comparison: under a workload that repeatedly loops over a
//! small hot set interleaved with one-shot scans of a large cold set, pure
//! LRU gets its hot keys evicted by every scan batch, while W-TinyLFU's
//! DoorKeeper admission gate (low-frequency scan keys are rejected from Main)
//! keeps the hot set resident.
//!
//! This is the frequency-aware policy's headline property (Einziger et al.,
//! 2017). Under a skewed Zipf load both policies already approach optimal
//! (see `cache_hit_rate.rs`, ~+1.4%); the scan workload is where the
//! advantage widens into the regime that justifies W-TinyLFU's higher per-op
//! cost (`cache_bench.rs` shows put is ~9x slower than LRU).
//!
//! Both caches are driven over the SAME deterministic key sequence with the
//! same capacity and footprint, so the gap is attributable purely to the
//! eviction policy. The sequence is RNG-free (hot keys in fixed order, scan
//! keys globally unique and incremented), hence reproducible without a seed.

mod common;
use common::{lru_hit_rate, tinylfu_hit_rate};

/// Cache capacity (entry count) shared by both policies. At `ENTRY_SIZE=100`
/// this gives W-TinyLFU a Probation segment of ~19 entries; the hot set below
/// must fit there so it can stabilize, get promoted to Protected, and survive
/// later scans through the admission gate.
const CACHE_ENTRIES: usize = 100;
/// Per-entry byte size for the size-based TinyLfuCache (footprint alignment).
const ENTRY_SIZE: usize = 100;
/// Distinct hot keys cycled each round. Kept under the W-TinyLFU Probation
/// segment size (~19) so the hot set can be admitted, promoted to Protected
/// on re-access, and kept resident while one-shot scans are rejected.
const HOT_KEYS: usize = 15;
/// Times each hot key is accessed per round — enough to build frequency and
/// keep the hot set warm, without diluting the scan's eviction pressure.
const HOT_REPEATS: usize = 5;
/// One-shot cold keys scanned each round. Larger than capacity, so every
/// round fully churns an LRU and forces W-TinyLFU's admission gate to reject
/// the low-frequency scan keys.
const SCAN_BATCH: usize = 200;
/// Number of (hot-loop + scan) rounds. The first few rounds warm W-TinyLFU's
/// sketch up; steady state dominates the measurement.
const ROUNDS: usize = 50;

/// Build the deterministic scan-resistance workload.
///
/// Each round emits the hot set cycled `HOT_REPEATS` times (hot segment),
/// then a batch of globally-unique one-shot cold keys (scan segment). The
/// hot keys recur every round while every scan key is seen exactly once.
fn scan_resistance_keys() -> Vec<String> {
    let per_round = HOT_KEYS * HOT_REPEATS + SCAN_BATCH;
    let mut keys = Vec::with_capacity(ROUNDS * per_round);
    let mut scan_counter = 0usize;
    for _ in 0..ROUNDS {
        // Hot segment: cycle the hot set to build/maintain frequency.
        for _ in 0..HOT_REPEATS {
            for hot in 0..HOT_KEYS {
                keys.push(format!("hot-{hot}"));
            }
        }
        // Scan segment: a batch of fresh one-shot cold keys.
        for _ in 0..SCAN_BATCH {
            keys.push(format!("scan-{scan_counter}"));
            scan_counter += 1;
        }
    }
    keys
}

#[test]
fn should_keep_higher_hit_rate_than_lru_under_scan() {
    let keys = scan_resistance_keys();

    let lru_rate = lru_hit_rate(&keys, CACHE_ENTRIES);
    let tinylfu_rate = tinylfu_hit_rate(&keys, CACHE_ENTRIES, ENTRY_SIZE);

    // Visible via `cargo test --test scan_resistance -- --nocapture`.
    eprintln!("LRU hit rate (scan):       {:.4}", lru_rate);
    eprintln!("W-TinyLFU hit rate (scan): {:.4}", tinylfu_rate);
    eprintln!("Delta:                     {:+.4}", tinylfu_rate - lru_rate);

    // Sanity: both caches must actually be serving traffic, not a no-op.
    assert!(lru_rate > 0.0, "LRU should score some hits on the hot set");
    assert!(
        tinylfu_rate > 0.0,
        "W-TinyLFU should score some hits on the hot set"
    );

    // Scan resistance: frequency awareness preserves the hot set across scans,
    // while recency-only LRU is churned by every scan batch.
    assert!(
        tinylfu_rate > lru_rate,
        "expected W-TinyLFU to beat LRU under scan workload, got tinylfu={} lru={}",
        tinylfu_rate,
        lru_rate
    );
}
