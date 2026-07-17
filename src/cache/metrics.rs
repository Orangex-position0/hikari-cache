use metrics::{
    Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};
use metrics_exporter_prometheus::PrometheusBuilder;
use std::time::Duration;

/// Record a cache hit.
pub fn record_cache_hit() {
    counter!("hikari_cache_hits_total").increment(1);
}

/// Record a cache miss.
pub fn record_cache_miss() {
    counter!("hikari_cache_misses_total").increment(1);
}

/// Record a cache eviction.
///
/// - `strategy`: eviction strategy name (e.g. "lru", "ttl")
pub fn record_cache_eviction(strategy: &str) {
    // Use a label to distinguish eviction strategies.
    counter!("hikari_cache_evictions_total", "strategy" => strategy.to_string()).increment(1);
}

/// Update the hot-key count Gauge.
pub fn update_hot_keys_count(count: u64) {
    // Gauge values require IntoF64, which u64 does not implement; the hot-key
    // count is far below f64's exact-integer range, so the cast is lossless.
    gauge!("hikari_cache_hot_keys").set(count as f64);
}

/// Record a GET request duration into the histogram.
pub fn record_get_duration(duration: Duration) {
    histogram!("hikari_cache_get_duration_seconds").record(duration.as_secs_f64());
}

/// Register metadata for every metric so the Prometheus exporter renders them.
///
/// The metrics recorder only emits metrics that have been described; record_*
/// calls without a matching describe_* produce no output in /metrics.
pub fn describe_metrics() {
    describe_counter!(
        "hikari_cache_hits_total",
        Unit::Count,
        "Total number of cache hits"
    );
    describe_counter!(
        "hikari_cache_misses_total",
        Unit::Count,
        "Total number of cache misses"
    );
    describe_counter!(
        "hikari_cache_evictions_total",
        Unit::Count,
        "Total number of cache evictions"
    );
    describe_gauge!(
        "hikari_cache_hot_keys",
        Unit::Count,
        "Current number of hot keys"
    );
    describe_histogram!(
        "hikari_cache_get_duration_seconds",
        Unit::Seconds,
        "Cache GET request duration"
    );
}

pub fn install_metrics_recorder() -> Result<(), Box<dyn std::error::Error>> {
    PrometheusBuilder::new().install_recorder()?;
    describe_metrics();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    /// Verify the metric wrapper functions are invoked correctly.
    /// We do not test Prometheus text output here (that is the exporter's job);
    /// we only verify our business metric-recording logic.
    #[test]
    fn should_record_cache_hit_metric() {
        // Verify the function can be called without panicking.
        record_cache_hit();
    }

    #[test]
    fn should_record_cache_miss_metric() {
        record_cache_miss();
    }

    #[test]
    fn should_record_cache_eviction_metric() {
        record_cache_eviction("lru");
    }

    #[test]
    fn should_record_get_duration_metric() {
        let start = Instant::now();
        std::thread::sleep(Duration::from_millis(10));
        record_get_duration(start.elapsed());
    }
}
