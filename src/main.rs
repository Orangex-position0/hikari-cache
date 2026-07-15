use cache_rs::cache::metrics::install_metrics_recorder;

fn main() {
    install_metrics_recorder().expect("failed to install metrics recorder");
}
