use hikari_cache::cache::metrics::install_metrics_recorder;

fn main() {
    install_metrics_recorder().expect("failed to install metrics recorder");
}
