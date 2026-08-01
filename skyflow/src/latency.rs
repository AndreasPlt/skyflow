use std::cell::{Ref, RefCell};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::rc::Rc;
use std::time::Instant;

use hdrhistogram::Histogram;

/// Latency measurement configuration
#[derive(Debug, Clone)]
pub struct LatencyConfig {
    pub histogram: Rc<RefCell<Histogram<u64>>>,
    pub sample_rate: f64,
    pub rng: Rc<RefCell<fastrand::Rng>>,
    pub epoch: Instant,
}

const LATENCY_SEED: u64 = 42; // Fixed seed for reproducibility

impl LatencyConfig {
    pub fn new(sample_rate: f64, seed_offset: u64) -> Self {
        let histogram = Rc::new(RefCell::new(
            Histogram::new_with_bounds(1, 10_000_000, 3).expect("Failed to create histogram"),
        ));
        let rng = Rc::new(RefCell::new(fastrand::Rng::with_seed(
            seed_offset + LATENCY_SEED,
        ))); // Fixed seed for reproducibility
        let epoch = Instant::now();

        LatencyConfig {
            histogram,
            sample_rate,
            rng,
            epoch,
        }
    }
}

pub fn evaluate_latency(
    latency_histogram: Ref<Histogram<u64>>,
    out_dir: &std::path::Path,
    worker_idx: usize,
) {
    if latency_histogram.is_empty() {
        return;
    }

    println!(
        "[Worker {}] Latency: {} samples | P50={} P95={} P99={} P99.9={} Max={} (us)",
        worker_idx,
        latency_histogram.len(),
        latency_histogram.value_at_quantile(0.50),
        latency_histogram.value_at_quantile(0.95),
        latency_histogram.value_at_quantile(0.99),
        latency_histogram.value_at_quantile(0.999),
        latency_histogram.max()
    );

    let _ = fs::create_dir_all(out_dir);
    let filename = out_dir.join(format!("latencies_worker_{}.csv", worker_idx));
    if let Ok(file) = File::create(&filename) {
        let mut writer = BufWriter::new(file);
        writeln!(writer, "latency,count").ok();
        for v in latency_histogram.iter_recorded() {
            writeln!(writer, "{},{}", v.value_iterated_to(), v.count_at_value()).ok();
        }
    }
}
