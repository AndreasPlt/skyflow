use std::cell::RefCell;
use std::io::Write;
use std::rc::Rc;
use std::sync::{Arc, Barrier};

use timely::communication::WorkerGuards;
use timely::dataflow::ProbeHandle;
use timely::dataflow::operators::Probe;

use crate::config::{AppConfig, PipelineConfig, SinkConfig, SourceConfig};
use crate::dataflows::{build_density_dataflow, build_source};
use crate::ingest::file_source::load_from_arrow;
use crate::latency::LatencyConfig;
use crate::latency::evaluate_latency;
use crate::sinks::{FileSink, HttpSink};
use crate::states::States;

pub fn run_timely(app_config: AppConfig) -> Result<WorkerGuards<()>, String> {
    let barrier = Arc::new(Barrier::new(app_config.timely.workers));

    // For parallel mode: load data BEFORE timely::execute so all workers share via Arc
    let setup_start = std::time::Instant::now();
    let shared_data: Option<Arc<Vec<States>>> = match &app_config.source {
        SourceConfig::File(cfg) if cfg.parallel => {
            println!("Loading data for parallel source...");
            Some(Arc::new(load_from_arrow(cfg).expect("Load failed")))
        }
        _ => None,
    };
    if shared_data.is_some() {
        println!("Data load completed in {:.2?}.", setup_start.elapsed());
    }

    timely::execute(app_config.timely.clone().into(), move |worker| {
        let worker_idx = worker.index();
        if worker_idx == 0 {
            println!(
                "Setting up the dataflow with {} workers...",
                app_config.timely.workers
            );
        }

        let config = app_config.clone();
        let shared_data = shared_data.clone(); // Arc clone is cheap

        let mut output_probe = ProbeHandle::new();
        let total_events = Rc::new(RefCell::new(0usize));

        let probe_ref = if config.system.enable_monitoring {
            Some(&mut output_probe)
        } else {
            None
        };
        let counter_ref = if config.system.enable_monitoring {
            Some(total_events.clone())
        } else {
            None
        };

        let latency_config = {
            if config.system.measure_latencies {
                Some(LatencyConfig::new(
                    config.system.latency_sample_rate,
                    worker_idx as u64,
                ))
            } else {
                None
            }
        };

        // Load data for single-worker mode (only worker 0 loads)
        let setup_start = std::time::Instant::now();
        let preloaded_data = match &config.source {
            SourceConfig::File(cfg) if !cfg.parallel && worker.index() == 0 => {
                Some(load_from_arrow(cfg).expect("Load failed"))
            }
            _ => None,
        };

        if worker_idx == 0 && preloaded_data.is_some() {
            println!("Data load completed in {:.2?}.", setup_start.elapsed());
        }
        if worker_idx == 0 {
            println!("Starting computation now...");
        }
        barrier.wait();
        let execution_timer = std::time::Instant::now(); // Start execution timer

        worker.dataflow(|scope| {
            let maybe_latency_epoch = latency_config.as_ref().map(|c| c.epoch);
            let source_stream = build_source(
                scope,
                &config.source,
                config.system.time_resolution,
                maybe_latency_epoch,
                shared_data.clone(),
                preloaded_data,
            );

            // Build the dataflow and get the output stream
            match &config.pipeline {
                PipelineConfig::Density(density_config) => {
                    let stream = build_density_dataflow(
                        &source_stream,
                        density_config,
                        config.system.time_resolution,
                        counter_ref,
                        latency_config.clone(),
                    );
                    if let Some(handle) = probe_ref {
                        stream.probe_with(handle);
                    }
                    match &config.sink {
                        SinkConfig::File { directory } => stream.file_sink(
                            directory,
                            config.system.time_resolution,
                            density_config.grid_resolution,
                        ),
                        SinkConfig::Http { port, mode } => {
                            stream.http_sink(*port, *mode, config.system.time_resolution)
                        }
                        SinkConfig::NoOp => {}
                    };
                }
            };
        });

        let mut last_count = 0;
        let mut last_probe = None;

        let mut last_report = execution_timer;

        while worker.step() {
            if config.system.enable_monitoring
                && last_report.elapsed().as_secs() >= config.system.report_interval_secs
            {
                let current_total = *total_events.borrow();
                let delta = current_total - last_count;
                let elapsed = last_report.elapsed().as_secs_f64();

                let current_probe = output_probe.with_frontier(|f| f.first().cloned().unwrap_or(0));
                let probe_delta = (current_probe - last_probe.unwrap_or(0)) as f64
                    * config.system.time_resolution;

                println!(
                    "[Worker {}] Throughput: {:.0} events ({:.0} sim sec)/sec | Total: {} | Sim Time: {:?}",
                    worker_idx,
                    delta as f64 / elapsed,
                    probe_delta,
                    current_total,
                    config.system.time_resolution
                        * (output_probe.with_frontier(|f| f.first().cloned().unwrap_or(0)) as f64)
                );

                std::io::stdout().flush().unwrap();

                last_report = std::time::Instant::now();
                last_count = current_total;
                last_probe = Some(current_probe);
            }
        }

        barrier.wait();
        let elapsed_time = execution_timer.elapsed();

        if config.system.enable_monitoring {
            let current_total = *total_events.borrow();
            let elapsed = elapsed_time.as_secs_f64();
            println!(
                "[Worker {}] Total Throughput: {:.0} events/sec",
                worker_idx,
                (current_total as f64) / elapsed,
            );
        }
        if worker_idx == 0 {
            println!("Computation completed! Total time: {:?}.", elapsed_time,);
        }

        // Output latency histogram if enabled
        if let Some(cfg) = latency_config {
            let h = cfg.histogram.borrow();
            evaluate_latency(h, &config.system.latency_output_dir, worker_idx);
        }
    })
}
