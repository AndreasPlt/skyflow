use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use timely::CommunicationConfig;
use timely::Config;

#[derive(Clone, Debug)]
pub struct AppConfig {
    pub timely: TimelyConfig,
    pub source: SourceConfig,
    pub system: SystemConfig,
    pub pipeline: PipelineConfig,
    pub sink: SinkConfig,
}

impl fmt::Display for AppConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "==================================================")?;
        writeln!(f, "               SkyFlow Configuration              ")?;
        writeln!(f, "==================================================")?;
        writeln!(f)?;
        writeln!(f, "System:")?;
        writeln!(
            f,
            "  - Monitoring: {}",
            if self.system.enable_monitoring {
                "Enabled"
            } else {
                "Disabled"
            }
        )?;
        if self.system.enable_monitoring {
            writeln!(
                f,
                "  - Report Interval: {}s",
                self.system.report_interval_secs
            )?;
        }
        writeln!(f, "  - Time Resolution: {}", self.system.time_resolution)?;
        if self.system.measure_latencies {
            writeln!(f, "  - Latency Measurement: Enabled")?;
            writeln!(f, "    - Sample Rate: {}", self.system.latency_sample_rate)?;
            writeln!(
                f,
                "    - Output Directory: {}",
                self.system.latency_output_dir.display()
            )?;
        } else {
            writeln!(f, "  - Latency Measurement: Disabled")?;
        }
        writeln!(f, "  - Repeating: {}", self.system.n_repeat)?;    
        writeln!(f)?;

        writeln!(f, "Timely Dataflow:")?;
        writeln!(f, "  - Workers: {}", self.timely.workers)?;
        if self.timely.processes > 1 {
            writeln!(f, "  - Processes: {}", self.timely.processes)?;
            writeln!(f, "  - Process ID: {}", self.timely.process_id)?;
            writeln!(f, "  - Addresses: {:?}", self.timely.addresses)?;
        }
        writeln!(f)?;

        writeln!(f, "Source:")?;
        match &self.source {
            SourceConfig::File(file_config) => {
                writeln!(f, "  - Type: File")?;
                writeln!(f, "  - Path: {}", file_config.path.display())?;
                writeln!(f, "  - Fuel: {}", file_config.fuel)?;
                writeln!(f, "  - Parallel: {}", file_config.parallel)?;
            }
            SourceConfig::Http(http_config) => {
                writeln!(f, "  - Type: HTTP")?;
                writeln!(f, "  - URL: {}", http_config.url)?;
                writeln!(f, "  - Client: {:?}", http_config.client_type)?;
                writeln!(f, "  - Speed: {}x", http_config.speed)?;
                if matches!(http_config.client_type, HttpClientType::Polling) {
                    writeln!(f, "  - Poll Frequency: {}Hz", http_config.poll_frequency)?;
                }
            }
        }
        writeln!(f)?;

        writeln!(f, "Pipeline:")?;
        match &self.pipeline {
            PipelineConfig::Density(density_config) => {
                writeln!(f, "  - Type: Density")?;
                writeln!(f, "  - Grid Resolution: {}", density_config.grid_resolution)?;
                writeln!(f, "  - TTL: {}s", density_config.ttl)?;
                writeln!(f, "  - Remove Landed: {}", density_config.remove_landed)?;
            }
        }
        writeln!(f)?;

        writeln!(f, "Sink:")?;
        match &self.sink {
            SinkConfig::NoOp => writeln!(f, "  - Type: NoOp")?,
            SinkConfig::File { directory } => {
                writeln!(f, "  - Type: File")?;
                writeln!(f, "  - Directory: {}", directory.display())?;
            }
            SinkConfig::Http { port, mode } => {
                writeln!(f, "  - Type: HTTP")?;
                writeln!(f, "  - Port: {}", port)?;
                writeln!(f, "  - Mode: {:?}", mode)?;
            }
        }
        writeln!(f)?;
        writeln!(f, "==================================================")?;

        Ok(())
    }
}

#[derive(Clone, Debug)]
pub enum SourceConfig {
    File(FileSourceConfig),
    Http(HttpSourceConfig),
}

#[derive(Clone, Debug)]
pub struct FileSourceConfig {
    pub path: PathBuf,
    pub fuel: usize,
    /// Enable parallel batch-level partitioning across workers
    pub parallel: bool,
}

#[derive(Clone, Debug)]
pub enum HttpClientType {
    Polling,
    Streaming,
}

#[derive(Clone, Debug)]
pub struct HttpSourceConfig {
    pub url: String,
    pub speed: f32,
    pub poll_frequency: f32,
    pub client_type: HttpClientType,
}

#[derive(Clone, Debug)]
pub enum PipelineConfig {
    Density(DensityConfig),
}

#[derive(Clone, Debug)]
pub struct DensityConfig {
    pub grid_resolution: f32,
    /// Time-to-live in seconds for flight state.
    pub ttl: u64,
    /// Whether to remove flights from grid when they land.
    pub remove_landed: bool,
}

#[derive(Clone, Debug)]
pub struct SystemConfig {
    pub report_interval_secs: u64,
    pub time_resolution: f64,
    pub enable_monitoring: bool,
    pub measure_latencies: bool,
    pub latency_sample_rate: f64,
    pub latency_output_dir: PathBuf,
    pub n_repeat: u64,
}

#[derive(Clone, Debug)]
pub enum SinkConfig {
    NoOp,
    File { directory: PathBuf },
    Http { port: u16, mode: HttpSinkMode },
}

#[derive(Clone, Copy, Debug)]
pub enum HttpSinkMode {
    Polling,
    Streaming, // SSE-based
}

#[derive(Clone, Debug)]
pub struct TimelyConfig {
    /// Number of per-process worker threads. (-w, --threads)
    pub workers: usize,
    /// Number of processes involved in the computation. (-n, --processes)
    pub processes: usize,
    /// Identity of this process; from 0 to n-1. (-p, --process)
    pub process_id: usize,
    /// Hostnames or IP addresses of all processes.
    /// Required if `processes > 1`.
    pub addresses: Vec<String>,
}

impl TimelyConfig {
    pub fn new(
        workers: usize,
        processes: usize,
        process_id: usize,
        addresses: Option<Vec<String>>,
    ) -> Self {
        Self {
            workers,
            processes,
            process_id,
            addresses: addresses.unwrap_or_default(),
        }
    }
}

impl From<TimelyConfig> for Config {
    fn from(val: TimelyConfig) -> Self {
        let communication = if val.processes > 1 || !val.addresses.is_empty() {
            // Cluster mode
            if val.addresses.len() != val.processes {
                panic!(
                    "TimelyConfig: 'processes' count ({}) does not match 'addresses' count ({}).",
                    val.processes,
                    val.addresses.len()
                );
            }
            CommunicationConfig::Cluster {
                threads: val.workers,
                process: val.process_id,
                addresses: val.addresses,
                report: false,
                zerocopy: false,
                log_fn: Arc::new(|_| None),
            }
        } else if val.workers > 1 {
            // Process mode (single process, multiple threads)
            CommunicationConfig::Process(val.workers)
        } else {
            // Thread mode (single threaded)
            CommunicationConfig::Thread
        };

        Config {
            communication,
            worker: timely::WorkerConfig::default(),
        }
    }
}
