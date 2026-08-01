use std::path::PathBuf;

use chrono::Utc;
use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::config::{
    AppConfig, DensityConfig, FileSourceConfig, HttpClientType, HttpSinkMode, HttpSourceConfig,
    PipelineConfig, SinkConfig, SourceConfig, SystemConfig, TimelyConfig,
};

#[derive(Parser, Debug)]
#[command(name = "skyflow")]
#[command(version, about = "Distributed Flight Data Analytics", long_about = None)]
pub struct Cli {
    #[command(flatten)]
    pub timely: TimelyArgs,

    #[command(flatten)]
    pub file_source: FileSourceArgs,

    #[command(flatten)]
    pub http_source: HttpSourceArgs,

    #[command(flatten)]
    pub sink: SinkArgs,

    // --- System Args ---
    #[arg(long, default_value_t = 1, env = "SKYFLOW_REPORT_INTERVAL")]
    pub report_interval: u64,

    #[arg(long, default_value_t = 1.0, env = "SKYFLOW_TIME_RESOLUTION")]
    pub time_resolution: f64,
    
    #[arg(long, default_value_t = 5, env = "SKYFLOW_N_REPEATS")]
    pub n_repeats: u64,

    /// Disable throughput and event monitoring.
    #[arg(long, default_value_t = false, env = "SKYFLOW_DISABLE_MONITORING")]
    pub disable_monitoring: bool,

    /// Enable latency measurement with probabilistic sampling.
    #[arg(long, default_value_t = false, env = "SKYFLOW_MEASURE_LATENCIES")]
    pub measure_latencies: bool,

    /// Latency sampling probability (0.0 to 1.0).
    #[arg(long, default_value_t = 0.001, env = "SKYFLOW_LATENCY_SAMPLE_RATE")]
    pub latency_sample_rate: f64,

    /// Directory for latency output files.
    #[arg(long, env = "SKYFLOW_LATENCY_OUTPUT_DIR")]
    pub latency_output_dir: Option<PathBuf>,

    // --- Pipeline Subcommand ---
    #[command(subcommand)]
    pub pipeline: PipelineCommand,
}

#[derive(Args, Debug)]
pub struct TimelyArgs {
    /// Number of per-process worker threads.
    #[arg(long, default_value_t = 1, env = "SKYFLOW_TIMELY_WORKERS")]
    pub workers: usize,

    /// Number of processes involved in the computation.
    #[arg(long, default_value_t = 1, env = "SKYFLOW_TIMELY_PROCESSES")]
    pub processes: usize,

    /// Identity of this process; from 0 to n-1.
    #[arg(long, default_value_t = 0, env = "SKYFLOW_TIMELY_PROCESS_ID")]
    pub process_id: usize,

    /// Hostnames or IP addresses of all processes.
    #[arg(long, num_args = 0.., env = "SKYFLOW_TIMELY_ADDRESSES")]
    pub addresses: Option<Vec<String>>,
}

impl From<TimelyArgs> for TimelyConfig {
    fn from(args: TimelyArgs) -> Self {
        TimelyConfig::new(
            args.workers,
            args.processes,
            args.process_id,
            args.addresses,
        )
    }
}

#[derive(Args, Debug)]
#[group(id = "file_source_group", conflicts_with = "http_source_group")]
pub struct FileSourceArgs {
    /// Path to Arrow file for ingestion.
    #[arg(long, requires = "file_source_group", env = "SKYFLOW_FILE_PATH")]
    pub file_path: Option<PathBuf>,

    /// Scheduling fuel (batch size) for file ingestion.
    #[arg(
        long,
        default_value_t = 2048,
        group = "file_source_group",
        env = "SKYFLOW_FILE_FUEL"
    )]
    pub fuel: usize,

    /// Enable parallel source ingestion (batch-level partitioning across workers).
    #[arg(
        long,
        default_value_t = false,
        group = "file_source_group",
        env = "SKYFLOW_PARALLEL_SOURCE"
    )]
    pub parallel_source: bool,
}

#[derive(Args, Debug)]
#[group(id = "http_source_group", conflicts_with = "file_source_group")]
pub struct HttpSourceArgs {
    /// URL for HTTP ingestion.
    #[arg(long, requires = "http_source_group", env = "SKYFLOW_HTTP_URL")]
    pub http_url: Option<String>,

    #[arg(
        long,
        default_value_t = 1.0,
        group = "http_source_group",
        env = "SKYFLOW_HTTP_SPEED"
    )]
    pub speed: f32,

    #[arg(
        long,
        default_value_t = 1.0,
        group = "http_source_group",
        env = "SKYFLOW_HTTP_POLL_FREQUENCY"
    )]
    pub poll_frequency: f32,

    #[arg(long, value_enum, default_value_t = CliClientType::Polling, group = "http_source_group", env = "SKYFLOW_HTTP_CLIENT_TYPE")]
    pub client_type: CliClientType,
}

#[derive(ValueEnum, Clone, Debug)]
pub enum CliClientType {
    Polling,
    Streaming,
}

impl From<CliClientType> for HttpClientType {
    fn from(val: CliClientType) -> Self {
        match val {
            CliClientType::Polling => HttpClientType::Polling,
            CliClientType::Streaming => HttpClientType::Streaming,
        }
    }
}

#[derive(Args, Debug)]
pub struct SinkArgs {
    /// Disable output (no-op sink for performance testing).
    #[arg(long, conflicts_with_all = ["sink_file_dir", "sink_http_port", "sink_http_mode"], env = "SKYFLOW_SINK_NOOP")]
    pub sink_noop: bool,

    /// Directory for file output. Each worker writes to {dir}/part-{worker_id}.txt
    #[arg(long, conflicts_with_all = ["sink_noop", "sink_http_port", "sink_http_mode"], env = "SKYFLOW_SINK_FILE_DIR")]
    pub sink_file_dir: Option<PathBuf>,

    /// Port for HTTP sink output (aggregated across all workers).
    #[arg(long, conflicts_with_all = ["sink_noop", "sink_file_dir", "sink_http_mode"], env = "SKYFLOW_SINK_HTTP_PORT")]
    pub sink_http_port: Option<u16>,

    /// HTTP sink mode: polling or streaming
    #[arg(long, value_enum, default_value_t = CliHttpSinkMode::Streaming, requires = "sink_http_port", env = "SKYFLOW_SINK_HTTP_MODE")]
    pub sink_http_mode: CliHttpSinkMode,
}

#[derive(ValueEnum, Clone, Debug)]
pub enum CliHttpSinkMode {
    Polling,
    Streaming,
}

impl From<CliHttpSinkMode> for HttpSinkMode {
    fn from(val: CliHttpSinkMode) -> Self {
        match val {
            CliHttpSinkMode::Polling => HttpSinkMode::Polling,
            CliHttpSinkMode::Streaming => HttpSinkMode::Streaming,
        }
    }
}

impl From<SinkArgs> for SinkConfig {
    fn from(args: SinkArgs) -> Self {
        if args.sink_noop {
            SinkConfig::NoOp
        } else if let Some(directory) = args.sink_file_dir {
            let timestamp = Utc::now().format("%Y-%m-%d--%H-%M-%S");
            let dir_path = directory.join(timestamp.to_string());
            SinkConfig::File {
                directory: dir_path,
            }
        } else if let Some(port) = args.sink_http_port {
            SinkConfig::Http {
                port,
                mode: args.sink_http_mode.into(),
            }
        } else {
            SinkConfig::NoOp
        }
    }
}

#[derive(Subcommand, Debug)]
pub enum PipelineCommand {
    Density {
        #[arg(long, default_value_t = 0.1, env = "SKYFLOW_DENSITY_GRID_RESOLUTION")]
        grid_resolution: f32,
        #[arg(long, default_value_t = 20, env = "SKYFLOW_DENSITY_TTL")]
        ttl: u64,
        #[arg(long, default_value_t = false, env = "SKYFLOW_DENSITY_KEEP_LANDED")]
        keep_landed: bool,
    },
    // can be extended with more pipelines in the future
}

impl From<PipelineCommand> for PipelineConfig {
    fn from(cmd: PipelineCommand) -> Self {
        match cmd {
            PipelineCommand::Density {
                grid_resolution,
                ttl,
                keep_landed,
            } => {
                let cfg = DensityConfig {
                    grid_resolution,
                    ttl,
                    remove_landed: !keep_landed,
                };
                PipelineConfig::Density(cfg)
            }
        }
    }
}

impl From<Cli> for AppConfig {
    fn from(cli: Cli) -> Self {
        let source = if let Some(path) = cli.file_source.file_path {
            SourceConfig::File(FileSourceConfig {
                path,
                fuel: cli.file_source.fuel,
                parallel: cli.file_source.parallel_source,
            })
        } else if let Some(url) = cli.http_source.http_url {
            SourceConfig::Http(HttpSourceConfig {
                url,
                speed: cli.http_source.speed,
                poll_frequency: cli.http_source.poll_frequency,
                client_type: cli.http_source.client_type.into(),
            })
        } else {
            eprintln!("Error: You must provide either --file-path or --http-url.");
            std::process::exit(1);
        };

        let system = SystemConfig {
            report_interval_secs: cli.report_interval,
            time_resolution: cli.time_resolution,
            enable_monitoring: !cli.disable_monitoring,
            measure_latencies: cli.measure_latencies,
            latency_sample_rate: cli.latency_sample_rate,
            latency_output_dir: cli.latency_output_dir.unwrap_or_else(|| {
                let timestamp = Utc::now().format("%Y-%m-%d--%H-%M-%S");
                format!("output/latencies/{}", timestamp).into()
            }),
            n_repeat: cli.n_repeats,
        };

        AppConfig {
            timely: cli.timely.into(),
            source,
            system,
            pipeline: cli.pipeline.into(),
            sink: cli.sink.into(),
        }
    }
}
