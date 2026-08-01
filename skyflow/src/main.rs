use clap::Parser;
use skyflow::args::Cli;
use skyflow::config::AppConfig;
use skyflow::runner::run_timely;

fn main() {
    // 1. The configs
    let cli = Cli::parse();
    let app_config = AppConfig::from(cli);

    println!("{}", app_config);

    // 3. Start Timely
    for i in 0..app_config.system.n_repeat {
        println!("Run number: {}/{}", i + 1, app_config.system.n_repeat);
        run_timely(app_config.clone()).unwrap();
    }
}
