use std::fs::File;
use std::io::{BufWriter, Write};

use clap::Parser;

use skyflow::grid::GridCell;

/// Simple tool to generate a static background grid for Kepler.gl
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Output filename
    #[arg(short, long, default_value = "background_grid.csv")]
    output: String,

    /// Grid resolution (degrees)
    #[arg(short, long, default_value_t = 0.1)]
    resolution: f32,

    /// Minimum Latitude (South)
    #[arg(long, default_value_t = 35.0, allow_negative_numbers = true)]
    lat_min: f32,

    /// Maximum Latitude (North)
    #[arg(long, default_value_t = 60.0, allow_negative_numbers = true)]
    lat_max: f32,

    /// Minimum Longitude (West)
    #[arg(long, default_value_t = -10.0, allow_negative_numbers = true)]
    lon_min: f32,

    /// Maximum Longitude (East)
    #[arg(long, default_value_t = 30.0, allow_negative_numbers = true)]
    lon_max: f32,
}

fn main() {
    let args = Args::parse();

    println!(
        "Generating grid: [{}, {}] x [{}, {}] with resolution {}°",
        args.lat_min, args.lat_max, args.lon_min, args.lon_max, args.resolution
    );

    let file = File::create(&args.output).expect("Unable to create file");
    let mut writer = BufWriter::new(file);

    writeln!(writer, "density,geometry").unwrap();

    let mut count = 0;

    let lat_min_idx = (args.lat_min / args.resolution).floor() as i32;
    let lat_max_idx = (args.lat_max / args.resolution).floor() as i32;
    let lon_min_idx = (args.lon_min / args.resolution).floor() as i32;
    let lon_max_idx = (args.lon_max / args.resolution).floor() as i32;

    for lat in lat_min_idx..lat_max_idx + 1 {
        for lon in lon_min_idx..lon_max_idx + 1 {
            let grid_cell = GridCell::from_idx(lat, lon);
            let polygon = grid_cell.as_wkt_polygon(args.resolution);
            writeln!(writer, "0,\"{}\"", polygon).unwrap();
            count += 1;
        }
    }

    println!("Done! Wrote {} cells to '{}'", count, args.output);
}
