use std::cell::RefCell;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::rc::Rc;

use chrono::{DateTime, Utc};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Operator;
use timely::dataflow::{Scope, Stream};

use crate::grid::GridCell;

pub trait FileSink<S: Scope> {
    /// Attach a file sink that writes output to the specified directory.
    fn file_sink(&self, directory: &Path, time_resolution: f64, grid_resolution: f32);
}

fn format_timestamp(ts_float: f64) -> String {
    // 1. Split into seconds and nanoseconds
    let seconds = ts_float as i64;
    let nanoseconds = ((ts_float - seconds as f64) * 1_000_000_000.0) as u32;

    // 2. Create DateTime Object
    // from_timestamp returns Option (in case of invalid numbers), hence unwrap
    let dt = DateTime::from_timestamp(seconds, nanoseconds).unwrap_or(Utc::now());

    // 3. Format as "YYYY-MM-DD HH:MM:SS"
    // Kepler automatically recognizes this pattern
    dt.format("%Y-%m-%d %H:%M:%S").to_string()
}

impl<S> FileSink<S> for Stream<S, (GridCell, i32)>
where
    S: Scope<Timestamp = u64>,
{
    fn file_sink(&self, directory: &Path, time_resolution: f64, grid_resolution: f32) {
        let worker_index = self.scope().index();

        let _ = fs::create_dir_all(directory);

        // Create per-worker output file
        let file_path = directory.join(format!("part-{}.csv", worker_index));
        let file = File::create(file_path).expect("Unable to create output file");
        let writer = Rc::new(RefCell::new(BufWriter::new(file)));

        writeln!(writer.borrow_mut(), "timestamp,density,geometry").unwrap();

        self.sink(Pipeline, "FileSink", move |(input, _)| {
            let mut w = writer.borrow_mut();
            input.for_each_time(|time, datas_iter| {
                let time = format_timestamp((*time.time() as f64) * time_resolution);
                for datas in datas_iter {
                    for data in datas {
                        writeln!(
                            w,
                            "{},{},\"{}\"",
                            time,
                            data.1,
                            data.0.as_wkt_polygon(grid_resolution)
                        )
                        .unwrap();
                    }
                }
            })
        });
    }
}
