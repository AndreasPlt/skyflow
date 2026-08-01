use std::collections::HashMap;

use timely::{
    container::CapacityContainerBuilder,
    dataflow::{
        Scope, Stream,
        channels::pact::Exchange,
        operators::{FrontierNotificator, Operator, generic::OutputBuilderSession},
    },
};
use xxhash_rust::xxh3::xxh3_64;

use crate::{grid::GridCell, latency::LatencyConfig};

use super::detect_grid_transitions::TransitionOutput;

type Density = i32;

pub trait DensityAggregator<S: Scope> {
    /// Aggregates density deltas per grid cell.
    ///
    /// When latency_config is provided, measures end-to-end latency for events
    /// that have ingest_time set, sampling according to sample_rate.
    fn density_aggregator(
        &self,
        latency_config: Option<LatencyConfig>,
    ) -> Stream<S, (GridCell, i32)>;
}

impl<S> DensityAggregator<S> for Stream<S, TransitionOutput>
where
    S: Scope<Timestamp = u64>,
{
    fn density_aggregator(
        &self,
        latency_config: Option<LatencyConfig>,
    ) -> Stream<S, (GridCell, i32)> {
        self.unary_frontier(
            Exchange::new(move |(cell, _, _, _): &TransitionOutput| xxh3_64(cell.to_bytes())),
            "DensityAggregator",
            |_cap, _operator_info| {
                let mut grid: HashMap<GridCell, Density> = HashMap::new();
                let mut notificator = FrontierNotificator::default();
                let mut update_buffer: HashMap<u64, HashMap<GridCell, Density>> = HashMap::new();

                move |(input, frontier),
                      output: &mut OutputBuilderSession<
                    '_,
                    u64,
                    CapacityContainerBuilder<Vec<_>>,
                >| {
                    input.for_each_time(|time, data| {
                        for deltas in data {
                            for (grid_idx, delta, _, ingest_time) in deltas {
                                // Measure latency if configured and ingest_time is present
                                if let (Some(cfg), Some(ingest_nanos)) =
                                    (&latency_config, ingest_time)
                                {
                                    // Probabilistic sampling with fastrand
                                    if cfg.sample_rate == 1.0
                                        || cfg.rng.borrow_mut().f64() < cfg.sample_rate
                                    {
                                        let now_nanos = cfg.epoch.elapsed().as_nanos() as u64;
                                        let latency_nanos = now_nanos - *ingest_nanos;
                                        if latency_nanos > 0 {
                                            // Record in histogram (microseconds for better range)
                                            let latency_us = latency_nanos / 1000;
                                            let _ = cfg.histogram.borrow_mut().record(latency_us);
                                        }
                                    }
                                }

                                let buffer_count = update_buffer
                                    .entry(*time.time())
                                    .or_default()
                                    .entry(*grid_idx)
                                    .or_insert(0);
                                *buffer_count += *delta as i32;
                            }
                        }
                        notificator.notify_at(time.retain());
                    });

                    notificator.for_each(&[frontier], |time, _notificator| {
                        let mut session = output.session(&time);
                        if let Some(update_map) = update_buffer.remove(time.time()) {
                            for (grid_idx, update) in update_map.into_iter() {
                                let grid_entry = grid.entry(grid_idx).or_insert(0);
                                *grid_entry += update;
                                session.give((grid_idx, *grid_entry));
                                if grid_entry <= &mut 0 {
                                    grid.remove(&grid_idx);
                                }
                            }
                        }
                    });
                }
            },
        )
    }
}
