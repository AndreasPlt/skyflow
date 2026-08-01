use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use bytemuck::bytes_of;
use timely::dataflow::operators::{Exchange, Filter, Inspect, Map};
use timely::dataflow::{Scope, Stream};
use xxhash_rust::xxh3::xxh3_64;

use crate::config::{DensityConfig, HttpClientType, SourceConfig};
use crate::ingest::client::{HttpPollingClient, HttpStreamingClient};
use crate::latency::LatencyConfig;
use crate::operators::adsb_source::AdsbSourceBuilder;
use crate::operators::density_aggregator::DensityAggregator;
use crate::operators::detect_grid_transitions::DetectGridTransitions;
use crate::states::{ReducedState, StateVector, States};

pub fn build_source<S>(
    scope: &mut S,
    config: &SourceConfig,
    time_resolution: f64,
    latency_epoch: Option<std::time::Instant>,
    shared_data: Option<Arc<Vec<States>>>,
    preloaded_data: Option<Vec<States>>,
) -> Stream<S, StateVector>
where
    S: Scope<Timestamp = u64>,
{
    match config.clone() {
        SourceConfig::File(file_conf) => {
            if file_conf.parallel {
                // Parallel mode: all workers read from shared Arc
                scope.adsb_source_parallel(
                    file_conf,
                    time_resolution,
                    latency_epoch,
                    shared_data.expect("shared_data required for parallel mode"),
                )
            } else {
                // Single-worker mode: existing behavior
                scope.adsb_source_in_mem(file_conf, time_resolution, latency_epoch, preloaded_data)
            }
        }
        SourceConfig::Http(http_conf) => match http_conf.client_type {
            HttpClientType::Polling => {
                scope.adsb_source::<HttpPollingClient>(http_conf, time_resolution, latency_epoch)
            }
            HttpClientType::Streaming => {
                scope.adsb_source::<HttpStreamingClient>(http_conf, time_resolution, latency_epoch)
            }
        },
    }
}

pub fn build_density_dataflow<S>(
    stream: &Stream<S, StateVector>,
    config: &DensityConfig,
    time_resolution: f64,
    counter: Option<Rc<RefCell<usize>>>,
    latency_config: Option<LatencyConfig>,
) -> Stream<S, (crate::grid::GridCell, i32)>
where
    S: Scope<Timestamp = u64>,
{
    let ttl_steps = (config.ttl as f64 / time_resolution).round() as u64;

    let mut dataflow = stream.exchange(|x| xxh3_64(bytes_of(&x.icao24)));

    // inject counter
    if let Some(c) = counter {
        dataflow = dataflow.inspect_batch(move |_, data| *c.borrow_mut() += data.len());
    }

    dataflow
        .map(ReducedState::from)
        .filter(|x| x.longitude.is_some() && x.latitude.is_some())
        .detect_grid_transitions(config.grid_resolution, ttl_steps, config.remove_landed)
        .density_aggregator(latency_config)
}
