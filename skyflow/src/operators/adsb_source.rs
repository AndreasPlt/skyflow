use std::sync::Arc;

use timely::container::CapacityContainerBuilder;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{OperatorInfo, OutputBuilderSession, source};
use timely::dataflow::{Scope, Stream};

use crate::config::{FileSourceConfig, HttpSourceConfig};
use crate::ingest::{client::Client, file_source::load_from_arrow, flight_source::FlightSource};
use crate::states::{StateVector, States};

pub trait AdsbSourceBuilder<S: Scope> {
    fn adsb_source_in_mem(
        &mut self,
        file_config: FileSourceConfig,
        time_resolution: f64,
        latency_epoch: Option<std::time::Instant>,
        preloaded_data: Option<Vec<States>>,
    ) -> Stream<S, StateVector>;

    /// Parallel file source: each worker processes a subset of batches (round-robin).
    /// Requires shared data via Arc for memory efficiency.
    fn adsb_source_parallel(
        &mut self,
        file_config: FileSourceConfig,
        time_resolution: f64,
        latency_epoch: Option<std::time::Instant>,
        shared_data: Arc<Vec<States>>,
    ) -> Stream<S, StateVector>;

    fn adsb_source<C>(
        &mut self,
        client_config: HttpSourceConfig,
        time_resolution: f64,
        latency_epoch: Option<std::time::Instant>,
    ) -> Stream<S, StateVector>
    where
        C: Client + 'static;
}

impl<S> AdsbSourceBuilder<S> for S
where
    S: Scope<Timestamp = u64>,
{
    fn adsb_source_in_mem(
        &mut self,
        file_config: FileSourceConfig,
        time_resolution: f64,
        latency_epoch: Option<std::time::Instant>,
        preloaded_data: Option<Vec<States>>,
    ) -> Stream<S, StateVector> {
        let worker_index = self.index();

        let loaded_data = {
            if worker_index != 0 {
                None
            } else if let Some(data) = preloaded_data {
                Some(data.into_iter())
            } else {
                let loaded_data = load_from_arrow(&file_config).unwrap();
                println!("Succesfully loaded data...");
                Some(loaded_data.into_iter())
            }
        };

        source(self, "AdsbSourceInMem", |capability, info| {
            // Create an iterator over our RAM buffer
            let activator = self.activator_for(info.address);

            let mut state = loaded_data.map(|it| (capability, it));

            move |output| {
                // If state is None, we are done (or never started). Do nothing.
                if state.is_none() {
                    return;
                }
                let mut done = false;
                if let Some((c, iterator)) = state.as_mut() {
                    let fuel = file_config.fuel;
                    for _ in 0..fuel {
                        match iterator.next() {
                            Some(mut states) => {
                                let ts = (states.time / time_resolution).trunc() as u64;
                                if let Some(epoch) = latency_epoch {
                                    for sv in states.states.iter_mut() {
                                        sv.ingest_time_nanos =
                                            Some(epoch.elapsed().as_nanos() as u64);
                                    }
                                }
                                output
                                    .session(&c.delayed(&ts))
                                    .give_container(&mut states.states);
                                c.downgrade(&ts);
                            }
                            None => {
                                // Data exhausted. Drop capability to stop the flow.
                                done = true;
                                break;
                            }
                        }
                    }
                    if !done {
                        activator.activate();
                    } else {
                        state = None;
                    }
                }
            }
        })
    }

    fn adsb_source_parallel(
        &mut self,
        file_config: FileSourceConfig,
        time_resolution: f64,
        latency_epoch: Option<std::time::Instant>,
        shared_data: Arc<Vec<States>>,
    ) -> Stream<S, StateVector> {
        let worker_index = self.index();
        let num_workers = self.peers();

        source(self, "AdsbSourceParallel", |capability, info| {
            let activator = self.activator_for(info.address);
            // Start at worker_index, increment by num_workers each iteration
            let mut state = Some((capability, shared_data, worker_index));

            move |output| {
                if let Some((c, data, batch_idx)) = state.as_mut() {
                    let fuel = file_config.fuel;
                    for _ in 0..fuel {
                        if *batch_idx >= data.len() {
                            state = None;
                            return;
                        }

                        let states = &data[*batch_idx];
                        let ts = (states.time / time_resolution).trunc() as u64;

                        // Clone and stamp ingest time for all StateVectors in this batch
                        let mut my_states: Vec<StateVector> = states.states.clone();
                        if let Some(epoch) = latency_epoch {
                            for sv in my_states.iter_mut() {
                                sv.ingest_time_nanos = Some(epoch.elapsed().as_nanos() as u64);
                            }
                        }

                        output
                            .session(&c.delayed(&ts))
                            .give_container(&mut my_states);
                        c.downgrade(&ts);

                        // Skip to next batch assigned to this worker
                        *batch_idx += num_workers;
                    }
                    activator.activate();
                }
            }
        })
    }

    fn adsb_source<C>(
        &mut self,
        client_config: HttpSourceConfig,
        time_resolution: f64,
        latency_epoch: Option<std::time::Instant>,
    ) -> Stream<S, StateVector>
    where
        C: Client + 'static,
    {
        let worker_index = self.index();

        source(
            self,
            "AdsbSource",
            |capability: Capability<_>, info: OperatorInfo| {
                // STATE: The capability we hold to send data
                let activator = self.activator_for(info.address);

                let mut state = {
                    if worker_index != 0 {
                        None
                    } else {
                        Some((capability, FlightSource::<C>::new(client_config)))
                    }
                };

                // let flight_source: FlightSource<C> = FlightSource::new(client_config);

                // The Closure: Runs repeatedly by the worker
                move |output: &mut OutputBuilderSession<
                    '_,
                    _,
                    CapacityContainerBuilder<Vec<StateVector>>,
                >| {
                    if let Some((c, flight_source)) = state.as_mut() {
                        match flight_source.next_batch() {
                            Ok(Some(mut state)) => {
                                let ts = (state.time / time_resolution).trunc() as u64;
                                if let Some(epoch) = latency_epoch {
                                    for sv in state.states.iter_mut() {
                                        sv.ingest_time_nanos =
                                            Some(epoch.elapsed().as_nanos() as u64);
                                    }
                                }
                                output
                                    .session(&c.delayed(&ts))
                                    .give_container(&mut state.states);
                                activator.activate();
                                c.downgrade(&ts);
                            }
                            Ok(None) => {
                                // empty currently
                                activator.activate_after(std::time::Duration::from_millis(100));
                            }
                            Err(_e) => {
                                // (probably) permanently disconnected
                                state = None;
                            }
                        }
                    }
                }
            },
        )
    }
}
