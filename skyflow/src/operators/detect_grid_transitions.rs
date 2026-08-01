use std::collections::BTreeMap;
use std::collections::{HashMap, hash_map::Entry};

use bytemuck::bytes_of;
use serde::{Deserialize, Serialize};
use timely::ExchangeData;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::generic::operator::Operator;
use timely::dataflow::{Scope, Stream};
use xxhash_rust::xxh3::xxh3_64;

use crate::grid::GridCell;
use crate::states::{IcaoAddr, Trackable};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Reason {
    Transition,
    Entry,
    Land,
    Timeout,
}

/// Output tuple: (GridCell, delta, Reason, ingest_time_nanos)
/// ingest_time_nanos is None for timeout events (excluded from latency measurement)
pub type TransitionOutput = (GridCell, i8, Reason, Option<u64>);

pub trait DetectGridTransitions<S: Scope, D> {
    /// Filters raw updates to emit differential changes only when entities cross grid boundaries.
    /// Grid boundaries are defined by the resolution parameter.
    ///
    /// This operator maintains stateful sessions for each entity to detect spatial transitions.
    /// It handles four specific scenarios:
    /// * **Transition**: Emits `(Old, -1)` and `(New, 1)` when the grid cell index changes.
    /// * **Entry**: Emits `(New, 1)` when an entity is seen for the first time.
    /// * **Exit**: Emits `(Last, -1)` when an entity lands or times out (ghost detection).
    /// * **Reordering**: Silently drops updates with timestamps older than the last seen state.
    ///
    /// If `remove_landed` is true, flights are removed from the grid when they land.
    /// If false, landed flights continue to be tracked.
    ///
    /// The output includes the ingest_time_nanos from the triggering event for latency measurement.
    /// Timeout events have ingest_time_nanos = None (excluded from latency measurement).
    fn detect_grid_transitions(
        &self,
        resolution: f32,
        ttl: u64,
        remove_landed: bool,
    ) -> Stream<S, TransitionOutput>;
}

impl<S, D> DetectGridTransitions<S, D> for Stream<S, D>
where
    S: Scope<Timestamp = u64>,
    D: ExchangeData + Trackable,
{
    fn detect_grid_transitions(
        &self,
        resolution: f32,
        ttl: u64,
        remove_landed: bool,
    ) -> Stream<S, TransitionOutput> {
        self.unary_frontier(
            Exchange::new(|x: &D| xxh3_64(bytes_of(&x.icao24()))),
            "DetectGridTransitions",
            |_capability, _op_info| {
                let mut prev_states: HashMap<IcaoAddr, (D, u64)> = HashMap::new();
                let mut timeout_queue: BTreeMap<u64, Vec<IcaoAddr>> = BTreeMap::new();
                let mut retained_cap = Some(_capability);

                move |(input, frontier), output| {
                    input.for_each_time(|cap, data| {
                        let arrival_time = cap.time();

                        let mut session = output.session(&cap);
                        for planes in data {
                            for plane in planes.iter() {
                                let is_on_ground = plane.is_on_ground().unwrap_or(true);

                                // backwards time/none check: make sure that we are not updating using "out-dated" positions
                                if let Some((prev, _)) = prev_states.get(&plane.icao24())
                                    && prev.time_position() >= plane.time_position()
                                {
                                    continue;
                                }

                                let ingest_time = plane.ingest_time_nanos();
                                match prev_states.entry(plane.icao24()) {
                                    Entry::Occupied(o) if is_on_ground && remove_landed => {
                                        // flight landed, don't track anymore
                                        let (prev, _) = o.remove();
                                        session.give((
                                            prev.get_grid_cell_index(resolution).unwrap(),
                                            -1,
                                            Reason::Land,
                                            ingest_time,
                                        ));
                                        continue;
                                    }
                                    Entry::Occupied(mut o) => {
                                        // flight update
                                        let (prev, _) = o.insert((plane.clone(), *arrival_time));
                                        if plane.get_grid_cell_index(resolution).unwrap()
                                            != prev.get_grid_cell_index(resolution).unwrap()
                                        {
                                            session.give((
                                                prev.get_grid_cell_index(resolution).unwrap(),
                                                -1,
                                                Reason::Transition,
                                                None,
                                            ));
                                            session.give((
                                                plane.get_grid_cell_index(resolution).unwrap(),
                                                1,
                                                Reason::Transition,
                                                ingest_time,
                                            ));
                                        }
                                    }
                                    Entry::Vacant(v) if !is_on_ground || !remove_landed => {
                                        // flight seen first time
                                        session.give((
                                            plane.get_grid_cell_index(resolution).unwrap(),
                                            1,
                                            Reason::Entry,
                                            ingest_time,
                                        ));
                                        v.insert((plane.clone(), *arrival_time));
                                    }
                                    _ => {}
                                };

                                if ttl > 0 {
                                    let expiry = arrival_time + ttl;
                                    timeout_queue
                                        .entry(expiry)
                                        .or_default()
                                        .push(plane.icao24());
                                }
                            }
                        }
                    });

                    let input_frontier = frontier.frontier().first().cloned();
                    let current_time = input_frontier.unwrap_or(u64::MAX);

                    let non_expired = timeout_queue.split_off(&current_time);

                    for (expiry, icaos) in timeout_queue.iter() {
                        for icao in icaos.iter() {
                            let is_ghost = match prev_states.get(icao) {
                                None => false, // already deleted
                                Some((_, last_arrival)) => (last_arrival + ttl) <= *expiry,
                            };
                            if is_ghost && let Some((dead_plane, _)) = prev_states.remove(icao) {
                                output
                                    .session(&retained_cap.as_ref().unwrap().delayed(expiry))
                                    .give((
                                        dead_plane.get_grid_cell_index(resolution).unwrap(),
                                        -1,
                                        Reason::Timeout,
                                        None, // Timeout events excluded from latency measurement
                                    ));
                            }
                        }
                    }
                    timeout_queue = non_expired;
                    // check if any work is left to do
                    if input_frontier.is_none() && timeout_queue.is_empty() {
                        retained_cap = None;
                    } else if let Some(cap) = retained_cap.as_mut() {
                        let next_event = timeout_queue
                            .first_key_value()
                            .map(|(t, _)| *t)
                            .unwrap_or(u64::MAX);
                        let target = std::cmp::min(current_time, next_event);
                        if cap.time() < &target && target != u64::MAX {
                            cap.downgrade(&target);
                        }
                    }
                }
            },
        )
    }
}
