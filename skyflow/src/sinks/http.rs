use timely::dataflow::{Scope, Stream};

use crate::config::HttpSinkMode;
use crate::grid::GridCell;

/// HTTP sink for serving output via HTTP endpoints.
///
/// This sink aggregates density data from ALL workers and serves it through
/// a single HTTP endpoint.
///
/// Supported modes:
/// - Polling: GET /density/latest returns the current state as JSON
/// - Streaming: GET /density/stream returns Server-Sent Events (SSE)
pub trait HttpSink<S: Scope> {
    /// Attach an HTTP sink that serves aggregated output on the specified port.
    fn http_sink(&self, base_port: u16, mode: HttpSinkMode, time_resolution: f64);
}

impl<S> HttpSink<S> for Stream<S, (GridCell, i32)>
where
    S: Scope<Timestamp = u64>,
{
    fn http_sink(&self, _base_port: u16, _mode: HttpSinkMode, _time_resolution: f64) {
        todo!("HTTP sink not yet implemented;")
    }
}
