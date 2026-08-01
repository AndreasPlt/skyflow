use timely::dataflow::{Scope, Stream};

use crate::grid::GridCell;

pub trait NoOpSink<S: Scope> {
    /// Attach a no-op sink that discards all output.
    fn noop_sink(&self);
}

impl<S> NoOpSink<S> for Stream<S, (GridCell, i32)>
where
    S: Scope<Timestamp = u64>,
{
    fn noop_sink(&self) {}
}
