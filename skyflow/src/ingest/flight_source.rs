use crate::states::States;
use crossbeam_channel::{Receiver, TryRecvError};

use crate::config::HttpSourceConfig;

use super::client::Client;

pub enum NextBatchError {
    Disconnected,
}

pub struct FlightSource<C: Client> {
    _client: C,
    rx: Receiver<States>,
}

impl<C: Client> FlightSource<C> {
    pub fn new(replay_config: HttpSourceConfig) -> Self {
        let _client = C::new(replay_config);
        let rx = _client.run(1024);

        Self { _client, rx }
    }

    pub fn next_batch(&self) -> Result<Option<States>, NextBatchError> {
        match self.rx.try_recv() {
            Ok(s) => Ok(Some(s)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(NextBatchError::Disconnected),
        }
    }
}
