use std::fs::File;

use arrow::ipc::reader::StreamReader;

use crate::config::FileSourceConfig;
use crate::error::BatchError;
use crate::states::States;

pub fn load_from_arrow(config: &FileSourceConfig) -> Result<Vec<States>, BatchError> {
    let file = File::open(&config.path)?;
    let reader = StreamReader::try_new(file, None)?;

    let mut all_states: Vec<States> = Vec::new();

    for batch_result in reader {
        let batch = batch_result?;
        all_states.push(batch.try_into()?);
    }

    Ok(all_states)
}
