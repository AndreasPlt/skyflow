use std::{error::Error, fmt};

pub fn to_io_err<T: Into<Box<dyn Error + Send + Sync>>>(e: T) -> std::io::Error {
    std::io::Error::other(e)
}

#[derive(Debug)]
pub enum BatchError {
    /// Underlying system IO failed (file not found, permission denied)
    Io(std::io::Error),
    /// Arrow library failed (corrupt IPC stream, schema mismatch)
    Arrow(arrow::error::ArrowError),
    /// The batch schema is valid, but a required column is missing
    MissingColumn(String),
    /// Data content could not be converted (e.g., bad Hex string)
    Parse(String),
}

impl fmt::Display for BatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BatchError::Io(e) => write!(f, "File IO Error: {}", e),
            BatchError::Arrow(e) => write!(f, "Arrow IPC Error: {}", e),
            BatchError::MissingColumn(col) => {
                write!(f, "Schema mismatch: Column '{}' not found", col)
            }
            BatchError::Parse(msg) => write!(f, "Data Parsing Error: {}", msg),
        }
    }
}

impl std::error::Error for BatchError {
    // source() is optional but highly recommended for chaining errors
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BatchError::Io(e) => Some(e),
            BatchError::Arrow(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for BatchError {
    fn from(err: std::io::Error) -> Self {
        BatchError::Io(err)
    }
}

impl From<arrow::error::ArrowError> for BatchError {
    fn from(err: arrow::error::ArrowError) -> Self {
        BatchError::Arrow(err)
    }
}
