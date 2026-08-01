pub mod file;
pub mod http;
pub mod noop;

// Re-export sink traits for convenient use
pub use file::FileSink;
pub use http::HttpSink;
pub use noop::NoOpSink;
