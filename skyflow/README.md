# SkyFlow: Distributed Flight Data Analytics (Rust/Timely Dataflow)

This directory contains the core analytics engine for SkyFlow, implemented in Rust using the Timely Dataflow framework. It processes ADS-B flight state vectors in real-time to perform analyses such as spatial density tracking and grid transition detection.

## Architecture
The system is designed as a streaming dataflow pipeline with the following stages:

1.  **Ingestion:** Data is ingested either from in-memory Arrow IPC files for high-performance replay or via HTTP streams/polling from external sources like the Data Source Simulator.
2.  **Operators (Timely Dataflow):**
    *   **Data Source:** Emits `StateVector` records, timestamped by their generation time.
    *   **Grid Mapping:** Converts aircraft coordinates (latitude/longitude) into discrete grid cells (e.g., using a simple grid logic).
    *   **Density Analysis:** Calculates and tracks the number of aircraft per grid cell over time using sliding windows.
    *   **Transition Detection:** Identifies when aircraft move across grid boundaries.
3.  **Sinks:** Processed data can be output to various destinations, including file sinks for persistence or HTTP sinks for real-time visualization.

## Building and Running

### Prerequisites
*   Rust (stable)
*   An external data source (e.g., the replay service from `../replay-service/`) or a sample Arrow file (see `../data/`).

### Commands
The `justfile` provides recipes for running various benchmarks. The most important commands are listed below.

*   **`just run-file-parallel [NUM_WORKERS]`**: Measures throughput versus the number of worker threads using a large, local Arrow dataset.
    ```bash
    # Example: Run with 4 worker threads
    just run-file-parallel 4
    ```

*   **`just run-large-*-res`**: A family of recipes to measure the impact of grid resolution on throughput.
    ```bash
    # Examples:
    just run-large-very-high-res # 0.001 degrees
    just run-large-high-res     # 0.01 degrees
    just run-large-low-res      # 1.0 degrees
    ```

*   **`just run-large-ttl-*`**: A family of recipes to measure the impact of state time-to-live (TTL) on throughput.
    ```bash
    # Examples:
    just run-large-ttl-1  # 1-second TTL
    just run-large-ttl-60 # 60-second TTL
    ```

*   **`just latency-http`**: Measures end-to-end event latency, ingesting data from the HTTP replay service.
    ```bash
    just latency-http
    ```
For a complete list of all available commands and configurations, refer to the `justfile`.


## Key Components
*   **`src/main.rs`**: The primary executable, setting up the Timely Dataflow computation.
*   **`src/operators/`**: Contains custom Timely Dataflow operators (e.g., `adsb_source.rs`, `density_aggregator.rs`, `detect_grid_transitions.rs`).
*   **`src/ingest/`**: Client implementations for external data sources (e.g., `client.rs` for HTTP polling/streaming).
*   **`src/states.rs`**: Data models for `States` and `StateVector` records.
