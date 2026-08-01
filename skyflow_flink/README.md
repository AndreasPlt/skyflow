# SkyFlow: Apache Flink Implementation

This directory contains the Apache Flink implementation of the SkyFlow project, serving as a comparative baseline for the primary Rust-based analytics engine. It performs real-time flight data analytics, focusing on spatial density tracking.

## Architecture

The system is designed as a streaming dataflow pipeline using Apache Flink:

1.  **Data Source:** Ingests flight data, supporting both file-based replay from Arrow IPC files and real-time streaming from an HTTP source (like the `replay-service`).
2.  **Operators:**
    *   **Grid Mapping:** Maps aircraft coordinates to discrete grid cells.
    *   **Density Analysis:** Aggregates and counts the number of aircraft per grid cell over time.
    *   **Grid Transition Detection:** Detects when an aircraft crosses from one grid cell to another.
3.  **Sinks:** Outputs the results of the analysis, typically to standard output or files.

## Building and Running

### Prerequisites

*   Java Development Kit (JDK) 11 or later
*   Apache Maven
*   An external data source (e.g., the replay service from `../replay-service/`) or a sample Arrow file (see `../data/`).

### Commands
The `justfile` provides recipes for running various benchmarks. The most important commands are listed below.

*   **`just run-file-parallel [NUM_WORKERS]`**: Measures throughput versus the number of worker threads using a large, local Arrow dataset.
    ```bash
    # Example: Run with 4 worker threads
    just run-file-parallel p=4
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

*   **`src/main/java/org/skyflow/FlightDensityJob.java`**: The main entry point for the Flink job, which sets up the dataflow pipeline.
*   **`src/main/java/org/skyflow/operators/`**: Contains custom Flink operators:
    *   `ArrowFileSource.java`: A source for reading data from Arrow IPC files.
    *   `HttpStreamingSource.java`: A source for ingesting data from a real-time HTTP stream.
    *   `DensityAggregator.java`: An operator for aggregating density counts.
    *   `DetectGridTransitions.java`: An operator for detecting grid transitions.
*   **`src/main/java/org/skyflow/types/`**: Defines the data types used in the Flink job, such as `StateVector` and `GridCell`.
*   **`pom.xml`**: The Maven project file, defining dependencies and build configurations.