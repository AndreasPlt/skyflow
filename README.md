# SkyFlow: Distributed Flight Data Analytics using Timely Dataflow

This repository contains the full project for "SkyFlow: Distributed Flight Data Analytics using Timely Dataflow", an MPhil Advanced Computer Science mini-project at the University of Cambridge.

## Project Goal
To explore and compare `timely-dataflow` (Rust) against industry standards like PySpark for large-scale data processing, focusing on aviation/air traffic management data. The project aims to deepen Rust knowledge through practical dataflow programming.

## Components
The project is structured into several key components:

1.  **Data Source Simulator (`replay-service/`):** A Dockerized service that replicates the OpenSky Network Live API behavior using historical data, enabling deterministic and repeatable high-load benchmarking.
2.  **Core Analytics Engine (`skyflow/`):** Implemented in Rust using `timely-dataflow` for real-time processing of flight state vectors, including spatial density analysis and collision detection.
3.  **Comparative Baseline (`skyflow_flink/`):** An Apache Flink implementation of the density analysis logic for performance comparison against the Rust/Timely engine.
4.  **Data Acquisition (`data/`):** Scripts to fetch and prepare historical OpenSky Network data.
5.  **Scripts (`scripts/`):** Various utility scripts for analysis, plotting, and inspection.

For more detailed information on each component, please refer to their respective `README.md` files.
