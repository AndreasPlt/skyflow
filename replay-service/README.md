# OpenSky Network Live API Mock (Replay Service)

This service replicates the behavior of the OpenSky Network Live API using historical data. It allows for deterministic and repeatable high-load benchmarking of real-time flight data analytics engines, avoiding rate-limiting issues and ensuring consistent data for comparative analyses (e.g., Rust vs. Flink).

## Purpose
- Replay historical OpenSky Network flight data.
- Provide a stable and deterministic data source for benchmarking.
- Mimic the OpenSky Network's `/api/states/all` endpoint via a RESTful interface.

## Usage

**Prerequisites:**
- Docker (for containerized deployment)
- `uv` (for Python environment management if running locally for development)
- A pre-downloaded historical dataset in Parquet format (can be generated using the scripts in `../data/`).

### Running the Service (Docker)
The service is designed to be run as a Docker container. Example usage with `docker-compose`:

```bash
# Example: Start the service with default configuration (real-time replay)
docker-compose up -d
```

You can specify different configurations via `docker-compose` override files found in `compose/`:
```bash
# Example: Start the service with fast replay configuration
docker-compose -f compose/docker-compose.fast.yml up -d
```

### API Endpoints
The service exposes the following REST endpoints:
- `GET /api/states/all`: Provides the current state vectors of all flights at the current time, on an internal simulation clock. This mimics the [OpenSky Network's State Vectors API](https://opensky-network.org/apidoc/rest.html#state-vectors).
- `GET /api/replay/stream`: Streams state vectors over time, simulating real-time data flow. 
- `GET /api/replay/session/{session_id}/poll"`: Allows for polling only new data since the last poll for a given session. Sessions are created via `POST /api/replay/session`, returning a session ID.

### Configuration
Configurable parameters allow you to adjust the replay behavior. While some parameters can be adjusted per request (e.g., via query parameters; see the corresponding API endpoint), others are set globally via environment variables, such as:
- `DATA_PATH`: Path to the Parquet file containing the historical data. Default: `/data/opensky.parquet`.
- `TIME_COLUMN`: The name of the column representing the timestamp. Default: `time`.
- `AIRCRAFT_ID_COLUMN`: The name of the column representing the aircraft identifier. Default: `icao24`.
- `SIM_START_TIME`: Start time of the simulation (epoch seconds). If `None`, starts from the earliest time in the dataset. Can be overridden per request.
- `SPEED_FACTOR`: Speed of replay (1.0 = real-time, 2.0 = 2x speed, etc.). Can be overridden per request.
- `RESOLUTION`: Resolution in seconds for querying states (similar to OpenSky's API).


### Data Source
Historical data can be generated using the scripts located in the `../data/` directory. Refer to `../data/README.md` for instructions on how to download and process OpenSky Network historical data into the required Parquet format.
