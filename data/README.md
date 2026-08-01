# OpenSky Data Pipeline

This package handles the acquisition, cleaning, and aggregation of historical OpenSky Network flight data for the SkyFlow project.

## Purpose
It automates the data acquisition pipeline:
1.  **Fetch:** Downloads raw data from OpenSky (Public or Trino API).
2.  **Clean:** Filters data by region (e.g., Switzerland, London) and standardizes columns.
3.  **Export:** Aggregates cleaned data into optimized Parquet files for the simulation engine or Arrow IPC files for direct ingestion.

## Usage
**Prerequisites:** [uv](https://github.com/astral-sh/uv) (Python package manager).

### Running the Pipeline
Use `main.py` to run the end-to-end process and create the necessary data:

```bash
# Example: Fetch 1 hour of public data for Switzerland
uv run main.py --start 2017-06-05_1200 --end 2017-06-05_1300 --source public --region switzerland
```

To obtain a global dataset without spatial filtering, omit the `--region` argument:

```bash
# Example: Fetch 1 hour of public data globally
uv run main.py --start 2017-06-05_1200 --end 2017-06-05_1300 --source public
```

### Arguments
*   `--start`: Start time (YYYY-MM-DD_HHMM)
*   `--end`: End time (YYYY-MM-DD_HHMM)
*   `--source`: Data source (`public` or `trino`)
*   `--region`: (Optional) Spatial filter (`switzerland`, `london`, `europe`, `germany`, `usa`)
*   `--generate-batches`: (Optional) Generate Arrow state batches from the fetched data.
*   `--time-col`: (Optional) Column name for timestamp when generating batches (default: `time`).
*   `--window`: (Optional) Time window size in seconds for batch generation (default: `1`).

### Environment Variables (Trino Only)
If using `--source trino`, make sure that the `OPENSKY_USERNAME` and `OPENSKY_PASSWORD` environment variables are set (either via `export` or in an `.env` file, which will be automatically sourced if [`direnv`](https://direnv.net) is activated).
