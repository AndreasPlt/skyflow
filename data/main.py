import argparse
from datetime import datetime, timezone
from typing import Literal
from pathlib import Path

# Imports from opensky_fetch package
from opensky_fetch.fetch_opensky_trino import fetch_trino_period
from opensky_fetch.fetch_opensky_public import fetch_public_period
from opensky_fetch.generate_state_batches import generate_state_batches_from_parquet, generate_state_batches_from_parquet_lazy
from opensky_fetch.constants import ARROW_DIR, REGIONS


def run_pipeline(
    start_dt: datetime,
    end_dt: datetime,
    source: Literal["trino", "public"],
    region: str | None = None,
    force: bool = False,
    generate_batches: bool = False,
    time_col: str = "time",
    window: int = 1,
    lazy: bool = False,
):
    if region is not None:
        bbox = REGIONS[region]
    else:
        bbox = None
        
    parquet_path = None
    if source == "trino":
        parquet_path = fetch_trino_period(
            start_dt=start_dt,
            end_dt=end_dt,
            bbox=bbox,
            force=force,
        )
    elif source == "public":
        parquet_path = fetch_public_period(
            start_dt=start_dt,
            end_dt=end_dt,
            bbox=bbox,
            force=force,
        )
    
    if generate_batches and parquet_path is not None:
        print(f"Generating state batches from {parquet_path}...")
        
        # Ensure arrow directory exists
        arrow_dir = ARROW_DIR
        arrow_dir.mkdir(exist_ok=True, parents=True)
        
        arrow_filename = parquet_path.stem + ".arrow"
        arrow_path = arrow_dir / arrow_filename
        
        if lazy:
            generate_state_batches_from_parquet_lazy(
                input_path=parquet_path,
                output_path=arrow_path,
                time_col=time_col,
                window=window,
            )
        else:
            generate_state_batches_from_parquet(
                input_path=parquet_path,
                output_path=arrow_path,
                time_col=time_col,
                window=window,
            )
        

def parse_args():
    parser = argparse.ArgumentParser(description="End-to-End OpenSky Data Pipeline")
    parser.add_argument("--start", type=str, required=True, help="UTC Start time (YYYY-MM-DD_HHMM)")
    parser.add_argument("--end", type=str, required=True, help="UTC End time (YYYY-MM-DD_HHMM)")
    parser.add_argument("--source", type=str, choices=["trino", "public"], required=True, help="Data source")
    parser.add_argument("--region", type=str, choices=list(REGIONS.keys()), help="Region to filter/process")
    parser.add_argument("--force", action="store_true", help="Force re-download and re-processing even if files exist")
    
    # New arguments for batch generation
    parser.add_argument("--generate-batches", action="store_true", help="Generate Arrow state batches after fetching data")
    parser.add_argument("--time-col", type=str, default="time", help="Column name for timestamp (default: time)")
    parser.add_argument("--window", type=int, default=1, help="Time window size in seconds (default: 1)")
    parser.add_argument("--lazy", action="store_true", help="Use lazy API for batch generation")
    
    return parser.parse_args()

def main():
    args = parse_args()
    try:
        start_dt = datetime.strptime(args.start, "%Y-%m-%d_%H%M").replace(tzinfo=timezone.utc)
        end_dt = datetime.strptime(args.end, "%Y-%m-%d_%H%M").replace(tzinfo=timezone.utc)
    except ValueError:
        print("Error: Invalid date format. Use YYYY-MM-DD_HHMM.")
        return
    
    run_pipeline(
        start_dt=start_dt,
        end_dt=end_dt,
        source=args.source,
        region=args.region,
        force=args.force,
        generate_batches=args.generate_batches,
        time_col=args.time_col,
        window=args.window,
        lazy=args.lazy,
    )


if __name__ == "__main__":
    main()
