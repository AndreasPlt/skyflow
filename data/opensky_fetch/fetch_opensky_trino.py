
from datetime import datetime, timezone
from pathlib import Path
import tempfile

import polars as pl
from pyopensky.trino import Trino

from opensky_fetch.constants import TRINO_DIR, SCHEMA_OVERRIDES
from opensky_fetch.common import filter_df, get_region_string, construct_parquet_filename

UTC = timezone.utc
    
def build_trino_query(
    hour_ts: int,
    bbox: tuple[float, float, float, float] | None = None,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    recent_contact: bool = True,
) -> str:
    """
    Creates a SQL query string for fetching data from Trino for a single hour timestamp
    and optional geographic bounds.
    """
    if start_dt is not None and start_dt.tzinfo != UTC:
        raise ValueError("start_dt must be in UTC timezone.")
    if end_dt is not None and end_dt.tzinfo != UTC:
        raise ValueError("end_dt must be in UTC timezone.")

    hour_filter = f"""
    hour = {hour_ts}
    """

    if bbox is not None:
        lat_min, lon_min, lat_max, lon_max = bbox
        bbox_filter = f"""
        AND lat BETWEEN {lat_min} AND {lat_max}
        AND lon BETWEEN {lon_min} AND {lon_max}
        """
    else:
        bbox_filter = ""
    
    if recent_contact:
        contact_filter = """
        AND time - lastcontact <= 15
        """
    else:
        contact_filter = ""
        
    time_filter = ""
    if start_dt is not None:
        time_filter += f" AND time >= {start_dt.timestamp()} "
    if end_dt is not None:
        time_filter += f" AND time < {end_dt.timestamp()} "

    query = f"""
    SELECT *
    FROM state_vectors_data4
    WHERE {hour_filter} {bbox_filter} {contact_filter} {time_filter}
    """
    
    return query

def download_chunk_to_parquet(
    client: Trino,
    query: str,
    output_dir: Path,
):
    """
    Fetches data from Trino for a specified query, and saves it as a temporary Parquet file.
    
    Args:
        client (Trino): Trino client instance.
        query (str): SQL query string.
        output_dir (Path): Directory to save the Parquet file.
    """
    df = client.query(query)
    
    if df is None or df.empty:
        raise RuntimeError("No data fetched for the specified query.")
        
    pl_df = pl.from_pandas(df)
    arg_hash = hash(query)
    file_name = Path(f"{arg_hash}.parquet")
    output_path = output_dir / file_name
    
    print(f"Saving query data to {output_path}...")
    pl_df.write_parquet(output_path)
    print("Save complete.")
    return output_path

def download_raw_chunks(
    start_dt: datetime, 
    end_dt: datetime,
    output_dir: Path,
    bbox: tuple[float, float, float, float] | None = None,
    chunk_duration: int = 1800,
) -> pl.LazyFrame:
    """
    Downloads raw data chunks from Trino for the specified time period and optional geographic bounds. Each chunk is saved as a Parquet file.
    """
    if start_dt.tzinfo != UTC or end_dt.tzinfo != UTC:
        raise ValueError("start_dt and end_dt must be in UTC timezone.")
    if 3600 % chunk_duration != 0:
        raise ValueError("time_chunk must evenly divide 3600 seconds (1 hour).")

    paths = []
    chunk_start = int(start_dt.replace(minute=0, second=0, microsecond=0).timestamp())
    
    client = Trino()
    end_ts = int(end_dt.timestamp())

    total_chunks = (end_ts - chunk_start + chunk_duration - 1) // chunk_duration
        
    while chunk_start < end_ts:
        chunk_end = min(
            chunk_start + chunk_duration,
            end_ts,
        )
        curr_hour = chunk_start - (chunk_start % 3600)
        print(f"Downloading chunk: {datetime.fromtimestamp(chunk_start, UTC)} to {datetime.fromtimestamp(chunk_end, UTC)}...")
        query = build_trino_query(
            hour_ts=curr_hour,
            start_dt=datetime.fromtimestamp(chunk_start, UTC),
            end_dt=datetime.fromtimestamp(chunk_end, UTC),
            bbox=bbox,
        )
        path = download_chunk_to_parquet(client, query, output_dir)
        print(f"Downloaded chunk saved to {path}.")
        paths.append(path)
        
        chunk_start += chunk_duration

    pl_df = pl.scan_parquet(paths)
    
    return pl_df


def fetch_trino_period(
    start_dt: datetime, 
    end_dt: datetime,
    output_dir: Path = TRINO_DIR,
    bbox: tuple[float, float, float, float] | None = None,
    force: bool = False,
) -> Path:
    """
    Fetches data from Trino for a specified time period and optional geographic bounds,
    cleans it in-memory, and saves it as a Parquet file.
    """
    # check if file exists
    region_str = get_region_string(bbox)
    filename = construct_parquet_filename("trino", region_str, start_dt, end_dt)
    output_path = output_dir / filename
    if output_path.exists() and not force:
        print(f"File {output_path} already exists. Skipping fetch.")
        return output_path
    
    # check that datetimes have correct timezone info
    if start_dt.tzinfo != UTC:
        start_dt = start_dt.astimezone(UTC)
        print(f"Warning: start_dt is not in UTC timezone. Converted to UTC ({start_dt}).")
    if end_dt.tzinfo != UTC:
        end_dt = end_dt.astimezone(UTC)
        print(f"Warning: end_dt is not in UTC timezone. Converted to UTC ({end_dt}).")
    
    tmp_dir = Path(tempfile.mkdtemp())
    with tempfile.TemporaryDirectory(prefix='opensky_trino') as tmpdirname:
        tmp_dir = Path(tmpdirname)
        print(f"Using temporary directory {tmp_dir} for intermediate files.")
        
        # Download raw data chunks
        pl_df = download_raw_chunks(start_dt, end_dt, tmp_dir, bbox)
        
        # Apply schema overrides
        for col_name, dtype in SCHEMA_OVERRIDES.items():
            if col_name in pl_df.collect_schema().names():
                pl_df = pl_df.with_columns(pl.col(col_name).cast(dtype))
        
        pl_df = filter_df(pl_df)
        pl_df = pl_df.sort(by=pl.col('time'))
        
        # Construct filename and save
        output_dir.mkdir(parents=True, exist_ok=True)
        
        print(f"Saving cleaned data to {output_path}...")
        pl_df.sink_parquet(output_path)
        print("Save complete.")
        return output_path
