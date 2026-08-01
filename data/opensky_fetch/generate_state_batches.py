from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import polars as pl
import json
from tqdm import tqdm

def generate_state_batches_from_parquet(input_path: Path, output_path: Path, time_col: str, window: int):
    """
    Converts a Parquet file to an Arrow Stream file with RecordBatches grouped by time windows.
    
    Args:
        input_path (str): Path to the input Parquet file.
        output_path (str): Path to the output Arrow Stream file.
        time_col (str): Name of the timestamp column to group by.
        window (int): Time window size in same units as the timestamp column (e.g., seconds).
    """
    
    df = pl.read_parquet(input_path)
    # check that time_col exists and is of valid type
    if time_col not in df.columns:
        raise ValueError(f"Column {time_col} not found in DataFrame.")
    if df[time_col].dtype.is_temporal():
        df = df.with_columns(pl.col(time_col).cast(pl.Int64))
    
    if not df[time_col].dtype.is_numeric():
        raise ValueError(f"Column {time_col} must be of numeric timestamp type, got {df[time_col].dtype}.")
    
    # We infer schema from the dataframe
    schema = df.to_arrow().schema
    
    start_time = df[time_col].min()
    end_time = df[time_col].max()
    
    with pa.OSFile(str(output_path), 'wb') as sink:
        with pa.ipc.new_stream(sink, schema) as writer:
            
            groups = df.group_by_dynamic(
                time_col, 
                every=f"{window}i", 
                closed='left',
                label='right',
            )
            
            with tqdm(total=end_time - start_time, desc="Writing batches") as pbar:  # pyright: ignore
                for _, data in groups:
                    if data.height == 0:
                        continue
                    
                    arrow_table = data.to_arrow()
                    batch = arrow_table.combine_chunks().to_batches()[0]
                    
                    writer.write_batch(batch)
                    pbar.update(window)

    print(f"Converted {input_path} to {output_path}")


def generate_state_batches_from_parquet_lazy(input_path: Path, output_path: Path, time_col: str, window: int):
    """
    Converts a Parquet file to an Arrow Stream file with RecordBatches grouped by time windows
    using Lazy execution to minimize memory usage.
    """
    
    # 1. Initialize LazyFrame
    lf = pl.scan_parquet(input_path)
    
    # Check schema without loading data
    schema_map = lf.collect_schema()
    if time_col not in schema_map:
        raise ValueError(f"Column {time_col} not found in DataFrame.")

    # Handle Temporal casting lazily
    dtype = schema_map[time_col]
    if dtype.is_temporal():
        lf = lf.with_columns(pl.col(time_col).cast(pl.Int64))
    elif not dtype.is_numeric():
        # Note: In lazy mode, strict type checks often happen at collection, 
        # but we can check the schema map here.
        raise ValueError(f"Column {time_col} must be numeric or temporal, got {dtype}.")

    bounds = lf.select([
        pl.col(time_col).min().alias("start"),
        pl.col(time_col).max().alias("end")
    ]).collect()
    
    start_time = bounds[0, "start"]
    end_time = bounds[0, "end"]

    # setup arrow schema for writing
    arrow_schema = lf.limit(0).collect().to_arrow().schema

    with pa.OSFile(str(output_path), 'wb') as sink:
        with pa.ipc.new_stream(sink, arrow_schema) as writer:
            
            current_time = start_time
            
            # filter the source lazily per window
            with tqdm(total=(end_time - start_time), desc="Writing batches") as pbar:
                while current_time <= end_time:
                    next_time = current_time + window
                    
                    batch_df = lf.filter(
                        (pl.col(time_col) >= current_time) & 
                        (pl.col(time_col) < next_time)
                    ).collect() # Materialize only the specific window

                    if batch_df.height > 0:
                        arrow_table = batch_df.to_arrow()
                        batch = arrow_table.combine_chunks().to_batches()[0]
                        writer.write_batch(batch)
                    
                    pbar.update(window)
                    current_time = next_time

    print(f"Converted {input_path} to {output_path}")