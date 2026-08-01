import logging
import os

import polars as pl

logger = logging.getLogger("replay_service")

COLUMN_TYPE_CASTS = {
    'lastposupdate': pl.Int64,
    'lastcontact': pl.Int64,
}

def load_dataset(data_path: str, time_column: str) -> pl.DataFrame:
    """
    Loads the OpenSky historical dataset from a Parquet file.

    Args:
        data_path: Path to the .parquet file.
        time_column: The name of the time column to use/enforce.

    Returns:
        pl.DataFrame: The loaded data, sorted by time.
    """
    if not os.path.exists(data_path):
        logger.warning(
            f"Dataset not found at {data_path}. Ensure the volume is mounted or path is correct."
        )
        raise FileNotFoundError(f"Dataset not found at {data_path}")

    logger.info(f"Loading dataset from {data_path}...")

    try:
        df = pl.read_parquet(data_path)
    except Exception as e:
        logger.error(f"Failed to read parquet: {e}")
        raise e

    # Normalize time column name
    if time_column not in df.columns:
        raise ValueError(f"Dataset must contain time column '{time_column}'.")

    # STRICTLY enforce Int64 (Unix Seconds) for time
    # This handles cases where it might be stored as Datetime or Float
    if df[time_column].dtype != pl.Int64:
        logger.info(
            f"Casting '{time_column}' column from {df[time_column].dtype} to Int64..."
        )

        # Handle Datetime types
        if isinstance(df[time_column].dtype, (pl.Datetime, pl.Date)):
            df = df.with_columns(pl.col(time_column).dt.epoch(time_unit="s"))
        else:
            # Float or other
            df = df.with_columns(pl.col(time_column).cast(pl.Int64))
    
    # Apply other necessary type casts
    casts = [
        pl.col(col).cast(dtype) for col, dtype in COLUMN_TYPE_CASTS.items() if col in df.columns
    ]
    if casts:
        df = df.with_columns(casts)

    # Sort by time to ensure binary search or efficient filtering works best
    if not df[time_column].is_sorted():
        logger.info(f"Sorting dataset by {time_column}...")
        df = df.sort(time_column)

    logger.info(
        f"Dataset loaded. {len(df)} rows. Time range: {df[time_column].min()} - {df[time_column].max()}"
    )
    return df