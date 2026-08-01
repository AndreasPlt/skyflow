from typing import overload
import polars as pl
from datetime import datetime
from opensky_fetch.constants import REGIONS, SUBSET_REQUIRED

@overload
def filter_df(df: pl.DataFrame, remove_nan: bool = False) -> pl.DataFrame: ...
@overload
def filter_df(df: pl.LazyFrame, remove_nan: bool = False) -> pl.LazyFrame: ...

def filter_df(df: pl.DataFrame | pl.LazyFrame, remove_nan: bool = False) -> pl.DataFrame | pl.LazyFrame:
    """Applies common filtering to the dataframe.

    Args:
        df (pl.DataFrame): Input dataframe.

    Returns:
        pl.DataFrame: Filtered dataframe.
    """
    cols = df.columns if isinstance(df, pl.DataFrame) else df.collect_schema().names()
    if not all(col in cols for col in SUBSET_REQUIRED):
        raise ValueError(f"DataFrame missing required columns {SUBSET_REQUIRED}.")

    df_cleaned = df.drop_nulls(subset=SUBSET_REQUIRED)
    if remove_nan:
        df_cleaned = df_cleaned.drop_nans(subset=SUBSET_REQUIRED)
        
    if isinstance(df, pl.DataFrame):
        original_count = len(df)
        cleaned_count = len(df_cleaned)  # type: ignore
        
        print(f"Filtered DataFrame: {original_count} -> {cleaned_count} records after dropping nulls/nans in {SUBSET_REQUIRED}.")
        
    return df_cleaned

def get_region_string(
    bbox: tuple[float, float, float, float] | None = None,
) -> str:
    """
    Constructs a region string from bounding box coordinates.
    Returns "global" if any coordinate is None.
    """
    if bbox is None:
        return "global"
    try:
        return REGIONS.inverse[bbox]
    except KeyError:
        la_min, la_max, lo_min, lo_max = bbox
        return f"{la_min:.4f}_{la_max:.4f}_{lo_min:.4f}_{lo_max:.4f}"

def construct_parquet_filename(
    source: str,
    region: str,
    start: datetime,
    end: datetime
) -> str:
    """
    Constructs a standardized parquet filename.
    Format: {source}_{region}_{start_str}_{end_str}.parquet
    Date Format: YYYYMMDD-HHMM
    """
    start_str = start.strftime("%Y%m%d-%H%M")
    end_str = end.strftime("%Y%m%d-%H%M")
    return f"{source}_{region}_{start_str}_{end_str}.parquet"