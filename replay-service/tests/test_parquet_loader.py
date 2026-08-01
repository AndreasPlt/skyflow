import polars as pl
import pytest

from app.utils.parquet_loader import load_dataset


# Setup a temporary directory for test files
@pytest.fixture(scope="module")
def temp_data_dir(tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("data")
    return data_dir

@pytest.fixture
def create_test_parquet(temp_data_dir):
    def _create_parquet(filename: str, df: pl.DataFrame):
        path = temp_data_dir / filename
        df.write_parquet(path)
        return path
    return _create_parquet

def test_load_valid_parquet(create_test_parquet):
    """Test loading a valid parquet file."""
    df_data = pl.DataFrame({
        "time": [10, 20, 30],
        "icao24": ["a", "b", "c"],
        "latitude": [1.0, 2.0, 3.0]
    })
    parquet_path = create_test_parquet("valid_data.parquet", df_data)
    
    # Pass "time" as the column
    loaded_df = load_dataset(str(parquet_path), time_column="time")
    
    assert loaded_df.shape == (3, 3)
    assert "time" in loaded_df.columns
    assert loaded_df["time"].dtype == pl.Int64
    assert loaded_df["time"].to_list() == [10, 20, 30] # Check if sorted

def test_load_parquet_with_timestamp_column(create_test_parquet):
    """Test loading a parquet file where time column is named 'timestamp'."""
    df_data = pl.DataFrame({
        "timestamp": [100, 50, 150], # Unsorted to check sort logic
        "icao24": ["x", "y", "z"]
    })
    parquet_path = create_test_parquet("timestamp_data.parquet", df_data)

    # Pass "timestamp" as the column
    loaded_df = load_dataset(str(parquet_path), time_column="timestamp")

    assert loaded_df.shape == (3, 2)
    assert "timestamp" in loaded_df.columns
    assert loaded_df["timestamp"].dtype == pl.Int64
    assert loaded_df["timestamp"].to_list() == [50, 100, 150] # Should be sorted

def test_load_missing_file():
    """Test loading a non-existent parquet file."""
    with pytest.raises(FileNotFoundError):
        load_dataset("non_existent_file.parquet", time_column="time")

def test_load_invalid_schema_no_time_column(create_test_parquet):
    """Test loading a parquet file without a 'time' or 'timestamp' column."""
    df_data = pl.DataFrame({
        "icao24": ["a", "b"],
        "value": [1, 2]
    })
    parquet_path = create_test_parquet("no_time_col.parquet", df_data)
    
    with pytest.raises(ValueError, match="Dataset must contain time column 'time'"):
        load_dataset(str(parquet_path), time_column="time")

def test_load_parquet_with_datetime_time_column(create_test_parquet):
    """Test loading a parquet file with a datetime 'time' column, expecting conversion to Int64."""
    from datetime import datetime, timezone
    dt_data = [
        datetime(2023, 1, 1, 0, 0, 10, tzinfo=timezone.utc),
        datetime(2023, 1, 1, 0, 0, 20, tzinfo=timezone.utc)
    ]
    df_data = pl.DataFrame({
        "time": dt_data,
        "icao24": ["test1", "test2"]
    })
    parquet_path = create_test_parquet("datetime_data.parquet", df_data)

    loaded_df = load_dataset(str(parquet_path), time_column="time")
    
    assert loaded_df["time"].dtype == pl.Int64
    assert loaded_df["time"].to_list() == [1672531210, 1672531220] # Unix timestamps in seconds