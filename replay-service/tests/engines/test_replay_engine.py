import pytest
import polars as pl
from unittest.mock import patch, MagicMock
import time

from app.engines.replay_engine import ReplayEngine

@pytest.fixture
def mock_dataframe():
    data = {
        "time": [1000, 1005, 1010, 1010, 1015],
        "icao24": ["a", "b", "c", "d", "e"],
        # ... other columns
        "latitude": [10.0, 11.0, 12.0, 12.1, 13.0],
    }
    df = pl.DataFrame(data).with_columns(pl.col("time").cast(pl.Int64))
    return df

@pytest.fixture
def replay_engine(mock_dataframe):
    # Initialize at 1000. Speed 1.0.
    # We patch time.time to control "now"
    with patch("time.time", return_value=10000.0):
        engine = ReplayEngine(
            data=mock_dataframe,
            start_time=1000,
            speed=1.0,
            time_column="time",
            aircraft_id_col="icao24"
        )
    return engine

def test_initial_state(replay_engine):
    with patch("time.time", return_value=10000.0):
        # At init time (0 elapsed), sim time should be start_time
        assert replay_engine.current_sim_time == 1000.0

def test_time_progression(replay_engine):
    # Advance wall clock by 5s
    with patch("time.time", return_value=10005.0):
        # Sim time should be 1000 + 5 * 1.0 = 1005
        assert replay_engine.current_sim_time == 1005.0

def test_speed_factor(mock_dataframe: pl.DataFrame):
    with patch("time.time", return_value=10000.0):
        engine = ReplayEngine(mock_dataframe, start_time=1000, speed=2.0)
    
    # Advance wall clock by 5s
    with patch("time.time", return_value=10005.0):
        # Sim time should be 1000 + 5 * 2.0 = 1010
        assert engine.current_sim_time == 1010.0

def test_get_updates_since(replay_engine: ReplayEngine):
    # Data: 1000(a), 1005(b), 1010(c,d), 1015(e)
    
    # 1. Advance to 1006. Interval (1000, 1006].
    # Should find 1005(b). (1000 is excluded by 'since' logic usually, let's verify logic)
    # Logic: since < time <= current.
    # If I ask updates since 1000.0 (start), I get 1005.
    # If I want 1000, I should ask updates since < 1000.
    
    with patch("time.time", return_value=10006.0):
        updates, _ = replay_engine.get_updates_since(1000.0)
        assert len(updates) == 1
        assert updates[0]["icao24"] == "b"
        assert updates[0]["time"] == 1005

    # 2. Advance to 1011. Interval (1006, 1011].
    # Should find 1010(c, d).
    with patch("time.time", return_value=10011.0):
        updates, _ = replay_engine.get_updates_since(1006.0)
        assert len(updates) == 2
        icaos = sorted([u["icao24"] for u in updates])
        assert icaos == ["c", "d"]

def test_get_updates_deduplication(mock_dataframe: pl.DataFrame):
    # Data has c, d at 1010. Let's add duplicate for 'c' at 1010 with different val?
    # Or just ensure logic works.
    # Logic: unique(subset=id, keep='last').
    # Let's test distinct logic:
    data = {
        "time": [1000, 1001, 1001],
        "icao24": ["a", "b", "b"], # b updates twice at 1001
        "val": [1, 1, 2]
    }
    df = pl.DataFrame(data).with_columns(pl.col("time").cast(pl.Int64))
    
    with patch("time.time", return_value=10000.0):
        engine = ReplayEngine(df, start_time=1000)
    
    with patch("time.time", return_value=10002.0): # Sim time 1002
        updates, _ = engine.get_updates_since(1000.0)
        # Should get a (1000? No 1000 is start), b (1001).
        # Wait, if I start at 1000, updates since 1000 excludes 1000?
        # Logic: since < time.
        # So yes, 1000 excluded.
        # b at 1001 included.
        # Should get latest b.
        assert len(updates) == 1
        assert updates[0]["icao24"] == "b"
        assert updates[0]["val"] == 2 # The last one
