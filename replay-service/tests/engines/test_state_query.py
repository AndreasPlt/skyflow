import pytest
import polars as pl
from unittest.mock import patch, MagicMock
import time
from datetime import datetime, timedelta

from app.engines import StateQueryEngine
from app.models import StateVector

# Fixture for a base test DataFrame
@pytest.fixture
def mock_dataframe():
    data = {
        "time": [1000, 1000, 1002, 1004, 1004, 1006],
        "icao24": ["a", "b", "c", "d", "e", "f"],
        "latitude": [10.0, 11.1, 11.0, 12.0, 12.1, 13.0],
        "longitude": [10.0, 11.1, 11.0, 12.0, 12.1, 13.0],
        "baro_altitude": [100.0, 100.0, 110.0, 120.0, 120.0, 130.0],
        "on_ground": [False, False, False, False, False, False],
        "velocity": [10.0, 10.0, 11.0, 12.0, 12.0, 13.0],
        "true_track": [90.0, 90.0, 91.0, 92.0, 92.0, 93.0],
        "vertical_rate": [0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        "squawk": ["1000", "1001", "1002", "1003", "1004", "1005"],
        "spi": [False, False, False, False, False, False],
        "position_source": [0, 0, 0, 0, 0, 0],
        "category": [10, 11, None, 12, 13, None], # category can be None
        "callsign": [None, None, None, None, None, None],
        "origin_country": ["US", "US", "US", "US", "US", "US"],
        "time_position": [1000, 1000, 1001, 1002, 1002, 1003],
        "last_contact": [1000, 1000, 1001, 1002, 1002, 1003],
        "sensors": [None, None, None, None, None, None],
        "geo_altitude": [None, None, None, None, None, None],
    }
    df = pl.DataFrame(data)
    return df

@pytest.fixture
def replay_engine(mock_dataframe):
    return StateQueryEngine(mock_dataframe, start_time=1000, speed_factor=1.0, time_column="time", aircraft_id_col="icao24")

def test_engine_initialization(replay_engine, mock_dataframe):
    """Test engine initializes with correct boundaries and speed."""
    assert replay_engine.min_sim_time == mock_dataframe["time"].min()
    assert replay_engine.max_sim_time == mock_dataframe["time"].max()
    assert replay_engine.sim_start_time == 1000
    assert replay_engine.speed_factor == 1.0
    
    assert replay_engine.wall_start_time is None
    replay_engine.reset()
    assert replay_engine.wall_start_time is not None

def test_get_simulation_time_advances_correctly(replay_engine):
    """Test that simulation time advances with wall-clock time."""
    with patch('time.time', return_value=replay_engine.wall_start_time):
        initial_sim_time = replay_engine.get_simulation_time()
        assert initial_sim_time == replay_engine.sim_start_time

    # Advance wall clock by 1 second
    with patch('time.time', return_value=replay_engine.wall_start_time + 1):
        advanced_sim_time = replay_engine.get_simulation_time()
        assert advanced_sim_time == replay_engine.sim_start_time + 1 # 1s wall time * 1.0 speed

def test_get_simulation_time_with_speed_factor(mock_dataframe):
    """Test simulation time advances with a different speed factor."""
    engine_2x = StateQueryEngine(mock_dataframe, start_time=1000, speed_factor=2.0, time_column="time", aircraft_id_col="icao24")
    engine_2x.reset()
    assert engine_2x.wall_start_time is not None
    with patch('time.time', return_value=engine_2x.wall_start_time + 1):
        sim_time = engine_2x.get_simulation_time()
        assert sim_time == engine_2x.sim_start_time + 2 # 1s wall time * 2.0 speed

def test_query_states_basic(replay_engine):
    """Test basic query for a specific timestamp."""
    states = replay_engine.query_states(timestamp=1000)
    assert len(states) == 2
    assert states[0]["icao24"] == "a"
    assert states[1]["icao24"] == "b"

    states_at_1002 = replay_engine.query_states(timestamp=1002)
    assert len(states_at_1002) == 1
    assert states_at_1002[0]["icao24"] == "c"

    states_at_1006 = replay_engine.query_states(timestamp=1006)
    assert len(states_at_1006) == 1
    assert states_at_1006[0]["icao24"] == "f"

def test_query_states_icao24_filter(replay_engine):
    """Test filtering by icao24."""
    states = replay_engine.query_states(timestamp=1000, icao24="a")
    assert len(states) == 1
    assert states[0]["icao24"] == "a"

    states_none = replay_engine.query_states(timestamp=1000, icao24="z")
    assert len(states_none) == 0

def test_query_states_spatial_filter(replay_engine):
    """Test spatial filtering (lamin, lomin, lamax, lomax)."""
    # Query for latitude between 10.5 and 11.5, longitude between 10.5 and 11.5
    states = replay_engine.query_states(
        timestamp=1001,
        lamin=10.5, lomin=10.5, lamax=11.5, lomax=11.5
    )
    assert len(states) == 1
    assert states[0]["icao24"] == "b"

    # Query a wider range for 1002
    states_wide = replay_engine.query_states(
        timestamp=1004,
        lamin=11.5, lomin=11.5, lamax=12.5, lomax=12.5
    )
    assert len(states_wide) == 2 # "d" and "e"
    assert states_wide[0]["icao24"] == "d"

def test_query_states_no_results(replay_engine):
    """Test querying a time with no states."""
    states = replay_engine.query_states(timestamp=999) # Before min_sim_time
    assert len(states) == 0

def test_no_loop_simulation_continues_after_max(mock_dataframe):
    """Test that simulation stops at max time if loop is False."""
    engine = StateQueryEngine(mock_dataframe, start_time=1000, speed_factor=1.0, time_column="time", aircraft_id_col="icao24")
    engine.reset()
    
    assert engine.wall_start_time is not None
    max_sim_wall_time = engine.wall_start_time + (engine.max_sim_time - engine.sim_start_time)
    
    # Just past the end
    with patch('time.time', return_value=max_sim_wall_time + 1):
        sim_time = engine.get_simulation_time()
        assert sim_time == engine.max_sim_time + 1
