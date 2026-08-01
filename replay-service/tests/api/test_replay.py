import pytest
from fastapi.testclient import TestClient
from unittest.mock import patch, MagicMock
import json
import polars as pl

from app.main import app

# Mock Data
@pytest.fixture(scope="module")
def mock_df():
    data = {
        "time": [1000, 1001, 1002],
        "icao24": ["aaaaaa", "bbbbbb", "cccccc"],
        # Add minimal required fields for StateVector model
        "latitude": [0.0, 0.0, 0.0],
        "longitude": [0.0, 0.0, 0.0],
        "baro_altitude": [0.0, 0.0, 0.0],
        "on_ground": [False, False, False],
        "velocity": [0.0, 0.0, 0.0],
        "true_track": [0.0, 0.0, 0.0],
        "vertical_rate": [0.0, 0.0, 0.0],
        "last_contact": [1000, 1001, 1002],
        "callsign": ["A", "B", "C"],
        "origin_country": ["US", "US", "US"],
        "time_position": [1000, 1001, 1002],
        "sensors": [None, None, None],
        "geo_altitude": [None, None, None],
        "squawk": [None, None, None],
        "spi": [False, False, False],
        "position_source": [0, 0, 0],
        "category": [0, 0, 0]
    }
    return pl.DataFrame(data).with_columns(pl.col("time").cast(pl.Int64))

@pytest.fixture(scope="module")
def client(mock_df):
    with patch("app.main.load_dataset", return_value=mock_df):
        with TestClient(app) as c:
            yield c

def test_polling_flow(client):
    # 1. Create Session
    # Mock time to T=10000. Start sim at 1000.
    with patch("app.engines.replay_engine.time.time", return_value=10000.0):
        response = client.post("/replay/session?start_time=1000&speed=1.0")
        assert response.status_code == 200
        data = response.json()
        session_id = data["session_id"]
        last_time = data["current_time"] # 1000.0

    # 2. Poll 1s later. Time=10001. Sim=1001.
    # Should get update at 1001 (b). 1000 (a) is start time, so 'updates since 1000' -> 1001.
    # Wait, 'updates since 1000' logic: start_idx > 1000.
    # My data has 1000, 1001, 1002.
    # index(1000) is 0. search_sorted(1000, 'right') is 1 (points to 1001).
    # So slice starts at 1.
    # Sim time 1001. search_sorted(1001, 'right') is 2 (points to 1002).
    # Slice 1:2 -> row 1 (1001, b).
    
    with patch("app.engines.replay_engine.time.time", return_value=10001.0):
        response = client.get(f"/replay/session/{session_id}/poll?last_time={last_time}")
        assert response.status_code == 200
        data = response.json()
        assert data["time"] == 1001.0
        assert len(data["states"]) == 1
        assert data["states"][0][0] == "bbbbbb"
        last_time = data["time"]

    # 3. Poll 1s later. Time=10002. Sim=1002.
    # Should get c.
    with patch("app.engines.replay_engine.time.time", return_value=10002.0):
        response = client.get(f"/replay/session/{session_id}/poll?last_time={last_time}")
        assert len(data["states"]) == 1
        assert data["states"][0][0] == "bbbbbb" # Wait, I asserted on old data var!
        
        # New data
        data = response.json()
        assert data["time"] == 1002.0
        assert len(data["states"]) == 1
        assert data["states"][0][0] == "cccccc"

def test_stream_flow(client):
    # Mock time.time to increment by 1s each call?
    # StreamingEndpoint loop:
    # 1. sleep(frequency)
    # 2. get updates
    
    # If I mock asyncio.sleep to do nothing, loop runs fast.
    # If I mock time.time to side_effect=[10000, 10001, 10002...], each call advances.
    # Engine init calls time.time (10000).
    # Loop 1: get_updates calls time.time (10001). Sim=1001. updates since 1000 -> 1001(b).
    # Loop 2: get_updates calls time.time (10002). Sim=1002. updates since 1001 -> 1002(c).
    
    # Note: ReplayEngine uses time.time in property `current_sim_time`.
    # `get_updates_since` calls `self.current_sim_time`.
    
    with patch("app.api.replay.asyncio.sleep", return_value=None):
        with patch("app.engines.replay_engine.time.time", side_effect=[
            10000.0, # Init
            10001.0, # Loop 1
            10002.0, # Loop 2
            10003.0, # Loop 3
            10004.0, # Loop 4
            10005.0
        ]):
            with client.stream("GET", "/replay/stream?start_time=1000&speed=1.0&frequency=0.1") as response:
                iterator = response.iter_lines()
                
                # Line 1: Sim 1001. Updates: b
                line1 = json.loads(next(iterator))
                assert line1["time"] == 1001.0
                assert len(line1["states"]) == 1
                assert line1["states"][0][0] == "bbbbbb"
                
                # Line 2: Sim 1002. Updates: c
                line2 = json.loads(next(iterator))
                assert line2["time"] == 1002.0
                assert len(line2["states"]) == 1
                assert line2["states"][0][0] == "cccccc"
