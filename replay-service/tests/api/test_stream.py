# from fastapi import WebSocketDisconnect
# import pytest
# from fastapi.testclient import TestClient
# from unittest.mock import patch
# import polars as pl

# from app.main import app
# from app.models import StateVector

# # Mock data for the engine
# # Time range: 1000 to 1002
# MOCK_STATES_DATA = {
#     1000: [
#         {"icao24": "aaaaaa", "callsign": "CALL1", "origin_country": "US", "time_position": 1000, "last_contact": 1000,
#          "longitude": 10.0, "latitude": 10.0, "baro_altitude": 100.0, "on_ground": False, "velocity": 10.0,
#          "true_track": 90.0, "vertical_rate": 0.0, "sensors": None, "geo_altitude": None, "squawk": "1000",
#          "spi": False, "position_source": 0, "category": 0}
#     ],
#     1001: [
#         {"icao24": "bbbbbb", "callsign": "CALL2", "origin_country": "CA", "time_position": 1001, "last_contact": 1001,
#          "longitude": 10.1, "latitude": 10.1, "baro_altitude": 100.1, "on_ground": False, "velocity": 10.1,
#          "true_track": 90.1, "vertical_rate": 0.1, "sensors": None, "geo_altitude": None, "squawk": "1001",
#          "spi": False, "position_source": 0, "category": 1},
#         {
#             "icao24": "dddddd", "callsign": "CALL4", "origin_country": "FR", "time_position": 1001, 
#             "last_contact": 1001, "longitude": 10.2, "latitude": 10.2, "baro_altitude": 100.2, 
#             "on_ground": False, "velocity": 10.2, "true_track": 90.2, "vertical_rate": 0.2, "sensors": None, 
#             "geo_altitude": None, "squawk": "1001", "spi": False, "position_source": 0, "category": 1,
#         }
#     ],
#     1002: [
#         {"icao24": "cccccc", "callsign": "CALL3", "origin_country": "MX", "time_position": 1002, "last_contact": 1002,
#          "longitude": 11.0, "latitude": 11.0, "baro_altitude": 110.0, "on_ground": False, "velocity": 11.0,
#          "true_track": 91.0, "vertical_rate": 1.0, "sensors": None, "geo_altitude": None, "squawk": "1002",
#          "spi": False, "position_source": 0, "category": 2}
#     ],
#     1003: [
#         {
#             "icao24": "eeeeee", "callsign": "CALL5", "origin_country": "DE", "time_position": 1003,
#             "last_contact": 1003, "longitude": 11.1, "latitude": 11.1, "baro_altitude": 110.1,
#             "on_ground": False, "velocity": 11.1, "true_track": 91.1, "vertical_rate": 1.1, "sensors": None,
#             "geo_altitude": None, "squawk": "1003", "spi": False, "position_source": 0, "category": 2,
#         }
#     ]
# }

# # Create a mock DataFrame that the ReplayEngine can use
# @pytest.fixture(scope="module")
# def mock_polars_df():
#     data = []
#     for t, states_list in MOCK_STATES_DATA.items():
#         for state in states_list:
#             row = state.copy()
#             row["time"] = t # Ensure the 'time' column for filtering
#             data.append(row)
#     if not data:
#         # Handle empty dataframe case or provide minimal valid data
#         return pl.DataFrame({
#             "time": pl.Series([0], dtype=pl.Int64),
#             "icao24": pl.Series(["000000"], dtype=pl.String)
#         })
#     df = pl.DataFrame(data).with_columns(pl.col("time").cast(pl.Int64))
#     return df

# @pytest.fixture(scope="module")
# def client_ws(mock_polars_df):
#     # Patch load_dataset globally for the lifespan of the TestClient
#     with patch('app.main.load_dataset', return_value=mock_polars_df):
#         with TestClient(app) as client:
#             yield client

# def get_serialized_state(icao24: str, time: int):
#     """Helper to get a serialized state vector for a given time and icao24."""
#     for state_dict in MOCK_STATES_DATA.get(time, []):
#         if state_dict["icao24"] == icao24:
#             return StateVector(**state_dict).model_dump(mode='json')
#     return None

# @pytest.mark.asyncio
# async def test_websocket_connect_disconnect(client_ws: TestClient):
#     with client_ws.websocket_connect("/stream/ws") as _:
#         pass
#         # Simply connect and disconnect
#     # Connection should be closed cleanly
    
# @pytest.mark.asyncio
# async def test_websocket_stream_data_basic(client_ws):
#     with client_ws.websocket_connect("/stream/ws?start_time=1000&speed=1000") as websocket:
#         # First message [1000, 1001)
#         response = websocket.receive_json()
#         assert response["time"] == 1001
#         assert len(response["states"]) == 1
#         assert response["states"][0] == get_serialized_state("aaaaaa", 1000)

#         # Second message [1001, 1002)
#         response = websocket.receive_json()
#         assert response["time"] == 1002
#         assert len(response["states"]) == 2
#         icaos = sorted([s[0] for s in response["states"]]) # icao24 is first element
#         assert icaos == ["bbbbbb", "dddddd"]
        
#         # Third message [1002, 1003)
#         response = websocket.receive_json()
#         assert response["time"] == 1003
#         assert len(response["states"]) == 1
#         assert response["states"][0] == get_serialized_state("cccccc", 1002)

#         # Fourth message [1003 - no data)
#         response = websocket.receive_json()
#         assert response["time"] == 1004
#         assert len(response["states"]) == 1
#         assert response["states"][0] == get_serialized_state("eeeeee", 1003)
        
#         # After 1003, it should close (max_sim_time is 1002, so 1003 is end+1)
#         with pytest.raises(WebSocketDisconnect) as excinfo:
#             websocket.receive_json()
#         assert excinfo.value.code == 1000 # Normal closure

# @pytest.mark.asyncio
# async def test_websocket_stream_ends_gracefully(client_ws):
#     # Start at max_sim_time to test graceful end
#     with client_ws.websocket_connect("/stream/ws?start_time=1002&speed=1000") as websocket:
#         # Message for 1003
#         response = websocket.receive_json()
#         assert response["time"] == 1003
        
#         # Message for 1003 (no data, indicates end of sequence)
#         response = websocket.receive_json()
#         assert response["time"] == 1004
#         assert len(response["states"]) == 1
#         assert response["states"][0] == get_serialized_state("eeeeee", 1003)

#         # Should close after this
#         with pytest.raises(WebSocketDisconnect) as excinfo:
#             websocket.receive_json()
#         assert excinfo.value.code == 1000 # Normal closure

# @pytest.mark.asyncio
# async def test_websocket_parameters_speed_fast(client_ws: TestClient):
#     # speed=1000 means almost immediate delivery of all frames
#     start_time_test = 1000
#     expected_times = [1001, 1002, 1003, 1004] # Up to max_sim_time + 1 for end signal

#     received_times = []
#     with client_ws.websocket_connect(f"/stream/ws?start_time={start_time_test}&speed=1000") as websocket:
#         for _ in range(len(expected_times)):
#             response = websocket.receive_json()
#             received_times.append(response["time"])
            
#         with pytest.raises(WebSocketDisconnect):
#             websocket.receive_json()

#     assert received_times == expected_times

# @pytest.mark.asyncio
# async def test_websocket_parameters_start_time(client_ws):
#     # Test starting from a later time
#     with client_ws.websocket_connect("/stream/ws?start_time=1000&speed=1000") as websocket:
#         response = websocket.receive_json() # step to 1001
#         assert response["time"] == 1001
        
#         response = websocket.receive_json() # step to 1002
#         assert response["time"] == 1002
        
#         response = websocket.receive_json() # step to 1003
#         assert response["time"] == 1003
        
#         response = websocket.receive_json() # step to 1004
#         assert response["time"] == 1004
        
#         with pytest.raises(WebSocketDisconnect):
#             websocket.receive_json()
