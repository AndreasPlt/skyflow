import time
from unittest.mock import MagicMock, patch

import polars as pl
import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.models import OpenSkyStatesResponse, StateVector

# Mock data for the engine
MOCK_STATES_DATA_BASE = [
    {
        "icao24": "aaaaaa",
        "callsign": "CALL1",
        "origin_country": "US",
        "time_position": 1000,
        "last_contact": 1000,
        "longitude": 10.0,
        "latitude": 10.0,
        "baro_altitude": 100.0,
        "on_ground": False,
        "velocity": 10.0,
        "true_track": 90.0,
        "vertical_rate": 0.0,
        "sensors": None,
        "geo_altitude": None,
        "squawk": "1000",
        "spi": False,
        "position_source": 0,
        "category": None,
    },
    {
        "icao24": "bbbbbb",
        "callsign": "CALL2",
        "origin_country": "CA",
        "time_position": 1000,
        "last_contact": 1000,
        "longitude": 10.1,
        "latitude": 10.1,
        "baro_altitude": 100.1,
        "on_ground": False,
        "velocity": 10.1,
        "true_track": 90.1,
        "vertical_rate": 0.1,
        "sensors": None,
        "geo_altitude": None,
        "squawk": "1001",
        "spi": False,
        "position_source": 0,
        "category": 10,
    },
]


@pytest.fixture(scope="module")
def client():
    # Patch the engine initialization for the lifespan context manager
    with (
        patch("app.main.load_dataset") as mock_load_dataset,
        patch("app.main.StateQueryEngine") as MockStateQueryEngine,
    ):
        # Configure mock_load_dataset to return a dummy Polars DataFrame
        mock_load_dataset.return_value = MagicMock(spec=pl.DataFrame)

        # Configure the mock engine instance returned by ReplayEngine constructor
        mock_engine_instance = MagicMock()
        mock_engine_instance.get_simulation_time.return_value = 1000  # Default sim time
        mock_engine_instance.query_states.side_effect = (
            lambda timestamp, icao24=None, **kwargs: MOCK_STATES_DATA_BASE
        )

        MockStateQueryEngine.return_value = mock_engine_instance

        # Now create the TestClient, which will trigger the lifespan event
        with TestClient(app) as c:
            yield c


def test_health_check(client):
    """Test the health check endpoint."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_get_states_defaults(client):
    """Test /states/all with default parameters."""
    response = client.get("/states/all")
    assert response.status_code == 200
    data = response.json()
    assert data["time"] == 1000  # From mock_engine.get_simulation_time
    assert len(data["states"]) == 2
    assert data["states"][0][0] == "aaaaaa"  # ICAO24 of first state
    assert len(data["states"][0]) == 18  # ALWAYS 18 items
    assert data["states"][1][-1] == 10  # Category of second item


def test_get_states_specific_time(client):
    """Test /states/all with a specific time parameter."""
    response = client.get("/states/all?time=1234")
    assert response.status_code == 200
    data = response.json()
    assert data["time"] == 1234
    assert len(data["states"]) == 2


def test_get_states_icao24_filter(client):
    """Test /states/all with icao24 filter."""
    response = client.get("/states/all?icao24=aaaaaa")
    assert response.status_code == 200
    data = response.json()
    assert len(data["states"]) == 2
    assert data["states"][0][0] == "aaaaaa"


def test_get_states_extended_ignored(client):
    """Test that extended=true/false doesn't break anything and we still get 18 fields."""
    response = client.get("/states/all?extended=true")
    assert response.status_code == 200
    data = response.json()
    assert len(data["states"]) == 2
    assert len(data["states"][0]) == 18

    response = client.get("/states/all?extended=false")
    assert response.status_code == 200
    data = response.json()
    assert len(data["states"]) == 2
    assert len(data["states"][0]) == 18


def test_get_states_bounding_box_validation_error(client):
    """Test that partial bounding box parameters raise a 400 error."""
    response = client.get("/states/all?lamin=10.0")  # Only lamin provided
    assert response.status_code == 400
    assert "all must be provided" in response.json()["detail"]

    response = client.get(
        "/states/all?lamin=10.0&lomin=10.0&lamax=20.0"
    )  # Missing lomax
    assert response.status_code == 400
    assert "all must be provided" in response.json()["detail"]


def test_get_states_bounding_box_filter(client):
    """Test bounding box parameters are passed to engine."""
    with patch.object(
        app.state.query_engine, "query_states", wraps=app.state.query_engine.query_states
    ) as mock_query_states:
        response = client.get("/states/all?lamin=10.0&lomin=10.0&lamax=20.0&lomax=20.0")
        assert response.status_code == 200
        mock_query_states.assert_called_once_with(
            timestamp=1000, icao24=None, lamin=10.0, lomin=10.0, lamax=20.0, lomax=20.0
        )