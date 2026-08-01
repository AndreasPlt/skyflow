import pytest
from pydantic import ValidationError

from app.models import StateVector

# Sample valid data conforming to StateVector (18 fields)
VALID_STATE_DATA_BASE = {
    "icao24": "4b1814",
    "callsign": "SWR381D ",
    "origin_country": "Switzerland",
    "time_position": 1458564120,
    "last_contact": 1458564120,
    "longitude": 9.428,
    "latitude": 47.4672,
    "baro_altitude": 358.14,
    "on_ground": False,
    "velocity": 75.78,
    "true_track": 14.99,
    "vertical_rate": 10.73,
    "sensors": None,
    "geo_altitude": 388.62,
    "squawk": "1012",
    "spi": False,
    "position_source": 0,
    "category": 10
}

def test_state_vector_validation_valid():
    """Test valid data for StateVector."""
    state = StateVector(**VALID_STATE_DATA_BASE)
    assert state.icao24 == "4b1814"
    assert state.category == 10

def test_state_vector_icao24_validation_invalid():
    """Test invalid ICAO24 format."""
    invalid_data = {**VALID_STATE_DATA_BASE, "icao24": "invalid"}
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)
    
    invalid_data = {**VALID_STATE_DATA_BASE, "icao24": "4B181Z"} # non-hex
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)

def test_state_vector_squawk_validation_invalid():
    """Test invalid squawk format."""
    invalid_data = {**VALID_STATE_DATA_BASE, "squawk": "ABCD"}
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)
    
    invalid_data = {**VALID_STATE_DATA_BASE, "squawk": "123"} # too short
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)

def test_state_vector_position_source_validation_invalid():
    """Test invalid position_source."""
    invalid_data = {**VALID_STATE_DATA_BASE, "position_source": 99}
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)

def test_state_vector_category_validation_invalid():
    """Test invalid category."""
    invalid_data = {**VALID_STATE_DATA_BASE, "category": 25} # out of range
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)
    
    invalid_data = {**VALID_STATE_DATA_BASE, "category": -1} # out of range
    with pytest.raises(ValidationError):
        StateVector(**invalid_data)

def test_state_vector_serialization_length():
    """Test that StateVector serializes to a list of 18 items."""
    state = StateVector(**VALID_STATE_DATA_BASE)
    serialized = state.model_dump(mode='json')
    assert isinstance(serialized, list)
    assert len(serialized) == 18
    assert serialized[-1] == 10  # type: ignore