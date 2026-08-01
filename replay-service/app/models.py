from pydantic import BaseModel, ConfigDict, Field, field_validator, model_serializer
from typing import Optional, Any

# OpenSky Network API Response Schema
# Reference: https://openskynetwork.github.io/opensky-api/rest.html#operation

class StateVector(BaseModel):
    """
    State Vector (18 fields), as returned by the OpenSky Network API.
    
    Differences to OpenSky API:
    - Always includes category (unlike OpenSky API, which needs `extended` flag to be set).
    - Origin country field is omitted, as it is not stored in the replay data and is not trivial to derive from ICAO24 (see also [here](https://aviation.stackexchange.com/questions/9440/how-to-get-registration-from-icao-24-bit-code)).
    
    """
    icao24: str = Field(..., description="Unique ICAO 24-bit address of the transponder in hex string representation.")
    callsign: Optional[str] = Field(None, description="Callsign of the vehicle (8 chars). Can be null if no callsign has been received.")
    origin_country: str = Field("Unknown", description="Country name inferred from the ICAO 24-bit address. Defaults to 'Unknown' in replay.")
    time_position: Optional[int] = Field(None, description="Unix timestamp (seconds) for the last position update. Can be null if no position report was received by OpenSky within the last 15s.", alias="lastposupdate")
    last_contact: int = Field(..., description="Unix timestamp (seconds) for the last update in general.", alias="lastcontact")
    longitude: Optional[float] = Field(None, description="WGS-84 longitude in decimal degrees. Can be null.", alias="lon")
    latitude: Optional[float] = Field(None, description="WGS-84 latitude in decimal degrees. Can be null.", alias="lat")
    baro_altitude: Optional[float] = Field(None, description="Barometric altitude in meters. Can be null.", alias="baroaltitude")
    on_ground: bool = Field(..., description="Boolean value which indicates if the position was retrieved from a surface position report.", alias="onground")
    velocity: Optional[float] = Field(None, description="Velocity over ground in m/s. Can be null.")
    true_track: Optional[float] = Field(None, description="True track in decimal degrees clockwise from north. Can be null.", alias="heading")
    vertical_rate: Optional[float] = Field(None, description="Vertical rate in m/s. A positive value indicates climbing, a negative value indicates descending. Can be null.", alias="vertrate")
    sensors: Optional[list[int]] = Field(None, description="IDs of the receivers which contributed to this state vector. Can be null if no filtering for sensors was used in the request.")
    geo_altitude: Optional[float] = Field(None, description="Geometric altitude in meters. Can be null.", alias="geoaltitude")
    squawk: Optional[str] = Field(None, description="Transponder code (Squawk). Can be null.")
    spi: bool = Field(..., description="Special Purpose Indicator.")
    position_source: int = Field(default=0, description="Origin of this state’s position: 0 = ADS-B, 1 = ASTERIX, 2 = MLAT")
    category: Optional[int] = Field(None, description="Aircraft category. 0-20.")
    
    model_config = ConfigDict(
        populate_by_name=True,
    )

    @field_validator('icao24')
    def validate_icao24(cls, v):
        if len(v) != 6 or not all(c in '0123456789abcdefABCDEF' for c in v):
            raise ValueError('icao24 must be a 6-character hexadecimal string')
        return v.lower()
    
    @field_validator('squawk')
    def validate_squawk(cls, v):
        if v is not None and (len(v) != 4 or not v.isdigit()):
            raise ValueError('Squawk must be a 4-digit string or None')
        return v
    
    @field_validator('position_source')
    def validate_position_source(cls, v):
        if v not in (0, 1, 2, 3):
            raise ValueError('position_source must be one of 0 (ADS-B), 1 (ASTERIX), or 2 (MLAT), 3 (FLARM)')
        return v
    
    @field_validator('category')
    def validate_category(cls, v):
        if v is not None and v not in range(0, 21):
            raise ValueError('category must be one of the defined categories 0-20')
        return v

    @model_serializer
    def serialize_model(self) -> list[Any]:
        # Always 18 fields
        return [
            self.icao24, self.callsign, self.origin_country, self.time_position,
            self.last_contact, self.longitude, self.latitude, self.baro_altitude,
            self.on_ground, self.velocity, self.true_track, self.vertical_rate,
            self.sensors, self.geo_altitude, self.squawk, self.spi, 
            self.position_source, self.category
        ]

class OpenSkyStatesResponse(BaseModel):
    time: int = Field(..., description="The time which the state vectors in this response are associated with.")
    states: Optional[list[list[Any]]] = Field(
        None, 
        description="The state vectors. If no states are available, this field is null."
    )

    model_config = {
        "json_schema_extra": {
            "example": {
                "time": 1458564121,
                "states": [
                    [
                        "4b1814",
                        "SWR381D ",
                        "Switzerland",
                        1458564120,
                        1458564120,
                        9.428,
                        47.4672,
                        358.14,
                        False,
                        75.78,
                        14.99,
                        10.73,
                        None,
                        388.62,
                        "1012",
                        False,
                        0,
                        1
                    ]
                ]
            }
        }
    }