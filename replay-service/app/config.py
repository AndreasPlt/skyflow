from functools import lru_cache
from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Data Configuration
    DATA_PATH: str = "/data/opensky.parquet"
    # Relevant columns
    TIME_COLUMN: str = "time"
    AIRCRAFT_ID_COLUMN: str = "icao24"
    
    
    # Simulation Configuration
    # If None, the simulation starts from the earliest time in the parquet file
    SIM_START_TIME: Optional[int] = None 
    # Speed of replay. 1.0 = Realtime, 2.0 = 2x speed, etc.
    SPEED_FACTOR: float = 1.0
    # Resolution in seconds for querying states
    RESOLUTION: float = 1.0
    
    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8')


@lru_cache()
def get_settings():
    return Settings()
