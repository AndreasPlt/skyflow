import polars as pl
from pathlib import Path

from opensky_fetch.bidict import bidict

ARROW_DIR = Path("arrow")
PUBLIC_DIR = Path("public")
TRINO_DIR = Path("trino")

SUBSET_REQUIRED = ['time', 'icao24']
OPENSKY_PUBLIC_URL = "https://opensky-network.org/datasets/states"

# some manual type casts for specific columns if needed
SCHEMA_OVERRIDES = {
    "squawk": pl.String,
}

# Predefined regions with their bounding boxes (lat_min, lon_min, lat_max, lon_max)
REGIONS = bidict({
    "switzerland": (45.8, 5.9, 47.8, 10.5),
    "london": (51.0, -0.5, 52.0, 0.5),
    "europe": (35.0, -10.0, 70.0, 30.0),
    "germany": (47.2, 5.8, 55.1, 15.1),
    "usa": (24.3, -125.0, 49.4, -67.0)
})