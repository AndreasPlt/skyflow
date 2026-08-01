import logging
import time
from typing import Any, Optional

import polars as pl

logger = logging.getLogger(__name__)


class StateQueryEngine:
    """This engine provides time-based querying of state data with optional spatial and identifier filters. It is used mocking the OpenSky API."""

    def __init__(
        self,
        data: pl.DataFrame,
        time_column: str,
        aircraft_id_col: str,
        start_time: Optional[int] = None,
        speed_factor: float = 1.0,
        resolution: float = 10.0,
    ):
        self.data = data
        self.speed_factor = speed_factor
        self.resolution = resolution
        self.time_column = time_column
        self.aircraft_id_col = aircraft_id_col
        self.wall_start_time = None

        # Ensure time column exists, is sorted, and of type float64
        if data.is_empty():
            raise ValueError("Dataframe is empty.")
        if time_column not in self.data.columns:
            raise ValueError(f"Time column '{time_column}' not found in data.")
        if aircraft_id_col not in self.data.columns:
            raise ValueError(
                f"Aircraft ID column '{aircraft_id_col}' not found in data."
            )
        if not self.data[time_column].is_sorted():
            raise ValueError(f"Data must be sorted by time column '{time_column}'.")
        if not self.data[time_column].dtype.is_numeric():
            raise ValueError(f"Time column '{time_column}' must be of numeric type.")

        # Explicitly cast to int to avoid PyArrow/Numpy scalar types causing issues
        self.min_sim_time: int = int(data[self.time_column].min())  # type: ignore
        self.max_sim_time: int = int(data[self.time_column].max())  # type: ignore

        self.sim_start_time = (
            start_time if start_time is not None else self.min_sim_time
        )

        # Validation
        if (
            self.sim_start_time < self.min_sim_time
            or self.sim_start_time > self.max_sim_time
        ):
            logger.warning(
                f"Start time {self.sim_start_time} is out of bounds ({self.min_sim_time}-{self.max_sim_time}). Resetting to min."
            )
            self.sim_start_time = self.min_sim_time

    def reset(self, start_time: int | None = None):
        """Resets the simulation to the given start time."""
        if start_time is None:
            start_time = self.min_sim_time
        self.sim_start_time = start_time
        self.wall_start_time = time.time()
        
    @property
    def initialized(self) -> bool:
        return self.wall_start_time is not None
        
    @property
    def finished(self,) -> bool:
        if not self.initialized:
            return False
        return self.get_simulation_time() >= self.max_sim_time

    def get_simulation_time(self) -> int:
        if self.wall_start_time is None:
            raise RuntimeError("Simulation has not been started. Call reset() first.")
        elapsed_wall = time.time() - self.wall_start_time
        elapsed_sim = elapsed_wall * self.speed_factor

        current_sim = self.sim_start_time + elapsed_sim

        return int(current_sim)

    def query_states(
        self,
        timestamp: int,
        icao24: Optional[str] = None,
        lamin: Optional[float] = None,
        lomin: Optional[float] = None,
        lamax: Optional[float] = None,
        lomax: Optional[float] = None,
    ) -> list[dict[str, Any]]:
        """
        Retrieves states for the given timestamp (half-open window (t-interval, t])
        with optional spatial filtering.

        Args:
            timestamp (int): The end timestamp of the query window.
            aircraft_id (Optional[str]): If provided, filters results to this aircraft ID. (ICAO24)
            lamin (Optional[float]): Minimum latitude filter.
            lomin (Optional[float]): Minimum longitude filter.
            lamax (Optional[float]): Maximum latitude filter.
            lomax (Optional[float]): Maximum longitude filter.

        Returns:
            list[dict[str, Any]]: List of state records matching the query.
        """
        lazy = self.data.lazy()

        # 1. Time Filter [timestamp - 1, timestamp]
        query_timestamp = timestamp - (timestamp % self.resolution)
        subset = lazy.filter(
            (pl.col(self.time_column) >= query_timestamp - 1)
            & (pl.col(self.time_column) <= query_timestamp)
        )

        # 2. ICAO24 Filter
        if icao24:
            subset = subset.filter(pl.col(self.aircraft_id_col) == icao24)

        # 3. Spatial Filters
        if lamin is not None:
            subset = subset.filter(pl.col("latitude") >= lamin)
        if lamax is not None:
            subset = subset.filter(pl.col("latitude") <= lamax)
        if lomin is not None:
            subset = subset.filter(pl.col("longitude") >= lomin)
        if lomax is not None:
            subset = subset.filter(pl.col("longitude") <= lomax)

        # 4. Column Selection
        # We fetch all columns required by the model.
        # TODO: If the parquet doesn't have 'category', should we handle it gracefully?

        result_df = subset.collect()
        return result_df.to_dicts()
