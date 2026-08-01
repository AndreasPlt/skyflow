import logging
import time
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)

class ReplayEngine:
    """
    A unified replay engine that tracks simulation time based on wall-clock time.
    It supports retrieving updates that occurred since a specific simulation timestamp.
    """
    def __init__(
        self, 
        data: pl.DataFrame, 
        start_time: float | None = None, 
        speed: float = 1.0, 
        time_column: str = "time", 
        aircraft_id_col: str = "icao24"
    ):
        self.data = data
        self.speed = speed
        self.time_column = time_column
        self.aircraft_id_col = aircraft_id_col
        
        # Validation
        if self.time_column not in self.data.columns:
            raise ValueError(f"Time column '{self.time_column}' not found in data.")
        if self.aircraft_id_col not in self.data.columns:
            raise ValueError(f"Aircraft ID column '{self.aircraft_id_col}' not found in data.")
        if not self.data[self.time_column].is_sorted():
            raise ValueError(f"Data must be sorted by time column '{self.time_column}'.")
        if not self.data[self.time_column].dtype.is_numeric():
            raise ValueError(f"Time column '{self.time_column}' must be of numeric type.")

        self.min_data_time: float = self.data[self.time_column].min()  # type: ignore
        self.max_data_time: float = self.data[self.time_column].max()  # type: ignore
        
        if start_time is None:
            start_time = self.min_data_time
        self.sim_start_time = start_time
        
        # Wall clock reference
        self.wall_start_time = time.time()
        
        logger.info(f"ReplayEngine initialized. Sim Start: {self.sim_start_time}, Speed: {self.speed}x")

    @property
    def current_sim_time(self) -> float:
        """
        Calculates the current simulation time based on wall-clock time elapsed.
        """
        elapsed_wall = time.time() - self.wall_start_time
        elapsed_sim = elapsed_wall * self.speed
        return self.sim_start_time + elapsed_sim

    def get_updates_since(self, since_time: float) -> tuple[list[dict[str, Any]], float]:
        """
        Returns all state updates that occurred in the interval (since_time, current_sim_time].
        """
        now_sim = self.current_sim_time
        
        # If simulation hasn't advanced past the request time, return empty
        if now_sim <= since_time:
            return [], now_sim
        
        # Use binary search to find the slice range
        start_idx = self.data[self.time_column].search_sorted(since_time, side='right')
        end_idx = self.data[self.time_column].search_sorted(now_sim, side='right')
        
        if start_idx >= end_idx:
            return [], now_sim
            
        # Extract slice
        updates_df = self.data.slice(start_idx, end_idx - start_idx)
        
        # Deduplicate: Keep latest update per aircraft in this window
        updates_df = updates_df.unique(subset=[self.aircraft_id_col], keep="last")
        
        return updates_df.to_dicts(), now_sim
