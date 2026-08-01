import logging
import sys
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api import states, replay
from app.config import get_settings
from app.utils.parquet_loader import load_dataset
from app.engines.state_query import StateQueryEngine

# Setup Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    stream=sys.stdout
)

logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Load configuration
    settings = get_settings()
    
    logger.info("Starting Replay Service...")
    logger.info(f"Data Path: {settings.DATA_PATH}")
    
    try:
        # Load Data Globally
        data = load_dataset(settings.DATA_PATH, time_column=settings.TIME_COLUMN)
        app.state.data = data
        
        # Initialize Global State Query Engine
        app.state.query_engine = StateQueryEngine(
            data=data,
            start_time=settings.SIM_START_TIME,
            speed_factor=settings.SPEED_FACTOR,
            time_column=settings.TIME_COLUMN,
            aircraft_id_col=settings.AIRCRAFT_ID_COLUMN,
            resolution=settings.RESOLUTION,
        )
        logger.info("Dataset loaded and global engine initialized.")
        
    except Exception as e:
        logger.critical(f"Failed to initialize application: {e}")
        # Raising here ensures the app doesn't start in a broken state
        raise e
        
    yield
    
    logger.info("Shutting down Replay Service...")

app = FastAPI(
    title="OpenSky Replay Service",
    description="A high-performance mock of the OpenSky Network API backed by historical data.",
    version="1.0.0",
    lifespan=lifespan
)

# Register Routers
app.include_router(replay.router, prefix="/replay", tags=["Replay"])
app.include_router(states.router, prefix="/states", tags=["States"])

@app.get("/health")
async def health_check():
    """
    Health check endpoint for Docker/Kubernetes probes.
    """
    return {"status": "ok"}
