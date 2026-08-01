import logging

from fastapi import APIRouter, HTTPException, Query, Request

from app.engines.state_query import StateQueryEngine
from app.models import OpenSkyStatesResponse, StateVector

router = APIRouter()
logger = logging.getLogger(__name__)

@router.get("/all", response_model=OpenSkyStatesResponse)
async def get_all_states(
    request: Request,
    time: int | None = Query(None, description="The time in seconds since epoch (Unix timestamp). If None, the current simulation time is used."),
    icao24: str | None = Query(None, description="One or more ICAO24 transponder addresses."),
    lamin: float | None = Query(None, description="Min latitude (WGS-84)"),
    lomin: float | None = Query(None, description="Min longitude (WGS-84)"),
    lamax: float | None = Query(None, description="Max latitude (WGS-84)"),
    lomax: float | None = Query(None, description="Max longitude (WGS-84)"),
    extended: bool = Query(False, description="Whether to include aircraft category (18th field). Deprecated: Always returns extended format. Logic kept for OpenSky API compability.")
):
    """
    Retrieve the state of all aircraft or a specific aircraft at a given time.
    """
    engine: StateQueryEngine = request.app.state.query_engine
    if not engine.initialized:
        engine.reset()
        logger.info("StateQueryEngine initialized on first request.")
    
    # Validation for bounding box
    # OpenSky API Logic: If one is present, all must be present
    # (from the docs: "The following parameters must be provided together: lamin, lomin, lamax, lomax")
    if any([lamin is not None, lomin is not None, lamax is not None, lomax is not None]):
        if not all([lamin is not None, lomin is not None, lamax is not None, lomax is not None]):
            raise HTTPException(status_code=400, detail="If any bounding box parameter is provided, all must be provided (lamin, lomin, lamax, lomax).")

    # Determine the query time
    query_time = time if time is not None else engine.get_simulation_time()
    
    # Query the engine
    try:
        states_data = engine.query_states(
            timestamp=query_time, 
            icao24=icao24,
            lamin=lamin, lomin=lomin, lamax=lamax, lomax=lomax
        )
    except Exception as e:
        logger.error(f"Error querying engine: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error during data query")
    
    # Convert to Pydantic models
    serialized_states = []
    if states_data:
        try:
            for s in states_data:
                # We always use the single StateVector model which returns 18 fields
                serialized_states.append(StateVector(**s).model_dump(mode='json'))
        except Exception as e:
            logger.error(f"Data validation error: {e}")
            raise HTTPException(status_code=500, detail=f"Data integrity error: {str(e)}")

    return OpenSkyStatesResponse(
        time=query_time,
        states=serialized_states
    )