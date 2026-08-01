import asyncio
import json
import logging
import uuid
from typing import Optional

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse
from starlette.responses import AsyncContentStream

from app.config import get_settings
from app.engines.replay_engine import ReplayEngine
from app.models import StateVector

router = APIRouter()
logger = logging.getLogger(__name__)
settings = get_settings()

# In-memory session store for polling clients
# dict[session_id, ReplayEngine]
sessions: dict[str, tuple[ReplayEngine, float]] = {}

# --- Helper to init engine ---
def create_engine(request: Request | WebSocket, start_time: Optional[float], speed: float) -> tuple[ReplayEngine, float]:
    try:
        data = request.app.state.data
    except AttributeError:
        raise HTTPException(status_code=500, detail="Server data not initialized")

    engine = ReplayEngine(
        data=data,
        start_time=start_time,
        speed=speed,
        time_column=settings.TIME_COLUMN,
        aircraft_id_col=settings.AIRCRAFT_ID_COLUMN
    )
    return engine, engine.sim_start_time

# --- 1. Polling API ---

@router.post("/session")
def create_session(
    request: Request,
    start_time: Optional[float] = Query(None, description="Simulation start time."),
    speed: float = Query(settings.SPEED_FACTOR, description="Replay speed factor.")
):
    """
    Creates a replay session for polling. Returns a session ID.
    """
    session_id = str(uuid.uuid4())
    engine, start_time = create_engine(request, start_time, speed)
    sessions[session_id] = engine, start_time
    
    logger.info(f"Created session {session_id} at {start_time}")
    
    return {
        "session_id": session_id,
        "current_time": start_time,
        "message": "Session created. Use /session/{id}/poll to fetch updates."
    }

@router.get("/session/{session_id}/poll")
def poll_updates(
    session_id: str,
):
    """
    Returns updates that occurred since `last_time`.
    """
    if session_id not in sessions:
        raise HTTPException(status_code=404, detail="Session not found or expired")
    
    engine, last_time = sessions[session_id]
    
    # Fetch updates
    updates, current_time = engine.get_updates_since(last_time)
    
    serialized_states = [StateVector(**s).model_dump(mode='json') for s in updates]
    
    sessions[session_id] = engine, current_time  # Update cursor

    return {
        "time": current_time,
        "states": serialized_states
    }

# --- 2. HTTP Streaming (NDJSON) ---

@router.get("/stream")
async def stream_updates(
    request: Request,
    start_time: Optional[int] = Query(None),
    speed: float = Query(settings.SPEED_FACTOR),
    frequency: float = Query(1.0, description="Update frequency in Hz (1 / sleep_time).")
):
    """
    Streams updates via NDJSON using chunked transfer encoding.
    """
    engine, last_time = create_engine(request, start_time, speed)
    
    logger.info(f"Starting stream at {last_time}, speed={speed}x, frequency={frequency}Hz...")
    
    sleep_interval = 1 / frequency
    loop = asyncio.get_running_loop()
    next_tick = loop.time() + sleep_interval

    async def event_generator():
        nonlocal last_time, next_tick, loop
        try:
            while True:
                # 1. Wait for next tick
                now = loop.time()
                delay = next_tick - now
                if delay >= 0:
                    await asyncio.sleep(delay)
                    next_tick += sleep_interval
                else:
                    # behind schedule means processing is taking longer than sleep interval
                    logger.warning(f"Stream processing is lagging behind schedule (took: {-(delay - sleep_interval)}, expected: <{sleep_interval})")
                    next_tick = now + sleep_interval
                
                # 2. Fetch updates
                updates, current_time = engine.get_updates_since(last_time)
                
                # 3. Serialize and yield
                response = {
                    "time": current_time,
                    "states": [StateVector(**s).model_dump(mode='json') for s in updates]
                }
                yield json.dumps(response) + "\n"

                # 4. Update cursor
                last_time = current_time
                
                # 5. Check End
                if current_time > engine.max_data_time:
                    break
                    
        except asyncio.CancelledError:
            logger.info("Stream disconnected")
            raise

    return StreamingResponse(event_generator(), media_type="application/x-ndjson")

# --- 3. WebSocket Streaming ---

@router.websocket("/ws")
async def websocket_stream(
    websocket: WebSocket,
    start_time: Optional[float] = Query(None),
    speed: float = Query(settings.SPEED_FACTOR),
    frequency: float = Query(1.0, description="Update frequency in Hz (1 / sleep_time).")
):
    await websocket.accept()
    
    try:
        engine, last_time = create_engine(websocket, start_time, speed)
    except HTTPException:
        await websocket.close(code=1011)
        return

    logger.info(f"WS Stream started at {last_time}")

    try:
        while True:
            await asyncio.sleep(1 / frequency)
            
            updates, current_time = engine.get_updates_since(last_time)
            
            response = {
                "time": current_time,
                "states": [StateVector(**s).model_dump(mode='json') for s in updates]
            }
            
            await websocket.send_json(response)
            
            last_time = current_time
            
            if current_time > engine.max_data_time:
                await websocket.close(code=1000, reason="Simulation End")
                break
                
    except WebSocketDisconnect:
        logger.info("WS disconnected")
    except Exception as e:
        logger.error(f"WS error: {e}")
        try:
            await websocket.close(code=1011)
        except:
            pass