import asyncio
import time
from typing import Dict, Any, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

# --- Configuration ---
IDLE_TIMEOUT_SECONDS = 60

# Keep-alive interval
KEEPALIVE_SECONDS = 10


# --- State Machine ---
class StateMachine:
    def __init__(self):
        self.phase = "idle"
        self.image_index = None
        self.is_session_active = False
        self.last_activity_ts = time.time()
        self.idle_timer_task = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "phase": self.phase,
            "image_index": self.image_index,
            "is_session_active": self.is_session_active,
        }

    async def apply_event(self, event: str):
        print(f"Incoming event: {event}")
        self.last_activity_ts = time.time()

        # Cancel any existing idle timer
        if self.idle_timer_task:
            self.idle_timer_task.cancel()
        self.idle_timer_task = asyncio.create_task(self.idle_timer())

        # --- State Transitions ---
        if event in ["new_session", "user_spoke_first"]:
            # Idle -> Welcome
            self.phase = "welcome"
            self.is_session_active = True
            self.image_index = None
        elif event == "welcome_done":
            # Welcome -> Images(0)
            self.phase = "images"
            self.image_index = 0
        elif event in ["new_image_0", "new_image_1", "new_image_2"]:
            # Stay in Images(k), just confirm
            pass
        elif event == "answer_0_done":
            # Images(0) -> Images(1)
            self.phase = "images"
            self.image_index = 1
        elif event == "answer_1_done":
            # Images(1) -> Images(2)
            self.phase = "images"
            self.image_index = 2
        elif event == "answer_2_done":
            # Images(2) -> Recommendation
            self.phase = "recommendation"
            self.image_index = None
        elif event == "recommendation_ready":
            # Recommendation -> Recommendation (stay)
            pass
        elif event in ["session_end", "timeout_idle", "reset"]:
            # Any -> Idle
            self.phase = "idle"
            self.image_index = None
            self.is_session_active = False
            if self.idle_timer_task:
                self.idle_timer_task.cancel()
                self.idle_timer_task = None

        await broadcast_state(event)

    async def idle_timer(self):
        await asyncio.sleep(IDLE_TIMEOUT_SECONDS)
        if self.phase != "idle":
            print("Auto-idle timeout reached.")
            await self.apply_event("timeout_idle")

state_machine = StateMachine()

# --- WebSocket Manager ---
class ConnectionManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: Dict[str, Any]):
        disconnected_sockets = set()
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                disconnected_sockets.add(connection)
        
        for socket in disconnected_sockets:
            self.active_connections.remove(socket)

manager = ConnectionManager()

async def broadcast_state(event: str):
    message = {
        "event": event,
        "state": state_machine.to_dict(),
        "ts": int(time.time()),
    }
    print(f"Broadcasting: phase={state_machine.phase}, image_index={state_machine.image_index}")
    await manager.broadcast(message)

# --- FastAPI App ---
app = FastAPI()

class EventPayload(BaseModel):
    event: str

@app.post("/td/link")
async def receive_event(payload: EventPayload):
    await state_machine.apply_event(payload.event)
    return {"ok": True}

@app.get("/health")
async def health_check():
    return {"ok": True, "state": state_machine.to_dict()}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)

    # Send initial state to THIS client (nice for TD to log a "hello")
    await websocket.send_json({
        "event": "hello",
        "state": state_machine.to_dict(),
        "ts": int(time.time())
    })

    try:
        # Periodic keep-alive so proxies/ngrok don't close the idle socket
        while True:
            await asyncio.sleep(KEEPALIVE_SECONDS)
            await websocket.send_json({
                "event": "ping",
                "state": state_machine.to_dict(),
                "ts": int(time.time())
            })
    except WebSocketDisconnect:
        manager.disconnect(websocket)
        print("Client disconnected.")

@app.on_event("startup")
async def on_startup():
    # Initial state broadcast on startup
    await broadcast_state("server_startup")
