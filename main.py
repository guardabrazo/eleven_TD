import asyncio
import time
from typing import Dict, Any, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

# --- Configuration ---
IDLE_TIMEOUT_SECONDS = 60
KEEPALIVE_SECONDS = 25  # 20–30s is a good range

VALID_EVENTS = {
    "new_session", "user_spoke_first",
    "welcome_done",
    "new_image_0", "new_image_1", "new_image_2",
    "answer_0_done", "answer_1_done", "answer_2_done",
    "recommendation_ready",
    "session_end", "timeout_idle", "reset",
    "server_startup", "client_connected",  # internal
}

# --- State Machine ---
class StateMachine:
    def __init__(self):
        self.phase = "idle"
        self.image_index = None
        self.is_session_active = False
        self.last_activity_ts = time.time()
        self.idle_timer_task: asyncio.Task | None = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "phase": self.phase,
            "image_index": self.image_index,
            "is_session_active": self.is_session_active,
        }

    async def apply_event(self, event: str):
        if event not in VALID_EVENTS:
            print(f"Incoming event (unknown): {event}")
        else:
            print(f"Incoming event: {event}")

        self.last_activity_ts = time.time()

        # Reset idle timer
        if self.idle_timer_task and not self.idle_timer_task.done():
            self.idle_timer_task.cancel()
            try:
                await self.idle_timer_task
            except asyncio.CancelledError:
                pass
        self.idle_timer_task = asyncio.create_task(self.idle_timer())

        # --- Transitions ---
        if event in ("new_session", "user_spoke_first"):
            # Idle -> Welcome
            self.phase = "welcome"
            self.is_session_active = True
            self.image_index = None

        elif event == "welcome_done":
            # Welcome -> Images(0) (preview state; next event still triggers visual)
            self.phase = "images"
            self.image_index = 0

        elif event in ("new_image_0", "new_image_1", "new_image_2"):
            # Move index EXACTLY when a new image is shown
            self.phase = "images"
            self.image_index = int(event[-1])

        elif event in ("answer_0_done", "answer_1_done"):
            # Acknowledgement of answers; remain in images, index unchanged
            pass

        elif event == "answer_2_done":
            # After third image answer -> Recommendation
            self.phase = "recommendation"
            self.image_index = None

        elif event == "recommendation_ready":
            # Stay in recommendation (TD can reveal the card)
            pass

        elif event in ("session_end", "timeout_idle", "reset"):
            # Any -> Idle
            self.phase = "idle"
            self.image_index = None
            self.is_session_active = False
            if self.idle_timer_task and not self.idle_timer_task.done():
                self.idle_timer_task.cancel()
                try:
                    await self.idle_timer_task
                except asyncio.CancelledError:
                    pass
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
        self.active_connections.discard(websocket)

    async def broadcast(self, message: Dict[str, Any]):
        dead: Set[WebSocket] = set()
        for ws in list(self.active_connections):
            try:
                await ws.send_json(message)
            except Exception:
                dead.add(ws)
        for ws in dead:
            self.active_connections.discard(ws)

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

    # Greet this client once
    await websocket.send_json({
        "event": "hello",
        "state": state_machine.to_dict(),
        "ts": int(time.time())
    })

    # Keep-alive pings so proxies/WAFs don't kill the socket
    try:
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
    await broadcast_state("server_startup")
