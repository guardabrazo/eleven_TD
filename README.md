# ElevenLabs to TouchDesigner Middleman

This is a small FastAPI service that acts as a middleman between ElevenLabs webhooks and TouchDesigner. It maintains a simple state machine and broadcasts state changes to connected TouchDesigner clients via WebSockets.

## How it Works

1.  **HTTP Endpoint (`/td/link`)**: Receives `POST` requests from ElevenLabs with a JSON payload like `{"event": "<event_name>"}`.
2.  **State Machine**: Updates a global state machine based on the received event.
3.  **WebSocket Broadcaster (`/ws`)**: Broadcasts the new state to all connected clients (e.g., TouchDesigner) in a JSON format.

## State Machine

The service follows a predefined sequence of states:

`Idle` → `Welcome` → `Images(0)` → `Images(1)` → `Images(2)` → `Recommendation` → `Idle`

Events trigger transitions between these states. The service also includes an auto-idle feature that resets the state to `Idle` after 60 seconds of inactivity.

## Endpoints

-   `POST /td/link`: Send events to the state machine.
-   `GET /ws`: Connect a WebSocket client to receive state updates.
-   `GET /health`: A simple health check endpoint that returns the current state.

## Installation and Running

1.  **Install Dependencies**:
    ```bash
    pip install fastapi pydantic uvicorn "uvicorn[standard]"
    ```

2.  **Run the Service**:
    ```bash
    uvicorn main:app --host 0.0.0.0 --port 8000
    ```

The service will be available at `http://0.0.0.0:8000`.
