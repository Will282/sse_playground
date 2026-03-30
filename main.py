import asyncio
from typing import List
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse, FileResponse
from pydantic import BaseModel

# --- Shared State ---
# A list of active queues. Each connected client gets their own queue.
active_connections: List[asyncio.Queue] = []
shutdown_event = asyncio.Event()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    print("Server starting up...")
    yield
    # Shutdown
    print("Server shutting down gracefully...")
    shutdown_event.set()
    # Send poison pill to all active connections
    for queue in active_connections[:]:
        await queue.put(None)
    # Give connections a moment to close
    await asyncio.sleep(0.5)


app = FastAPI(lifespan=lifespan)


class MessagePayload(BaseModel):
    message: str


async def event_generator(request: Request, queue: asyncio.Queue):
    try:
        while True:
            # 1. Check if server is shutting down
            if shutdown_event.is_set():
                print("Shutdown event detected, closing stream")
                break

            # 2. Check if client is still connected
            if await request.is_disconnected():
                print("Client disconnected cleanly")
                break

            try:
                # 3. Try to get a message, but only wait 15 seconds
                data = await asyncio.wait_for(queue.get(), timeout=15.0)

                # None is a poison pill signaling shutdown
                if data is None:
                    print("Received shutdown signal")
                    break

                yield f"data: {data}\n\n"

            except asyncio.TimeoutError:
                # No message came in 15 seconds. Send a heartbeat comment
                # to keep the connection alive
                yield ": heartbeat\n\n"
                continue

    except asyncio.CancelledError:
        # This happens when you hit Ctrl+C
        print("Stream cancelled (Server shutting down)")
        raise

    finally:
        # Cleanup
        if queue in active_connections:
            active_connections.remove(queue)
        print(f"Connection closed. Active connections: {len(active_connections)}")


@app.get("/stream")
async def stream_messages(request: Request):
    """
    SSE Endpoint: Opens a persistent connection and streams data.
    """
    # Create a new queue for this specific client
    queue = asyncio.Queue()
    active_connections.append(queue)

    # Return a StreamingResponse with the generator
    return StreamingResponse(
        event_generator(request, queue), media_type="text/event-stream"
    )


@app.post("/message")
async def send_message(payload: MessagePayload):
    """
    Publisher Endpoint: Receives a message and broadcasts it to all listeners.
    """
    timestamp = datetime.now().strftime("%H:%M:%S")
    formatted_message = f"[{timestamp}] {payload.message}"

    # Broadcast to all active queues
    for queue in active_connections:
        await queue.put(formatted_message)

    return {
        "status": "sent",
        "receivers": len(active_connections),
        "message": formatted_message,
    }


@app.get("/")
async def serve_index():
    """
    Serves the index.html file
    """
    return FileResponse("index.html")
