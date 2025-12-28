# import asyncio
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from src.core.manager import ShardManager
from src.services.producer import EventProducer
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

import redis.asyncio as redis
import os

app = FastAPI(title="Resumable Sharded SSE")

# Shared state
redis_client = redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379"))
manager = ShardManager(redis_client)
producer = EventProducer(redis_client, manager)

# This allows the HTML to find CSS/JS if you add them later
app.mount("/static", StaticFiles(directory="src/static"), name="static")

# Mount the static directory (create a folder named 'static' and put index.html there)
@app.get("/")
async def get_index():
    return FileResponse("src/static/index.html")

@app.post("/chat/{user_id}")
async def send_message(user_id: str, message: dict):
    """
    Ingress: Receives a message and writes it to the correct Redis Shard.
    """
    event_id = await producer.send_event(user_id, message)
    return {"status": "sent", "event_id": event_id}


@app.get("/events/{user_id}")
async def sse_endpoint(request: Request, user_id: str):
    """
    Egress: The SSE endpoint with Resumption support.
    """
    # Check for Last-Event-ID header for resumption
    last_id = request.headers.get("Last-Event-ID", "$")

    queue, shard_id = await manager.subscribe(user_id, last_id)

    async def event_generator():
        try:
            while True:
                # Disconnect if client closes connection
                if await request.is_disconnected():
                    break

                event = await queue.get()
                # SSE Format: id, data, \n\n
                yield f"id: {event['id']}\n"
                yield f"data: {event['data']}\n\n"

        finally:
            # CLEANUP: Crucial for 512MB RAM
            await manager.unsubscribe(user_id, shard_id, queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")
