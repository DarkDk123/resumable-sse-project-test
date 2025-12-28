import asyncio
import httpx
import time
import uuid
import random

# CONFIGURATION
BASE_URL = "http://localhost:8000"
NUM_USERS = 500  # Start with 500, scale up to 2000+
MESSAGE_BURST_COUNT = 50
CONCURRENT_LISTENERS = 400


async def listen_to_sse(client, user_id):
    """Simulates a browser holding an SSE connection."""
    url = f"{BASE_URL}/events/{user_id}"
    try:
        async with client.stream("GET", url, timeout=None) as response:
            print(f"  [Listen] User {user_id[:8]} connected.")
            async for line in response.aiter_lines():
                if line.startswith("data:"):
                    # Successfully received a message through the shard
                    pass
    except Exception as e:
        print(f"  [Error] Listener {user_id[:8]} disconnected: {e}")


async def send_messages(client, user_ids):
    """Simulates the producer firing messages to random active users."""
    for i in range(MESSAGE_BURST_COUNT):
        user_id = random.choice(user_ids)
        payload = {"text": f"Load test message {i}", "ts": time.time()}
        try:
            resp = await client.post(f"{BASE_URL}/chat/{user_id}", json=payload)
            if resp.status_code == 200:
                if i % 10 == 0:
                    print(f"  [Post] Sent message {i} to {user_id[:8]}")
        except Exception as e:
            print(f"  [Error] Post failed: {e}")
        await asyncio.sleep(0.05)  # Small gap between posts


async def main():
    # Generate random UUIDs for our test batch
    user_ids = [str(uuid.uuid4()) for _ in range(NUM_USERS)]

    # We use a single client with increased limits
    limits = httpx.Limits(max_keepalive_connections=None, max_connections=None)

    async with httpx.AsyncClient(limits=limits, timeout=None) as client:
        print(f"🚀 Starting Load Test: {NUM_USERS} users...")

        # 1. Start the SSE Listeners
        # We start a subset as active listeners
        listeners = [
            asyncio.create_task(listen_to_sse(client, user_ids[i]))
            for i in range(CONCURRENT_LISTENERS)
        ]

        # Give them a moment to establish connections and trigger Shard Workers
        await asyncio.sleep(2)

        # 2. Start firing messages
        start_time = time.perf_counter()
        await send_messages(client, user_ids[:CONCURRENT_LISTENERS])
        end_time = time.perf_counter()

        print(f"\n✅ Load test complete in {end_time - start_time:.2f} seconds.")
        print(f"Active Listeners: {CONCURRENT_LISTENERS}")

        # Keep the script running for a bit to observe stability
        await asyncio.sleep(5)

        # Clean up tasks
        for l in listeners:
            l.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
