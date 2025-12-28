import asyncio
import httpx
import uuid
import time
import random
from datetime import datetime

# CONFIG
BASE_URL = "http://localhost:8000"
TOTAL_LISTENERS = 400
TEST_DURATION = 30  # Seconds
SPY_USER_ID = "0000-spy-user-0000"

# METRICS STORAGE
metrics = {
    "start_time": None,
    "messages_sent": 0,
    "spy_received": 0,
    "total_received": 0,
    "latencies": [],
    "errors": 0,
}


async def spy_listener(client):
    """The 'Spy' confirms correctness by tailing messages live."""
    url = f"{BASE_URL}/events/{SPY_USER_ID}"
    try:
        async with client.stream("GET", url, timeout=None) as response:
            async for line in response.aiter_lines():
                if line.startswith("data:"):
                    metrics["spy_received"] += 1
                    metrics["total_received"] += 1
                    # Live Tailing (Visual Verification)
                    print(
                        f"  [LIVE] Spy received msg {metrics['spy_received']} | {line[5:40]}..."
                    )
    except Exception:
        metrics["errors"] += 1


async def background_noise_listener(client, user_id):
    """Adds load to the Shard Workers and Registry."""
    url = f"{BASE_URL}/events/{user_id}"
    try:
        async with client.stream("GET", url, timeout=None) as response:
            async for line in response.aiter_lines():
                if line.startswith("data:"):
                    metrics["total_received"] += 1
    except Exception:
        pass


async def producer_loop(client, all_user_ids):
    """Generates high-frequency traffic."""
    while True:
        target = SPY_USER_ID if random.random() < 0.2 else random.choice(all_user_ids)
        payload = {"content": "load_test", "ts": time.time()}
        try:
            start = time.perf_counter()
            resp = await client.post(f"{BASE_URL}/chat/{target}", json=payload)
            if resp.status_code == 200:
                metrics["messages_sent"] += 1
                metrics["latencies"].append(time.perf_counter() - start)
        except Exception:
            metrics["errors"] += 1
        await asyncio.sleep(0.01)


async def main():
    user_ids = [str(uuid.uuid4()) for _ in range(TOTAL_LISTENERS)]
    limits = httpx.Limits(max_keepalive_connections=None, max_connections=None)

    print(
        f"🚀 STRESS TEST STARTING | Duration: {TEST_DURATION}s | Listeners: {TOTAL_LISTENERS}"
    )
    metrics["start_time"] = time.time()

    async with httpx.AsyncClient(limits=limits, timeout=None) as client:
        # 1. Start Background Listeners
        tasks = [
            asyncio.create_task(background_noise_listener(client, uid))
            for uid in user_ids
        ]

        # 2. Start the Spy
        tasks.append(asyncio.create_task(spy_listener(client)))

        # 3. Start Producer
        producer = asyncio.create_task(producer_loop(client, user_ids))

        # 4. Wait for duration
        await asyncio.sleep(TEST_DURATION)

        # 5. Shutdown
        producer.cancel()
        for t in tasks:
            t.cancel()

    # --- FINAL METRICS REPORT ---
    duration = time.time() - metrics["start_time"]
    avg_post_lat = (
        (sum(metrics["latencies"]) / len(metrics["latencies"])) * 1000
        if metrics["latencies"]
        else 0
    )
    throughput = metrics["messages_sent"] / duration

    print("\n" + "=" * 40)
    print("       FINAL PERFORMANCE REPORT")
    print("=" * 40)
    print(f"Test Duration:       {duration:.2f}s")
    print(f"Total Connections:   {TOTAL_LISTENERS + 1}")
    print(f"Messages Produced:   {metrics['messages_sent']}")
    print(f"Total Events Rx:     {metrics['total_received']}")
    print(
        f"Spy Success Rate:    {(metrics['spy_received'] / (metrics['messages_sent'] * 0.2)) * 100:.1f}%*"
    )
    print(f"Avg POST Latency:    {avg_post_lat:.2f}ms")
    print(f"Throughput:          {throughput:.2f} msg/sec")
    print(f"Socket Errors:       {metrics['errors']}")
    print("=" * 40)
    print(
        "*Note: Spy Success Rate is an estimate based on 20% probability distribution."
    )


if __name__ == "__main__":
    asyncio.run(main())
