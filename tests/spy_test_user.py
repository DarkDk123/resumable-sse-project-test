import httpx
import asyncio
import sys


async def spy(user_id):
    print(f"👀 Spying on User: {user_id}")
    async with httpx.AsyncClient(timeout=None) as client:
        try:
            async with client.stream(
                "GET", f"http://localhost:8000/events/{user_id}"
            ) as r:
                async for line in r.aiter_lines():
                    if line:
                        print(f"🔥 RECEIVED: {line}")
        except KeyboardInterrupt:
            print("\nStopped spying.")


if __name__ == "__main__":
    user_id = sys.argv[1] if len(sys.argv) > 1 else "target-user"
    asyncio.run(spy(user_id))
