# Redis connection pool & shard logic
import redis.asyncio as redis
import os


def get_redis_pool():
    return redis.ConnectionPool.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379"),
        max_connections=100,  # Well within Memorystore 65k limit
        decode_responses=False,  # Keep raw bytes for speed
    )