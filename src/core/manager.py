# The Shard Manager & Local Registry
# app/core/manager.py
import asyncio
from collections import defaultdict
from zlib import crc32
import json


class ShardManager:
    def __init__(self, redis_client, num_shards=64):
        self.redis = redis_client
        self.num_shards = num_shards
        # Registry: { shard_id: { user_id: set(asyncio.Queue) } }
        self.registry = defaultdict(lambda: defaultdict(set))
        self.tasks = {}

    def _get_shard_id(self, user_id: str) -> int:
        return crc32(user_id.encode()) % self.num_shards

    async def subscribe(self, user_id: str, last_id: str = "$"):
        shard_id = self._get_shard_id(user_id)
        queue = asyncio.Queue(maxsize=100)

        # Add to local registry
        self.registry[shard_id][user_id].add(queue)

        # Start the background Shard Worker if not running
        if shard_id not in self.tasks:
            self.tasks[shard_id] = asyncio.create_task(
                self._shard_worker(shard_id, last_id)
            )

        return queue, shard_id

    async def _shard_worker(self, shard_id: int, start_id: str):
        stream_key = f"stream:shard:{shard_id}"
        curr_id = start_id

        try:
            while True:
                # O(Shards) connection model: Each worker has its own read loop
                events = await self.redis.xread(
                    {stream_key: curr_id}, block=0, count=10
                )

                for _, messages in events:
                    for msg_id, data in messages:
                        target_user = data.get(b"user_id").decode()

                        # Fan-out in memory to all queues belonging to this user
                        if target_user in self.registry[shard_id]:
                            for q in self.registry[shard_id][target_user]:
                                # If queue full, we drop the message for that specific slow user
                                try:
                                    q.put_nowait({"id": msg_id.decode(), "data": data})
                                except asyncio.QueueFull:
                                    pass

                        curr_id = msg_id
        except Exception as e:
            print(f"Worker for shard {shard_id} died: {e}")
            del self.tasks[shard_id]

    async def unsubscribe(self, user_id: str, shard_id: int, queue: asyncio.Queue):
        if user_id in self.registry[shard_id]:
            self.registry[shard_id][user_id].discard(queue)
            if not self.registry[shard_id][user_id]:
                del self.registry[shard_id][user_id]