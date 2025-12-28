from zlib import crc32
import json


class EventProducer:
    def __init__(self, redis_client, manager):
        self.redis = redis_client
        self.manager = manager

    async def send_event(self, user_id: str, payload: dict):
        shard_id = self.manager._get_shard_id(user_id)
        stream_key = f"stream:shard:{shard_id}"

        # We store the user_id in the message so the Shard Reader can filter it
        data = {"user_id": user_id, "payload": json.dumps(payload)}

        # MAXLEN ~ 1000 keeps Redis memory usage under control
        event_id = await self.redis.xadd(
            stream_key, data, maxlen=1000, approximate=True
        )
        return event_id
