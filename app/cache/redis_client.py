import json
import logging
from typing import Any, Optional

from redis.asyncio import Redis

logger = logging.getLogger(__name__)


class RedisCache:
    def __init__(self, redis_url: str, default_ttl_seconds: int) -> None:
        self._redis_url = redis_url
        self._default_ttl_seconds = default_ttl_seconds
        self._client: Optional[Redis] = None

    async def connect(self) -> None:
        self._client = Redis.from_url(
            self._redis_url,
            encoding="utf-8",
            decode_responses=True,
        )
        await self._client.ping()
        logger.info("Connected to Redis at %s", self._redis_url)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            logger.info("Redis connection closed")

    async def ping(self) -> bool:
        if self._client is None:
            return False
        try:
            return bool(await self._client.ping())
        except Exception:
            return False

    async def set_json(self, key: str, payload: Any, ttl_seconds: Optional[int] = None) -> None:
        if self._client is None:
            raise RuntimeError("Redis client is not connected")

        ttl = ttl_seconds if ttl_seconds is not None else self._default_ttl_seconds
        serialized = json.dumps(payload, default=str)
        await self._client.set(name=key, value=serialized, ex=ttl)

    async def get_json(self, key: str) -> Optional[dict[str, Any]]:
        if self._client is None:
            raise RuntimeError("Redis client is not connected")

        raw_value = await self._client.get(key)
        if raw_value is None:
            return None

        return json.loads(raw_value)

    async def keys(self, pattern: str) -> list[str]:
        if self._client is None:
            raise RuntimeError("Redis client is not connected")
        return [str(item) for item in await self._client.keys(pattern)]
