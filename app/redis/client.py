"""Redis Client & Distributed State Management (Presence & Typing)"""
import logging
from typing import List, Optional
import redis.asyncio as aioredis
from app.core.config import settings

logger = logging.getLogger("streamline.redis")


class RedisManager:
    """Manages Redis connection, user presence caching, and live typing indicators with TTLs."""

    def __init__(self, redis_url: str = settings.REDIS_URL):
        self.redis_url = redis_url
        self.client: Optional[aioredis.Redis] = None
        self._in_memory_presence: dict = {}
        self._in_memory_typing: dict = {}

    async def connect(self) -> None:
        """Establish asynchronous Redis connection pool."""
        try:
            self.client = aioredis.from_url(
                self.redis_url,
                encoding="utf-8",
                decode_responses=True,
                socket_connect_timeout=2.0,
            )
            await self.client.ping()
            logger.info("Connected to Redis successfully at %s", self.redis_url)
        except Exception as e:
            logger.warning(
                "Redis connection failed (%s). Falling back to in-memory state manager for presence/typing.",
                str(e),
            )
            self.client = None

    async def disconnect(self) -> None:
        """Close Redis connection."""
        if self.client:
            await self.client.close()
            self.client = None

    async def set_user_online(self, user_id: int) -> None:
        """Set user presence to ONLINE with short TTL heartbeat."""
        key = f"user:presence:{user_id}"
        if self.client:
            try:
                await self.client.set(key, "ONLINE", ex=settings.PRESENCE_TTL_SECONDS)
                return
            except Exception as e:
                logger.warning("Redis set_user_online failed: %s", e)
        self._in_memory_presence[user_id] = "ONLINE"

    async def set_user_offline(self, user_id: int) -> None:
        """Clear user presence on disconnect."""
        key = f"user:presence:{user_id}"
        if self.client:
            try:
                await self.client.delete(key)
                return
            except Exception as e:
                logger.warning("Redis set_user_offline failed: %s", e)
        self._in_memory_presence.pop(user_id, None)

    async def is_user_online(self, user_id: int) -> bool:
        """Check if user has an active presence heartbeat."""
        key = f"user:presence:{user_id}"
        if self.client:
            try:
                val = await self.client.get(key)
                return val == "ONLINE"
            except Exception as e:
                logger.warning("Redis is_user_online failed: %s", e)
        return self._in_memory_presence.get(user_id) == "ONLINE"

    async def set_user_typing(self, room_id: int, user_id: int, username: str) -> None:
        """Set user live typing indicator with TTL."""
        key = f"typing:{room_id}:{user_id}"
        if self.client:
            try:
                await self.client.set(key, username, ex=settings.TYPING_TTL_SECONDS)
                return
            except Exception as e:
                logger.warning("Redis set_user_typing failed: %s", e)
        self._in_memory_typing[key] = username

    async def clear_user_typing(self, room_id: int, user_id: int) -> None:
        """Explicitly clear typing indicator."""
        key = f"typing:{room_id}:{user_id}"
        if self.client:
            try:
                await self.client.delete(key)
                return
            except Exception as e:
                logger.warning("Redis clear_user_typing failed: %s", e)
        self._in_memory_typing.pop(key, None)

    async def get_active_typing_users(self, room_id: int) -> List[str]:
        """Fetch all usernames currently typing in a specific room."""
        pattern = f"typing:{room_id}:*"
        if self.client:
            try:
                keys = await self.client.keys(pattern)
                if not keys:
                    return []
                values = await self.client.mget(keys)
                return [v for v in values if v]
            except Exception as e:
                logger.warning("Redis get_active_typing_users failed: %s", e)
        prefix = f"typing:{room_id}:"
        return [
            username
            for k, username in self._in_memory_typing.items()
            if k.startswith(prefix)
        ]


redis_manager = RedisManager()
