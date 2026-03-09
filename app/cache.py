"""
Async Redis cache layer for metadata records.

Provides get/set/invalidate operations with configurable TTL.
The Redis client is managed through FastAPI's lifespan.
"""

import json
import logging

import redis.asyncio as aioredis

from app.config import settings

logger = logging.getLogger(__name__)

# Module-level reference — set during lifespan.
_redis: aioredis.Redis | None = None

# Key prefix for metadata cache entries.
_KEY_PREFIX = "metadata:"


async def connect_to_redis() -> None:
    """Initialise the async Redis client and verify connectivity."""
    global _redis

    logger.info("Connecting to Redis at %s …", settings.REDIS_URL)
    _redis = aioredis.from_url(
        settings.REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=5,
    )
    # Verify connection.
    await _redis.ping()
    logger.info("Redis connection established.")


async def close_redis_connection() -> None:
    """Gracefully close the Redis client."""
    global _redis

    if _redis is not None:
        await _redis.close()
        _redis = None
        logger.info("Redis connection closed.")


def _cache_key(url: str) -> str:
    """Build a namespaced cache key from a URL."""
    return f"{_KEY_PREFIX}{url}"


async def get_cached(url: str) -> dict | None:
    """
    Retrieve cached metadata for a URL.

    Returns:
        Deserialised metadata ``dict`` on cache hit, or ``None`` on miss.
    """
    if _redis is None:
        logger.warning("Redis not initialised — cache bypass.")
        return None

    try:
        raw = await _redis.get(_cache_key(url))
        if raw is not None:
            logger.debug("Cache HIT for %s", url)
            return json.loads(raw)
        logger.debug("Cache MISS for %s", url)
        return None
    except aioredis.RedisError as exc:
        logger.error("Redis GET error for %s: %s", url, exc)
        return None


async def set_cached(url: str, data: dict, ttl: int | None = None) -> None:
    """
    Store metadata in the Redis cache with an optional TTL.

    Args:
        url:  The URL whose metadata is being cached.
        data: The metadata dict to serialise and store.
        ttl:  Time-to-live in seconds.  Defaults to ``settings.CACHE_TTL``.
    """
    if _redis is None:
        logger.warning("Redis not initialised — cache write skipped.")
        return

    ttl = ttl if ttl is not None else settings.CACHE_TTL
    try:
        await _redis.set(_cache_key(url), json.dumps(data), ex=ttl)
        logger.debug("Cached metadata for %s (TTL=%ds)", url, ttl)
    except aioredis.RedisError as exc:
        logger.error("Redis SET error for %s: %s", url, exc)


async def invalidate_cache(url: str) -> None:
    """Remove a URL's cached metadata entry."""
    if _redis is None:
        return

    try:
        await _redis.delete(_cache_key(url))
        logger.debug("Invalidated cache for %s", url)
    except aioredis.RedisError as exc:
        logger.error("Redis DELETE error for %s: %s", url, exc)
