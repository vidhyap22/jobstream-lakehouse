"""
api/middleware/rate_limit.py

Rate limiting using Redis sliding window counters.
Cache layer for expensive DuckDB queries.

Rate limit strategy: fixed window per (IP, minute).
  - 100 req/min by default (configurable via RATE_LIMIT_RPM)
  - Returns 429 with Retry-After header when exceeded
  - Authenticated users get 5x higher limit

Cache strategy: cache-aside with TTL.
  - Key: sha256 of (route + query params)
  - TTL: 5 minutes (configurable via CACHE_TTL_SECS)
  - Cache invalidation: on scrape run completion (explicit key delete)
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from typing import Any, Callable

from fastapi import HTTPException, Request, status
from redis.asyncio import Redis

from api.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()


# ── Redis singleton ───────────────────────────────────────────────────────

_redis: Redis | None = None


async def get_redis() -> Redis:
    global _redis
    if _redis is None:
        _redis = Redis.from_url(settings.REDIS_URL, decode_responses=True)
    return _redis


# ── Rate limiter ──────────────────────────────────────────────────────────

async def check_rate_limit(request: Request, multiplier: int = 1) -> None:
    """
    Sliding-window rate limiter. Call from route handlers or middleware.
    `multiplier=5` for authenticated users gives them 5x the base limit.

    Raises HTTP 429 if over limit.
    """
    redis = await get_redis()
    client_ip = request.client.host if request.client else "unknown"
    window     = int(time.time() // 60)         # 1-minute window bucket
    key        = f"rl:{client_ip}:{window}"
    limit      = settings.RATE_LIMIT_RPM * multiplier

    count = await redis.incr(key)
    if count == 1:
        await redis.expire(key, 90)             # 90s TTL (1.5x window for safety)

    if count > limit:
        retry_after = 60 - (int(time.time()) % 60)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"Rate limit exceeded. {limit} req/min. Retry in {retry_after}s.",
            headers={"Retry-After": str(retry_after)},
        )


# ── Cache ─────────────────────────────────────────────────────────────────

def _cache_key(prefix: str, **kwargs: Any) -> str:
    """Stable cache key from route prefix + query kwargs."""
    stable = json.dumps(kwargs, sort_keys=True, default=str)
    digest = hashlib.sha256(f"{prefix}:{stable}".encode()).hexdigest()[:16]
    return f"cache:{prefix}:{digest}"


async def cache_get(key: str) -> Any | None:
    """Return cached value or None."""
    redis = await get_redis()
    raw = await redis.get(key)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


async def cache_set(key: str, value: Any, ttl: int = settings.CACHE_TTL_SECS) -> None:
    """Cache a JSON-serializable value."""
    redis = await get_redis()
    await redis.set(key, json.dumps(value, default=str), ex=ttl)


async def cache_delete_pattern(pattern: str) -> int:
    """Delete all keys matching a pattern. Used for cache invalidation."""
    redis = await get_redis()
    keys = await redis.keys(f"cache:{pattern}*")
    if keys:
        return await redis.delete(*keys)
    return 0


def cached(prefix: str, ttl: int = settings.CACHE_TTL_SECS):
    """
    Decorator for async route handlers that caches their return value.

    Usage:
        @router.get("/jobs")
        @cached("jobs")
        async def list_jobs(company: str | None = None):
            ...
    """
    def decorator(func: Callable):
        import functools

        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            key = _cache_key(prefix, **kwargs)
            hit = await cache_get(key)
            if hit is not None:
                logger.debug("Cache HIT %s", key)
                return hit
            logger.debug("Cache MISS %s", key)
            result = await func(*args, **kwargs)
            await cache_set(key, result, ttl)
            return result

        return wrapper
    return decorator
