"""
The API's Redis connection (Phase 2): the token bucket per write key and
the per-minute ingest counters.

One client per process, created on first use, closed at shutdown
(app/main.py). redis-py's asyncio client keeps its own pool of connections.

REDIS IS OPTIONAL FOR INGESTION. Nothing stored in Redis is the truth:
  - the rate limit: if Redis is down, requests are ALLOWED (fail open);
  - the counters: if Redis is down, that minute's numbers are missing.
The events themselves are in PostgreSQL. A Redis outage must not turn into
"every phone in the world gets an error and retries harder".
So the timeouts are short: a request never waits long for Redis.
"""

from redis.asyncio import Redis

from app.core.config import settings

_redis: Redis | None = None


def get_redis() -> Redis:
    global _redis
    if _redis is None:
        _redis = Redis.from_url(
            settings.redis_url,
            decode_responses=True,  # str in, str out (not bytes)
            socket_connect_timeout=0.5,
            socket_timeout=0.5,
        )
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None
