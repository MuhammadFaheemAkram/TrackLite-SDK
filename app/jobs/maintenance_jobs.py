"""
The worker's housekeeping (Phase 2), both CRON jobs:

    ensure_event_partitions   every day at 00:05 UTC (and at worker startup):
                              partitions from 31 days ago to 7 days ahead
    flush_ingest_stats        every minute: finished minutes Redis -> ingest_stats

Both are safe to run twice, or on two workers at once:
  - partitions: an advisory lock, then "create only what's missing";
  - stats: totals are OVERWRITTEN, never added (app/services/ingest_stats.py).
That's the rule for every scheduled job: a crash, a retry or a second
worker must never double anything.
"""

import logging

from app.core import clock
from app.core.redis_client import get_redis
from app.services.ingest_stats import flush_settled_minutes
from app.services.partitions import ensure_partitions

logger = logging.getLogger(__name__)


async def ensure_event_partitions(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        created = await ensure_partitions(session, clock.utc_now().date())
        await session.commit()
    return len(created)


async def flush_ingest_stats(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        copied = await flush_settled_minutes(get_redis(), session, clock.utc_now())
    if copied:
        logger.info("Copied %d minute(s) of ingest stats to PostgreSQL", copied)
    return copied
