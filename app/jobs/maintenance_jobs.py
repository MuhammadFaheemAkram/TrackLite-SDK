"""
The worker's CRON jobs:

    ensure_event_partitions      every day at 00:05 UTC (and at worker startup):
                                 partitions from 31 days ago to 7 days ahead
    flush_ingest_stats           every minute: finished minutes Redis -> ingest_stats
    derive_people_and_sessions   every minute (Phase 3): new events -> people,
                                 identities and sessions
    build_rollups                every minute (Phase 4): new events -> the hourly
                                 and daily rollups the charts read

All are safe to run twice, or on two workers at once:
  - partitions: an advisory lock, then "create only what's missing";
  - stats: totals are OVERWRITTEN, never added (app/services/ingest_stats.py);
  - people and sessions, rollups: a TRY lock (the second one skips), and a
    watermark committed with the rows (app/services/derive_service.py,
    app/services/rollup_service.py).
That's the rule for every scheduled job: a crash, a retry or a second
worker must never double anything.
"""

import logging

from app.core import clock
from app.core.redis_client import get_redis
from app.services.derive_service import derive_people_and_sessions as derive
from app.services.ingest_stats import flush_settled_minutes
from app.services.rollup_service import build_rollups as build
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


async def derive_people_and_sessions(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        report = await derive(session, clock.utc_now())
    if report.busy:
        logger.info("People and sessions: another worker is on it, skipping this run")
    elif report.events:
        rate = report.events / report.seconds if report.seconds else 0
        logger.info(
            "People and sessions: %d events in %d chunk(s), %.1f s (%.0f events/s); "
            "%d new people, %d merges, %d sessions written; %s",
            report.events,
            report.chunks,
            report.seconds,
            rate,
            report.people_created,
            report.merges,
            report.sessions_written,
            "caught up" if report.caught_up else "more next run",
        )
    if report.shared_device_events:
        logger.info("People and sessions: %d event(s) from an install that belongs to another user", report.shared_device_events)
    return report.events


async def build_rollups(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        report = await build(session)
    if report.busy:
        logger.info("Rollups: another worker is on it, skipping this run")
    elif report.events or report.rebuilt_projects:
        rate = report.events / report.seconds if report.seconds else 0
        logger.info(
            "Rollups: %d events in %d window(s), %.1f s (%.0f events/s); %d project(s) rebuilt; %s",
            report.events,
            report.windows,
            report.seconds,
            rate,
            report.rebuilt_projects,
            "caught up" if report.caught_up else "more next run",
        )
    return report.events
