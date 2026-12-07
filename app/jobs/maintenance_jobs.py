"""
The worker's CRON jobs:

    ensure_event_partitions      every day at 00:05 UTC (and at worker startup):
                                 partitions from 31 days ago to 7 days ahead
    flush_ingest_stats           every minute: finished minutes Redis -> ingest_stats
    derive_people_and_sessions   every minute (Phase 3): new events -> people,
                                 identities and sessions
    build_rollups                every minute (Phase 4): new events -> the hourly
                                 and daily rollups the charts read
    flush_plan_violations        every minute (Phase 6): tracking-plan violation
                                 counts Redis -> schema_violations
    run_data_requests            every minute (Phase 6): EXPORT / DELETE requests,
                                 and expired export files
    apply_retention              every hour (Phase 6): archive closed days, drop /
                                 delete the days past each project's retention
    check_volume_alerts          every hour at :05 (Phase 7): events fell by more
                                 than half vs the same hour last week -> an alert
    prune_ingest_stats           every day at 00:35 (Phase 7): old per-minute stats
                                 and alerts

All are safe to run twice, or on two workers at once:
  - partitions: an advisory lock, then "create only what's missing";
  - stats: totals are OVERWRITTEN, never added (app/services/ingest_stats.py);
  - people and sessions, rollups: a TRY lock (the second one skips), and a
    watermark committed with the rows (app/services/derive_service.py,
    app/services/rollup_service.py);
  - violations: totals overwritten, like the stats;
  - data requests: FOR UPDATE SKIP LOCKED (each worker takes a different one);
  - retention: a TRY lock, a watermark of archived days, files written
    under a temporary name and renamed;
  - volume alerts: UNIQUE per (project, hour), inserted ON CONFLICT DO NOTHING;
  - pruning: a DELETE by age (twice deletes nothing more).
That's the rule for every scheduled job: a crash, a retry or a second
worker must never double anything.
"""

import logging

from app.core import clock
from app.core.redis_client import get_redis
from app.services.archive_service import apply_retention as retention
from app.services.data_request_service import run_data_requests as run_requests
from app.services.derive_service import derive_people_and_sessions as derive
from app.services.ingest_stats import flush_settled_minutes
from app.services.volume_alerts import check_volume, prune_health_data
from app.services.rollup_service import build_rollups as build
from app.services.partitions import ensure_partitions
from app.services.plan_violations import flush_violations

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


async def flush_plan_violations(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        return await flush_violations(get_redis(), session, clock.utc_now())


async def run_data_requests(ctx: dict) -> int:
    report = await run_requests(ctx["sessions"], clock.utc_now())
    if report.done or report.failed or report.retried or report.expired_files:
        logger.info(
            "Data requests: %d done, %d failed, %d to retry, %d expired export file(s) deleted%s",
            report.done,
            report.failed,
            report.retried,
            report.expired_files,
            "; a DELETE waits for retention" if report.waiting else "",
        )
    return report.done


async def apply_retention(ctx: dict) -> int:
    report = await retention(ctx["sessions"], clock.utc_now().date())
    if report.busy:
        logger.info("Retention: another worker is on it, skipping this run")
    elif report.archived_files or report.dropped_partitions or report.deleted_days:
        logger.info(
            "Retention: archived %d file(s) (%d events, %d bytes); dropped %d partition(s); "
            "deleted %d project-day(s) (%d events); %.1f s",
            report.archived_files,
            report.archived_events,
            report.archived_bytes,
            report.dropped_partitions,
            report.deleted_days,
            report.deleted_events,
            report.seconds,
        )
    return report.archived_files


async def check_volume_alerts(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        report = await check_volume(session, get_redis(), clock.utc_now())
    if report.hours_skipped:
        logger.info("Volume alerts: %d hour(s) still being copied from Redis, checked next run", report.hours_skipped)
    return report.new_alerts


async def prune_ingest_stats(ctx: dict) -> int:
    async with ctx["sessions"]() as session:
        report = await prune_health_data(session, clock.utc_now())
    if report.stats_rows or report.alerts:
        logger.info("Pruned %d ingest stats row(s) and %d volume alert(s)", report.stats_rows, report.alerts)
    return report.stats_rows
