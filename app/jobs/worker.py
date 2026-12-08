"""
THE WORKER (Phase 2, the pattern from Momentum, ConnectHub, DevJourney and
RoamReady): a separate process that runs TrackLite's scheduled jobs, with arq.

    arq app.jobs.worker.WorkerSettings          (next to the API: `fastapi dev` / uvicorn)

The jobs are CRON jobs (app/jobs/maintenance_jobs.py):

    ensure_event_partitions      00:05 UTC every day, and at startup
    flush_ingest_stats           every minute (at :10)
    derive_people_and_sessions   every minute (at :40), Phase 3
    build_rollups                every minute (at :50), Phase 4: after the people
                                 job, whose watermark it never passes
    flush_plan_violations        every minute (at :15), Phase 6
    run_data_requests            every minute (at :25), Phase 6
    apply_retention              every hour (at :20 past), Phase 6; up to an
                                 hour per run (the first run archives the backlog)
    check_volume_alerts          every hour (at :05:30), Phase 7
    prune_ingest_stats           00:35 UTC every day, Phase 7

CRON IN ARQ: `cron(function, minute=5, hour=0)` runs at 00:05. Each run's
job id comes from its scheduled time, so two worker processes still run it
ONCE per slot (the second enqueue of the same id is ignored).
run_at_startup: a worker started at 09:00 doesn't wait until tomorrow's
00:05 to make sure the partitions exist.

THE API WORKS WITHOUT THE WORKER: it prepares partitions at startup and
creates a missing one itself. Ingestion never waits for the worker. What
waits: the ingest stats (they stay in Redis for a day) and people and
sessions, and the rollups (the watermarks simply stay behind until the
worker is back, then they catch up).

Android analogy: WorkManager's PeriodicWorkRequest, in its own process.
"""

import logging

from arq import cron
from arq.connections import RedisSettings

from app.core.config import settings
from app.core.database import SessionLocal, engine
from app.core.logging import setup_logging
from app.core.redis_client import close_redis
from app.core.tracing import setup_tracing, shutdown_tracing, traced_job
from app.jobs.maintenance_jobs import (
    apply_retention,
    build_rollups,
    derive_people_and_sessions,
    ensure_event_partitions,
    flush_ingest_stats,
    check_volume_alerts,
    flush_plan_violations,
    prune_ingest_stats,
    run_data_requests,
)


def redis_settings() -> RedisSettings:
    """arq's connection settings, from REDIS_URL (the same database as the API's counters)."""
    redis = RedisSettings.from_dsn(settings.redis_url)
    redis.conn_timeout = 1
    redis.conn_retries = 1
    return redis


async def startup(ctx: dict) -> None:
    setup_logging(settings.log_level, settings.log_json)
    # arq's CLI gives its own logger a handler; without this, each of its
    # lines would ALSO reach ours (the root logger) and be printed twice.
    logging.getLogger("arq").propagate = False
    ctx["sessions"] = SessionLocal
    # Phase 8: each job run is one trace (its SQL and Redis calls inside),
    # when OTEL_ENABLED. The functions below are wrapped in traced_job.
    setup_tracing("tracklite-worker", [engine.sync_engine])


async def shutdown(ctx: dict) -> None:
    await close_redis()
    await engine.dispose()
    shutdown_tracing()


class WorkerSettings:
    """What `arq app.jobs.worker.WorkerSettings` reads."""

    functions: list = []
    # Phase 8: traced_job keeps each function's name (arq finds jobs by it).
    cron_jobs = [
        cron(traced_job(ensure_event_partitions), hour=0, minute=5, run_at_startup=True),
        # No minute given = every minute; at :10 seconds, past the minute's turn.
        cron(traced_job(flush_ingest_stats), second=10),
        # A slow run that is still going when the next minute's run starts
        # (a big backlog): the advisory lock makes the second one skip.
        cron(traced_job(derive_people_and_sessions), second=40),
        cron(traced_job(build_rollups), second=50),
        cron(traced_job(flush_plan_violations), second=15),
        # An export or a DELETE that rewrites archives can take minutes.
        cron(traced_job(run_data_requests), second=25, timeout=15 * 60),
        # The first run archives every closed day there is: allow it an hour.
        # (Each finished day is kept: a run that is cut off resumes there.)
        cron(traced_job(apply_retention), minute=20, second=0, timeout=60 * 60),
        # Phase 7. At :05, when the last hour's final minutes are in PostgreSQL
        # (copied 2-3 minutes after each minute ends).
        cron(traced_job(check_volume_alerts), minute=5, second=30),
        cron(traced_job(prune_ingest_stats), hour=0, minute=35, second=0, timeout=10 * 60),
    ]
    on_startup = startup
    on_shutdown = shutdown
    redis_settings = redis_settings()
    max_jobs = settings.worker_max_jobs
    job_completion_wait = settings.worker_shutdown_wait_seconds
    job_timeout = 60
