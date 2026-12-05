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

Later phases add retention and data requests (Phase 6).

Android analogy: WorkManager's PeriodicWorkRequest, in its own process.
"""

import logging

from arq import cron
from arq.connections import RedisSettings

from app.core.config import settings
from app.core.database import SessionLocal, engine
from app.core.logging import setup_logging
from app.core.redis_client import close_redis
from app.jobs.maintenance_jobs import build_rollups, derive_people_and_sessions, ensure_event_partitions, flush_ingest_stats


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


async def shutdown(ctx: dict) -> None:
    await close_redis()
    await engine.dispose()


class WorkerSettings:
    """What `arq app.jobs.worker.WorkerSettings` reads."""

    functions: list = []
    cron_jobs = [
        cron(ensure_event_partitions, hour=0, minute=5, run_at_startup=True),
        # No minute given = every minute; at :10 seconds, past the minute's turn.
        cron(flush_ingest_stats, second=10),
        # A slow run that is still going when the next minute's run starts
        # (a big backlog): the advisory lock makes the second one skip.
        cron(derive_people_and_sessions, second=40),
        cron(build_rollups, second=50),
    ]
    on_startup = startup
    on_shutdown = shutdown
    redis_settings = redis_settings()
    max_jobs = settings.worker_max_jobs
    job_completion_wait = settings.worker_shutdown_wait_seconds
    job_timeout = 60
