"""
Application entry point.

Run (project root, virtual env active):
    fastapi dev app/main.py --port 8012

Docs:  http://127.0.0.1:8012/docs
(8000 Movie, 8001 SpendWise, 8002 Evently, 8004 Momentum, 8006 ConnectHub,
8008 DevJourney, 8010 RoamReady.)

ONE PROCESS, ONE EVENT LOOP (as in every async project so far): every
`async def` endpoint runs on it, taking turns at each `await`.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.router import dashboard_router, sdk_router
from app.api.routes import health
from app.core.config import settings
from app.core import clock
from app.core.database import SessionLocal, engine
from app.core.exceptions import register_exception_handlers
from app.core.logging import setup_logging
from app.core.middleware import request_context_middleware
from app.core.live_hub import close_live_hub
from app.core.redis_client import close_redis
from app.core.tracing import instrument_app, setup_tracing, shutdown_tracing
from app.services.partitions import ensure_partitions

# Configure logging FIRST, so everything below can log.
setup_logging(settings.log_level, settings.log_json)
logger = logging.getLogger(__name__)
# Phase 8: OpenTelemetry, when OTEL_ENABLED (app/core/tracing.py).
setup_tracing("tracklite-api", [engine.sync_engine])


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncIterator[None]:
    """Startup before `yield`, shutdown after it."""
    # Phase 2: the daily partitions of `events` must exist before the first
    # batch arrives (app/services/partitions.py). The worker keeps them
    # ready too; doing it here means a fresh install works without it. A
    # failure is logged, not fatal: the ingest service creates a missing
    # partition itself.
    try:
        async with SessionLocal() as session:
            await ensure_partitions(session, clock.utc_now().date())
            await session.commit()
    except Exception:
        logger.exception("Could not prepare the events partitions at startup")

    yield  # the app serves requests while we're paused here

    await close_live_hub()  # ends every live stream (Phase 5)
    await close_redis()
    await engine.dispose()
    shutdown_tracing()  # Phase 8: send the last spans


app = FastAPI(
    lifespan=lifespan,
    title=settings.app_name,
    version=settings.app_version,
    description=(
        "Async FastAPI + PostgreSQL backend for the TrackLite analytics SDK (Android and iOS). "
        "Two APIs: the **dashboard API** under `/api/v1` (people log in, manage projects, members "
        "and write keys, and look up the people who sent events: their timelines and sessions; "
        "later phases add insights, funnels and retention) and the **SDK API** "
        "under `/v1` (apps authenticate with a project write key: `GET /v1/config` and "
        "`POST /v1/batch`, up to 100 events per request with one result per event)."
    ),
)

register_exception_handlers(app)
app.middleware("http")(request_context_middleware)
app.include_router(health.router)
app.include_router(dashboard_router, prefix=settings.api_v1_prefix)
app.include_router(sdk_router, prefix=settings.sdk_v1_prefix)
# Phase 8: a SERVER span per request (no-op when tracing is off). Added last,
# so it wraps everything, our request middleware included.
instrument_app(app)
