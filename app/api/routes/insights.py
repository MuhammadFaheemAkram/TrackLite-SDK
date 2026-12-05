"""
Insights: the dashboard's charts (Phase 4, under /api/v1, any project member).

    GET  /projects/{id}/insights/events          events (and unique people) over time; ?breakdown=
    GET  /projects/{id}/insights/active-users    DAU / WAU / MAU per day; ?mode=exact|approx
    GET  /projects/{id}/insights/overview        today against yesterday, live people, top events
    GET  /projects/{id}/insights/event-names     the event picker: last 30 days, most frequent first

Ranges are whole days in the project's time zone (?from=2026-11-06&to=2026-12-05,
both included); app/schemas/insights.py explains buckets and freshness.

Android analogy: the queries behind Firebase Analytics' dashboard cards,
as an API the sample apps' Server tab (7B) draws.
"""

import uuid
from datetime import date
from typing import Annotated

from fastapi import APIRouter, Query

from app.api.deps import InsightsServiceDep
from app.api.openapi_errors import errors
from app.schemas.insights import ActiveUsers, CountMode, EventInsights, EventNames, Interval, Overview
from app.services.insights_service import BREAKDOWN_PATTERN

router = APIRouter(prefix="/projects/{project_id}/insights", tags=["Insights"])

# `from` is a Python keyword, hence the alias.
FromDay = Annotated[date | None, Query(alias="from", description="First local day (default: depends on the interval).")]
ToDay = Annotated[date | None, Query(alias="to", description="Last local day, included (default: today).")]


@router.get("/events", response_model=EventInsights)
async def event_insights(
    project_id: uuid.UUID,
    service: InsightsServiceDep,
    event: Annotated[str | None, Query(min_length=1, max_length=100, description="One event name; none = all.")] = None,
    first: FromDay = None,
    last: ToDay = None,
    interval: Interval = Interval.DAY,
    breakdown: Annotated[
        str | None,
        Query(
            pattern=BREAKDOWN_PATTERN,
            description="appVersion, appBuild, os, osVersion, deviceModel, deviceManufacturer, locale, sdkName, "
            "sdkVersion, or properties.<name>. Needs ?event=.",
        ),
    ] = None,
):
    """
    Zero-filled buckets: every hour / day / week / month of the range is
    there, with 0 when nothing happened. At most 31 days for hours, 400 otherwise.
    """
    return await service.events(project_id, event, first, last, interval, breakdown)


@router.get("/active-users", response_model=ActiveUsers, responses=errors(503))
async def active_users(
    project_id: uuid.UUID,
    service: InsightsServiceDep,
    first: FromDay = None,
    last: ToDay = None,
    mode: CountMode = CountMode.EXACT,
):
    """
    exact: people (installs merged on login), from the rollups, a few minutes
    behind; at most 92 days. approx: distinct ids counted live in Redis
    (about 0.8 % error), for the last 32 days; 503 LIVE_COUNTS_UNAVAILABLE
    if Redis is down.
    """
    return await service.active_users(project_id, first, last, mode)


@router.get("/overview", response_model=Overview)
async def overview(project_id: uuid.UUID, service: InsightsServiceDep):
    return await service.overview(project_id)


@router.get("/event-names", response_model=EventNames)
async def event_names(project_id: uuid.UUID, service: InsightsServiceDep):
    return await service.event_names(project_id)
