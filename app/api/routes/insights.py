"""
Insights: the dashboard's charts (Phase 4, under /api/v1, any project member).

    GET  /projects/{id}/insights/events          events (and unique people) over time; ?breakdown=
    GET  /projects/{id}/insights/active-users    DAU / WAU / MAU per day; ?mode=exact|approx
    GET  /projects/{id}/insights/overview        today against yesterday, live people, top events
    GET  /projects/{id}/insights/event-names     the event picker: last 30 days, most frequent first
    POST /projects/{id}/insights/funnel          Phase 5: step 1 -> 2 -> 3 in order, within a window
    POST /projects/{id}/insights/retention       Phase 5: cohorts and how many came back

Ranges are whole days in the project's time zone (?from=2026-11-06&to=2026-12-05,
both included); app/schemas/insights.py explains buckets and freshness.

Android analogy: the queries behind Firebase Analytics' dashboard cards,
as an API the sample apps' Server tab (7B) draws.
"""

import uuid
from typing import Annotated

from fastapi import APIRouter, Query

from app.api.deps import FunnelServiceDep, InsightsServiceDep, RetentionServiceDep
from app.api.openapi_errors import errors
from app.schemas.common import IsoDay
from app.schemas.funnels import FunnelRequest, FunnelResponse, RetentionRequest, RetentionResponse
from app.schemas.insights import ActiveUsers, CountMode, EventInsights, EventNames, Interval, Overview
from app.services.insights_service import BREAKDOWN_PATTERN

router = APIRouter(prefix="/projects/{project_id}/insights", tags=["Insights"])

# `from` is a Python keyword, hence the alias.
FromDay = Annotated[IsoDay | None, Query(alias="from", description="First local day (default: depends on the interval).")]
ToDay = Annotated[IsoDay | None, Query(alias="to", description="Last local day, included (default: today).")]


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


@router.post("/funnel", response_model=FunnelResponse)
async def funnel(project_id: uuid.UUID, request: FunnelRequest, service: FunnelServiceDep):
    """
    Phase 5. People who entered with step 1 between `from` and `to` (local
    days, at most 31: raw events are kept 31 days), and how many then did
    each next step IN ORDER within `windowMinutes` of step 1. A person who
    tried several times counts once, by their furthest attempt.
    """
    return await service.run(project_id, request)


@router.post("/retention", response_model=RetentionResponse)
async def retention(project_id: uuid.UUID, request: RetentionRequest, service: RetentionServiceDep):
    """
    Phase 5. Cohorts by each person's first day (or first `startEvent`),
    and how many came back (`returnEvent`, or anything) in each later
    day / week, counted from their own start.
    """
    return await service.run(project_id, request)
