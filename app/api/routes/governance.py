"""
Governance (Phase 6, under /api/v1): what an app may send, and what must never be stored.

    GET  /projects/{id}/tracking-plan                 the plan and its mode (any member)
    PUT  /projects/{id}/tracking-plan                 replace it whole (OWNER)
    GET  /projects/{id}/tracking-plan/violations      what didn't match, per event / kind / property (any member)
    GET  /projects/{id}/pii-rules                     the PII rules (any member)
    PUT  /projects/{id}/pii-rules                     replace them (OWNER)
    GET  /projects/{id}/archives                      retention: what is kept where (any member)
    GET  /projects/{id}/archives/{day}                one day's archive file, .ndjson.gz (OWNER)

The plan and the rules are applied by ingestion (POST /v1/batch); each API
process re-reads them at most every 30 seconds.
"""

import uuid
from typing import Annotated

from fastapi import APIRouter, Query
from fastapi.responses import FileResponse

from app.api.deps import GovernanceServiceDep
from app.api.openapi_errors import errors
from app.schemas.common import IsoDay
from app.schemas.governance import PiiRules, RetentionStatus, TrackingPlan, ViolationReport

router = APIRouter(prefix="/projects/{project_id}", tags=["Governance"])


@router.get("/tracking-plan", response_model=TrackingPlan)
async def read_tracking_plan(project_id: uuid.UUID, service: GovernanceServiceDep):
    """Any member. Events by name. A new project's plan is empty, with mode OFF."""
    return await service.get_plan(project_id)


@router.put("/tracking-plan", response_model=TrackingPlan)
async def replace_tracking_plan(project_id: uuid.UUID, body: TrackingPlan, service: GovernanceServiceDep):
    """
    OWNER. The whole plan: events not listed are no longer planned.

    - **OFF**: not checked.
    - **FLAG**: every event is stored; mismatches are counted (`/violations`).
    - **BLOCK**: unplanned events, wrong types and missing required properties
      are REJECTED (`PLAN_VIOLATION`, final: the SDK drops them); unplanned
      PROPERTIES are removed and the event is stored.

    Start with FLAG, watch the violations for a release, then BLOCK.
    """
    return await service.put_plan(project_id, body)


@router.get("/tracking-plan/violations", response_model=ViolationReport)
async def read_violations(
    project_id: uuid.UUID,
    service: GovernanceServiceDep,
    first: Annotated[IsoDay | None, Query(alias="from", description="First UTC day (default: 6 days before `to`).")] = None,
    last: Annotated[IsoDay | None, Query(alias="to", description="Last UTC day (default: today).")] = None,
):
    """Any member. Summed over the days, most frequent first (≤ 92 days, else **422 INVALID_RANGE**)."""
    return await service.violations(project_id, first, last)


@router.get("/pii-rules", response_model=PiiRules)
async def read_pii_rules(project_id: uuid.UUID, service: GovernanceServiceDep):
    """Any member. A new project starts with: `*email*` and `*phone*` HASH; `*password*`, `*token*`, `*secret*` DROP."""
    return await service.get_pii_rules(project_id)


@router.put("/pii-rules", response_model=PiiRules)
async def replace_pii_rules(project_id: uuid.UUID, body: PiiRules, service: GovernanceServiceDep):
    """
    OWNER. Applied to every property KEY of every new event before it's
    stored: the first matching rule wins. **HASH** keeps the value usable for
    counting and matching (the same value always gives the same `h:…`, keyed
    with this project's secret); **DROP** removes the key.

    Takes effect at once on this server and within 30 seconds on the others.
    Events already stored are not changed (a DELETE data request removes one
    person's).
    """
    return await service.put_pii_rules(project_id, body)


@router.get("/archives", response_model=RetentionStatus)
async def read_retention(project_id: uuid.UUID, service: GovernanceServiceDep):
    """
    Any member. Raw events are kept `retentionDays` (change it with PATCH
    /projects/{id}). Every day older than 32 days is archived to a file; days
    past the retention are then deleted from PostgreSQL (hourly). The charts
    keep showing them: the rollups are never deleted.
    """
    return await service.retention(project_id)


@router.get(
    "/archives/{day}",
    response_class=FileResponse,
    responses={200: {"content": {"application/gzip": {}}, "description": "Gzipped NDJSON, one event per line."}, **errors(404)},
)
async def download_archive(project_id: uuid.UUID, day: IsoDay, service: GovernanceServiceDep):
    """
    OWNER. One UTC day's events of this project, as written when the day
    closed (minus people removed by DELETE data requests since). Check the
    download against `sha256` from the list.
    """
    path, archive = await service.archive_file(project_id, day)
    return FileResponse(
        path,
        media_type="application/gzip",
        filename=f"tracklite-{project_id}-{day:%Y%m%d}.ndjson.gz",
        headers={"X-Archive-SHA256": archive.sha256},
    )
