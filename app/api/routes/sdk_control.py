"""
The SDK control plane for the dashboard (Phase 7, under /api/v1).

    GET  /projects/{id}/sdk-config            the current remote config (any member)
    PUT  /projects/{id}/sdk-config            save a new version (OWNER)
    GET  /projects/{id}/sdk-config/history    every saved version, newest first (any member)
    GET  /projects/{id}/ingestion-health      accepted / duplicate / rejected, per SDK
                                              version, freshness, volume alerts (any member)

The SDKs read the config from GET /v1/config (app/api/routes/sdk.py). Key
rotation lives with the keys: POST /projects/{id}/keys/{keyId}/rotate.
"""

import uuid
from typing import Annotated

from fastapi import APIRouter, Query

from app.api.deps import IngestionHealthServiceDep, SdkConfigServiceDep
from app.schemas.ingestion_health import MAX_HEALTH_HOURS, IngestionHealth
from app.schemas.sdk import SdkConfigUpdate, SdkConfigVersionResponse

router = APIRouter(prefix="/projects/{project_id}", tags=["SDK control"])


@router.get("/sdk-config", response_model=SdkConfigVersionResponse)
async def read_sdk_config(project_id: uuid.UUID, service: SdkConfigServiceDep):
    """Any member. A project that never saved one gets the defaults, `version` 0."""
    return await service.get(project_id)


@router.put("/sdk-config", response_model=SdkConfigVersionResponse)
async def replace_sdk_config(project_id: uuid.UUID, body: SdkConfigUpdate, service: SdkConfigServiceDep):
    """
    OWNER. The WHOLE config (every field), saved as the next `version`;
    the same settings again make no new version.

    - **enabled: false** is the kill switch: SDKs stop collecting and drop
      their queue; the server refuses every event (`SDK_DISABLED`).
    - **blockedEvents**: SDKs drop these names; the server refuses them
      (`EVENT_BLOCKED`), for old app versions too.
    - **samplingRate**: the share of INSTALLS that send (decided on the
      phone, per install). Raising it keeps the installs already in.

    The server applies the change within 30 seconds. SDKs see it at their
    next check (at most 5 minutes after their last one, `Cache-Control`).
    """
    return await service.put(project_id, body)


@router.get("/sdk-config/history", response_model=list[SdkConfigVersionResponse])
async def read_sdk_config_history(project_id: uuid.UUID, service: SdkConfigServiceDep):
    """Any member. The last 50 saved versions, newest first: who changed what, when."""
    return await service.history(project_id)


@router.get("/ingestion-health", response_model=IngestionHealth, response_model_by_alias=True)
async def read_ingestion_health(
    project_id: uuid.UUID,
    service: IngestionHealthServiceDep,
    hours: Annotated[int, Query(ge=1, le=MAX_HEALTH_HOURS, description="The window: the last N hours (default 24, at most 168).")] = 24,
):
    """
    Any member. Is the data arriving? Accepted / duplicate / rejected (by
    reason) in total, per SDK version and per hour; how late events arrive;
    the volume alerts of the last 7 days.

    The counts trail real time by about 3 minutes (they're copied once a
    minute); `freshness.lastEventReceivedAt` is live.
    """
    return await service.health(project_id, hours)
