"""
Data requests (Phase 6, under /api/v1): a person's right to see and to erase their data.

    POST /projects/{id}/data-requests                 file an EXPORT or a DELETE (OWNER)
    GET  /projects/{id}/data-requests                 the newest 100 (OWNER)
    GET  /projects/{id}/data-requests/{rid}           one, to follow its status (OWNER)
    GET  /projects/{id}/data-requests/{rid}/file      an EXPORT's file, .ndjson.gz, for 7 days (OWNER)

The worker carries them out within a minute or two
(app/services/data_request_service.py).
"""

import uuid

from fastapi import APIRouter, status
from fastapi.responses import FileResponse

from app.api.deps import DataRequestServiceDep
from app.api.openapi_errors import errors
from app.schemas.governance import DataRequestCreate, DataRequestResponse

router = APIRouter(prefix="/projects/{project_id}/data-requests", tags=["Data requests"])


@router.post("", response_model=DataRequestResponse, status_code=status.HTTP_202_ACCEPTED, responses=errors(409))
async def file_data_request(project_id: uuid.UUID, body: DataRequestCreate, service: DataRequestServiceDep):
    """
    OWNER. Name the person as the app knows them: `userId` (after setUserId)
    or `anonymousId` (an install). The request covers the WHOLE person: every
    install and every anonymous history merged into them.

    - **EXPORT**: one gzipped NDJSON file (person, installs, sessions, events,
      archived events included), downloadable for 7 days.
    - **DELETE**: their events, sessions, people rows and daily rollup rows
      are deleted, and they're removed from the day archives. Counts without
      a person (events per hour) stay. When done, the identifiers are cleared
      from the request; `subjectHash` stays as the record.

    **202**: accepted, status PENDING; follow it with GET. **409
    TOO_MANY_OPEN_REQUESTS**: 20 are waiting already.
    """
    return await service.create(project_id, body)


@router.get("", response_model=list[DataRequestResponse])
async def list_data_requests(project_id: uuid.UUID, service: DataRequestServiceDep):
    """OWNER. Newest first, at most 100."""
    return await service.list(project_id)


@router.get("/{request_id}", response_model=DataRequestResponse)
async def read_data_request(project_id: uuid.UUID, request_id: uuid.UUID, service: DataRequestServiceDep):
    """OWNER. PENDING -> RUNNING -> DONE (or FAILED after 3 attempts, with `error`)."""
    return await service.get(project_id, request_id)


@router.get(
    "/{request_id}/file",
    response_class=FileResponse,
    responses={200: {"content": {"application/gzip": {}}, "description": "Gzipped NDJSON, one object per line."}, **errors(409, 410)},
)
async def download_export(project_id: uuid.UUID, request_id: uuid.UUID, service: DataRequestServiceDep):
    """
    OWNER. The EXPORT's file. **409 NOT_READY**: not DONE yet (or FAILED).
    **410 GONE**: expired (7 days); file a new request.

    Lines: `{"type": "request"}` first, then `person`, `install`, `session`,
    and `event` lines (`"archived": true` for events read from the day archives).
    """
    path, request = await service.export_file(project_id, request_id)
    return FileResponse(
        path,
        media_type="application/gzip",
        filename=f"tracklite-export-{request.id}.ndjson.gz",
        headers={"X-Export-SHA256": request.file_sha256 or ""},
    )
