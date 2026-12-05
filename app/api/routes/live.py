"""
The live view (Phase 5, under /api/v1, any project member).

    GET  /projects/{id}/events/live      events as they arrive (Server-Sent Events)

    curl -N -H "Authorization: Bearer <token>" http://127.0.0.1:8012/api/v1/projects/<id>/events/live

The response never ends: `event: events` as batches arrive, a `: keep-alive`
comment every 15 s, `event: closed` if the server ends it. The stream,
its limits and its sampling: app/services/live_events.py; the hub that
feeds it: app/core/live_hub.py.

Android: OkHttp's okhttp-sse EventSource (it can send the Authorization
header, which a browser's EventSource can't). iOS: URLSession bytes, as
in Evently.
"""

import uuid

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
from redis.exceptions import RedisError

from app.api.deps import CurrentUser, DbSession
from app.api.openapi_errors import errors
from app.core.config import settings
from app.core.exceptions import LiveUnavailableError
from app.core.live_hub import get_live_hub
from app.models import ProjectRole
from app.services.live_events import live_events
from app.services.project_access import ProjectAccess

router = APIRouter(prefix="/projects/{project_id}/events", tags=["Live"])


@router.get(
    "/live",
    response_class=StreamingResponse,
    responses={
        200: {"content": {"text/event-stream": {}}, "description": "A never-ending stream of incoming events"},
        **errors(503),
    },
)
async def live(project_id: uuid.UUID, request: Request, db: DbSession, user: CurrentUser):
    """
    Events of this project as they're ingested: at most 50 a second per
    viewer, the rest counted in `skipped`. Nothing is replayed after a
    reconnect. **503 LIVE_UNAVAILABLE** when Redis is down or this server
    has its maximum number of viewers.
    """
    await ProjectAccess(db, user).require(project_id, ProjectRole.VIEWER)
    # The stream can stay open for hours: give the database connection back
    # to the pool NOW, not when the response ends. (20 connections would
    # otherwise mean 20 viewers, and no API.)
    await db.close()

    hub = get_live_hub()
    if hub.viewer_count >= settings.live_max_viewers:
        raise LiveUnavailableError("Too many live viewers on this server right now. Try again in a minute.")
    try:
        viewer = await hub.subscribe(project_id)
    except (RedisError, OSError):
        raise LiveUnavailableError("The live view is unavailable right now (it needs Redis).")
    return StreamingResponse(
        live_events(hub, viewer, request.is_disconnected),
        media_type="text/event-stream",
        # no-cache: never store a live stream. X-Accel-Buffering: tell an nginx
        # in front not to collect the stream into one big response (Phase 8).
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
