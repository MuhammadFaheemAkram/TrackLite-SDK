"""
The SDK API (under /v1, NOT /api/v1): what apps with the TrackLite SDK call.

    GET  /v1/config     the SDK's server-side settings (ETag / 304)   Phase 1
    POST /v1/batch      send events                                   Phase 2

Authenticated by the project's WRITE KEY (Authorization: Bearer tl_live_…),
never by a person's login (app/api/deps.py, get_write_key).

CACHING THE CONFIG
An SDK asks for its config at every app start. Almost always nothing has
changed, so:
    ETag            a hash of the JSON (app/core/http_cache.py)
    If-None-Match   the SDK sends the ETag it stored; same config -> 304, no body
    Cache-Control   private, max-age=300: the SDK may reuse its copy for 5 minutes
                    without asking at all. "private": the answer depends on the
                    key, so a shared proxy must not hand it to another app.
"""

from fastapi import APIRouter, Request, Response

from app.api.deps import WriteKeyAuth
from app.api.openapi_errors import errors
from app.core.config import settings
from app.core.http_cache import content_etag, if_none_match_matches, not_modified
from app.domain.sdk_config import default_sdk_config
from app.schemas import SdkConfigResponse

router = APIRouter(tags=["SDK"])


@router.get(
    "/config",
    response_model=SdkConfigResponse,
    responses={**errors(401), 304: {"description": "Not Modified: the If-None-Match ETag is still current. No body."}},
)
async def read_sdk_config(request: Request, response: Response, write_key: WriteKeyAuth):
    """
    The settings this project's SDKs should use. Send the stored ETag as
    **If-None-Match**: **304** (no body) when nothing changed.

    **401** `INVALID_WRITE_KEY`: missing, unknown or revoked key. The SDK
    should stop and log it for the developer, not retry.
    """
    # Phase 7: load write_key.project_id's own settings here.
    config = default_sdk_config()
    body = config.model_dump(mode="json", by_alias=True)
    etag = content_etag("cfg", body)
    headers = {
        "ETag": etag,
        "Cache-Control": f"private, max-age={settings.sdk_config_max_age_seconds}",
    }
    if if_none_match_matches(request, etag):
        return not_modified(headers)
    response.headers.update(headers)
    return config
