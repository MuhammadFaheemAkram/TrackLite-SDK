"""
The SDK API (under /v1, NOT /api/v1): what apps with the TrackLite SDK call.

    GET  /v1/config     the SDK's server-side settings (ETag / 304)   Phase 1
    POST /v1/batch      send events (gzip, per-event results)         Phase 2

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

Phase 7: the answer is the project's own config (app/domain/sdk_config.py),
read through each API process's 30-second policy cache
(app/core/ingest_policy.py): most app starts cost no query. A change
reaches the SDKs within 30 s + max-age (5 minutes) + the app's next check;
the kill switch and blocked events are ALSO enforced by POST /v1/batch,
within 30 s, for every SDK version.
"""

from fastapi import APIRouter, Request, Response

from app.api.deps import DbSession, IngestServiceDep, WriteKeyAuth
from app.api.openapi_errors import errors
from app.core.config import settings
from app.core.exceptions import RateLimitedError, TooManyEventsError
from app.core.http_cache import content_etag, if_none_match_matches, not_modified
from app.core.request_body import LimitedBodyRoute
from app.core.token_bucket import take_tokens
from app.core.tracing import add_span_attributes
from app.core.ingest_policy import get_ingest_policy
from app.schemas import BatchRequest, BatchResponse, SdkConfigResponse

router = APIRouter(tags=["SDK"])

# POST /v1/batch reads its body through LimitedBodyRoute: a size limit,
# and gzip (app/core/request_body.py).
batch_router = APIRouter(tags=["SDK"], route_class=LimitedBodyRoute)


@router.get(
    "/config",
    response_model=SdkConfigResponse,
    responses={**errors(401), 304: {"description": "Not Modified: the If-None-Match ETag is still current. No body."}},
)
async def read_sdk_config(request: Request, response: Response, write_key: WriteKeyAuth, db: DbSession):
    """
    The settings this project's SDKs should use. Send the stored ETag as
    **If-None-Match**: **304** (no body) when nothing changed.

    **401** `INVALID_WRITE_KEY`: missing, unknown or revoked key. The SDK
    should stop and log it for the developer, not retry.
    """
    policy = await get_ingest_policy(db, write_key.project_id)
    config = SdkConfigResponse.of(policy.sdk)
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


@batch_router.post(
    "/batch",
    response_model=BatchResponse,
    # Results of accepted events carry no code / message: leave them out
    # (100 results x 2 nulls is noise on a phone's data plan).
    response_model_exclude_none=True,
    responses={
        **errors(400, 401, 413, 415, 422, 429),
        503: {"description": "Overloaded (`SERVER_BUSY`): wait `Retry-After` seconds, then send the same batch again."},
    },
)
async def send_batch(batch: BatchRequest, write_key: WriteKeyAuth, service: IngestServiceDep):
    """
    Send up to **100 events** (gzip with `Content-Encoding: gzip` is welcome).

    **200** always means "the batch was handled": look at each `results[i]`
    (the answer for `events[i]`):
    - `ACCEPTED`: stored.
    - `DUPLICATE`: already stored by an earlier attempt. Treat it as sent.
    - `REJECTED` + `code`: refused for good (`INVALID_NAME`, `TOO_OLD`, ...).
      Drop it; sending it again gives the same answer.

    Errors for the WHOLE request:
    - **401** `INVALID_WRITE_KEY`: stop sending, tell the developer.
    - **413** `PAYLOAD_TOO_LARGE` / `TOO_MANY_EVENTS`: send fewer events per request.
    - **422** `VALIDATION_ERROR`: the envelope (sentAt, context) is wrong: an SDK bug.
    - **429** `RATE_LIMITED`, **503** `SERVER_BUSY`: wait `Retry-After` seconds, retry the same batch.
    """
    # Checked here, not with Field(max_length=100): Pydantic would answer 422
    # VALIDATION_ERROR, which the SDK must treat as "don't retry this batch".
    # 413 says "too big: split it", and the events are kept.
    if len(batch.events) > settings.max_events_per_batch:
        raise TooManyEventsError(
            f"At most {settings.max_events_per_batch} events per request (this one had {len(batch.events)}). Split the batch."
        )

    # The token bucket of this write key: one token per event (app/core/token_bucket.py).
    if settings.ingest_rate_limit_enabled:
        decision = await take_tokens(
            bucket=str(write_key.key_id),
            cost=len(batch.events),
            rate=settings.ingest_events_per_second,
            burst=settings.ingest_burst_events,
        )
        if not decision.allowed:
            raise RateLimitedError("Too many events for this write key. Retry later.", decision.retry_after_seconds)

    answer = await service.ingest(write_key.project_id, batch, write_key.time_zone)
    # Phase 8: the batch's numbers on its trace (a no-op when not traced).
    add_span_attributes(
        {
            "tracklite.project_id": str(write_key.project_id),
            "tracklite.sdk": f"{batch.context.sdk_name}/{batch.context.sdk_version}",
            "tracklite.batch.events": len(batch.events),
            "tracklite.batch.accepted": answer.accepted,
            "tracklite.batch.duplicates": answer.duplicates,
            "tracklite.batch.rejected": answer.rejected,
        }
    )
    return answer
