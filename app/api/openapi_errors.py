"""
DOCUMENTING THE ERRORS in /openapi.json (from DevJourney's Phase 8, via RoamReady).

    @router.post("/projects/{id}/keys", responses=errors(409))
    api_router.include_router(projects.router, responses=errors(400, 401, 403, 404, 422))

FastAPI documents only the success and, for endpoints with parameters, a
422 in ITS default shape. Schemathesis (scripts/fuzz_api.py) found 45
status codes the API returns but didn't declare (404 for an unknown id, 401
without a token, ...), and 38 error bodies that didn't match
the documented 422. The schema is a contract the apps' generated code
trusts, so every error a route can return is listed here, with the real body.

Router-level sets go in app/api/router.py and app/api/sdk_router.py (what every route of a group can
return); route-level ones next to the route (what only it returns).
"""

from typing import Any

from app.schemas.errors import ErrorResponse

DESCRIPTIONS = {
    400: "The body isn't readable (not valid JSON, not UTF-8, or broken gzip: `INVALID_GZIP`).",
    401: "Missing, invalid or expired access token, or the account is disabled (`UNAUTHORIZED`).",
    403: "Not allowed: your role in this project (`FORBIDDEN`).",
    404: "No such item, or not in a project you belong to (`NOT_FOUND`).",
    409: "Conflicts with the current state (`CONFLICT`, `EMAIL_TAKEN`, `KEY_LIMIT`, ...).",
    410: "Existed, but is gone: an expired link or file (`GONE`).",
    412: "If-Match doesn't match: someone changed it since you loaded it (`PRECONDITION_FAILED`).",
    413: "Too big: the body is over the size limit (`PAYLOAD_TOO_LARGE`) or has too many events (`TOO_MANY_EVENTS`). Send fewer events per request.",
    415: "Content-Encoding other than gzip (`UNSUPPORTED_ENCODING`).",
    422: "Invalid input (`VALIDATION_ERROR`, with `errors`) or a rule refused it (`BUSINESS_RULE` and specific codes).",
    428: "If-Match is required for this change (`PRECONDITION_REQUIRED`).",
    429: "Too many requests: wait `Retry-After` seconds (`RATE_LIMITED`).",
    503: "A dependency is down: the live (approximate) counts need Redis (`LIVE_COUNTS_UNAVAILABLE`). Use mode=exact. The live stream needs it too (`LIVE_UNAVAILABLE`).",
}


def errors(*status_codes: int) -> dict[int | str, dict[str, Any]]:
    """`responses=` for FastAPI: each code with the ErrorResponse model and what it means."""
    documented: dict[int | str, dict[str, Any]] = {}
    for status_code in status_codes:
        documented[status_code] = {"model": ErrorResponse, "description": DESCRIPTIONS[status_code]}
    return documented
