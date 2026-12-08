"""
Request middleware (carried over from RoamReady): runs around EVERY request.

    request in  -> pick a request id -> call the endpoint -> add X-Request-ID
                   to the response -> log one line: method, path, status, time

The REQUEST ID ties everything about one request together: the log lines
it produced, and the error the app received. When a user reports "saving my
trip failed", the app can show or send the X-Request-ID from the response,
and you can find exactly that request in the logs.

If the client sends its own X-Request-ID, we keep it (letters, digits,
- _ . only; max 64), so the same id appears on both sides.

Phase 8, with tracing on: X-Trace-Id too, the OpenTelemetry trace id. Paste
it into Jaeger to see the request's SQL and Redis calls, each timed. The
request id finds the log lines, the trace id finds the timings.

Android analogy: an OkHttp Interceptor, but on the server side.
"""

import logging
import re
import time
import uuid

from fastapi import Request, Response

from app.core.logging import request_id_var
from app.core.tracing import current_trace_id

REQUEST_ID_HEADER = "X-Request-ID"
TRACE_ID_HEADER = "X-Trace-Id"
VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

logger = logging.getLogger("app.requests")


def choose_request_id(incoming: str | None) -> str:
    if incoming is not None and VALID_REQUEST_ID.match(incoming):
        return incoming
    return uuid.uuid4().hex


async def request_context_middleware(request: Request, call_next) -> Response:
    """Wraps every request: request id in, X-Request-ID out, one log line."""
    request_id = choose_request_id(request.headers.get(REQUEST_ID_HEADER))
    request_id_var.set(request_id)
    started = time.perf_counter()

    try:
        response = await call_next(request)
    except Exception:
        # An unexpected error: the 500 handler (app/core/exceptions.py)
        # logs the traceback and builds the response. Just log the line here.
        log_request(request, 500, started)
        raise

    response.headers[REQUEST_ID_HEADER] = request_id
    # The tracing middleware wraps this one, so its span is the current one here.
    trace_id = current_trace_id()
    if trace_id is not None:
        response.headers[TRACE_ID_HEADER] = trace_id
    add_private_cache_header(request, response)
    log_request(request, response.status_code, started)
    return response


# EVERY answer of this API is private: a person's projects, a project's
# keys and members, and (later) its analytics. Nothing here is public content
# a CDN may share, so the rule is simply "all of /api/v1". The SDK routes
# (/v1) set their own Cache-Control (GET /v1/config: private, max-age).
PRIVATE_PREFIXES = ("/api/v1",)


def add_private_cache_header(request: Request, response: Response) -> None:
    """
    PRIVATE ANSWERS MUST NEVER BE CACHED BY ANYONE ELSE.
    If a proxy cached GET /api/v1/projects, the next person could get Sara's
    projects. `private, no-store` forbids shared caches from keeping it (and
    the client's own HTTP cache too). Set here, once, so a new route can't forget it.
    """
    if request.url.path.startswith(PRIVATE_PREFIXES) and "cache-control" not in response.headers:
        response.headers["Cache-Control"] = "private, no-store"


def log_request(request: Request, status_code: int, started: float) -> None:
    duration_ms = round((time.perf_counter() - started) * 1000, 1)
    # The path only, never the query string: it can contain search text or
    # other personal data. (And never headers: Authorization holds a token or a write key.)
    path = request.url.path
    logger.info(
        "%s %s %s %sms",
        request.method,
        path,
        status_code,
        duration_ms,
        extra={"method": request.method, "path": path, "status": status_code, "duration_ms": duration_ms},
    )
