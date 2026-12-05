"""
Reading a request body SAFELY: a size limit and gzip (Phase 2, POST /v1/batch).

    SDK:    JSON (~40 KB for 100 events) -> gzip (~5 KB) -> Content-Encoding: gzip
    here:   read at most 512 KB -> gunzip, stopping at 512 KB -> the JSON FastAPI parses

Android analogy: OkHttp's GzipRequestInterceptor on the phone; this is
the other end of it.

WHY THE LIMITS MATTER
---------------------
FastAPI reads a whole body into memory before parsing it, with no size
limit of its own. A 2 GB POST would be 2 GB of RAM. And gzip makes it
worse: a "ZIP BOMB" of 1 MB can expand to 1 GB of zeros. So:

  1. Content-Length over the limit -> 413 at once, without reading anything.
  2. Read in chunks, counting; over the limit -> 413 (Content-Length can be
     missing, or lie).
  3. Gunzip with zlib's `max_length`: it produces at most limit + 1 bytes
     and stops. More than the limit -> 413. A bomb never gets expanded.

In production nginx limits the raw size too (client_max_body_size, Phase 8);
this is the check that knows about gzip.

HOW IT PLUGS INTO FASTAPI
-------------------------
`LimitedBodyRoute` is a custom route class (FastAPI's documented way to
change how a route reads its request). Its handler reads the body FIRST,
with the rules above, and stores the result where Starlette caches the body
(`request._body`). Then FastAPI's own handler runs as usual: it parses that
JSON and validates it with the Pydantic model, never knowing it was gzipped.

Why not override Request.body() (FastAPI's GzipRequest example)? FastAPI
calls body() inside a try/except that turns ANY error into a plain 400. Our
413 / 415 would arrive as "There was an error parsing the body". Reading
it here, before FastAPI's handler, keeps our error codes.
"""

import zlib
from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import Request, Response
from fastapi.routing import APIRoute

from app.core.config import settings
from app.core.exceptions import InvalidGzipError, PayloadTooLargeError, UnsupportedEncodingError

# zlib's wbits for the gzip format (a header + deflate + a CRC trailer).
GZIP_WBITS = 16 + zlib.MAX_WBITS


def _too_large(limit: int) -> PayloadTooLargeError:
    return PayloadTooLargeError(f"The body is larger than {limit // 1024} KB. Send fewer events per request.")


async def read_limited_body(request: Request, limit: int) -> bytes:
    """The request body, gunzipped if needed, at most `limit` bytes; raises 413 / 415 / 400 otherwise."""
    # 1. A body that SAYS it's too big isn't read at all.
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise _too_large(limit)

    # 2. Read the raw bytes, counting.
    chunks: list[bytes] = []
    received = 0
    async for chunk in request.stream():
        received += len(chunk)
        if received > limit:
            raise _too_large(limit)
        chunks.append(chunk)
    raw = b"".join(chunks)

    # 3. Undo the compression, if any.
    encoding = request.headers.get("content-encoding", "identity").strip().lower()
    if encoding in ("", "identity"):
        return raw
    if encoding != "gzip":
        raise UnsupportedEncodingError(f"Content-Encoding {encoding!r} is not supported. Use gzip, or none.")

    decompressor = zlib.decompressobj(GZIP_WBITS)
    try:
        # max_length: produce at most limit + 1 bytes, however many the input
        # would expand to. One byte more than the limit is enough to know.
        body = decompressor.decompress(raw, limit + 1)
    except zlib.error as error:
        raise InvalidGzipError("Content-Encoding is gzip, but the body isn't valid gzip.") from error
    if len(body) > limit:
        raise _too_large(limit)
    # eof is False when the gzip stream was cut short (a truncated upload).
    # unused_data: bytes after the end of the gzip stream.
    if not decompressor.eof or decompressor.unused_data:
        raise InvalidGzipError("The gzip body is incomplete or has trailing data.")
    return body


class LimitedBodyRoute(APIRoute):
    """A route whose body is size-limited and may be gzipped. Use: APIRouter(route_class=LimitedBodyRoute)."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        original_handler = super().get_route_handler()

        async def handler(request: Request) -> Response:
            body = await read_limited_body(request, settings.max_batch_bytes)
            # Starlette's own cache: request.body() and request.json() now
            # return THIS (the gunzipped bytes) instead of reading the stream.
            request._body = body
            return await original_handler(request)

        return handler
