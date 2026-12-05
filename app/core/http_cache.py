"""
HTTP CACHING helpers: ETag, If-None-Match and 304 (from DevJourney / RoamReady).

Used by GET /v1/config (Phase 1). Later phases use them for the insights
answers too.

    1st request    GET /v1/config
                   200 + the config, ETag: "cfg-3f9a1c0e5b7d2a4e"

    next app start GET /v1/config
                   If-None-Match: "cfg-3f9a1c0e5b7d2a4e"
                   304 Not Modified, NO body        <- "your copy is current"

THIS ETAG IS A HASH OF THE BODY (RoamReady's catalog used a VERSION number
instead). Either works. A version avoids building the answer just to compare
it; a hash needs no version column and can never "forget to bump". The SDK
config is a few hundred bytes made from constants (later: one row), so
building it is free, and the hash is the simpler choice.

STRONG vs WEAK: for If-None-Match, HTTP compares WEAKLY (RFC 9110 13.1.2):
W/"x" matches "x", so a proxy that weakened our tag still gets 304s.
"""

import hashlib
import json

from fastapi import Request, Response


def content_etag(prefix: str, body: dict) -> str:
    """
    A strong ETag from the JSON itself: sort_keys + no spaces make the SAME
    content always produce the SAME bytes (canonical JSON), whatever the dict
    order was. 16 hex characters (64 bits) is plenty to tell versions apart.
    """
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f'"{prefix}-{digest}"'


def _opaque(tag: str) -> str:
    """W/"abc" -> "abc" (weak comparison ignores the W/ prefix)."""
    tag = tag.strip()
    if tag.startswith("W/"):
        return tag[2:]
    return tag


def if_none_match_matches(request: Request, etag: str) -> bool:
    """
    True when the client already has this version. The header may list
    several tags ("a", "b") or be "*" (= "any version you have").
    """
    header = request.headers.get("if-none-match")
    if header is None:
        return False
    if header.strip() == "*":
        return True
    for candidate in header.split(","):
        if _opaque(candidate) == etag:
            return True
    return False


def not_modified(headers: dict[str, str]) -> Response:
    """304: no body, but the same validators (RFC 9110 15.4.5)."""
    return Response(status_code=304, headers=headers)
