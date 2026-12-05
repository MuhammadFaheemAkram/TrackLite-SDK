"""
Reading the body of POST /v1/batch: gzip, size limits, the event limit
(app/core/request_body.py and the route).
"""

import gzip
import json

from sqlalchemy import func, select

from app.core.config import settings
from app.models import Event
from tests.batches import make_batch, make_event
from tests.conftest import SDK, TestSessionLocal, create_project, sdk_client

JSON = {"Content-Type": "application/json"}
GZIP = {"Content-Type": "application/json", "Content-Encoding": "gzip"}


async def post_raw(key: str, content: bytes, headers: dict):
    async with sdk_client(key) as sdk:
        return await sdk.post(f"{SDK}/batch", content=content, headers=headers)


async def test_a_gzipped_batch_is_read_like_a_plain_one(user_client):
    _, key = await create_project(user_client)
    body = json.dumps(make_batch([make_event() for _ in range(20)])).encode()
    compressed = gzip.compress(body)
    assert len(compressed) < len(body) / 3  # JSON of events compresses well

    response = await post_raw(key, compressed, GZIP)

    assert response.status_code == 200, response.text
    assert response.json()["accepted"] == 20


async def test_identity_and_upper_case_gzip_are_understood(user_client):
    _, key = await create_project(user_client)
    plain = json.dumps(make_batch([make_event()])).encode()
    assert (await post_raw(key, plain, {**JSON, "Content-Encoding": "identity"})).status_code == 200
    gzipped = gzip.compress(json.dumps(make_batch([make_event()])).encode())
    assert (await post_raw(key, gzipped, {**JSON, "Content-Encoding": "GZIP"})).status_code == 200


async def test_other_encodings_are_415(user_client):
    _, key = await create_project(user_client)
    response = await post_raw(key, b"...", {**JSON, "Content-Encoding": "br"})
    assert response.status_code == 415
    assert response.json()["code"] == "UNSUPPORTED_ENCODING"


async def test_broken_gzip_is_400(user_client):
    _, key = await create_project(user_client)
    good = gzip.compress(json.dumps(make_batch([make_event()])).encode())
    for content in (b"this is not gzip", good[:-8], good + b"trailing junk"):
        response = await post_raw(key, content, GZIP)
        assert response.status_code == 400, content[:20]
        assert response.json()["code"] == "INVALID_GZIP"


async def test_a_body_over_the_limit_is_413(user_client):
    _, key = await create_project(user_client)
    too_big = b" " * (settings.max_batch_bytes + 1)
    response = await post_raw(key, too_big, JSON)
    assert response.status_code == 413
    assert response.json()["code"] == "PAYLOAD_TOO_LARGE"


async def test_a_zip_bomb_is_refused_without_being_expanded(user_client):
    """50 MB of spaces gzip to ~50 KB. zlib's max_length stops at the limit + 1 byte."""
    _, key = await create_project(user_client)
    bomb = gzip.compress(b"[" + b" " * 50_000_000 + b"]")
    assert len(bomb) < settings.max_batch_bytes  # small enough to get past the raw-size check

    response = await post_raw(key, bomb, GZIP)

    assert response.status_code == 413
    assert response.json()["code"] == "PAYLOAD_TOO_LARGE"


async def test_more_than_100_events_is_413_too_many_events(user_client):
    _, key = await create_project(user_client)
    body = make_batch([make_event() for _ in range(101)])
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=body)
    assert response.status_code == 413
    assert response.json()["code"] == "TOO_MANY_EVENTS"
    async with TestSessionLocal() as session:
        assert await session.scalar(select(func.count()).select_from(Event)) == 0


async def test_exactly_100_events_are_fine(user_client):
    _, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch([make_event() for _ in range(100)]))
    assert response.json()["accepted"] == 100


async def test_a_body_that_is_not_json_is_refused(user_client):
    _, key = await create_project(user_client)
    for content in (b"{not json", gzip.compress(b"{not json")):
        headers = GZIP if content.startswith(b"\x1f\x8b") else JSON
        response = await post_raw(key, content, headers)
        assert response.status_code == 422
        assert response.json()["code"] == "VALIDATION_ERROR"


async def test_other_routes_are_not_affected_by_the_body_reader(user_client):
    """GET /v1/config uses the normal route class."""
    _, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        assert (await sdk.get(f"{SDK}/config")).status_code == 200
