"""
CONTRACT TESTS: the exact JSON the Android and iOS SDKs will send
(tests/fixtures/contract/), as fixed files, not built by test helpers.

If a server change breaks one of these, it breaks every app already in
the store, which can't be updated by us. docs/SDK_CONTRACT.md describes
the same contract for the SDK side; Android 7A and iOS 7A copy these files
into their own tests, so both ends are checked against the same bytes.
"""

import gzip
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select

from app.models import Event, EventContext
from app.schemas import BatchResponse
from tests.conftest import SDK, create_project, sdk_client

FIXTURES = Path(__file__).parent / "fixtures" / "contract"


def load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


@pytest.mark.parametrize("fixture", ["batch_android.json", "batch_ios.json"])
async def test_each_sdk_batch_is_fully_accepted(fixture, user_client, db):
    _, key = await create_project(user_client)
    batch = load(fixture)
    body = gzip.compress(json.dumps(batch).encode())

    async with sdk_client(key) as sdk:
        response = await sdk.post(
            f"{SDK}/batch", content=body, headers={"Content-Type": "application/json", "Content-Encoding": "gzip"}
        )

    assert response.status_code == 200, response.text
    answer = response.json()
    assert set(answer) == {"accepted", "duplicates", "rejected", "results"}
    assert answer["accepted"] == len(batch["events"])
    # Each result echoes the id EXACTLY as sent (iOS: uppercase), in order.
    assert [result["id"] for result in answer["results"]] == [event["id"] for event in batch["events"]]
    assert all(set(result) == {"id", "status"} for result in answer["results"])

    # Stored lowercase, with the tiny skew corrected (sent 12:00:29.x, received 12:00:30).
    stored = {event.id: event for event in (await db.scalars(select(Event))).all()}
    for sent in batch["events"]:
        row = stored[uuid.UUID(sent["id"])]
        client_ts = datetime.fromisoformat(sent["timestamp"]).astimezone(UTC)
        assert row.client_ts == client_ts
        assert 0 < (row.ts - client_ts).total_seconds() < 1
        assert row.properties == sent["properties"]
    context = (await db.scalars(select(EventContext))).one()
    assert (context.sdk_name, context.os) == (batch["context"]["sdkName"], batch["context"]["os"])


@pytest.mark.parametrize("fixture", ["batch_android.json", "batch_ios.json"])
async def test_a_retry_of_each_sdk_batch_is_all_duplicates(fixture, user_client):
    _, key = await create_project(user_client)
    batch = load(fixture)
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=batch)
        retry = await sdk.post(f"{SDK}/batch", json=batch)
    assert [result["status"] for result in retry.json()["results"]] == ["DUPLICATE"] * len(batch["events"])


def test_the_documented_response_example_matches_the_model():
    example = load("batch_response_example.json")
    parsed = BatchResponse.model_validate(example)
    assert parsed.model_dump(mode="json", by_alias=True, exclude_none=True) == example
