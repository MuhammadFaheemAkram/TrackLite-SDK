"""
The token bucket per write key (app/core/token_bucket.py) and the
per-minute ingest counters (app/services/ingest_stats.py).
"""

import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from app.core.config import settings
from app.core.redis_client import get_redis
from app.models import Event, IngestStats
from app.services.ingest_stats import PENDING_KEYS, counter_key, flush_settled_minutes
from tests.batches import FROZEN_NOW, make_batch, make_event
from tests.conftest import SDK, TestSessionLocal, create_project, sdk_client

TWELVE = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)
# The SDK fields every counter hash holds (tests/batches.py's DEFAULT_CONTEXT).
SDK_FIELDS = {"sdk_name": "tracklite-android", "sdk_version": "1.0.0"}


def minute_key(project: dict, minute: datetime = TWELVE) -> str:
    """The Redis counter key of the default SDK (Phase 7: one hash per project, minute and SDK)."""
    return counter_key(project["id"], minute, "tracklite-android", "1.0.0")


async def send(key: str, count: int, **event_fields):
    async with sdk_client(key) as sdk:
        return await sdk.post(f"{SDK}/batch", json=make_batch([make_event(**event_fields) for _ in range(count)]))


def small_bucket(monkeypatch, rate: float = 10, burst: int = 50) -> None:
    monkeypatch.setattr(settings, "ingest_events_per_second", rate)
    monkeypatch.setattr(settings, "ingest_burst_events", burst)


# --- The token bucket -------------------------------------------------------------


async def test_the_bucket_allows_a_burst_then_says_when_to_retry(user_client, monkeypatch, frozen_clock):
    small_bucket(monkeypatch, rate=10, burst=50)
    _, key = await create_project(user_client)

    assert (await send(key, 40)).status_code == 200  # 50 -> 10 tokens left

    refused = await send(key, 30)  # needs 30, has 10: 20 more at 10/s = 2 s
    assert refused.status_code == 429
    assert refused.json()["code"] == "RATE_LIMITED"
    assert refused.headers["Retry-After"] == "2"

    frozen_clock.set("2026-12-05T12:00:31Z")  # 1 s later: 20 tokens, still short
    assert (await send(key, 30)).status_code == 429
    frozen_clock.set("2026-12-05T12:00:32Z")  # 2 s later: 30 tokens
    assert (await send(key, 30)).status_code == 200


async def test_a_refused_batch_stores_and_counts_nothing(user_client, monkeypatch, db):
    small_bucket(monkeypatch, rate=1, burst=5)
    project, key = await create_project(user_client)
    assert (await send(key, 5)).status_code == 200
    assert (await send(key, 3)).status_code == 429
    assert await db.scalar(select(func.count()).select_from(Event)) == 5
    assert await get_redis().hgetall(minute_key(project)) == {**SDK_FIELDS, "accepted": "5", "late:1m": "5"}


async def test_events_count_not_requests(user_client, monkeypatch):
    small_bucket(monkeypatch, rate=1, burst=100)
    _, key = await create_project(user_client)
    assert (await send(key, 100)).status_code == 200
    assert (await send(key, 1)).status_code == 429  # one request, but the bucket is empty


async def test_each_write_key_has_its_own_bucket(user_client, other_client, monkeypatch):
    small_bucket(monkeypatch, rate=1, burst=10)
    _, first_key = await create_project(user_client, "One")
    _, second_key = await create_project(other_client, "Two")
    assert (await send(first_key, 10)).status_code == 200
    assert (await send(first_key, 1)).status_code == 429
    assert (await send(second_key, 10)).status_code == 200


async def test_a_full_bucket_never_needs_more_than_it_holds(user_client, monkeypatch):
    # A batch bigger than the whole bucket would otherwise wait forever.
    small_bucket(monkeypatch, rate=1, burst=5)
    _, key = await create_project(user_client)
    assert (await send(key, 20)).status_code == 200


async def test_the_limit_can_be_turned_off(user_client, monkeypatch):
    small_bucket(monkeypatch, rate=1, burst=1)
    monkeypatch.setattr(settings, "ingest_rate_limit_enabled", False)
    _, key = await create_project(user_client)
    assert (await send(key, 50)).status_code == 200
    assert (await send(key, 50)).status_code == 200


async def test_without_redis_events_are_still_accepted(user_client, redis_down, monkeypatch, caplog):
    """FAIL OPEN: no rate limit and no counters, but every event is stored."""
    small_bucket(monkeypatch, rate=1, burst=1)
    _, key = await create_project(user_client)

    with caplog.at_level(logging.WARNING, logger="app"):
        first = await send(key, 10)
        second = await send(key, 10)

    assert (first.json()["accepted"], second.json()["accepted"]) == (10, 10)
    messages = [record.getMessage() for record in caplog.records]
    assert any("Rate limiter unavailable" in message for message in messages)
    assert any("stats miss it" in message for message in messages)


# --- The ingest counters -------------------------------------------------------------


async def test_each_batch_is_counted_in_redis_for_its_minute(user_client):
    project, key = await create_project(user_client)
    await send(key, 3)
    batch = make_batch([make_event("bad name!"), make_event(at=FROZEN_NOW - timedelta(days=60)), make_event()])
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=batch)

    counters = await get_redis().hgetall(minute_key(project))
    assert counters == {**SDK_FIELDS, "accepted": "4", "rej:INVALID_NAME": "1", "rej:TOO_OLD": "1", "late:1m": "4"}
    assert await get_redis().ttl(minute_key(project)) > 0


async def test_the_worker_copies_only_finished_minutes(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(key, 5)  # 12:00
    events = [make_event(), make_event()]
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=make_batch(events))
        await sdk.post(f"{SDK}/batch", json=make_batch(events))  # 2 duplicates
    frozen_clock.set("2026-12-05T12:01:30Z")
    await send(key, 1)  # 12:01

    redis = get_redis()
    async with TestSessionLocal() as session:
        # 12:00 ends at 12:01. At 12:02:59 that's less than 2 minutes ago: not yet.
        assert await flush_settled_minutes(redis, session, datetime(2026, 12, 5, 12, 2, 59, tzinfo=UTC)) == 0
        # At 12:03:00 it is: 12:00 is copied. 12:01 (ended 12:02) is not.
        assert await flush_settled_minutes(redis, session, datetime(2026, 12, 5, 12, 3, 0, tzinfo=UTC)) == 1

    async with TestSessionLocal() as session:
        rows = (await session.scalars(select(IngestStats))).all()
    assert [(row.minute.isoformat(), row.sdk_name, row.sdk_version, row.accepted, row.duplicates, row.rejected) for row in rows] == [
        ("2026-12-05T12:00:00+00:00", "tracklite-android", "1.0.0", 7, 2, 0)
    ]
    assert rows[0].lateness == {"1m": 7}
    assert str(rows[0].project_id) == project["id"]
    # The copied minute left Redis; 12:01 is still waiting.
    assert await redis.scard(PENDING_KEYS) == 1


async def test_rejections_are_counted_by_code(user_client, frozen_clock):
    _, key = await create_project(user_client)
    batch = make_batch([make_event("bad name!"), make_event("also bad!"), make_event(anonymous_id=None), make_event()])
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=batch)

    async with TestSessionLocal() as session:
        await flush_settled_minutes(get_redis(), session, FROZEN_NOW + timedelta(minutes=5))
        row = (await session.scalars(select(IngestStats))).one()
    assert (row.accepted, row.rejected) == (1, 3)
    assert row.rejected_by_code == {"INVALID_NAME": 2, "MISSING_IDENTITY": 1}


async def test_copying_the_same_minute_twice_does_not_double_it(user_client):
    """The worker died after its COMMIT, before deleting the Redis key: the next run copies it again."""
    project, key = await create_project(user_client)
    await send(key, 4)
    redis = get_redis()
    saved = await redis.hgetall(minute_key(project))
    later = FROZEN_NOW + timedelta(minutes=5)

    async with TestSessionLocal() as session:
        await flush_settled_minutes(redis, session, later)
    # Put the key back exactly as it was: the crash case.
    await redis.hset(minute_key(project), mapping=saved)
    await redis.sadd(PENDING_KEYS, minute_key(project))
    async with TestSessionLocal() as session:
        await flush_settled_minutes(redis, session, later)
        row = (await session.scalars(select(IngestStats))).one()
    assert row.accepted == 4


async def test_an_expired_minute_is_dropped_from_the_pending_list(user_client):
    redis = get_redis()
    await redis.sadd(PENDING_KEYS, "tl:ingest:7e1a1c4e-5b0d-4c1e-9a3f-2d6b8c0e4f17:1796380800")
    async with TestSessionLocal() as session:
        assert await flush_settled_minutes(redis, session, FROZEN_NOW) == 0
    assert await redis.scard(PENDING_KEYS) == 0


async def test_a_counter_key_from_before_phase_7_is_still_copied(user_client):
    """A rolling deploy: an old API process wrote 'tl:ingest:<project>:<minute>' (no SDK part, no SDK fields)."""
    project, _ = await create_project(user_client)
    redis = get_redis()
    old_key = f"tl:ingest:{project['id']}:{int(TWELVE.timestamp())}"
    await redis.hset(old_key, mapping={"accepted": "3", "rej:TOO_OLD": "1"})
    await redis.sadd(PENDING_KEYS, old_key)
    async with TestSessionLocal() as session:
        assert await flush_settled_minutes(redis, session, FROZEN_NOW + timedelta(minutes=5)) == 1
        row = (await session.scalars(select(IngestStats))).one()
    assert (row.sdk_name, row.sdk_version, row.accepted, row.rejected, row.rejected_by_code, row.lateness) == (
        "",
        "",
        3,
        1,
        {"TOO_OLD": 1},
        {},
    )


async def test_each_sdk_version_gets_its_own_row(user_client):
    project, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=make_batch([make_event(), make_event()]))
        ios = make_batch([make_event()])
        ios["context"] = {**ios["context"], "sdkName": "tracklite-ios", "sdkVersion": "1.0.1"}
        await sdk.post(f"{SDK}/batch", json=ios)
    async with TestSessionLocal() as session:
        assert await flush_settled_minutes(get_redis(), session, FROZEN_NOW + timedelta(minutes=5)) == 2
        rows = (await session.scalars(select(IngestStats).order_by(IngestStats.sdk_name))).all()
    assert [(row.sdk_name, row.sdk_version, row.accepted) for row in rows] == [
        ("tracklite-android", "1.0.0", 2),
        ("tracklite-ios", "1.0.1", 1),
    ]
