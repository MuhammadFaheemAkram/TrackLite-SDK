"""
POST /v1/batch (Phase 2): storing, de-duplicating, answering per event.

The SDK's view of every case: what it sends, what it gets back, and what
ended up in the events table.
"""

import asyncio
import json
import uuid
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import func, select, text

from app.models import Event, EventContext
from app.services.ingest_service import IngestService
from tests.batches import DEFAULT_CONTEXT, FROZEN_NOW, iso, make_batch, make_event
from tests.conftest import SDK, TestSessionLocal, create_project, sdk_client, warm_up_pool


async def count_events(project_id: str | None = None) -> int:
    async with TestSessionLocal() as session:
        query = select(func.count()).select_from(Event)
        if project_id:
            query = query.where(Event.project_id == uuid.UUID(project_id))
        return await session.scalar(query)


async def send(key: str, body, **kwargs):
    async with sdk_client(key) as sdk:
        return await sdk.post(f"{SDK}/batch", json=body, **kwargs)


# --- The happy path ------------------------------------------------------------


async def test_a_batch_is_stored_and_every_event_is_accepted(user_client, db):
    project, key = await create_project(user_client)
    events = [make_event("app_opened"), make_event("purchase_completed", userId="u-42", properties={"plan": "pro", "price": 9.99})]

    response = await send(key, make_batch(events))

    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["accepted"], body["duplicates"], body["rejected"]) == (2, 0, 0)
    # One result per event, in order, echoing the id; no null code/message.
    assert body["results"] == [{"id": events[0]["id"], "status": "ACCEPTED"}, {"id": events[1]["id"], "status": "ACCEPTED"}]

    stored = (await db.scalars(select(Event).where(Event.name == "purchase_completed"))).one()
    assert str(stored.project_id) == project["id"]
    assert stored.event_date == date(2026, 12, 5)
    assert stored.ts == FROZEN_NOW - timedelta(seconds=10)
    assert stored.received_at == FROZEN_NOW
    assert (stored.anonymous_id, stored.user_id) == ("install-1", "u-42")
    assert stored.properties == {"plan": "pro", "price": 9.99}
    # The row went into the day's partition, not "events" itself.
    table = await db.scalar(text("SELECT tableoid::regclass::text FROM events WHERE id = :id"), {"id": stored.id})
    assert table == "events_20261205"


async def test_the_phone_clock_skew_is_corrected(user_client, db):
    _, key = await create_project(user_client)
    # The phone is 3 hours slow: it sends at 09:00:30 (its time) an event of 09:00:00.
    slow = FROZEN_NOW - timedelta(hours=3)
    event = make_event(at=slow - timedelta(seconds=30))
    await send(key, make_batch([event], sent_at=slow))

    stored = (await db.scalars(select(Event))).one()
    assert stored.client_ts == datetime(2026, 12, 5, 9, 0, 0, tzinfo=UTC)
    assert stored.ts == datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC)


async def test_an_empty_batch_is_a_harmless_no_op(user_client):
    _, key = await create_project(user_client)
    response = await send(key, make_batch([]))
    assert response.status_code == 200
    assert response.json() == {"accepted": 0, "duplicates": 0, "rejected": 0, "results": []}


# --- De-duplication ----------------------------------------------------------


async def test_a_retried_batch_is_all_duplicates_and_nothing_is_stored_twice(user_client):
    project, key = await create_project(user_client)
    batch = make_batch([make_event() for _ in range(20)])

    first = await send(key, batch)
    retry = await send(key, batch)

    assert first.json()["accepted"] == 20
    assert (retry.json()["accepted"], retry.json()["duplicates"]) == (0, 20)
    assert {result["status"] for result in retry.json()["results"]} == {"DUPLICATE"}
    assert await count_events(project["id"]) == 20


async def test_a_retry_mixed_into_a_new_batch_only_stores_the_new_events(user_client):
    project, key = await create_project(user_client)
    old = [make_event() for _ in range(3)]
    await send(key, make_batch(old))

    new = [make_event() for _ in range(2)]
    response = await send(key, make_batch(old + new))

    assert [result["status"] for result in response.json()["results"]] == ["DUPLICATE"] * 3 + ["ACCEPTED"] * 2
    assert await count_events(project["id"]) == 5


async def test_the_same_id_twice_in_one_batch_stores_the_first(user_client, db):
    _, key = await create_project(user_client)
    event_id = str(uuid.uuid4())
    response = await send(key, make_batch([make_event("first", event_id=event_id), make_event("second", event_id=event_id)]))

    assert [result["status"] for result in response.json()["results"]] == ["ACCEPTED", "DUPLICATE"]
    assert (await db.scalars(select(Event.name))).all() == ["first"]


async def test_an_uppercase_retry_of_a_lowercase_id_is_a_duplicate(user_client):
    # iOS writes UUIDs in UPPERCASE, Android in lowercase: the same event either way.
    project, key = await create_project(user_client)
    event = make_event(event_id=str(uuid.uuid4()))
    await send(key, make_batch([event]))

    retry = await send(key, make_batch([{**event, "id": event["id"].upper()}]))

    assert retry.json()["results"] == [{"id": event["id"].upper(), "status": "DUPLICATE"}]
    assert await count_events(project["id"]) == 1


async def test_a_retry_corrected_onto_the_next_day_is_still_a_duplicate(user_client, frozen_clock):
    """
    Near midnight, a retry's different skew can move the corrected time to
    the NEXT day, so another partition. The primary key (project, DAY, id)
    can't see that; the neighbour-day lookup does.
    """
    project, key = await create_project(user_client)
    frozen_clock.set("2026-12-05T00:00:05Z")
    # The phone thinks it's 23:59:58 on the 4th when it sends; the event is 2 s older.
    phone_now = datetime(2026, 12, 4, 23, 59, 58, tzinfo=UTC)
    event = make_event(at=phone_now - timedelta(seconds=2))

    # First try: offset +7 s -> corrected 00:00:03 on the 5th.
    first = await send(key, make_batch([event], sent_at=phone_now))
    assert first.json()["accepted"] == 1

    # The answer was lost. The retry says sentAt 00:00:17 (the user fixed the
    # phone's clock meanwhile) and arrives at the same server time:
    # offset -12 s -> corrected 23:59:44 on the 4th, the PREVIOUS partition.
    retry = await send(key, make_batch([event], sent_at=phone_now + timedelta(seconds=19)))

    assert retry.json()["results"][0]["status"] == "DUPLICATE"
    assert await count_events(project["id"]) == 1


async def test_the_same_event_id_in_two_projects_is_two_events(user_client, other_client):
    first, first_key = await create_project(user_client, "One")
    second, second_key = await create_project(other_client, "Two")
    event = make_event()

    assert (await send(first_key, make_batch([event]))).json()["accepted"] == 1
    assert (await send(second_key, make_batch([event]))).json()["accepted"] == 1
    assert await count_events(first["id"]) == 1
    assert await count_events(second["id"]) == 1


async def test_two_copies_of_a_batch_at_the_same_time_store_each_event_once(user_client, monkeypatch):
    """
    Both copies run the "already stored?" SELECT before either INSERTs:
    a barrier holds each one there until the other arrives. Only ON
    CONFLICT DO NOTHING can sort it out then: the second INSERT waits for
    the first one's rows, skips them, and RETURNING says which were its own.
    (Without ON CONFLICT, the second request is a 409 and the SDK retries.)
    """
    project, key = await create_project(user_client)
    # The context must exist already: otherwise the second request would wait
    # for the first one's uncommitted context row, BEFORE the barrier, and the
    # barrier would wait for it forever.
    await send(key, make_batch([make_event("warm_up")]))
    batch = make_batch([make_event() for _ in range(10)])
    await warm_up_pool(4)

    barrier = asyncio.Barrier(2)
    original = IngestService._already_stored

    async def lookup_then_wait(self, project_id, events):
        found = await original(self, project_id, events)
        await asyncio.wait_for(barrier.wait(), 2)
        return found

    monkeypatch.setattr(IngestService, "_already_stored", lookup_then_wait)

    first, second = await asyncio.gather(send(key, batch), send(key, batch))

    assert (first.status_code, second.status_code) == (200, 200)
    assert first.json()["accepted"] + second.json()["accepted"] == 10
    assert first.json()["duplicates"] + second.json()["duplicates"] == 10
    assert await count_events(project["id"]) == 11


# --- Rejections ---------------------------------------------------------------


async def test_bad_events_are_rejected_one_by_one_and_the_good_ones_stored(user_client):
    project, key = await create_project(user_client)
    events = [
        make_event("good_1"),
        make_event("bad name!"),
        make_event(at=FROZEN_NOW - timedelta(days=40)),
        {"id": "nope", "name": "x", "timestamp": iso(FROZEN_NOW), "anonymousId": "a"},
        make_event(anonymous_id=None),
        make_event(at=FROZEN_NOW + timedelta(days=2)),
        make_event(properties={"nested": {"a": 1}}),
        "not an object",
        make_event("good_2"),
    ]

    response = await send(key, make_batch(events))

    body = response.json()
    assert response.status_code == 200
    assert (body["accepted"], body["rejected"]) == (2, 7)
    statuses = [(result["status"], result.get("code")) for result in body["results"]]
    assert statuses == [
        ("ACCEPTED", None),
        ("REJECTED", "INVALID_NAME"),
        ("REJECTED", "TOO_OLD"),
        ("REJECTED", "INVALID_ID"),
        ("REJECTED", "MISSING_IDENTITY"),
        ("REJECTED", "IN_FUTURE"),
        ("REJECTED", "INVALID_PROPERTIES"),
        ("REJECTED", "INVALID_EVENT"),
        ("ACCEPTED", None),
    ]
    assert body["results"][3]["id"] == "nope"
    # No usable id ("not an object"): the result has no "id" (match by position).
    assert "id" not in body["results"][7]
    assert all(result.get("message") for result in body["results"] if result["status"] == "REJECTED")
    assert await count_events(project["id"]) == 2


async def test_a_batch_of_only_rejections_writes_nothing(user_client, query_counter):
    _, key = await create_project(user_client)
    query_counter.reset()
    response = await send(key, make_batch([make_event("bad name!")]))
    assert response.json()["rejected"] == 1
    assert not any("event" in statement for statement in query_counter.statements)


async def test_text_postgres_cannot_store_is_a_rejection_not_a_500(user_client):
    _, key = await create_project(user_client)
    # Raw JSON: "\u0000" and a lone "\ud83d" are valid JSON escapes.
    body = json.dumps(make_batch([make_event(properties={"a": "x\x00y"}), make_event(userId="\ud83d")]))
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 200
    assert [result["code"] for result in response.json()["results"]] == ["INVALID_PROPERTIES", "INVALID_EVENT"]


# --- The envelope: whole-request 422 ---------------------------------------------


async def test_envelope_errors_are_a_422_for_the_whole_batch(user_client):
    _, key = await create_project(user_client)
    good = make_batch([make_event()])
    cases = [
        {key_: value for key_, value in good.items() if key_ != "sentAt"},
        {**good, "sentAt": 1764936030000},  # epoch ms
        {**good, "sentAt": "2026-12-05T12:00:30"},  # no offset
        {**good, "context": {"sdkVersion": "1.0.0"}},  # no sdkName
        {**good, "context": {**DEFAULT_CONTEXT, "os": "A\x00"}},
        {**good, "events": {"not": "a list"}},
        [],
    ]
    for body in cases:
        response = await send(key, body)
        assert response.status_code == 422, body
        assert response.json()["code"] == "VALIDATION_ERROR"


async def test_unknown_envelope_and_context_fields_are_ignored(user_client, db):
    _, key = await create_project(user_client)
    body = make_batch([make_event()], context={**DEFAULT_CONTEXT, "screenWidth": 1080})
    body["writeKey"] = "something old SDKs send"
    response = await send(key, body)
    assert response.json()["accepted"] == 1


async def test_contexts_are_stored_once_per_combination(user_client, db):
    _, key = await create_project(user_client)
    await send(key, make_batch([make_event()]))
    await send(key, make_batch([make_event()]))
    await send(key, make_batch([make_event()], context={**DEFAULT_CONTEXT, "appVersion": "2.4.0"}))

    contexts = (await db.scalars(select(EventContext).order_by(EventContext.id))).all()
    assert [context.app_version for context in contexts] == ["2.3.0", "2.4.0"]
    context_ids = (await db.scalars(select(Event.context_id).order_by(Event.received_at))).all()
    assert sorted(set(context_ids)) == [context.id for context in contexts]


async def test_the_same_new_context_from_two_batches_at_once_is_one_row(user_client, db, monkeypatch):
    _, key = await create_project(user_client)
    await warm_up_pool(4)
    from app.models import EventContext as Model

    barrier = asyncio.Barrier(2)
    original = IngestService._context_id

    async def both_select_first(self, project_id, context):
        # Hold both requests after their SELECT (nothing found), before their INSERT.
        original_scalar = self.db.scalar
        calls = 0

        async def scalar(statement, *args, **kwargs):
            nonlocal calls
            calls += 1
            result = await original_scalar(statement, *args, **kwargs)
            if calls == 1:
                await asyncio.wait_for(barrier.wait(), 2)
            return result

        self.db.scalar = scalar
        try:
            return await original(self, project_id, context)
        finally:
            self.db.scalar = original_scalar

    monkeypatch.setattr(IngestService, "_context_id", both_select_first)
    first, second = await asyncio.gather(send(key, make_batch([make_event()])), send(key, make_batch([make_event()])))

    assert (first.json()["accepted"], second.json()["accepted"]) == (1, 1)
    assert await db.scalar(select(func.count()).select_from(Model)) == 1
    assert len(set((await db.scalars(select(Event.context_id))).all())) == 1


# --- Authentication -------------------------------------------------------------


async def test_a_bad_key_is_401_whatever_the_body(user_client):
    for key in (None, "demo_key", "tl_live_" + "x" * 32):
        assert (await send(key, make_batch([make_event()]))).status_code == 401
        response = await send(key, {"broken": True})
        assert response.status_code == 401
        assert response.json()["code"] == "INVALID_WRITE_KEY"
    assert await count_events() == 0


async def test_a_revoked_key_can_no_longer_send(user_client):
    project, key = await create_project(user_client)
    keys = (await user_client.get(f"/api/v1/projects/{project['id']}/keys")).json()
    await user_client.post(f"/api/v1/projects/{project['id']}/keys/{keys[0]['id']}/revoke")
    assert (await send(key, make_batch([make_event()]))).status_code == 401


# --- Missing partitions -------------------------------------------------------------


async def test_a_missing_partition_is_created_and_no_event_is_lost(user_client, db):
    project, key = await create_project(user_client)
    await db.execute(text("DROP TABLE events_20261205"))
    await db.commit()

    response = await send(key, make_batch([make_event() for _ in range(3)]))

    assert response.status_code == 200
    assert response.json()["accepted"] == 3
    assert await count_events(project["id"]) == 3
    partitions = await db.scalar(text("SELECT count(*) FROM pg_inherits WHERE inhparent = 'events'::regclass"))
    assert partitions == 39
