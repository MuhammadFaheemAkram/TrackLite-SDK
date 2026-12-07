"""
Data requests (Phase 6, app/services/data_request_service.py): EXPORT and
DELETE of one whole person, carried out by the worker.

THE STORY used by most tests (project "SpendWise Android"):

    2026-09-20  sara-phone, user sara: 1 event, then user omar: 1 event (on HER phone)
                omar-phone, user omar: 1 event                               (an old, archived day)
    today       sara-phone, anonymous: 2 events, then user sara: 1 event (the person gets the user id)
                sara-tablet, anonymous: 1 event (a second person...), then user sara: 1 event (...merged into Sara)
                sara-tablet, user omar: 1 event (Omar borrowed the tablet: stays Omar's)
                omar-phone, user omar: 1 event

Sara: 2 people (herself + the merged tablet person), 2 installs, 5 events
today + 1 on the old day. Omar: 2 events today + 2 on the old day.
"""

import asyncio
import gzip
import hashlib
import hmac
import json
import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import func, select, text, update

from app.models import (
    AppSession,
    DataRequest,
    DataRequestStatus,
    Event,
    EventArchive,
    Identity,
    Person,
    Project,
    RollupDailyPeople,
    RollupHourly,
)
from app.services import data_request_service
from app.services.archive_service import ARCHIVE_LOCK_ID, apply_retention, read_lines, resolve
from app.services.data_request_service import MAX_ATTEMPTS, MAX_OPEN_REQUESTS, run_data_requests
from tests.batches import FROZEN_NOW, make_event
from tests.conftest import API, TestSessionLocal, add_member, create_project, test_engine
from tests.test_archives import send_on
from tests.test_derive import derive_everything_received_by, minutes, send
from tests.test_rollups import roll_up

OLD_DAY = date(2026, 9, 20)

pytestmark = pytest.mark.usefixtures("drop_old_partitions")


async def story(client, frozen_clock, retention_days: int = 90) -> tuple[dict, str]:
    project, key = await create_project(client)
    if retention_days != 90:
        response = await client.patch(f"{API}/projects/{project['id']}", json={"retentionDays": retention_days})
        assert response.status_code == 200
    await send_on(frozen_clock, key, OLD_DAY, [make_event(anonymous_id="sara-phone", userId="sara")])
    await send_on(frozen_clock, key, OLD_DAY, [make_event(anonymous_id="sara-phone", userId="omar")])
    await send_on(frozen_clock, key, OLD_DAY, [make_event(anonymous_id="omar-phone", userId="omar")])
    steps = [
        [make_event(at=minutes(0), anonymous_id="sara-phone"), make_event(at=minutes(0.5), anonymous_id="sara-phone")],
        [make_event("purchase", at=minutes(1), anonymous_id="sara-phone", userId="sara")],
        [make_event(at=minutes(2), anonymous_id="sara-tablet")],
        [make_event(at=minutes(3), anonymous_id="sara-tablet", userId="sara")],
        [make_event(at=minutes(4), anonymous_id="sara-tablet", userId="omar")],
        [make_event(at=minutes(5), anonymous_id="omar-phone", userId="omar")],
    ]
    for i, events in enumerate(steps):
        await send(frozen_clock, key, events, at=minutes(i + 0.9))
        # The people job after each step: the merge happens as in real life.
        await derive_everything_received_by(minutes(i + 0.9))
    frozen_clock.instant = FROZEN_NOW
    await roll_up()
    await apply_retention(TestSessionLocal, FROZEN_NOW.date())  # archives OLD_DAY (and deletes it if retention is 35)
    return project, key


async def file_request(client, project: dict, expected: int = 202, **body) -> dict:
    response = await client.post(f"{API}/projects/{project['id']}/data-requests", json=body)
    assert response.status_code == expected, response.text
    return response.json()


async def get_request(client, project: dict, request: dict) -> dict:
    response = await client.get(f"{API}/projects/{project['id']}/data-requests/{request['id']}")
    assert response.status_code == 200, response.text
    return response.json()


async def work(now=FROZEN_NOW):
    return await run_data_requests(TestSessionLocal, now)


async def scalar(statement):
    async with TestSessionLocal() as session:
        return await session.scalar(statement)


async def users_of_events() -> list[tuple]:
    async with TestSessionLocal() as session:
        rows = await session.execute(select(Event.anonymous_id, Event.user_id).order_by(Event.ts))
        return [tuple(row) for row in rows]


# --- EXPORT ------------------------------------------------------------------------------


async def test_an_export_holds_the_whole_person_and_nobody_else(user_client, frozen_clock):
    project, _ = await story(user_client, frozen_clock, retention_days=35)  # OLD_DAY only in the archive now
    request = await file_request(user_client, project, kind="EXPORT", userId="sara")
    assert (request["status"], request["attempts"]) == ("PENDING", 0)

    report = await work()
    assert report.done == 1
    done = await get_request(user_client, project, request)
    assert (done["status"], done["people"], done["events"], done["archivedEvents"]) == ("DONE", 2, 5, 1)
    assert done["userId"] == "sara"  # an EXPORT keeps its subject
    assert done["expiresAt"] == "2026-12-12T12:00:30.000Z"

    response = await user_client.get(f"{API}/projects/{project['id']}/data-requests/{request['id']}/file")
    assert response.status_code == 200
    assert hashlib.sha256(response.content).hexdigest() == done["fileSha256"]
    lines = [json.loads(line) for line in gzip.decompress(response.content).splitlines()]
    kinds = [line["type"] for line in lines]
    assert kinds[0] == "request"
    assert kinds.count("person") == 2
    assert sorted(line["anonymousId"] for line in lines if line["type"] == "install") == ["sara-phone", "sara-tablet"]
    events = [line for line in lines if line["type"] == "event"]
    assert len(events) == 6
    assert all(line["userId"] in ("sara", None) for line in events)
    assert [line["ts"][:10] for line in events if line.get("archived")] == ["2026-09-20"]
    sessions = [line for line in lines if line["type"] == "session"]
    assert sessions and all(line["userId"] in ("sara", None) for line in sessions)


async def test_an_export_file_expires(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(userId="sara")], at=minutes(1))
    request = await file_request(user_client, project, kind="EXPORT", userId="sara")
    url = f"{API}/projects/{project['id']}/data-requests/{request['id']}/file"
    response = await user_client.get(url)
    assert (response.status_code, response.json()["code"]) == (409, "NOT_READY")

    await work()
    assert (await user_client.get(url)).status_code == 200

    later = FROZEN_NOW + timedelta(days=8)
    frozen_clock.instant = later
    response = await user_client.get(url)
    assert (response.status_code, response.json()["code"]) == (410, "GONE")
    report = await work(later)
    assert report.expired_files == 1
    assert not any(resolve(data_request_service.settings.export_dir, ".").iterdir())
    body = await get_request(user_client, project, request)
    assert (body["status"], body["fileBytes"], body["fileSha256"]) == ("DONE", None, None)


# --- DELETE ------------------------------------------------------------------------------


@pytest.mark.parametrize("subject", [{"userId": "sara"}, {"anonymousId": "sara-tablet"}])
async def test_a_delete_removes_the_whole_person_everywhere(subject, user_client, frozen_clock):
    """By user id or by ONE install: the same person, all of her."""
    project, _ = await story(user_client, frozen_clock)  # OLD_DAY archived AND still in PostgreSQL
    hourly_before = await scalar(select(func.sum(RollupHourly.events)))
    request = await file_request(user_client, project, kind="DELETE", **subject)

    assert (await work()).done == 1
    done = await get_request(user_client, project, request)
    assert (done["status"], done["people"], done["events"], done["archivedEvents"]) == ("DONE", 2, 6, 1)
    # The identifiers are gone from the request; the keyed hash is the record.
    assert (done["userId"], done["anonymousId"]) == (None, None)
    salt = await scalar(select(Project.pii_salt))
    name, value = next(iter(subject.items()))
    expected = hmac.new(salt, f"{'user' if name == 'userId' else 'anonymous'}:{value}".encode(), hashlib.sha256).hexdigest()
    assert done["subjectHash"] == expected

    # Omar's events stay, including the one on Sara's tablet.
    assert sorted(await users_of_events()) == [("omar-phone", "omar"), ("omar-phone", "omar"), ("sara-phone", "omar"), ("sara-tablet", "omar")]
    assert await scalar(select(func.count()).select_from(Person)) == 1
    assert await scalar(select(Person.user_id)) == "omar"
    assert await scalar(select(func.count()).select_from(Identity).where(Identity.anonymous_id.like("sara-%"))) == 0
    sessions = await scalar(select(func.count()).select_from(AppSession).where(AppSession.user_id.is_distinct_from("omar")))
    assert sessions == 0
    omar = await scalar(select(Person.id))
    people_in_rollups = await scalar(select(func.array_agg(func.distinct(RollupDailyPeople.person_id))))
    assert people_in_rollups == [omar]
    # Counts without a person stay (events per hour).
    assert await scalar(select(func.sum(RollupHourly.events))) == hourly_before

    # The old day's archive no longer has her; retention still agrees with it.
    archive = await scalar(select(EventArchive).where(EventArchive.day == OLD_DAY))
    assert (archive.events, archive.rewritten_at is not None) == (2, True)
    lines = list(read_lines(resolve(data_request_service.settings.archive_dir, archive.path)))
    assert sorted((line["anonymousId"], line["userId"]) for line in lines) == [("omar-phone", "omar"), ("sara-phone", "omar")]
    assert hashlib.sha256(resolve(data_request_service.settings.archive_dir, archive.path).read_bytes()).hexdigest() == archive.sha256
    response = await user_client.patch(f"{API}/projects/{project['id']}", json={"retentionDays": 35})
    assert response.status_code == 200
    report = await apply_retention(TestSessionLocal, FROZEN_NOW.date())
    assert report.dropped_partitions == 1  # the counts matched


async def test_a_person_not_derived_yet_is_deleted_by_the_id_given(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(userId="zoe"), make_event(anonymous_id="other")], at=minutes(1))
    request = await file_request(user_client, project, kind="DELETE", userId="zoe")
    await work()
    done = await get_request(user_client, project, request)
    assert (done["status"], done["people"], done["events"]) == ("DONE", 0, 1)
    assert await users_of_events() == [("other", None)]


async def test_a_delete_waits_while_retention_runs(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(userId="sara")], at=minutes(1))
    request = await file_request(user_client, project, kind="DELETE", userId="sara")
    async with test_engine.connect() as holder:
        await holder.execute(select(func.pg_advisory_lock(ARCHIVE_LOCK_ID)))
        await holder.commit()
        try:
            report = await work()
        finally:
            await holder.execute(select(func.pg_advisory_unlock(ARCHIVE_LOCK_ID)))
            await holder.commit()
    assert (report.waiting, report.done) == (1, 0)
    body = await get_request(user_client, project, request)
    assert (body["status"], body["attempts"]) == ("PENDING", 0)  # not counted as a try
    assert (await work()).done == 1


# --- the worker: retries, stale requests, two workers ----------------------------------------


async def test_an_error_is_retried_then_the_request_fails(user_client, frozen_clock, monkeypatch):
    project, _ = await create_project(user_client)
    request = await file_request(user_client, project, kind="EXPORT", userId="sara")

    async def broken(*args, **kwargs):
        raise RuntimeError("disk full")

    monkeypatch.setattr(data_request_service, "_export", broken)
    assert (await work()).retried == 1
    body = await get_request(user_client, project, request)
    assert (body["status"], body["attempts"], body["error"]) == ("PENDING", 1, "RuntimeError: disk full")
    for _ in range(MAX_ATTEMPTS - 1):
        await work()
    body = await get_request(user_client, project, request)
    assert (body["status"], body["attempts"]) == ("FAILED", MAX_ATTEMPTS)
    assert body["finishedAt"] is not None
    assert (await work()).failed == 0  # a FAILED request is not picked again


async def test_a_request_left_running_by_a_dead_worker_is_taken_again(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(userId="sara")], at=minutes(1))
    request = await file_request(user_client, project, kind="DELETE", userId="sara")
    async with TestSessionLocal() as session:
        await session.execute(
            update(DataRequest).values(status=DataRequestStatus.RUNNING, attempts=1, started_at=FROZEN_NOW - timedelta(minutes=5))
        )
        await session.commit()
    assert (await work()).done == 0  # 5 minutes: maybe still working
    assert (await work(FROZEN_NOW + timedelta(minutes=11))).done == 1  # 16 minutes: abandoned
    body = await get_request(user_client, project, request)
    assert (body["status"], body["attempts"]) == ("DONE", 2)


async def test_two_workers_take_different_requests(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(userId="sara"), make_event(anonymous_id="omar-phone", userId="omar")], at=minutes(1))
    for user in ("sara", "omar"):
        await file_request(user_client, project, kind="EXPORT", userId=user)
    first, second = await asyncio.gather(work(), work())
    assert first.done + second.done == 2
    async with TestSessionLocal() as session:
        rows = (await session.execute(select(DataRequest.status, DataRequest.attempts))).all()
    assert sorted(rows) == [(DataRequestStatus.DONE, 1), (DataRequestStatus.DONE, 1)]


# --- the API -------------------------------------------------------------------------------


async def test_only_owners_file_and_see_requests(user_client, other_client, third_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com")
    response = await other_client.post(f"{API}/projects/{project['id']}/data-requests", json={"kind": "EXPORT", "userId": "x"})
    assert (response.status_code, response.json()["code"]) == (403, "FORBIDDEN")
    assert (await other_client.get(f"{API}/projects/{project['id']}/data-requests")).status_code == 403

    request = await file_request(user_client, project, kind="EXPORT", userId="x")
    listed = await user_client.get(f"{API}/projects/{project['id']}/data-requests")
    assert [item["id"] for item in listed.json()] == [request["id"]]

    # Another owner's project can't reach this request through its own id.
    theirs, _ = await create_project(third_client)
    response = await third_client.get(f"{API}/projects/{theirs['id']}/data-requests/{request['id']}")
    assert (response.status_code, response.json()["code"]) == (404, "NOT_FOUND")


@pytest.mark.parametrize(
    "body",
    [
        {"kind": "EXPORT"},
        {"kind": "EXPORT", "userId": "a", "anonymousId": "b"},
        {"kind": "ERASE", "userId": "a"},
        {"kind": "DELETE", "userId": ""},
        {"kind": "DELETE", "userId": "x" * 201},
    ],
)
async def test_a_request_names_exactly_one_subject(body, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.post(f"{API}/projects/{project['id']}/data-requests", json=body)
    assert (response.status_code, response.json()["code"]) == (422, "VALIDATION_ERROR")


async def test_at_most_twenty_requests_wait_per_project(user_client):
    project, _ = await create_project(user_client)
    for i in range(MAX_OPEN_REQUESTS):
        await file_request(user_client, project, kind="EXPORT", userId=f"user-{i}")
    response = await user_client.post(f"{API}/projects/{project['id']}/data-requests", json={"kind": "EXPORT", "userId": "one-more"})
    assert (response.status_code, response.json()["code"]) == (409, "TOO_MANY_OPEN_REQUESTS")


async def test_a_delete_request_has_no_file(user_client, frozen_clock):
    project, _ = await create_project(user_client)
    request = await file_request(user_client, project, kind="DELETE", userId="nobody")
    await work()
    response = await user_client.get(f"{API}/projects/{project['id']}/data-requests/{request['id']}/file")
    assert (response.status_code, response.json()["code"]) == (404, "NOT_FOUND")
    done = await get_request(user_client, project, request)
    assert (done["status"], done["people"], done["events"]) == ("DONE", 0, 0)


async def test_the_raw_sql_of_a_subject_matches_events_only_of_that_project(user_client, frozen_clock):
    """The same user id in ANOTHER project is someone else's: never touched."""
    first, first_key = await create_project(user_client, name="First app")
    _, second_key = await create_project(user_client, name="Second app")
    await send(frozen_clock, first_key, [make_event(userId="sara")], at=minutes(1))
    await send(frozen_clock, second_key, [make_event(userId="sara")], at=minutes(2))
    await derive_everything_received_by(minutes(2))
    await file_request(user_client, first, kind="DELETE", userId="sara")
    await work()
    async with TestSessionLocal() as session:
        left = await session.scalar(text("SELECT count(*) FROM events"))
        people = await session.scalar(select(func.count()).select_from(Person))
    assert (left, people) == (1, 1)


async def test_a_delete_finds_the_archive_of_the_utc_day_next_to_the_local_day(user_client, frozen_clock):
    """
    Karachi is UTC+5: 22:00 UTC on 2026-09-20 is 03:00 on the 21st there.
    Her rollup row says "the 21st"; the archive is filed under the 20th (UTC).
    """
    project, key = await create_project(user_client, time_zone="Asia/Karachi")
    late = make_event(anonymous_id="sara-phone", userId="sara")
    frozen_clock.instant = datetime(2026, 9, 20, 22, 0, tzinfo=UTC)
    await send(frozen_clock, key, [{**late, "timestamp": "2026-09-20T22:00:00Z"}], at=frozen_clock.instant)
    frozen_clock.instant = FROZEN_NOW
    await derive_everything_received_by(FROZEN_NOW)
    await roll_up()
    assert await scalar(select(RollupDailyPeople.day)) == date(2026, 9, 21)
    await apply_retention(TestSessionLocal, FROZEN_NOW.date())

    await file_request(user_client, project, kind="DELETE", userId="sara")
    await work()
    archive = await scalar(select(EventArchive).where(EventArchive.day == OLD_DAY))
    assert (archive.events, archive.rewritten_at is not None) == (0, True)


async def test_a_request_another_worker_is_claiming_is_skipped_not_waited_for(user_client):
    """FOR UPDATE SKIP LOCKED: the row another worker has locked is passed over at once."""
    project, _ = await create_project(user_client)
    first = await file_request(user_client, project, kind="DELETE", userId="first")
    second = await file_request(user_client, project, kind="DELETE", userId="second")
    async with TestSessionLocal() as other_worker:
        await other_worker.execute(select(DataRequest).where(DataRequest.id == uuid.UUID(first["id"])).with_for_update())
        report = await asyncio.wait_for(work(), timeout=5)
        await other_worker.rollback()
    assert report.done == 1
    assert (await get_request(user_client, project, second))["status"] == "DONE"
    assert (await get_request(user_client, project, first))["status"] == "PENDING"


@pytest.mark.parametrize(
    ("subject", "line"),
    [
        ({"userId": "zoe"}, {"anonymous_id": "zoe-phone", "userId": "zoe"}),
        ({"anonymousId": "kid-tablet"}, {"anonymous_id": "kid-tablet"}),
    ],
)
async def test_archives_are_cleaned_for_a_person_never_derived(subject, line, user_client, frozen_clock):
    """
    No person row (the people job never saw them): every archive is a
    candidate, and the line is found by the id the request names. A day
    without them is left exactly as it was.
    """
    project, key = await create_project(user_client)
    await send_on(frozen_clock, key, OLD_DAY, [make_event(**line), make_event(anonymous_id="other")])
    await send_on(frozen_clock, key, OLD_DAY + timedelta(days=1), [make_event(anonymous_id="other")])
    await apply_retention(TestSessionLocal, FROZEN_NOW.date())

    await file_request(user_client, project, kind="DELETE", **subject)
    await work()
    async with TestSessionLocal() as session:
        archives = {row.day: row for row in await session.scalars(select(EventArchive))}
    cleaned, untouched = archives[OLD_DAY], archives[OLD_DAY + timedelta(days=1)]
    assert (cleaned.events, cleaned.rewritten_at is not None) == (1, True)
    assert (untouched.events, untouched.rewritten_at) == (1, None)
    lines = list(read_lines(resolve(data_request_service.settings.archive_dir, cleaned.path)))
    assert [entry["anonymousId"] for entry in lines] == ["other"]


def test_only_lines_with_the_persons_ids_are_parsed(tmp_path):
    """The byte pre-filter: a line is a candidate only if it holds `"userId":"sara"` or one of her installs."""
    from app.services.archive_service import NdjsonGzWriter, _candidates, field_needle

    writer = NdjsonGzWriter(tmp_path / "day.ndjson.gz")
    writer.write(
        [
            {"name": "a", "anonymousId": "sara-phone", "userId": None},
            {"name": "b", "anonymousId": "omar-phone", "userId": "sara"},
            {"name": "c", "anonymousId": "omar-phone", "userId": "omar"},
            {"name": "sara-phone", "anonymousId": "x", "userId": "sarah"},  # the text, but not as those fields
        ]
    )
    writer.finish()
    needles = [field_needle("anonymousId", "sara-phone"), field_needle("userId", "sara")]
    assert [maybe for _, maybe in _candidates(tmp_path / "day.ndjson.gz", needles)] == [True, True, False, False]
