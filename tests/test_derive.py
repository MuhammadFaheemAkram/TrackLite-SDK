"""
The people-and-sessions job (app/services/derive_service.py) against the
test database: events go in through POST /v1/batch (or, for the random
streams, straight into the table), then the job runs at a chosen "now".
"""

import random
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select, text

from app.core.config import Settings, settings
from app.domain.sessions import sessionize
from app.models import AppSession, Event, Identity, Person, SessionSource, Watermark
from app.services import derive_service
from app.services.derive_service import DERIVE_LOCK_ID, derive_people_and_sessions
from tests.batches import FROZEN_NOW, make_batch, make_event
from tests.conftest import SDK, TestSessionLocal, create_project, sdk_client

LAG = timedelta(seconds=settings.derive_lag_seconds)


async def send(frozen_clock, key: str, events: list[dict], at: datetime) -> dict:
    """POST /v1/batch as if received at `at` (the phone's clock is right)."""
    frozen_clock.instant = at
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch(events, sent_at=at))
    assert response.status_code == 200, response.text
    assert response.json()["rejected"] == 0, response.text
    return response.json()


async def derive(now: datetime, **options):
    async with TestSessionLocal() as session:
        return await derive_people_and_sessions(session, now, **options)


async def derive_everything_received_by(moment: datetime):
    """Run the job late enough that everything received up to `moment` is old enough."""
    return await derive(moment + LAG + timedelta(seconds=1))


async def people(db) -> list[Person]:
    return list(await db.scalars(select(Person).order_by(Person.id)))


async def installs(db) -> dict[str, int]:
    return {row.anonymous_id: row.person_id for row in await db.scalars(select(Identity))}


async def sessions(db) -> list[AppSession]:
    return list(await db.scalars(select(AppSession).order_by(AppSession.anonymous_id, AppSession.started_at)))


def minutes(n: float) -> datetime:
    """n minutes after 10:00 on the frozen day."""
    return datetime(2026, 12, 5, 10, 0, tzinfo=UTC) + timedelta(minutes=n)


# --- people ----------------------------------------------------------------------------


async def test_an_anonymous_install_becomes_a_person(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0)), make_event(at=minutes(7))], at=minutes(8))
    report = await derive_everything_received_by(minutes(8))

    assert (report.events, report.people_created, report.caught_up) == (2, 1, True)
    [person] = await people(db)
    assert (person.user_id, person.first_seen_at, person.last_seen_at) == (None, minutes(0), minutes(7))
    assert await installs(db) == {"install-1": person.id}


async def test_logging_in_keeps_the_same_person_and_its_history(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await derive_everything_received_by(minutes(1))
    await send(frozen_clock, key, [make_event("signed_up", at=minutes(5), userId="user-42")], at=minutes(6))
    await derive_everything_received_by(minutes(6))

    [person] = await people(db)
    assert (person.user_id, person.first_seen_at, person.last_seen_at) == ("user-42", minutes(0), minutes(5))


async def test_a_second_install_of_a_known_user_joins_their_person(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0), userId="user-42")], at=minutes(1))
    await derive_everything_received_by(minutes(1))
    tablet = make_event(at=minutes(10), anonymous_id="tablet", userId="user-42")
    await send(frozen_clock, key, [tablet], at=minutes(11))
    await derive_everything_received_by(minutes(11))

    [person] = await people(db)
    assert await installs(db) == {"install-1": person.id, "tablet": person.id}


async def test_an_anonymous_person_merges_into_the_user_who_logs_in(user_client, frozen_clock, db):
    """Sara browses on a new phone (a person of its own), then logs in: one person, a pointer left behind."""
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0), userId="sara")], at=minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(20), anonymous_id="new-phone")], at=minutes(21))
    await derive_everything_received_by(minutes(21))
    assert len(await people(db)) == 2

    await send(frozen_clock, key, [make_event(at=minutes(30), anonymous_id="new-phone", userId="sara")], at=minutes(31))
    report = await derive_everything_received_by(minutes(31))

    assert report.merges == 1
    sara, dropped = await people(db)
    assert (sara.user_id, sara.merged_into_id, dropped.merged_into_id) == ("sara", None, sara.id)
    assert (sara.first_seen_at, sara.last_seen_at) == (minutes(0), minutes(30))
    assert await installs(db) == {"install-1": sara.id, "new-phone": sara.id}


async def test_a_shared_device_never_merges_two_users(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0), userId="sara")], at=minutes(1))
    await derive_everything_received_by(minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(10), userId="omar")], at=minutes(11))  # same install-1
    report = await derive_everything_received_by(minutes(11))

    assert (report.merges, report.shared_device_events) == (0, 1)
    sara, omar = await people(db)
    assert (sara.user_id, omar.user_id) == ("sara", "omar")
    assert await installs(db) == {"install-1": sara.id}  # the install stays Sara's
    assert (omar.first_seen_at, omar.last_seen_at) == (minutes(10), minutes(10))


async def test_server_side_events_make_a_person_without_installs_or_sessions(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event("renewed", at=minutes(0), anonymous_id=None, userId="u-1")], at=minutes(1))
    await derive_everything_received_by(minutes(1))
    [person] = await people(db)
    assert person.user_id == "u-1"
    assert await installs(db) == {}
    assert await sessions(db) == []


async def test_projects_never_share_people(user_client, other_client, frozen_clock, db):
    _, first_key = await create_project(user_client, "One")
    _, second_key = await create_project(other_client, "Two")
    await send(frozen_clock, first_key, [make_event(at=minutes(0), userId="user-1")], at=minutes(1))
    await send(frozen_clock, second_key, [make_event(at=minutes(0), userId="user-1")], at=minutes(1))
    await derive_everything_received_by(minutes(1))
    assert len({person.project_id for person in await people(db)}) == 2


# --- SDK sessions ------------------------------------------------------------------------


async def test_sdk_sessions_add_up_across_runs(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(m), sessionId="s-1") for m in (1, 2)], at=minutes(3))
    await derive_everything_received_by(minutes(3))
    later = [make_event(at=minutes(9), sessionId="s-1", userId="sara"), make_event(at=minutes(10), sessionId="s-1")]
    await send(frozen_clock, key, later, at=minutes(11))
    # A late batch of OLDER events of the same session (the phone was offline).
    await send(frozen_clock, key, [make_event(at=minutes(0), sessionId="s-1")], at=minutes(12))
    await derive_everything_received_by(minutes(12))

    [session] = await sessions(db)
    assert session.source == SessionSource.SDK
    assert (session.started_at, session.ended_at, session.event_count) == (minutes(0), minutes(10), 5)
    # The user of its latest event that has one: the late OLD batch didn't erase it.
    assert session.user_id == "sara"


async def test_the_same_session_id_on_two_installs_is_two_sessions(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    events = [make_event(at=minutes(1), sessionId="copied"), make_event(at=minutes(2), anonymous_id="B", sessionId="copied")]
    await send(frozen_clock, key, events, at=minutes(3))
    await derive_everything_received_by(minutes(3))
    assert [(s.anonymous_id, s.event_count) for s in await sessions(db)] == [("B", 1), ("install-1", 1)]


# --- inferred sessions -------------------------------------------------------------------


async def test_events_without_a_session_id_are_cut_at_30_minute_gaps(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(m)) for m in (0, 10, 20, 90, 95)], at=minutes(96))
    await derive_everything_received_by(minutes(96))
    assert [(s.source, s.started_at, s.ended_at, s.event_count) for s in await sessions(db)] == [
        (SessionSource.INFERRED, minutes(0), minutes(20), 3),
        (SessionSource.INFERRED, minutes(90), minutes(95), 2),
    ]


async def test_a_late_event_in_the_gap_joins_two_sessions(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(m)) for m in (0, 10, 50, 60)], at=minutes(61))
    await derive_everything_received_by(minutes(61))
    assert len(await sessions(db)) == 2  # 10 -> 50 is a 40-minute gap

    await send(frozen_clock, key, [make_event(at=minutes(30))], at=minutes(62))  # arrives late
    await derive_everything_received_by(minutes(62))
    assert [(s.started_at, s.ended_at, s.event_count) for s in await sessions(db)] == [(minutes(0), minutes(60), 5)]


async def test_a_late_event_extends_a_session_and_a_far_one_starts_its_own(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(m)) for m in (100, 110)], at=minutes(111))
    await derive_everything_received_by(minutes(111))
    await send(frozen_clock, key, [make_event(at=minutes(80)), make_event(at=minutes(0))], at=minutes(112))
    await derive_everything_received_by(minutes(112))
    assert [(s.started_at, s.ended_at, s.event_count) for s in await sessions(db)] == [
        (minutes(0), minutes(0), 1),
        (minutes(80), minutes(110), 3),
    ]


async def test_an_inferred_session_keeps_its_last_user(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    events = [make_event(at=minutes(0)), make_event(at=minutes(5), userId="sara"), make_event(at=minutes(6))]
    await send(frozen_clock, key, events, at=minutes(7))
    await derive_everything_received_by(minutes(7))
    [session] = await sessions(db)
    assert session.user_id == "sara"


# --- the watermark -----------------------------------------------------------------------


async def test_events_younger_than_the_lag_wait_for_the_next_run(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))

    report = await derive(minutes(1) + LAG - timedelta(seconds=1))
    assert report.events == 0 and await people(db) == []

    report = await derive(minutes(1) + LAG)
    assert report.events == 1
    assert await db.scalar(select(Watermark.position)) == minutes(1)


async def test_running_again_changes_nothing(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(m), sessionId="s") for m in (0, 1)], at=minutes(2))
    await derive_everything_received_by(minutes(2))
    again = await derive_everything_received_by(minutes(2))
    assert again.events == 0
    [session] = await sessions(db)
    assert session.event_count == 2
    assert len(await people(db)) == 1


async def test_a_full_chunk_never_cuts_a_batch_in_half(user_client, frozen_clock, monkeypatch, db):
    """Chunks of 3, batches of 5 sharing one received_at: every event exactly once."""
    monkeypatch.setattr(settings, "derive_chunk_events", 3)
    _, key = await create_project(user_client)
    for batch in range(4):
        events = [make_event(at=minutes(batch * 10 + i), sessionId="s") for i in range(5)]
        await send(frozen_clock, key, events, at=minutes(batch * 10 + 5))
    report = await derive_everything_received_by(minutes(40))

    assert report.events == 20
    [session] = await sessions(db)
    assert session.event_count == 20


async def test_one_received_at_bigger_than_a_chunk_is_read_whole(user_client, frozen_clock, monkeypatch, db):
    monkeypatch.setattr(settings, "derive_chunk_events", 3)
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(i), sessionId="s") for i in range(7)], at=minutes(8))
    report = await derive_everything_received_by(minutes(8))
    assert (report.events, report.chunks) == (7, 1)
    [session] = await sessions(db)
    assert session.event_count == 7


async def test_quiet_hours_are_jumped_over(user_client, frozen_clock, db):
    """Three batches hours apart, 10-minute windows: 3 chunks, not dozens of empty ones."""
    _, key = await create_project(user_client)
    for hour in (0, 3, 6):
        await send(frozen_clock, key, [make_event(at=minutes(hour * 60))], at=minutes(hour * 60 + 1))
    report = await derive_everything_received_by(minutes(361))
    assert (report.events, report.chunks, report.caught_up) == (3, 3, True)


async def test_a_backlog_continues_in_the_next_run(user_client, frozen_clock, monkeypatch):
    monkeypatch.setattr(settings, "derive_chunk_events", 2)
    _, key = await create_project(user_client)
    for i in range(3):
        await send(frozen_clock, key, [make_event(at=minutes(i))], at=minutes(i) + timedelta(seconds=1))
    first = await derive(minutes(10) + LAG, max_chunks=1)
    assert (first.events, first.caught_up) == (1, False)
    second = await derive(minutes(10) + LAG)
    assert (second.events, second.caught_up) == (2, True)


# --- crashes and two workers ---------------------------------------------------------------


async def test_a_crash_halfway_leaves_nothing_behind(user_client, frozen_clock, monkeypatch, db):
    """People are written, then sessions fail: the rollback takes the people AND the watermark back."""
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0)), make_event(at=minutes(1))], at=minutes(2))

    async def broken(self, project_id, rows):
        raise RuntimeError("the worker died")

    with monkeypatch.context() as patch:
        patch.setattr(derive_service.ChunkDeriver, "_sessions", broken)
        with pytest.raises(RuntimeError):
            await derive_everything_received_by(minutes(2))

    assert await people(db) == []
    # The watermark may have jumped to just BEFORE the batch (an empty
    # window, its own small transaction), never past it.
    assert await db.scalar(select(Watermark.position)) < minutes(2)

    report = await derive_everything_received_by(minutes(2))  # the next run redoes it all
    assert report.events == 2
    assert len(await people(db)) == 1
    assert len(await sessions(db)) == 1


async def test_a_second_worker_skips_while_the_first_holds_the_lock(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))

    async with TestSessionLocal() as other_worker:
        await other_worker.execute(select(func.pg_advisory_lock(DERIVE_LOCK_ID)))
        try:
            report = await derive_everything_received_by(minutes(1))
            assert report.busy and report.events == 0
        finally:
            await other_worker.execute(select(func.pg_advisory_unlock(DERIVE_LOCK_ID)))

    report = await derive_everything_received_by(minutes(1))
    assert report.events == 1


def test_the_lag_must_cover_two_ingest_transactions():
    with pytest.raises(ValueError, match="DERIVE_LAG_SECONDS"):
        Settings(derive_lag_seconds=60, ingest_transaction_timeout_seconds=20)


async def test_the_worker_plans_with_real_values(user_client, frozen_clock, query_counter):
    """The generic-plan trap (derive_service.py): without this, one DELETE went from 2 ms to 650 ms."""
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    query_counter.reset()
    await derive_everything_received_by(minutes(1))
    assert any("force_custom_plan" in statement for statement in query_counter.statements)


async def test_every_ingest_transaction_has_a_time_limit(user_client, frozen_clock, query_counter):
    _, key = await create_project(user_client)
    query_counter.reset()
    await send(frozen_clock, key, [make_event()], at=FROZEN_NOW)
    assert any("transaction_timeout" in statement for statement in query_counter.statements)


# --- random streams: the SQL agrees with the obvious Python ----------------------------------


async def insert_raw(session, project_id: uuid.UUID, rows: list[tuple]) -> None:
    """(anonymous_id, ts, received_at, session_id) rows straight into `events`."""
    await session.execute(
        text(
            "INSERT INTO events (project_id, event_date, id, name, ts, client_ts, received_at, anonymous_id, session_id) "
            "VALUES (:project_id, :event_date, :id, 'e', :ts, :ts, :received_at, :anonymous_id, :session_id)"
        ),
        [
            {
                "project_id": project_id,
                "event_date": ts.date(),
                "id": uuid.uuid4(),
                "ts": ts,
                "received_at": received_at,
                "anonymous_id": anonymous_id,
                "session_id": session_id,
            }
            for anonymous_id, ts, received_at, session_id in rows
        ],
    )
    await session.commit()


@pytest.mark.parametrize("seed", range(12))
async def test_sessions_match_the_reference_whatever_the_arrival_order(seed, user_client, db):
    """
    Random events for 3 installs over 8 hours (gaps short and long), some with
    an SDK session id, arriving in random batches, in random order, with the
    job running between deliveries. The end result must equal computing
    everything at once with app/domain/sessions.py.
    """
    rng = random.Random(seed)
    project, _ = await create_project(user_client)
    project_id = uuid.UUID(project["id"])
    start = datetime(2026, 12, 4, 20, 0, tzinfo=UTC)  # across midnight UTC: two partitions

    events = []
    for install in ("A", "B", "C"):
        moment = start
        for _ in range(rng.randint(1, 25)):
            moment += timedelta(minutes=rng.choice([1, 3, 10, 29, 30, 31, 45, 120]), seconds=rng.randint(0, 59))
            session_id = rng.choice([None, None, None, f"{install}-sdk-{rng.randint(1, 2)}"])
            events.append((install, moment, session_id))
    rng.shuffle(events)

    received = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
    while events:
        size = rng.randint(1, 8)
        delivery, events = events[:size], events[size:]
        received += timedelta(seconds=rng.randint(1, 600))
        async with TestSessionLocal() as session:
            await insert_raw(session, project_id, [(a, ts, received, sid) for a, ts, sid in delivery])
        if rng.random() < 0.5:
            await derive(received + LAG)
    await derive(received + LAG)

    stored = await db.execute(
        select(Event.anonymous_id, Event.ts, Event.session_id).where(Event.project_id == project_id)
    )
    expected_inferred = set()
    expected_sdk = {}
    by_install: dict[str, list[datetime]] = {}
    for anonymous_id, ts, session_id in stored:
        if session_id is None:
            by_install.setdefault(anonymous_id, []).append(ts)
        else:
            first, last, count = expected_sdk.get((session_id, anonymous_id), (ts, ts, 0))
            expected_sdk[(session_id, anonymous_id)] = (min(first, ts), max(last, ts), count + 1)
    for anonymous_id, timestamps in by_install.items():
        for span in sessionize(timestamps):
            expected_inferred.add((anonymous_id, span.started_at, span.ended_at, span.event_count))

    rows = (await db.scalars(select(AppSession).where(AppSession.project_id == project_id))).all()
    actual_inferred = {
        (s.anonymous_id, s.started_at, s.ended_at, s.event_count) for s in rows if s.source == SessionSource.INFERRED
    }
    actual_sdk = {
        (s.sdk_session_id, s.anonymous_id): (s.started_at, s.ended_at, s.event_count)
        for s in rows
        if s.source == SessionSource.SDK
    }
    assert actual_inferred == expected_inferred
    assert actual_sdk == expected_sdk
