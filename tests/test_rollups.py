"""
The rollup job (app/services/rollup_service.py) against the test database:
events go in through POST /v1/batch (or, for the random streams, straight
into the table), the people job runs, then the rollup job.
"""

import random
import uuid
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import func, select, text

from app.models import RollupDailyEventPeople, RollupDailyPeople, RollupHourly, RollupRebuild, Watermark
from app.services import rollup_service
from app.services.rollup_service import ROLLUP_LOCK_ID, WATERMARK_NAME, build_rollups
from tests.batches import make_event
from tests.conftest import API, TestSessionLocal, create_project
from tests.test_derive import LAG, derive, minutes, send


async def roll_up(**options):
    async with TestSessionLocal() as session:
        return await build_rollups(session, **options)


async def process(received_by: datetime, **options):
    """What the worker does each minute, late enough for everything received by `received_by`."""
    await derive(received_by + LAG + timedelta(seconds=1))
    return await roll_up(**options)


async def hourly(db) -> dict[tuple[datetime, str], int]:
    rows = await db.scalars(select(RollupHourly))
    return {(row.hour, row.name): row.events for row in rows}


async def daily_people(db) -> dict[date, int]:
    """Day -> number of person rows (before merges are resolved)."""
    rows = await db.execute(select(RollupDailyPeople.day, func.count()).group_by(RollupDailyPeople.day))
    return dict(rows.all())


def at(year_month_day_hour: str) -> datetime:
    """'2026-12-04 18:30' in UTC."""
    return datetime.fromisoformat(year_month_day_hour).replace(tzinfo=UTC)


# --- local time ------------------------------------------------------------------------


async def test_events_are_counted_in_the_projects_local_hours_and_days(user_client, frozen_clock, db):
    """Karachi is UTC+5: 18:30 UTC is 23:30 on the 4th there, 19:30 UTC is 00:30 on the 5th."""
    _, key = await create_project(user_client, time_zone="Asia/Karachi")
    await send(frozen_clock, key, [make_event(at=at("2026-12-04 18:30")), make_event(at=at("2026-12-04 19:30"))], at=at("2026-12-04 20:00"))
    report = await process(at("2026-12-04 20:00"))

    assert (report.events, report.caught_up, report.without_person) == (2, True, 0)
    assert await hourly(db) == {
        (datetime(2026, 12, 4, 23), "app_opened"): 1,
        (datetime(2026, 12, 5, 0), "app_opened"): 1,
    }
    assert await daily_people(db) == {date(2026, 12, 4): 1, date(2026, 12, 5): 1}


async def test_a_half_hour_time_zone_has_its_own_hours(user_client, frozen_clock, db):
    """Kolkata is UTC+5:30: a UTC hour is split between two local hours."""
    _, key = await create_project(user_client, time_zone="Asia/Kolkata")
    await send(frozen_clock, key, [make_event(at=minutes(10)), make_event(at=minutes(40))], at=minutes(41))
    await process(minutes(41))
    assert await hourly(db) == {
        (datetime(2026, 12, 5, 15), "app_opened"): 1,  # 10:10 UTC = 15:40
        (datetime(2026, 12, 5, 16), "app_opened"): 1,  # 10:40 UTC = 16:10
    }


# --- incremental -----------------------------------------------------------------------


async def test_a_late_event_adds_to_its_old_bucket(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event("purchase", at=minutes(0)), make_event("purchase", at=minutes(5))], at=minutes(6))
    await process(minutes(6))
    # A phone offline since Thursday morning comes back.
    await send(frozen_clock, key, [make_event("purchase", at=at("2026-12-03 09:15"), anonymous_id="offline")], at=minutes(30))
    await send(frozen_clock, key, [make_event("purchase", at=minutes(29))], at=minutes(30))
    report = await process(minutes(30))

    assert report.events == 2
    assert await hourly(db) == {
        (datetime(2026, 12, 5, 10), "purchase"): 3,  # 2 + 1, added
        (datetime(2026, 12, 3, 9), "purchase"): 1,
    }
    assert await daily_people(db) == {date(2026, 12, 5): 1, date(2026, 12, 3): 1}


async def test_the_oldest_and_the_newest_event_ingest_accepts_are_both_read(user_client, frozen_clock, db):
    """
    Phase 8: both jobs read only the event_date partitions that ingest's
    rules allow for the window (31 days back, 24 h ahead). The two edges must
    still be read, by the people job AND the rollup job.
    """
    _, key = await create_project(user_client)
    received = minutes(30)
    oldest = received - timedelta(days=31) + timedelta(minutes=1)
    newest = received + timedelta(hours=24) - timedelta(minutes=1)
    await send(frozen_clock, key, [make_event(at=oldest, anonymous_id="old"), make_event(at=newest, anonymous_id="new")], at=received)
    report = await process(received)

    assert (report.events, report.without_person) == (2, 0)
    assert await hourly(db) == {
        (oldest.replace(minute=0, tzinfo=None), "app_opened"): 1,
        (newest.replace(minute=0, tzinfo=None), "app_opened"): 1,
    }


async def test_rollups_never_pass_the_people_job(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))

    report = await roll_up()  # the people job never ran: no watermark to follow
    assert (report.events, report.caught_up) == (0, True)
    assert await hourly(db) == {}

    await derive(minutes(1) + LAG + timedelta(seconds=1))
    await send(frozen_clock, key, [make_event(at=minutes(9))], at=minutes(10))  # after the people job's run
    report = await roll_up()
    assert report.events == 1  # only the event the people job has seen
    people_position = await db.scalar(select(Watermark.position).where(Watermark.name == "people_and_sessions"))
    assert report.position == people_position


async def test_running_again_changes_nothing(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0)), make_event("purchase", at=minutes(1))], at=minutes(2))
    await process(minutes(2))
    before = (await hourly(db), await daily_people(db))
    again = await roll_up()
    assert (again.events, again.windows) == (0, 0)
    assert (await hourly(db), await daily_people(db)) == before


async def test_one_person_one_event_name_per_day_in_the_event_people_table(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    events = [make_event("purchase", at=minutes(n)) for n in range(5)] + [make_event("app_opened", at=minutes(6))]
    await send(frozen_clock, key, events, at=minutes(7))
    await process(minutes(7))
    rows = (await db.execute(select(RollupDailyEventPeople.name, RollupDailyEventPeople.day))).all()
    assert sorted(rows) == [("app_opened", date(2026, 12, 5)), ("purchase", date(2026, 12, 5))]
    assert (await db.scalars(select(RollupDailyPeople.events))).all() == [6]


async def test_quiet_hours_are_jumped_over(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=at("2026-12-03 08:00"))], at=at("2026-12-03 08:01"))
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    report = await process(minutes(1))
    # Two windows with events; the ~50 empty hours between them cost one jump, not 50 steps.
    assert (report.events, report.windows, report.caught_up) == (2, 2, True)


async def test_a_backlog_continues_in_the_next_run(user_client, frozen_clock):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(100))], at=minutes(101))  # 100 minutes later: two windows
    await derive(minutes(101) + LAG + timedelta(seconds=1))

    first = await roll_up(max_windows=1)
    assert (first.events, first.caught_up) == (1, False)
    second = await roll_up(max_windows=1)
    assert (second.events, second.caught_up) == (1, True)


async def test_a_crash_halfway_leaves_nothing_behind(user_client, frozen_clock, monkeypatch, db):
    """The counts are written, then the watermark fails: both roll back, and the next run counts once."""
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0)), make_event(at=minutes(1))], at=minutes(2))
    await derive(minutes(2) + LAG + timedelta(seconds=1))

    def crash(*args, **kwargs):
        raise RuntimeError("the worker died between the counts and the watermark")

    real_insert = rollup_service.insert
    monkeypatch.setattr(rollup_service, "insert", crash)
    with pytest.raises(RuntimeError):
        await roll_up()
    assert await hourly(db) == {}
    assert await db.scalar(select(Watermark).where(Watermark.name == WATERMARK_NAME)) is None

    monkeypatch.setattr(rollup_service, "insert", real_insert)
    report = await roll_up()
    assert report.events == 2
    assert await hourly(db) == {(datetime(2026, 12, 5, 10), "app_opened"): 2}


async def test_a_second_worker_skips_while_the_first_holds_the_lock(user_client, frozen_clock, db):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await derive(minutes(1) + LAG + timedelta(seconds=1))
    async with TestSessionLocal() as first_worker:
        await first_worker.execute(select(func.pg_advisory_xact_lock(ROLLUP_LOCK_ID)))
        report = await roll_up()
        assert (report.busy, report.events) == (True, 0)
        await first_worker.rollback()
    assert (await roll_up()).events == 1


async def test_the_worker_plans_with_real_values(user_client, frozen_clock, query_counter):
    _, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await derive(minutes(1) + LAG + timedelta(seconds=1))
    query_counter.reset()
    await roll_up()
    assert any("plan_cache_mode = force_custom_plan" in statement for statement in query_counter.statements)


# --- time zone changes -----------------------------------------------------------------


async def test_changing_the_time_zone_counts_the_project_again(user_client, frozen_clock, db):
    project, key = await create_project(user_client)  # UTC
    await send(frozen_clock, key, [make_event(at=at("2026-12-04 20:00"))], at=at("2026-12-04 20:01"))
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await process(minutes(1))
    assert set(await hourly(db)) == {(datetime(2026, 12, 4, 20), "app_opened"), (datetime(2026, 12, 5, 10), "app_opened")}

    response = await user_client.patch(f"{API}/projects/{project['id']}", json={"timeZone": "Asia/Karachi"})
    assert response.status_code == 200, response.text
    assert await db.scalar(select(func.count()).select_from(RollupRebuild)) == 1

    report = await roll_up()
    assert report.rebuilt_projects == 1
    assert await hourly(db) == {
        (datetime(2026, 12, 5, 1), "app_opened"): 1,  # 20:00 UTC on the 4th = 01:00 on the 5th in Karachi
        (datetime(2026, 12, 5, 15), "app_opened"): 1,
    }
    assert await daily_people(db) == {date(2026, 12, 5): 1}
    assert await db.scalar(select(func.count()).select_from(RollupRebuild)) == 0


async def test_events_after_a_rebuild_are_added_once(user_client, frozen_clock, db):
    """The rebuild counts up to the watermark; the window after it adds the rest."""
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await process(minutes(1))
    await user_client.patch(f"{API}/projects/{project['id']}", json={"timeZone": "Asia/Karachi"})
    await send(frozen_clock, key, [make_event(at=minutes(20))], at=minutes(21))
    report = await process(minutes(21))
    assert (report.rebuilt_projects, report.events) == (1, 1)
    assert await hourly(db) == {(datetime(2026, 12, 5, 15), "app_opened"): 2}


async def test_the_same_time_zone_again_rebuilds_nothing(user_client, frozen_clock, db):
    project, _ = await create_project(user_client, time_zone="Asia/Karachi")
    response = await user_client.patch(f"{API}/projects/{project['id']}", json={"timeZone": "Asia/Karachi"})
    assert response.status_code == 200
    assert await db.scalar(select(func.count()).select_from(RollupRebuild)) == 0


async def test_a_rebuild_leaves_other_projects_alone(user_client, frozen_clock, db):
    first, first_key = await create_project(user_client, name="First")
    _, second_key = await create_project(user_client, name="Second")
    await send(frozen_clock, first_key, [make_event(at=minutes(0))], at=minutes(1))
    await send(frozen_clock, second_key, [make_event(at=minutes(0))], at=minutes(1))
    await process(minutes(1))
    await user_client.patch(f"{API}/projects/{first['id']}", json={"timeZone": "Asia/Karachi"})
    await roll_up()
    assert sorted((await hourly(db)).keys()) == [
        (datetime(2026, 12, 5, 10), "app_opened"),  # Second, still UTC
        (datetime(2026, 12, 5, 15), "app_opened"),  # First, now Karachi
    ]


# --- random streams: the rollups agree with counting the raw events --------------------------

NAMES = ["app_opened", "purchase", "screen_view"]
INSTALLS = ["A", "B", "C", "D", "E"]
USERS = [None, None, None, "u1", "u2"]


async def insert_raw(project_id: uuid.UUID, rows: list[dict]) -> None:
    async with TestSessionLocal() as session:
        await session.execute(
            text(
                "INSERT INTO events (project_id, event_date, id, name, ts, client_ts, received_at, anonymous_id, user_id) "
                "VALUES (:project_id, :event_date, :id, :name, :ts, :ts, :received_at, :anonymous_id, :user_id)"
            ),
            [{"project_id": project_id, "event_date": row["ts"].date(), "id": uuid.uuid4(), **row} for row in rows],
        )
        await session.commit()


# The person of each event from the FINAL people tables (Phase 3's rule),
# then the day's people: what the rollups must agree with after merges.
PEOPLE_ORACLE = """
SELECT CAST(e.ts AT TIME ZONE :time_zone AS date) AS day, e.name,
       COALESCE(merged.merged_into_id, merged.id) AS person_id
FROM events AS e
LEFT JOIN people AS user_person ON user_person.project_id = e.project_id AND user_person.user_id = e.user_id
LEFT JOIN identities AS install ON install.project_id = e.project_id AND install.anonymous_id = e.anonymous_id
JOIN people AS merged ON merged.id = COALESCE(user_person.id, install.person_id)
WHERE e.project_id = :project_id
"""

RESOLVED_DAILY = """
SELECT r.day, COALESCE(p.merged_into_id, r.person_id) FROM rollup_daily_people AS r
JOIN people AS p ON p.id = r.person_id WHERE r.project_id = :project_id
"""

RESOLVED_EVENT_PEOPLE = """
SELECT r.day, r.name, COALESCE(p.merged_into_id, r.person_id) FROM rollup_daily_event_people AS r
JOIN people AS p ON p.id = r.person_id WHERE r.project_id = :project_id
"""


@pytest.mark.parametrize("seed", range(8))
async def test_rollups_match_the_raw_events_whatever_the_arrival_order(seed, user_client, db):
    """
    Random events (5 installs, some logging in as one of 2 users, so people
    merge), spread over 3 days, arriving in random batches and order, with
    both jobs running between deliveries. In the end, the rollups must equal
    counting the raw events directly, in Karachi time.
    """
    rng = random.Random(seed)
    project, _ = await create_project(user_client, time_zone="Asia/Karachi")
    project_id = uuid.UUID(project["id"])
    zone = ZoneInfo("Asia/Karachi")

    events = []
    for _ in range(rng.randint(40, 120)):
        install = rng.choice(INSTALLS)
        events.append(
            {
                "name": rng.choice(NAMES),
                # Dec 2 12:00 to Dec 5 08:00 UTC: four Karachi days, across midnights.
                "ts": datetime(2026, 12, 2, 12, tzinfo=UTC) + timedelta(minutes=rng.randint(0, 68 * 60)),
                "anonymous_id": install,
                "user_id": rng.choice(USERS) if install in "ABC" else None,
            }
        )
    rng.shuffle(events)

    received = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
    pending = list(events)
    while pending:
        size = rng.randint(1, 10)
        delivery, pending = pending[:size], pending[size:]
        received += timedelta(seconds=rng.randint(1, 900))
        await insert_raw(project_id, [{**row, "received_at": received} for row in delivery])
        if rng.random() < 0.4:
            await derive(received + LAG)
            await roll_up(max_windows=rng.randint(1, 3))
    await process(received)

    expected_hourly = Counter(
        (row["ts"].astimezone(zone).replace(minute=0, tzinfo=None), row["name"]) for row in events
    )
    assert await hourly(db) == dict(expected_hourly)

    truth = (await db.execute(text(PEOPLE_ORACLE), {"project_id": project_id, "time_zone": "Asia/Karachi"})).all()
    assert len(truth) == len(events)  # every event has a person
    params = {"project_id": project_id}
    assert set((await db.execute(text(RESOLVED_DAILY), params)).all()) == {(day, person) for day, _, person in truth}
    assert set((await db.execute(text(RESOLVED_EVENT_PEOPLE), params)).all()) == set(truth)
