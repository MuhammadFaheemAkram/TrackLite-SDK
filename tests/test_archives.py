"""
Retention (Phase 6, app/services/archive_service.py): closed days archived
to files, days past retention dropped (whole partition) or deleted (one
project's rows), the rollups kept, and the API that shows it.

Old events go in through POST /v1/batch with the clock set back to their
day (ingest creates the missing partition), then the clock returns to
2026-12-05 and the job runs. Partitions before 2026-11-04 are removed
after each test.

No test here keeps a database transaction open while the job runs:
DETACH ... CONCURRENTLY waits for every transaction that could still see
the partition, and an idle one would make it wait for ever.
"""

import gzip
import hashlib
import json
import uuid
from datetime import UTC, date, datetime

import pytest
from sqlalchemy import func, select, text

from app.models import EventArchive, Project, RollupHourly
from app.services import archive_service
from app.services.archive_service import ARCHIVE_LOCK_ID, ArchiveMismatchError, apply_retention, first_open_day, write_archive
from app.services.partitions import partition_name
from tests.batches import FROZEN_NOW, make_event
from tests.conftest import API, TestSessionLocal, add_member, create_project, test_engine
from tests.test_derive import derive, send
from tests.test_rollups import roll_up

TODAY = FROZEN_NOW.date()  # 2026-12-05: closed days are 2026-11-02 and before


pytestmark = pytest.mark.usefixtures("drop_old_partitions")


def noon(day: date, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, 12, minute, tzinfo=UTC)


async def send_on(frozen_clock, key: str, day: date, events: list[dict]) -> None:
    """The events as sent on `day` at noon (each event a minute apart), received right then."""
    timed = [{**event, "timestamp": noon(day, i).isoformat().replace("+00:00", "Z")} for i, event in enumerate(events)]
    await send(frozen_clock, key, timed, at=noon(day, len(events)))
    frozen_clock.instant = FROZEN_NOW


async def run():
    return await apply_retention(TestSessionLocal, TODAY)


async def set_retention(client, project: dict, days: int) -> None:
    response = await client.patch(f"{API}/projects/{project['id']}", json={"retentionDays": days})
    assert response.status_code == 200, response.text


async def count_rows(day: date, project: dict | None = None) -> int | None:
    """Events in that day's partition (of one project), None if the partition is gone."""
    async with TestSessionLocal() as session:
        exists = await session.scalar(text("SELECT to_regclass(:name)"), {"name": partition_name(day)})
        if exists is None:
            return None
        sql = f"SELECT count(*) FROM {partition_name(day)}"
        if project is not None:
            return await session.scalar(text(sql + " WHERE project_id = :p"), {"p": uuid.UUID(project["id"])})
        return await session.scalar(text(sql))


async def status(client, project: dict) -> dict:
    response = await client.get(f"{API}/projects/{project['id']}/archives")
    assert response.status_code == 200, response.text
    return response.json()


async def hourly_total(project: dict) -> int:
    async with TestSessionLocal() as session:
        return await session.scalar(
            select(func.coalesce(func.sum(RollupHourly.events), 0)).where(RollupHourly.project_id == uuid.UUID(project["id"]))
        )


async def build_people_and_rollups() -> None:
    await derive(FROZEN_NOW)
    await roll_up()


# --- the days ---------------------------------------------------------------------------


def test_a_day_closes_when_no_event_can_reach_it_any_more():
    # 31 days of accepted age + 1 day of margin: the 3rd of November is still open on the 5th of December
    assert first_open_day(date(2026, 12, 5)) == date(2026, 11, 3)


# --- archiving --------------------------------------------------------------------------


async def test_closed_days_are_archived_once_and_the_file_holds_every_event(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send_on(frozen_clock, key, date(2026, 11, 2), [make_event("purchase", properties={"plan": "pro"}), make_event()])
    await send_on(frozen_clock, key, date(2026, 11, 3), [make_event()])  # not closed yet

    report = await run()
    assert (report.archived_files, report.archived_events) == (1, 2)
    again = await run()
    assert (again.archived_files, again.dropped_partitions, again.deleted_days) == (0, 0, 0)

    body = await status(user_client, project)
    assert body["retentionDays"] == 90
    [archive] = body["archives"]
    assert (archive["day"], archive["events"], archive["deletedAt"], archive["rewrittenAt"]) == ("2026-11-02", 2, None, None)

    response = await user_client.get(f"{API}/projects/{project['id']}/archives/2026-11-02")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/gzip"
    assert hashlib.sha256(response.content).hexdigest() == archive["sha256"] == response.headers["x-archive-sha256"]
    assert len(response.content) == archive["bytes"]
    lines = [json.loads(line) for line in gzip.decompress(response.content).splitlines()]
    assert [(line["name"], line["ts"], line["properties"]) for line in lines] == [
        ("purchase", "2026-11-02T12:00:00Z", {"plan": "pro"}),
        ("app_opened", "2026-11-02T12:01:00Z", {}),
    ]
    assert lines[0]["anonymousId"] == "install-1"
    assert lines[0]["context"]["sdkName"] == "tracklite-android"
    # Still in PostgreSQL too: 90 days of retention.
    assert await count_rows(date(2026, 11, 2)) == 2


async def test_the_same_day_written_twice_gives_the_same_bytes(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send_on(frozen_clock, key, date(2026, 11, 1), [make_event(), make_event("purchase")])
    project_id = uuid.UUID(project["id"])
    async with TestSessionLocal() as session:
        first = await write_archive(session, project_id, date(2026, 11, 1))
        second = await write_archive(session, project_id, date(2026, 11, 1))
    assert first == second
    assert first.lines == 2


# --- drop and delete --------------------------------------------------------------------


async def test_days_past_every_retention_are_dropped_and_one_projects_days_are_deleted(user_client, frozen_clock):
    """
    A keeps 90 days (from 2026-09-06), B keeps 35 (from 2026-10-31).
        2026-08-20  past both       -> the partition is DROPPED
        2026-09-20  past B only     -> B's rows are DELETEd, A's stay
        2026-10-31  kept by both
    The rollups (the charts) keep every day.
    """
    a, a_key = await create_project(user_client, name="App A")
    b, b_key = await create_project(user_client, name="App B")
    await set_retention(user_client, b, 35)
    for day in (date(2026, 8, 20), date(2026, 9, 20), date(2026, 10, 31)):
        await send_on(frozen_clock, a_key, day, [make_event(), make_event("purchase")])
        await send_on(frozen_clock, b_key, day, [make_event()])
    await build_people_and_rollups()
    charts = (await hourly_total(a), await hourly_total(b))
    assert charts == (6, 3)

    report = await run()
    assert (report.archived_files, report.archived_events) == (6, 9)
    assert report.dropped_partitions == 1
    assert (report.deleted_days, report.deleted_events) == (1, 1)

    assert await count_rows(date(2026, 8, 20)) is None
    assert (await count_rows(date(2026, 9, 20), a), await count_rows(date(2026, 9, 20), b)) == (2, 0)
    assert await count_rows(date(2026, 10, 31)) == 3
    assert (await hourly_total(a), await hourly_total(b)) == charts

    a_status, b_status = await status(user_client, a), await status(user_client, b)
    assert (a_status["eventsKeptFrom"], b_status["eventsKeptFrom"]) == ("2026-09-06", "2026-10-31")
    assert [(x["day"], x["deletedAt"] is not None) for x in b_status["archives"]] == [
        ("2026-10-31", False),
        ("2026-09-20", True),
        ("2026-08-20", True),
    ]
    assert [(x["day"], x["deletedAt"] is not None) for x in a_status["archives"]] == [
        ("2026-10-31", False),
        ("2026-09-20", False),
        ("2026-08-20", True),
    ]
    # The archive of a dropped day can still be downloaded.
    response = await user_client.get(f"{API}/projects/{b['id']}/archives/2026-08-20")
    assert response.status_code == 200
    assert len(gzip.decompress(response.content).splitlines()) == 1

    again = await run()
    assert (again.archived_files, again.dropped_partitions, again.deleted_days) == (0, 0, 0)


async def test_a_longer_retention_does_not_bring_deleted_days_back(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await set_retention(user_client, project, 35)
    await send_on(frozen_clock, key, date(2026, 9, 20), [make_event()])
    await run()
    assert (await status(user_client, project))["eventsKeptFrom"] == "2026-10-31"

    await set_retention(user_client, project, 400)
    await run()
    body = await status(user_client, project)
    assert (body["retentionDays"], body["eventsKeptFrom"]) == (400, "2026-10-31")


async def test_nothing_is_marked_or_deleted_before_it_is_archived(user_client, frozen_clock, monkeypatch):
    """Archiving fails: no partition goes, no row goes, events_kept_from stays empty."""
    project, key = await create_project(user_client)
    await set_retention(user_client, project, 35)
    await send_on(frozen_clock, key, date(2026, 9, 20), [make_event()])

    async def broken(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(archive_service, "write_archive", broken)
    with pytest.raises(OSError):
        await run()
    assert await count_rows(date(2026, 9, 20)) == 1
    assert (await status(user_client, project))["eventsKeptFrom"] is None
    # The lock was released: the next run (disk fixed) does it all.
    monkeypatch.undo()
    report = await run()
    assert (report.archived_files, report.dropped_partitions) == (1, 1)


@pytest.mark.parametrize("path", ["drop", "delete"])
async def test_an_event_that_is_not_in_the_archive_stops_the_job(path, user_client, frozen_clock):
    """
    Something wrote to a closed day after it was archived (can't happen, by
    the rules; checked anyway): neither DROP nor DELETE takes the day.
    """
    project, key = await create_project(user_client, name="Short")
    if path == "delete":
        await create_project(user_client, name="Keeps everything")  # its 90 days keep the partition
    await send_on(frozen_clock, key, date(2026, 9, 20), [make_event()])
    await set_retention(user_client, project, 400)
    await run()  # archived, nothing due

    async with TestSessionLocal() as session:
        await session.execute(
            text(
                "INSERT INTO events (project_id, event_date, id, name, ts, client_ts, received_at, anonymous_id) "
                "VALUES (:p, '2026-09-20', :id, 'late', '2026-09-20 15:00Z', '2026-09-20 15:00Z', now(), 'x')"
            ),
            {"p": uuid.UUID(project["id"]), "id": uuid.uuid4()},
        )
        await session.commit()
    await set_retention(user_client, project, 35)
    with pytest.raises(ArchiveMismatchError):
        await run()
    assert await count_rows(date(2026, 9, 20)) == 2


async def test_a_second_run_skips_while_the_first_holds_the_lock(user_client, frozen_clock):
    async with test_engine.connect() as holder:
        await holder.execute(select(func.pg_advisory_lock(ARCHIVE_LOCK_ID)))
        await holder.commit()  # a SESSION lock outlives the transaction (the connection stays ours)
        try:
            report = await run()
        finally:
            await holder.execute(select(func.pg_advisory_unlock(ARCHIVE_LOCK_ID)))
            await holder.commit()
    assert report.busy


# --- the rollups after a time-zone change -------------------------------------------------


async def test_a_time_zone_change_keeps_the_rollups_of_deleted_days(user_client, frozen_clock):
    """Days whose raw events are gone can't be recounted: their rows stay, in the OLD zone."""
    project, key = await create_project(user_client)  # UTC
    await set_retention(user_client, project, 35)
    await send_on(frozen_clock, key, date(2026, 9, 20), [make_event()])
    await send_on(frozen_clock, key, date(2026, 11, 20), [make_event()])
    await build_people_and_rollups()
    await run()
    assert await count_rows(date(2026, 9, 20)) is None

    response = await user_client.patch(f"{API}/projects/{project['id']}", json={"timeZone": "Asia/Karachi"})
    assert response.status_code == 200
    await roll_up()
    async with TestSessionLocal() as session:
        hours = sorted(await session.scalars(select(RollupHourly.hour).where(RollupHourly.project_id == uuid.UUID(project["id"]))))
    assert hours == [
        datetime(2026, 9, 20, 12),  # deleted day: kept, UTC hours
        datetime(2026, 11, 20, 17),  # still raw: recounted, Karachi hours
    ]


# --- the API ------------------------------------------------------------------------------


async def test_members_see_the_status_and_only_owners_download(user_client, other_client, frozen_clock):
    project, key = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com")
    await send_on(frozen_clock, key, date(2026, 11, 1), [make_event()])
    await run()

    assert len((await status(other_client, project))["archives"]) == 1
    response = await other_client.get(f"{API}/projects/{project['id']}/archives/2026-11-01")
    assert (response.status_code, response.json()["code"]) == (403, "FORBIDDEN")
    response = await user_client.get(f"{API}/projects/{project['id']}/archives/2026-10-01")
    assert (response.status_code, response.json()["code"]) == (404, "NOT_FOUND")


async def test_a_missing_file_is_404_not_a_crash(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send_on(frozen_clock, key, date(2026, 11, 1), [make_event()])
    await run()
    async with TestSessionLocal() as session:
        archive = await session.scalar(select(EventArchive))
    path = archive_service.resolve(archive_service.settings.archive_dir, archive.path)
    path.unlink()
    response = await user_client.get(f"{API}/projects/{project['id']}/archives/2026-11-01")
    assert (response.status_code, response.json()["code"]) == (404, "NOT_FOUND")


async def test_a_new_project_keeps_the_default_retention(user_client):
    project, _ = await create_project(user_client)
    assert project["retentionDays"] == 90
    async with TestSessionLocal() as session:
        assert await session.scalar(select(Project.events_kept_from)) is None
    # No old partition at all: every closed day is (trivially) archived, so
    # the 90 days are marked anyway; nothing was there to delete.
    report = await run()
    assert (report.archived_files, report.dropped_partitions, report.deleted_days) == (0, 0, 0)
    assert (await status(user_client, project))["eventsKeptFrom"] == "2026-09-06"


@pytest.mark.parametrize("days", [34, 401])
async def test_retention_out_of_range_is_422(days, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.patch(f"{API}/projects/{project['id']}", json={"retentionDays": days})
    assert response.status_code == 422
