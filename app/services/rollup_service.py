"""
ROLLUPS (Phase 4): the worker adds new events to the pre-counted tables
(app/models/rollups.py), so charts read thousands of small rows instead of
millions of events.

    every minute at :50 (app/jobs/maintenance_jobs.py):
        build_rollups(db)
            1. lock                 pg_try_advisory_xact_lock(7303): one worker at a time
            2. rebuilds             projects whose time zone changed: counted again from scratch
                                    (from the oldest day still raw, Phase 6)
            3. windows              the events received after the watermark, one window
                                    (60 minutes of arrival time) per statement:
                                    ONE SQL statement reads them once and adds them
                                    to all three tables
            4. watermark            moved in the same transaction, then COMMIT


INCREMENTAL, AND WHY LATE EVENTS ARE EASY HERE
----------------------------------------------
A phone offline since Monday sends Monday's events on Thursday. They are
received on Thursday, so they are in Thursday's window, but they are added
to MONDAY's buckets:

    INSERT ... ON CONFLICT (project_id, hour, name)
    DO UPDATE SET events = rollup_hourly.events + excluded.events

Every rollup here is either a SUM (counts: + n) or a SET (people: insert
the row if it isn't there). Both can take new events in any order, so a
late event only touches the buckets it belongs to, and nothing is
recomputed. (Phase 3's inferred sessions were different: an island can't
be patched.)

Exactly once: the watermark moves in the same transaction as the + n. A
crash rolls back both, and the next run adds the same events again, once.


IT WAITS FOR THE PEOPLE JOB
---------------------------
A rollup row needs the event's PERSON, which Phase 3's job decides. So
this job never reads past Phase 3's watermark (which itself stays 2
minutes behind arrival, the commit-order rule). It runs at :50, ten seconds
after the people job (at :40), so a minute's events are usually in both
within the same minute.

THE PERSON OF AN EVENT, in SQL (Phase 3's rule):
    COALESCE(the person with the event's user_id, the person of its install)


ONE SCAN, THREE TABLES
----------------------
The statement below is a CTE `new` (the window's events, each with its local
time and person) and three INSERTs that read it. PostgreSQL runs every
data-modifying CTE exactly once, and `new` is read three times but scanned
from `events` only once.
"""

import logging
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import delete, func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models import Event, Project, RollupDailyEventPeople, RollupDailyPeople, RollupHourly, RollupRebuild, Watermark
from app.services.derive_service import BEGINNING
from app.services.derive_service import WATERMARK_NAME as PEOPLE_WATERMARK
from app.services.partitions import event_days_received_between

logger = logging.getLogger(__name__)

ROLLUP_LOCK_ID = 7303
WATERMARK_NAME = "rollups"

# {events} is one of the two WHERE clauses below (never user input).
ROLLUP_SQL = """
WITH new AS (
    SELECT e.project_id,
           e.name,
           -- The project's wall clock: 2026-12-05 19:30 UTC is 2026-12-06 00:30 in Karachi.
           (e.ts AT TIME ZONE p.time_zone) AS local_ts,
           COALESCE(user_person.id, install.person_id) AS person_id
    FROM events AS e
    JOIN projects AS p ON p.id = e.project_id
    LEFT JOIN people AS user_person
           ON user_person.project_id = e.project_id AND user_person.user_id = e.user_id
    LEFT JOIN identities AS install
           ON install.project_id = e.project_id AND install.anonymous_id = e.anonymous_id
    WHERE {events}
),
hourly AS (
    INSERT INTO rollup_hourly (project_id, hour, name, events)
    SELECT project_id, date_trunc('hour', local_ts), name, count(*)
    FROM new
    GROUP BY 1, 2, 3
    ON CONFLICT (project_id, hour, name)
    DO UPDATE SET events = rollup_hourly.events + excluded.events
    RETURNING 1
),
daily_people AS (
    INSERT INTO rollup_daily_people (project_id, day, person_id, events)
    SELECT project_id, CAST(local_ts AS date), person_id, count(*)
    FROM new
    WHERE person_id IS NOT NULL
    GROUP BY 1, 2, 3
    ON CONFLICT (project_id, day, person_id)
    DO UPDATE SET events = rollup_daily_people.events + excluded.events
    RETURNING 1
),
event_people AS (
    INSERT INTO rollup_daily_event_people (project_id, name, day, person_id)
    SELECT DISTINCT project_id, name, CAST(local_ts AS date), person_id
    FROM new
    WHERE person_id IS NOT NULL
    ON CONFLICT DO NOTHING
    RETURNING 1
)
SELECT (SELECT count(*) FROM new) AS events,
       (SELECT count(*) FROM new WHERE person_id IS NULL) AS without_person,
       (SELECT count(*) FROM hourly) AS hourly_rows
"""

# A window of arrival time (every project). The event_date bound only lets
# PostgreSQL skip the partitions that can't hold such events (Phase 8:
# partitions.event_days_received_between).
WINDOW = (
    "e.received_at > :after AND e.received_at <= :until"
    " AND e.event_date BETWEEN :first_event_date AND :last_event_date"
)
# A rebuild: every event of one project that the rollups had already counted.
ONE_PROJECT = "e.project_id = :project_id AND e.received_at <= :until"
# ...when Phase 6's retention has deleted its oldest days: only the local
# days from :first_day on (in the NEW zone), all of which are still raw.
ONE_PROJECT_FROM = (
    ONE_PROJECT + " AND e.event_date >= :kept_from AND e.ts >= (CAST(:first_day AS timestamp) AT TIME ZONE p.time_zone)"
)


@dataclass
class RollupReport:
    windows: int = 0
    events: int = 0
    rebuilt_projects: int = 0
    without_person: int = 0
    busy: bool = False
    caught_up: bool = False
    position: datetime | None = None
    seconds: float = 0.0


async def read_position(db: AsyncSession, name: str) -> datetime | None:
    return await db.scalar(select(Watermark.position).where(Watermark.name == name))


async def rolled_up_to(db: AsyncSession) -> datetime | None:
    """Every event received up to this moment is in the rollups (None: the job never ran)."""
    return await read_position(db, WATERMARK_NAME)


async def request_rebuild(db: AsyncSession, project_id) -> None:
    """Called when a project's time zone changes. The caller commits."""
    statement = insert(RollupRebuild).values(project_id=project_id)
    statement = statement.on_conflict_do_update(
        index_elements=[RollupRebuild.project_id], set_={"requested_at": func.now()}
    )
    await db.execute(statement)


async def build_rollups(db: AsyncSession, max_windows: int | None = None) -> RollupReport:
    """Add every new event (up to the people job's watermark) to the rollups. Each window commits."""
    started = time.perf_counter()
    report = RollupReport()
    if max_windows is None:
        max_windows = settings.rollup_max_windows_per_run

    while report.windows < max_windows:
        done = await _one_step(db, report)
        if done:
            break

    report.seconds = time.perf_counter() - started
    if report.without_person:
        # Shouldn't happen (the people job ran first); counted, not hidden.
        logger.warning("Rollups: %d event(s) had no person yet and count only as events", report.without_person)
    return report


async def _rebuild(db: AsyncSession, project_id, position: datetime, report: RollupReport) -> None:
    """
    Count one project again (its time zone changed).

    Phase 6: raw events before projects.events_kept_from have been deleted
    (archived), so they can't be counted again. Their rollup rows are KEPT,
    cut at the OLD zone's midnight, and only the days from the first local
    day that is entirely still raw (events_kept_from + 1) are recounted. A
    zone is up to 14 hours from UTC, so that day's events all fall on
    events_kept_from or later.
    """
    kept_from = await db.scalar(select(Project.events_kept_from).where(Project.id == project_id))
    if kept_from is None:
        for table in (RollupHourly, RollupDailyPeople, RollupDailyEventPeople):
            await db.execute(delete(table).where(table.project_id == project_id))
        events, values = ONE_PROJECT, {"project_id": project_id, "until": position}
    else:
        first_day = kept_from + timedelta(days=1)
        midnight = datetime(first_day.year, first_day.month, first_day.day)  # local wall-clock time
        await db.execute(delete(RollupHourly).where(RollupHourly.project_id == project_id, RollupHourly.hour >= midnight))
        for table in (RollupDailyPeople, RollupDailyEventPeople):
            await db.execute(delete(table).where(table.project_id == project_id, table.day >= first_day))
        events = ONE_PROJECT_FROM
        values = {"project_id": project_id, "until": position, "kept_from": kept_from, "first_day": midnight}
    if position > BEGINNING:
        counted = (await db.execute(text(ROLLUP_SQL.format(events=events)), values)).one()
        report.without_person += counted.without_person


async def _one_step(db: AsyncSession, report: RollupReport) -> bool:
    """One transaction: rebuilds (if any) + one window. Returns True when there's nothing more to do."""
    locked = await db.scalar(select(func.pg_try_advisory_xact_lock(ROLLUP_LOCK_ID)))
    if not locked:
        await db.rollback()
        report.busy = True
        return True
    # Plan each statement with its real values (Phase 3's generic-plan lesson).
    await db.execute(text("SET LOCAL plan_cache_mode = force_custom_plan"))

    position = await read_position(db, WATERMARK_NAME) or BEGINNING
    report.position = position

    # 2. Rebuilds first, at the CURRENT position: the windows after it
    #    will then add to the freshly counted numbers.
    rebuilds = (await db.execute(select(RollupRebuild.project_id, RollupRebuild.requested_at))).all()
    for project_id, requested_at in rebuilds:
        await _rebuild(db, project_id, position, report)
        # Only the request we served: a newer one (the zone changed AGAIN
        # meanwhile) stays for the next step.
        await db.execute(
            delete(RollupRebuild).where(RollupRebuild.project_id == project_id, RollupRebuild.requested_at <= requested_at)
        )
        report.rebuilt_projects += 1

    # 3. One window, never past the people job.
    upper = await read_position(db, PEOPLE_WATERMARK)
    if upper is None or position >= upper:
        await db.commit()
        report.caught_up = True
        return True

    window_end = min(upper, position + timedelta(minutes=settings.rollup_window_minutes))
    first_event_date, last_event_date = event_days_received_between(position, window_end)
    counted = (
        await db.execute(
            text(ROLLUP_SQL.format(events=WINDOW)),
            {"after": position, "until": window_end, "first_event_date": first_event_date, "last_event_date": last_event_date},
        )
    ).one()

    new_position = window_end
    if counted.events == 0 and window_end < upper:
        # An empty window inside a backlog: jump to just before the next event.
        first_event_date, last_event_date = event_days_received_between(window_end, upper)
        next_at = await db.scalar(
            select(func.min(Event.received_at)).where(
                Event.received_at > window_end,
                Event.received_at <= upper,
                Event.event_date.between(first_event_date, last_event_date),
            )
        )
        new_position = upper if next_at is None else next_at - timedelta(microseconds=1)

    # 4. The watermark, with the counts, in one transaction.
    await db.execute(
        insert(Watermark)
        .values(name=WATERMARK_NAME, position=new_position)
        .on_conflict_do_update(index_elements=[Watermark.name], set_={"position": new_position, "updated_at": func.now()})
    )
    await db.commit()

    report.position = new_position
    if counted.events:
        report.windows += 1
        report.events += counted.events
        report.without_person += counted.without_person
    if new_position >= upper:
        report.caught_up = True
        return True
    return False
