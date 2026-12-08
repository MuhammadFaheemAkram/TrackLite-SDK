"""
PEOPLE AND SESSIONS (Phase 3): the worker turns NEW events into the
identity graph (people, identities) and sessions.

    every minute (app/jobs/maintenance_jobs.py):
        derive_people_and_sessions(db, now)
            repeat, chunk by chunk, until caught up:
                1. lock         one worker at a time (an advisory lock)
                2. read         the next events after the WATERMARK
                3. people       app/domain/identity.py decides, we write
                4. sessions     SDK sessions upserted, inferred ones re-computed
                5. watermark    moved forward, in the SAME transaction
                6. COMMIT


WHY A WORKER, NOT POST /v1/batch ITSELF?
----------------------------------------
Ingestion must be fast and must never fail because of a derived table. A
merge of two people touches several rows, and re-computing a session reads
raw events: doing that inside every batch would make the phone wait, and
two batches of the same person would fight over the same rows. The worker
does it a minute or two later, alone, in bulk. The price is FRESHNESS: a
brand-new install shows up as a person within ~2-3 minutes, and the API
says how fresh the data is (`processedUntil`).


THE WATERMARK, AND THE ONE TRAP IN IT
-------------------------------------
Each run reads `received_at > watermark`, then moves the watermark to the
last `received_at` it read. The trap: received_at is set when a request
ARRIVES, but its rows become visible only when it COMMITS. A batch received
at 12:00:00.100 that commits at 12:00:00.900 is invisible to a worker that
reads at 12:00:00.500, and if that worker also saw a batch received at
12:00:00.200, the watermark moves past 12:00:00.100: that batch is skipped
forever.

The fix has two halves:
  - the worker only reads up to `now - 2 minutes` (DERIVE_LAG_SECONDS);
  - an ingest transaction can't live longer than 20 seconds: PostgreSQL
    itself cuts it off (SET LOCAL transaction_timeout, PostgreSQL 17+,
    app/services/ingest_service.py), and the settings refuse a lag shorter
    than two such transactions plus 30 seconds.
So when the worker reads up to T, every batch received before T has either
committed or been rolled back. A guarantee, not a hope.


CHUNKS
------
One chunk = at most 5,000 events received within at most 10 minutes = one
transaction. A batch's events share ONE received_at, so a chunk that stops
at its 5,000th event could cut a batch in half; the rows of the last
received_at are then left for the next chunk (unless the whole chunk is
one received_at: then all its rows are read).

PREPARED STATEMENTS AND THE GENERIC-PLAN TRAP (measured, docs/PHASE_3_SUMMARY.md)
asyncpg runs every statement as a PREPARED statement. After 5 runs,
PostgreSQL may switch to ONE "generic" plan, made without the actual values
and kept for good. For the DELETE of inferred sessions that plan was built
while `sessions` was still small and never analyzed; as the table grew, each
DELETE went from 2 ms to 650 ms (it scanned all of a project's sessions once
per install). So each chunk sets plan_cache_mode = force_custom_plan: plan
with the real values, every time. Planning costs well under a millisecond;
these statements run a few times a minute, not thousands of times a second
like the ingest path (which keeps the default).

SAFE TO CRASH: the watermark moves in the same transaction as the rows.
SAFE TO RUN TWICE: pg_try_advisory_xact_lock(7302): a second worker (or a
second run of a slow job) skips instead of waiting; the lock goes away
with the transaction, even if the worker dies.
"""

import logging
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.domain.identity import IdentityGraph
from app.domain.sessions import SESSION_GAP
from app.models import AppSession, Event, Identity, Person, SessionSource, Watermark
from app.services.partitions import event_days_received_between

logger = logging.getLogger(__name__)

# Phase 2's partition maintenance uses 7301.
DERIVE_LOCK_ID = 7302
WATERMARK_NAME = "people_and_sessions"
# Where a fresh database starts reading (before any event can exist).
BEGINNING = datetime(2000, 1, 1, tzinfo=UTC)


class EventRow(NamedTuple):
    """The columns of an event this job needs (not its properties)."""

    project_id: uuid.UUID
    received_at: datetime
    ts: datetime
    anonymous_id: str | None
    user_id: str | None
    session_id: str | None


@dataclass
class DeriveReport:
    chunks: int = 0
    events: int = 0
    people_created: int = 0
    merges: int = 0
    sessions_written: int = 0
    shared_device_events: int = 0
    busy: bool = False  # another worker held the lock
    caught_up: bool = False
    position: datetime | None = None
    seconds: float = 0.0


class ChunkResult(NamedTuple):
    busy: bool
    events: int
    position: datetime | None
    caught_up: bool


async def read_watermark(db: AsyncSession) -> datetime | None:
    """How far the job has read: every event received up to here is in people and sessions."""
    return await db.scalar(select(Watermark.position).where(Watermark.name == WATERMARK_NAME))


async def derive_people_and_sessions(db: AsyncSession, now: datetime, max_chunks: int | None = None) -> DeriveReport:
    """Process new events chunk by chunk (each chunk commits). Returns what was done."""
    started = time.perf_counter()
    upper = now - timedelta(seconds=settings.derive_lag_seconds)
    report = DeriveReport()
    if max_chunks is None:
        max_chunks = settings.derive_max_chunks_per_run

    # Only chunks WITH events count towards max_chunks: a jump over an empty
    # window is cheap and is always followed by a window with events.
    while report.chunks < max_chunks:
        result = await ChunkDeriver(db, report).run(upper)
        if result.busy:
            report.busy = True
            break
        report.position = result.position
        if result.events:
            report.chunks += 1
            report.events += result.events
        if result.caught_up:
            report.caught_up = True
            break

    report.seconds = time.perf_counter() - started
    return report


class ChunkDeriver:
    """One chunk, one transaction."""

    def __init__(self, db: AsyncSession, report: DeriveReport):
        self.db = db
        self.report = report

    async def run(self, upper: datetime) -> ChunkResult:
        # 1. One worker at a time. TRY: a second one gives up at once instead
        #    of queueing behind the first (it has nothing to add).
        locked = await self.db.scalar(select(func.pg_try_advisory_xact_lock(DERIVE_LOCK_ID)))
        if not locked:
            await self.db.rollback()
            return ChunkResult(busy=True, events=0, position=None, caught_up=False)
        # Plan every statement with its REAL values (see PREPARED STATEMENTS above).
        await self.db.execute(text("SET LOCAL plan_cache_mode = force_custom_plan"))

        position = await read_watermark(self.db) or BEGINNING
        if position >= upper:
            await self.db.rollback()
            return ChunkResult(busy=False, events=0, position=position, caught_up=True)

        # 2. Read.
        rows, new_position = await self._read_chunk(position, upper)

        # 3 + 4, project by project (the graph and sessions never cross projects).
        by_project: dict[uuid.UUID, list[EventRow]] = defaultdict(list)
        for row in rows:
            by_project[row.project_id].append(row)
        for project_id, project_rows in by_project.items():
            await self._people(project_id, project_rows)
            await self._sessions(project_id, project_rows)

        # 5. The watermark, in the same transaction as everything above.
        await self.db.execute(
            insert(Watermark)
            .values(name=WATERMARK_NAME, position=new_position)
            .on_conflict_do_update(index_elements=[Watermark.name], set_={"position": new_position, "updated_at": func.now()})
        )
        # 6.
        await self.db.commit()
        return ChunkResult(busy=False, events=len(rows), position=new_position, caught_up=new_position >= upper)

    # ------------------------------------------------------------------ 2. read

    async def _read_chunk(self, position: datetime, upper: datetime) -> tuple[list[EventRow], datetime]:
        """The next events after `position`, and the watermark to store after processing them."""
        window_end = min(upper, position + timedelta(minutes=settings.derive_window_minutes))
        limit = settings.derive_chunk_events
        columns = (Event.project_id, Event.received_at, Event.ts, Event.anonymous_id, Event.user_id, Event.session_id)

        # The event_date bound: only the partitions that can hold events
        # received in this window are planned and opened (Phase 8).
        first_event_date, last_event_date = event_days_received_between(position, window_end)
        query = (
            select(*columns)
            .where(
                Event.received_at > position,
                Event.received_at <= window_end,
                Event.event_date.between(first_event_date, last_event_date),
            )
            .order_by(Event.received_at, Event.ts)
            .limit(limit)
        )
        rows = [EventRow(*row) for row in await self.db.execute(query)]

        if len(rows) < limit:
            if rows or window_end >= upper:
                # Everything received up to window_end has been read.
                return rows, window_end
            # An EMPTY window in the middle of a backlog (a quiet night, or a
            # fresh database starting in the year 2000): jump to just before
            # the next event instead of walking forward 10 minutes at a time.
            first_event_date, last_event_date = event_days_received_between(window_end, upper)
            next_at = await self.db.scalar(
                select(func.min(Event.received_at)).where(
                    Event.received_at > window_end,
                    Event.received_at <= upper,
                    Event.event_date.between(first_event_date, last_event_date),
                )
            )
            if next_at is None:
                return [], upper
            return [], next_at - timedelta(microseconds=1)

        # A FULL chunk: the last received_at may be a batch cut in half.
        last = rows[-1].received_at
        complete = [row for row in rows if row.received_at < last]
        if complete:
            return complete, complete[-1].received_at
        # Every row shares one received_at (rare: many batches in the same
        # microsecond). Read all of them, however many.
        first_event_date, last_event_date = event_days_received_between(last, last)
        query = (
            select(*columns)
            .where(Event.received_at == last, Event.event_date.between(first_event_date, last_event_date))
            .order_by(Event.ts)
        )
        rows = [EventRow(*row) for row in await self.db.execute(query)]
        return rows, last

    # ------------------------------------------------------------------ 3. people

    async def _people(self, project_id: uuid.UUID, rows: list[EventRow]) -> None:
        installs = {row.anonymous_id for row in rows if row.anonymous_id is not None}
        users = {row.user_id for row in rows if row.user_id is not None}

        # What the database already knows about THESE ids (nothing else matters).
        people_by_user: dict[str, int] = {}
        if users:
            found = await self.db.execute(
                select(Person.user_id, Person.id).where(Person.project_id == project_id, Person.user_id.in_(users))
            )
            people_by_user = {user_id: person_id for user_id, person_id in found}
        people_by_install: dict[str, int] = {}
        if installs:
            found = await self.db.execute(
                select(Identity.anonymous_id, Identity.person_id).where(
                    Identity.project_id == project_id, Identity.anonymous_id.in_(installs)
                )
            )
            people_by_install = {anonymous_id: person_id for anonymous_id, person_id in found}
        user_of_person: dict[int, str | None] = {person_id: user_id for user_id, person_id in people_by_user.items()}
        unknown = set(people_by_install.values()) - set(user_of_person)
        if unknown:
            found = await self.db.execute(select(Person.id, Person.user_id).where(Person.id.in_(unknown)))
            user_of_person.update({person_id: user_id for person_id, user_id in found})

        # The rules decide (pure Python), event by event, in arrival order.
        graph = IdentityGraph(people_by_user, people_by_install, user_of_person)
        person_of_event = [graph.observe(row.anonymous_id, row.user_id, row.ts) for row in rows]
        changes = graph.changes

        # a. New people: ONE insert. RETURNING ... sort_by_parameter_order
        #    guarantees the ids come back in the order of the rows we sent,
        #    so the n-th id belongs to the n-th draft.
        real_id: dict[int, int] = {}
        if changes.new_people:
            drafts = list(changes.new_people.values())
            inserted = await self.db.execute(
                insert(Person).returning(Person.id, sort_by_parameter_order=True),
                [
                    {
                        "project_id": project_id,
                        "user_id": draft.user_id,
                        "first_seen_at": draft.first_seen_at,
                        "last_seen_at": draft.last_seen_at,
                    }
                    for draft in drafts
                ],
            )
            for draft, person_id in zip(drafts, inserted.scalars()):
                real_id[draft.id] = person_id
            self.report.people_created += len(drafts)

        def real(person: int) -> int:
            person = graph.final_person(person)
            return real_id.get(person, person)

        # b. Anonymous people who just logged in: they get the user id. ONE
        #    statement for all of them (a chunk can hold thousands of logins).
        if changes.users_added:
            await self.db.execute(
                text(
                    "UPDATE people AS p SET user_id = v.user_id, updated_at = now() "
                    "FROM unnest(CAST(:ids AS bigint[]), CAST(:users AS text[])) AS v(id, user_id) WHERE p.id = v.id"
                ),
                {"ids": list(changes.users_added), "users": list(changes.users_added.values())},
            )

        # c. Merges: the installs move, the seen times combine, a pointer stays.
        for dropped, kept in changes.merges.items():
            kept = real(kept)
            await self.db.execute(update(Identity).where(Identity.person_id == dropped).values(person_id=kept))
            await self.db.execute(
                text(
                    "UPDATE people AS kept SET first_seen_at = LEAST(kept.first_seen_at, dropped.first_seen_at), "
                    "last_seen_at = GREATEST(kept.last_seen_at, dropped.last_seen_at), updated_at = now() "
                    "FROM people AS dropped WHERE kept.id = :kept AND dropped.id = :dropped"
                ),
                {"kept": kept, "dropped": dropped},
            )
            await self.db.execute(
                update(Person).where(Person.id == dropped).values(merged_into_id=kept, updated_at=func.now())
            )
        self.report.merges += len(changes.merges)
        self.report.shared_device_events += changes.shared_device_events

        # d. Installs: new ones inserted, known ones' seen times widened. ONE upsert.
        seen_install: dict[str, list[datetime]] = {}
        seen_person: dict[int, list[datetime]] = {}
        for row, person in zip(rows, person_of_event):
            if row.anonymous_id is not None:
                _widen(seen_install, row.anonymous_id, row.ts)
            _widen(seen_person, real(person), row.ts)
        if seen_install:
            statement = insert(Identity).values(
                [
                    {
                        "project_id": project_id,
                        "anonymous_id": anonymous_id,
                        "person_id": real(graph.by_install[anonymous_id]),
                        "first_seen_at": first,
                        "last_seen_at": last,
                    }
                    for anonymous_id, (first, last) in seen_install.items()
                ]
            )
            # A known install keeps its person (a merge already moved it if needed).
            statement = statement.on_conflict_do_update(
                index_elements=[Identity.project_id, Identity.anonymous_id],
                set_={
                    "first_seen_at": func.least(Identity.first_seen_at, statement.excluded.first_seen_at),
                    "last_seen_at": func.greatest(Identity.last_seen_at, statement.excluded.last_seen_at),
                },
            )
            await self.db.execute(statement)

        # e. Every person this chunk saw: first/last seen widened. ONE statement.
        if seen_person:
            ids = list(seen_person)
            await self.db.execute(
                text(
                    "UPDATE people AS p SET first_seen_at = LEAST(p.first_seen_at, v.first_seen_at), "
                    "last_seen_at = GREATEST(p.last_seen_at, v.last_seen_at), updated_at = now() "
                    "FROM unnest(CAST(:ids AS bigint[]), CAST(:firsts AS timestamptz[]), CAST(:lasts AS timestamptz[])) "
                    "AS v(id, first_seen_at, last_seen_at) WHERE p.id = v.id"
                ),
                {
                    "ids": ids,
                    "firsts": [seen_person[person][0] for person in ids],
                    "lasts": [seen_person[person][1] for person in ids],
                },
            )

    # ------------------------------------------------------------------ 4. sessions

    async def _sessions(self, project_id: uuid.UUID, rows: list[EventRow]) -> None:
        await self._sdk_sessions(project_id, [row for row in rows if row.session_id is not None])
        await self._inferred_sessions(
            project_id, [row for row in rows if row.session_id is None and row.anonymous_id is not None]
        )
        # Events with neither (server-side events) are in no session.

    async def _sdk_sessions(self, project_id: uuid.UUID, rows: list[EventRow]) -> None:
        """Group by (sessionId, install) and UPSERT: earliest start, latest end, counts added."""
        if not rows:
            return
        groups: dict[tuple[str, str | None], dict] = {}
        for row in rows:
            key = (row.session_id, row.anonymous_id)
            group = groups.get(key)
            if group is None:
                group = {"started_at": row.ts, "ended_at": row.ts, "event_count": 0, "user_id": None, "user_ts": None}
                groups[key] = group
            group["started_at"] = min(group["started_at"], row.ts)
            group["ended_at"] = max(group["ended_at"], row.ts)
            group["event_count"] += 1
            # The session's user: the user id of its LATEST event that has one.
            if row.user_id is not None and (group["user_ts"] is None or row.ts >= group["user_ts"]):
                group["user_id"] = row.user_id
                group["user_ts"] = row.ts

        statement = insert(AppSession).values(
            [
                {
                    "project_id": project_id,
                    "source": SessionSource.SDK,
                    "sdk_session_id": session_id,
                    "anonymous_id": anonymous_id,
                    "user_id": group["user_id"],
                    "started_at": group["started_at"],
                    "ended_at": group["ended_at"],
                    "event_count": group["event_count"],
                }
                for (session_id, anonymous_id), group in groups.items()
            ]
        )
        new = statement.excluded
        statement = statement.on_conflict_do_update(
            index_elements=[AppSession.project_id, AppSession.sdk_session_id, AppSession.anonymous_id],
            index_where=AppSession.sdk_session_id.is_not(None),
            set_={
                "started_at": func.least(AppSession.started_at, new.started_at),
                "ended_at": func.greatest(AppSession.ended_at, new.ended_at),
                # += is safe here: a chunk is committed together with the
                # watermark, so the same events are never added twice.
                "event_count": AppSession.event_count + new.event_count,
                # The newer events' user id wins (a late chunk of OLD events
                # doesn't overwrite the user who logged in later).
                "user_id": text(
                    "CASE WHEN excluded.ended_at >= sessions.ended_at "
                    "THEN COALESCE(excluded.user_id, sessions.user_id) "
                    "ELSE COALESCE(sessions.user_id, excluded.user_id) END"
                ),
                "updated_at": func.now(),
            },
        )
        await self.db.execute(statement)
        self.report.sessions_written += len(groups)

    async def _inferred_sessions(self, project_id: uuid.UUID, rows: list[EventRow]) -> None:
        """
        Gaps and islands, re-computed around the new events:

          a. per install: the time range of its new events, widened by the gap
          b. DELETE that install's inferred sessions overlapping that range
             (a late event can touch, extend or JOIN them)
          c. the range to re-compute = the new events + the deleted sessions
          d. INSERT the sessions of that range, computed from the RAW events
             by window functions

        Every event in range (c) belonged to a deleted session or is new, so
        nothing outside it changes. Re-running it gives the same sessions
        (re-computed from the same raw events), which is why this part is
        delete-and-insert while SDK sessions are a cheaper upsert.
        """
        if not rows:
            return
        span: dict[str, list[datetime]] = {}
        for row in rows:
            _widen(span, row.anonymous_id, row.ts)
        installs = list(span)

        # b. The sessions the new events can touch.
        deleted = await self.db.execute(
            text(
                "DELETE FROM sessions AS s "
                "USING unnest(CAST(:installs AS text[]), CAST(:los AS timestamptz[]), CAST(:his AS timestamptz[])) "
                "AS t(anonymous_id, lo, hi) "
                "WHERE s.project_id = :project_id AND s.source = 'INFERRED' AND s.anonymous_id = t.anonymous_id "
                "AND s.ended_at >= t.lo - CAST(:gap AS interval) AND s.started_at <= t.hi + CAST(:gap AS interval) "
                "RETURNING s.anonymous_id, s.started_at, s.ended_at"
            ),
            {
                "project_id": project_id,
                "installs": installs,
                "los": [span[install][0] for install in installs],
                "his": [span[install][1] for install in installs],
                "gap": SESSION_GAP,
            },
        )
        # c. Widen each range to cover the sessions just deleted.
        for anonymous_id, started_at, ended_at in deleted:
            _widen(span, anonymous_id, started_at)
            _widen(span, anonymous_id, ended_at)

        los = [span[install][0] for install in installs]
        his = [span[install][1] for install in installs]
        # d. Re-compute from the raw events. The event_date bounds let
        # PostgreSQL open only the partitions of those days (pruning).
        inserted = await self.db.execute(
            text(
                """
                INSERT INTO sessions (project_id, source, anonymous_id, user_id, started_at, ended_at, event_count)
                WITH ranges AS (
                    SELECT * FROM unnest(CAST(:installs AS text[]), CAST(:los AS timestamptz[]), CAST(:his AS timestamptz[]))
                        AS r(anonymous_id, lo, hi)
                ),
                picked AS (
                    SELECT e.anonymous_id, e.user_id, e.ts
                    FROM ranges AS r
                    JOIN events AS e
                      ON e.project_id = :project_id
                     AND e.anonymous_id = r.anonymous_id
                     AND e.ts BETWEEN r.lo AND r.hi
                    WHERE e.session_id IS NULL
                      AND e.event_date BETWEEN CAST(:first_day AS date) AND CAST(:last_day AS date)
                ),
                marked AS (
                    -- 1 where an island STARTS: the install's first event, or one
                    -- more than the gap after the previous one.
                    SELECT anonymous_id, user_id, ts,
                           CASE WHEN lag(ts) OVER w IS NULL OR ts - lag(ts) OVER w > CAST(:gap AS interval)
                                THEN 1 ELSE 0 END AS starts
                    FROM picked
                    WINDOW w AS (PARTITION BY anonymous_id ORDER BY ts)
                ),
                numbered AS (
                    -- A running total of the starts numbers the islands: 1, 1, 1, 2, 2, 3...
                    SELECT anonymous_id, user_id, ts,
                           sum(starts) OVER (PARTITION BY anonymous_id ORDER BY ts ROWS UNBOUNDED PRECEDING) AS island
                    FROM marked
                )
                SELECT CAST(:project_id AS uuid), CAST('INFERRED' AS session_source), anonymous_id,
                       (array_agg(user_id ORDER BY ts DESC) FILTER (WHERE user_id IS NOT NULL))[1],
                       min(ts), max(ts), count(*)
                FROM numbered
                GROUP BY anonymous_id, island
                """
            ),
            {
                "project_id": project_id,
                "installs": installs,
                "los": los,
                "his": his,
                "gap": SESSION_GAP,
                "first_day": min(los).astimezone(UTC).date(),
                "last_day": max(his).astimezone(UTC).date(),
            },
        )
        self.report.sessions_written += inserted.rowcount


def _widen(spans: dict, key, ts: datetime) -> None:
    """spans[key] = [earliest, latest], widened to include ts."""
    span = spans.get(key)
    if span is None:
        spans[key] = [ts, ts]
    else:
        if ts < span[0]:
            span[0] = ts
        if ts > span[1]:
            span[1] = ts
