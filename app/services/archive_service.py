"""
RETENTION (Phase 6): raw events are kept in PostgreSQL for each project's
`retention_days` (35-400, default 90). Older days are written to ARCHIVE
FILES first, then deleted. The rollups (Phase 4) are kept for ever, so the
charts still show those days; only the raw rows (funnels, a person's
timeline, exports) are gone from the database.

    every hour at :20 (app/jobs/maintenance_jobs.py):
        apply_retention(sessions, today)
            1. lock        pg_try_advisory_lock(7304), held by one connection
                           for the whole run: one worker at a time
            2. archive     every CLOSED day not archived yet: one gzipped
                           NDJSON file per (project, day), and an
                           event_archives row (events, bytes, sha256)
            3. mark        projects.events_kept_from = today - retention_days
                           (only ever forward, and never past what's archived)
            4. drop        days older than EVERY project's retention: the
                           whole partition goes (DETACH CONCURRENTLY + DROP)
            5. delete      the remaining days past ONE project's retention:
                           DELETE that project's rows of that day


A CLOSED DAY
------------
Ingest accepts events up to 31 days old (MAX_EVENT_AGE_DAYS). A day older
than that can't get new events, so its archive is final:

    closed:  day < today - MAX_EVENT_AGE_DAYS - 1      (2026-11-03 and before, on 2026-12-05)

The extra day is a margin (the duplicate check looks at a neighbour day;
servers' clocks differ a little). Retention is at least 35 days, so every
day that is due for deletion is closed and archived already.

Archiving every closed day (not only those due for deletion) spreads the
work: each run writes one new day per project, and the day a project's
retention passes, its delete only has to look up the archive row.


DROP A PARTITION vs DELETE ROWS
-------------------------------
    DELETE FROM events WHERE project_id = P AND event_date = D
        reads every row, writes a "dead" mark on each (MVCC), every index
        entry stays until VACUUM cleans the table. Slow, and the table
        doesn't shrink until then.
    DROP TABLE events_20260906
        removes the FILE. Instant, whatever its size; nothing for VACUUM.

So a day past EVERY project's retention is DROPPED, and only the days past
one project's shorter retention are DELETEd row by row
(docs/PHASE_6_SUMMARY.md has the measurement).

A partition can't simply be dropped while it's attached: DROP TABLE on a
child takes an ACCESS EXCLUSIVE lock on the PARENT, and every INSERT into
`events` would wait. DETACH PARTITION ... CONCURRENTLY detaches it with a
lighter lock (inserts and queries keep going; it waits for the queries
already reading it), then the table is on its own and DROP only locks it.
CONCURRENTLY can't run inside a transaction block, so this job uses an
AUTOCOMMIT connection for it. If the job dies between its two internal
steps, the partition is left "detach pending"; the next run FINALIZEs it.


EXACTLY WHAT WAS ARCHIVED IS DELETED
------------------------------------
A day is deleted only if it has an archive row, and the DELETE must remove
exactly the number of events the archive holds. A different number rolls
the DELETE back and the run stops with an error: something wrote to a
"closed" day, and silently deleting unarchived events is the one mistake
this job must never make. Before a DROP, the partition's rows are counted
per project and compared with the archives the same way.


FILES
-----
    ARCHIVE_DIR/<project id>/2026/11/20261103.ndjson.gz
    one event per line: {"id": ..., "name": ..., "ts": ..., "properties": {...}, "context": {...}}

Written to <name>.tmp, flushed to disk (fsync), then RENAMED: a crash never
leaves half a file under the real name. gzip's header time is fixed
(mtime=0), so writing the same day twice gives the same bytes and sha256.

Android analogy: a WorkManager job that exports old Room rows to a file in
filesDir, then deletes them.
"""

import asyncio
import gzip
import hashlib
import json
import logging
import os
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, BinaryIO

from sqlalchemy import Date, func, literal, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.models import EventArchive, Project, Watermark
from app.services.partitions import PARTITION_TABLE, partition_name
from app.services.rollup_service import ROLLUP_LOCK_ID

logger = logging.getLogger(__name__)

ARCHIVE_LOCK_ID = 7304
# The newest day whose archives are ALL written (every project that had events).
WATERMARK_NAME = "archives"
# Rows read from PostgreSQL per round trip while writing a file.
STREAM_ROWS = 5000

EVENT_LINES_SQL = """
SELECT e.id, e.name, e.ts, e.client_ts, e.received_at, e.anonymous_id, e.user_id, e.session_id, e.properties,
       c.sdk_name, c.sdk_version, c.app_version, c.app_build, c.os, c.os_version,
       c.device_model, c.device_manufacturer, c.locale, c.time_zone
FROM events AS e
LEFT JOIN event_contexts AS c ON c.id = e.context_id
WHERE {where}
ORDER BY e.ts, e.id
"""

CONTEXT_FIELDS = (
    ("sdk_name", "sdkName"),
    ("sdk_version", "sdkVersion"),
    ("app_version", "appVersion"),
    ("app_build", "appBuild"),
    ("os", "os"),
    ("os_version", "osVersion"),
    ("device_model", "deviceModel"),
    ("device_manufacturer", "deviceManufacturer"),
    ("locale", "locale"),
    ("time_zone", "timeZone"),
)


class ArchiveMismatchError(RuntimeError):
    """A DELETE would remove a different number of events than the archive holds."""


# ---------------------------------------------------------------- the days


def first_open_day(today: date) -> date:
    """Days BEFORE this one are closed: no event can be added to them any more."""
    return today - timedelta(days=settings.max_event_age_days + 1)


def kept_from(today: date, retention_days: int) -> date:
    """A project keeps raw events from this day on (days before it are deleted)."""
    return today - timedelta(days=retention_days)


def archive_path(project_id: uuid.UUID, day: date) -> str:
    """Relative to ARCHIVE_DIR: <project>/2026/11/20261103.ndjson.gz"""
    return f"{project_id}/{day:%Y}/{day:%m}/{day:%Y%m%d}.ndjson.gz"


def resolve(base: Path, relative: str) -> Path:
    """base / relative, refusing anything that would land outside base."""
    path = (base / relative).resolve()
    if not path.is_relative_to(base.resolve()):
        raise ValueError(f"{relative!r} is outside {base}")
    return path


# ---------------------------------------------------------------- one event = one line


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def event_line(row: Any) -> dict[str, Any]:
    """A row of EVENT_LINES_SQL -> the JSON object of one line (self-contained: the context is inside)."""
    line: dict[str, Any] = {
        "id": str(row.id),
        "name": row.name,
        "ts": _iso(row.ts),
        "clientTs": _iso(row.client_ts),
        "receivedAt": _iso(row.received_at),
        "anonymousId": row.anonymous_id,
        "userId": row.user_id,
        "sessionId": row.session_id,
        "properties": row.properties,
    }
    if row.sdk_name is not None:
        line["context"] = {key: getattr(row, column) for column, key in CONTEXT_FIELDS}
    return line


def dump_line(line: dict[str, Any]) -> bytes:
    return (json.dumps(line, separators=(",", ":"), ensure_ascii=False) + "\n").encode()


class _HashingFile:
    """Wraps the file gzip writes to: counts the compressed bytes and hashes them on the way."""

    def __init__(self, raw: BinaryIO):
        self.raw = raw
        self.sha256 = hashlib.sha256()
        self.bytes = 0

    def write(self, data: bytes) -> int:
        self.sha256.update(data)
        self.bytes += len(data)
        return self.raw.write(data)

    def flush(self) -> None:
        self.raw.flush()


@dataclass
class WrittenFile:
    lines: int
    bytes: int
    sha256: str


class NdjsonGzWriter:
    """
    Writes <path>.tmp, then renames it to <path> in finish(). The methods are
    plain (blocking) Python: callers run them with asyncio.to_thread, so
    compressing never stalls the event loop.
    """

    def __init__(self, path: Path):
        self.path = path
        self.tmp = path.with_name(path.name + ".tmp")
        path.parent.mkdir(parents=True, exist_ok=True)
        self.raw = open(self.tmp, "wb")
        self.hashing = _HashingFile(self.raw)
        self.gzip = gzip.GzipFile(filename="", mode="wb", fileobj=self.hashing, mtime=0, compresslevel=6)
        self.lines = 0

    def write(self, lines: list[dict[str, Any]]) -> None:
        self.gzip.write(b"".join(dump_line(line) for line in lines))
        self.lines += len(lines)

    def write_raw(self, lines: list[bytes]) -> None:
        """Lines already encoded (each ending in a newline): copied as they are."""
        self.gzip.write(b"".join(lines))
        self.lines += len(lines)

    def finish(self) -> WrittenFile:
        self.gzip.close()  # writes gzip's trailer (CRC, size) through the hashing file
        self.raw.flush()
        os.fsync(self.raw.fileno())  # on disk BEFORE the rename makes it the real file
        self.raw.close()
        os.replace(self.tmp, self.path)  # atomic on one file system
        return WrittenFile(self.lines, self.hashing.bytes, self.hashing.sha256.hexdigest())

    def abandon(self) -> None:
        self.gzip.close()
        self.raw.close()
        self.tmp.unlink(missing_ok=True)


def read_lines(path: Path) -> Iterator[dict[str, Any]]:
    """Every line of an .ndjson.gz file, as dicts (blocking: call from a thread)."""
    with gzip.open(path, "rb") as file:
        for raw in file:
            if raw.strip():
                yield json.loads(raw)


def field_needle(key: str, value: str) -> bytes:
    """The exact bytes of `"key":value` in a line dump_line wrote."""
    return f'"{key}":{json.dumps(value, ensure_ascii=False)}'.encode()


def _candidates(path: Path, needles: list[bytes]) -> Iterator[tuple[bytes, bool]]:
    """
    Every line, raw, and whether it MAY be one of ours: it contains one of
    the needles. A line without any can't be (the person's lines carry
    their userId or one of their installs), so it is never parsed. A
    BYTE search instead of json.loads on every line: the difference between
    seconds and minutes for a busy day (docs/PHASE_6_SUMMARY.md).
    """
    with gzip.open(path, "rb") as file:
        for raw in file:
            if raw.strip():
                yield raw, any(needle in raw for needle in needles)


def matching_lines(path: Path, needles: list[bytes], keep: Callable[[dict[str, Any]], bool]) -> list[dict[str, Any]]:
    """The lines `keep` picks (an EXPORT). Blocking."""
    return [line for raw, maybe in _candidates(path, needles) if maybe and keep(line := json.loads(raw))]


def rewrite_without(
    path: Path, needles: list[bytes], remove: Callable[[dict[str, Any]], bool]
) -> tuple[WrittenFile | None, int]:
    """
    Rewrite an archive without the lines `remove` picks (a DELETE data
    request). Blocking. Returns the new file's numbers and how many lines
    went; (None, 0) when none did: the file is left exactly as it was.
    The other lines are copied byte for byte.
    """
    if not any(maybe and remove(json.loads(raw)) for raw, maybe in _candidates(path, needles)):
        return None, 0
    writer = NdjsonGzWriter(path)
    removed = 0
    try:
        kept: list[bytes] = []
        for raw, maybe in _candidates(path, needles):
            if maybe and remove(json.loads(raw)):
                removed += 1
                continue
            kept.append(raw)
            if len(kept) >= STREAM_ROWS:
                writer.write_raw(kept)
                kept = []
        if kept:
            writer.write_raw(kept)
        return writer.finish(), removed
    except BaseException:
        writer.abandon()
        raise


# ---------------------------------------------------------------- the job


@dataclass
class RetentionReport:
    busy: bool = False
    archived_files: int = 0
    archived_events: int = 0
    archived_bytes: int = 0
    dropped_partitions: int = 0
    deleted_days: int = 0  # (project, day) pairs DELETEd row by row
    deleted_events: int = 0
    seconds: float = 0.0


async def attached_partition_days(db) -> dict[date, bool]:
    """Every daily partition of `events` -> True when it's half detached ("detach pending")."""
    rows = await db.execute(
        text(
            """
            SELECT child.relname, pg_inherits.inhdetachpending
            FROM pg_inherits
            JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid
            WHERE pg_inherits.inhparent = 'events'::regclass
            """
        )
    )
    days = {}
    for name, pending in rows:
        if PARTITION_TABLE.fullmatch(name):
            days[datetime.strptime(name.removeprefix("events_"), "%Y%m%d").date()] = pending
    return days


async def apply_retention(sessions: async_sessionmaker[AsyncSession], today: date) -> RetentionReport:
    """The hourly job: archive, then drop / delete what's past retention."""
    started = time.perf_counter()
    report = RetentionReport()
    # ONE connection holds the lock for the whole run. A SESSION-level lock
    # (not _xact_): the run is many transactions plus DDL that can't run in
    # a transaction at all. Closing the connection releases it, even after
    # a crash. AUTOCOMMIT: each statement on it is its own transaction,
    # which DETACH ... CONCURRENTLY requires.
    async with sessions() as lock_session:
        conn = await lock_session.connection(execution_options={"isolation_level": "AUTOCOMMIT"})
        locked = await conn.scalar(select(func.pg_try_advisory_lock(ARCHIVE_LOCK_ID)))
        if not locked:
            report.busy = True
            return report
        try:
            async with sessions() as db:
                await _archive_closed_days(db, today, report)
                archived_to = await _archived_to(db)
                await _mark_kept_from(db, today, archived_to)
            await _drop_partitions(conn, sessions, archived_to, report)
            async with sessions() as db:
                await _delete_project_days(db, report)
        finally:
            await conn.execute(select(func.pg_advisory_unlock(ARCHIVE_LOCK_ID)))
    report.seconds = time.perf_counter() - started
    return report


async def _archived_to(db: AsyncSession) -> date | None:
    position = await db.scalar(select(Watermark.position).where(Watermark.name == WATERMARK_NAME))
    return position.astimezone(UTC).date() if position is not None else None


# ---- 2. archive


async def _archive_closed_days(db: AsyncSession, today: date, report: RetentionReport) -> None:
    archived_to = await _archived_to(db)
    await db.rollback()
    last_closed = first_open_day(today) - timedelta(days=1)
    days = sorted(day for day in await attached_partition_days(db) if day <= last_closed)
    for day in days:
        if archived_to is not None and day <= archived_to:
            continue
        await _archive_day(db, day, report)
        # Every project of this day is archived: the watermark moves past it.
        await _move_watermark(db, day)
    # Every closed day is archived now, including those with no partition
    # (no events): nothing is left to archive up to the last closed day.
    if archived_to is None or archived_to < last_closed:
        await _move_watermark(db, last_closed)


async def _move_watermark(db: AsyncSession, day: date) -> None:
    position = datetime(day.year, day.month, day.day, tzinfo=UTC)
    await db.execute(
        insert(Watermark)
        .values(name=WATERMARK_NAME, position=position)
        .on_conflict_do_update(index_elements=[Watermark.name], set_={"position": position, "updated_at": func.now()})
    )
    await db.commit()


async def _archive_day(db: AsyncSession, day: date, report: RetentionReport) -> None:
    counts = await db.execute(
        text(f"SELECT project_id, count(*) FROM {partition_name(day)} GROUP BY project_id ORDER BY project_id")
    )
    done = set(await db.scalars(select(EventArchive.project_id).where(EventArchive.day == day)))
    await db.rollback()
    for project_id, expected in counts.all():
        if project_id in done:
            continue
        written = await write_archive(db, project_id, day)
        if written.lines != expected:
            # Can't happen for a closed day (nothing writes to it); never trust it silently.
            raise ArchiveMismatchError(f"{project_id} {day}: counted {expected} events, archived {written.lines}")
        db.add(
            EventArchive(
                project_id=project_id,
                day=day,
                path=archive_path(project_id, day),
                events=written.lines,
                bytes=written.bytes,
                sha256=written.sha256,
            )
        )
        await db.commit()
        report.archived_files += 1
        report.archived_events += written.lines
        report.archived_bytes += written.bytes
        logger.info("Archived %d events of %s for project %s (%d bytes)", written.lines, day, project_id, written.bytes)


async def write_archive(db: AsyncSession, project_id: uuid.UUID, day: date) -> WrittenFile:
    """Stream one project's events of one day into its archive file. Ends the session's transaction."""
    writer = await asyncio.to_thread(NdjsonGzWriter, resolve(settings.archive_dir, archive_path(project_id, day)))
    try:
        # stream(): a server-side cursor, STREAM_ROWS at a time; a day of a
        # big project never sits in memory whole.
        result = await db.stream(
            text(EVENT_LINES_SQL.format(where="e.project_id = :project_id AND e.event_date = :day")),
            {"project_id": project_id, "day": day},
        )
        async for rows in result.partitions(STREAM_ROWS):
            lines = [event_line(row) for row in rows]
            await asyncio.to_thread(writer.write, lines)
        await db.rollback()
        return await asyncio.to_thread(writer.finish)
    except BaseException:
        await asyncio.to_thread(writer.abandon)
        raise


# ---- 3. mark


async def _mark_kept_from(db: AsyncSession, today: date, archived_to: date | None) -> None:
    """
    projects.events_kept_from moves forward to today - retention_days
    (never back: a longer retention doesn't bring deleted days back).

    Only after step 2 archived EVERY closed day (archived_to is then the
    last closed day), and retention is at least 35 days: so every day this
    marks as gone is archived. A run whose archiving failed raised before
    getting here; one that never archived anything has archived_to = None.

    BEFORE anything is deleted, and under the rollups' lock: a time-zone
    rebuild (app/services/rollup_service.py) recounts only the days from
    events_kept_from on. Claiming a day "gone" a moment early is harmless
    (the rebuild keeps its rollup rows); claiming it late would make a
    rebuild delete rows it can no longer recount.
    """
    if archived_to is None:
        return
    await db.execute(select(func.pg_advisory_xact_lock(ROLLUP_LOCK_ID)))  # waits for a running rollup step
    target = literal(today, Date) - Project.retention_days
    await db.execute(
        update(Project)
        .where((Project.events_kept_from.is_(None)) | (Project.events_kept_from < target))
        .values(events_kept_from=target)
    )
    await db.commit()


# ---- 4. drop


async def _drop_partitions(conn, sessions: async_sessionmaker[AsyncSession], archived_to: date | None, report: RetentionReport) -> None:
    async with sessions() as db:
        # The oldest day ANY project still keeps: days before it are gone for everyone.
        everyone_from = await db.scalar(select(func.min(Project.events_kept_from)))
        none_kept = await db.scalar(select(func.count()).select_from(Project).where(Project.events_kept_from.is_(None)))
        days = await attached_partition_days(db)
    if everyone_from is None or none_kept or archived_to is None:
        return
    for day, pending in sorted(days.items()):
        if day >= everyone_from or day > archived_to:
            continue
        name = partition_name(day)
        async with sessions() as db:
            await _check_partition_is_archived(db, day)
        if pending:
            await conn.execute(text(f"ALTER TABLE events DETACH PARTITION {name} FINALIZE"))
        else:
            await conn.execute(text(f"ALTER TABLE events DETACH PARTITION {name} CONCURRENTLY"))
        await conn.execute(text(f"DROP TABLE {name}"))
        async with sessions() as db:
            await db.execute(update(EventArchive).where(EventArchive.day == day).values(deleted_at=clock.utc_now()))
            await db.commit()
        report.dropped_partitions += 1
        logger.info("Dropped partition %s (past every project's retention, archived)", name)


async def _check_partition_is_archived(db: AsyncSession, day: date) -> None:
    """Every project's rows in the partition == its archive's events (an index-only count)."""
    found = dict((await db.execute(text(f"SELECT project_id, count(*) FROM {partition_name(day)} GROUP BY project_id"))).all())
    archived = dict(
        (
            await db.execute(
                select(EventArchive.project_id, EventArchive.events).where(
                    EventArchive.day == day, EventArchive.deleted_at.is_(None), EventArchive.events > 0
                )
            )
        ).all()
    )
    await db.rollback()
    if found != archived:
        raise ArchiveMismatchError(f"{partition_name(day)}: rows per project {found} != archived {archived}; not dropped")


# ---- 5. delete


async def _delete_project_days(db: AsyncSession, report: RetentionReport) -> None:
    due = await db.execute(
        select(EventArchive.project_id, EventArchive.day, EventArchive.events)
        .join(Project, Project.id == EventArchive.project_id)
        .where(EventArchive.deleted_at.is_(None), EventArchive.day < Project.events_kept_from)
        .order_by(EventArchive.day, EventArchive.project_id)
    )
    for project_id, day, expected in due.all():
        # The ARCHIVE lock is held by this run, so no DELETE data request
        # rewrites this archive meanwhile: its count is still right.
        result = await db.execute(
            text(f"DELETE FROM {partition_name(day)} WHERE project_id = :project_id"),
            {"project_id": project_id},
        )
        if result.rowcount != expected:
            await db.rollback()
            raise ArchiveMismatchError(f"{project_id} {day}: the archive holds {expected} events, the DELETE found {result.rowcount}")
        await db.execute(
            update(EventArchive)
            .where(EventArchive.project_id == project_id, EventArchive.day == day)
            .values(deleted_at=clock.utc_now())
        )
        await db.commit()
        report.deleted_days += 1
        report.deleted_events += expected
