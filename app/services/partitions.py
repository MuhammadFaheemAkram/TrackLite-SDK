"""
Keeping the daily partitions of `events` ready (Phase 2).

    events                          the parent (no rows of its own)
      events_20261104 ... events_20261212
      ^ today - 31 days               ^ today + 7 days

An INSERT whose event_date has no partition FAILS ("no partition of
relation events found for row"). So the partitions must exist BEFORE the
events arrive, and this module makes sure they do:

  - at API startup (app/main.py)
  - by the worker, at its startup and every day at 00:05 UTC (app/jobs/worker.py)
  - by the seed and the tests
  - and, as a last resort, by the ingest service itself: if an INSERT
    still finds no partition, it creates the missing days and tries ONCE
    more (app/services/ingest_service.py). Events are never lost because
    the worker wasn't running.

Why no DEFAULT partition (a catch-all for rows that fit nowhere)? Rows in
it would have to be MOVED later, and while it holds rows for a day,
PostgreSQL refuses to create that day's real partition. A clear error that
we handle is better than a silent pile-up.

Running it twice is harmless: only the missing days are created.


CREATE + ATTACH, NOT "PARTITION OF"
-----------------------------------
The short way is:

    CREATE TABLE events_20261212 PARTITION OF events FOR VALUES FROM (...) TO (...);

It takes an ACCESS EXCLUSIVE lock on `events`, the parent: for that moment
every INSERT of every project waits. The two-step way takes a lighter lock:

    CREATE TABLE events_20261212 (LIKE events INCLUDING DEFAULTS);   -- a plain table, no lock on events
    ALTER TABLE events ATTACH PARTITION events_20261212
        FOR VALUES FROM ('2026-12-12') TO ('2026-12-13');            -- SHARE UPDATE EXCLUSIVE

SHARE UPDATE EXCLUSIVE doesn't block INSERT or SELECT. ATTACH also creates
the parent's indexes on the new table (the primary key, the name index,
the BRIN). The new table is empty, so building them and checking that every
row fits the range take no time.

TWO PROCESSES AT ONCE (two API processes starting, or the API and the
worker) would both see "events_20261212 is missing" and both try to create
it; the second would fail. A transaction-level ADVISORY LOCK makes them
take turns: the second waits, then sees the partitions the first created.
(The same tool as DevJourney's release publishing.)
"""

import logging
import re
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models.event import EVENT_PARTITION_PREFIX

logger = logging.getLogger(__name__)

# Any number, the same in every process: "the lock for partition maintenance".
PARTITION_LOCK_ID = 7301


# events_20261205: the shape of every partition's name.
PARTITION_TABLE = re.compile(r"events_\d{8}")


def is_events_partition(table_name: str | None) -> bool:
    """True for a daily partition's table (alembic/env.py uses it to ignore them)."""
    return bool(table_name) and PARTITION_TABLE.fullmatch(table_name) is not None


def partition_name(day: date) -> str:
    """2026-12-05 -> "events_20261205"."""
    return f"{EVENT_PARTITION_PREFIX}{day:%Y%m%d}"


# The largest max_event_age_days the settings allow (config.py: le=31). The
# bound below uses it, not the current setting: lowering the setting today
# doesn't change the dates of events stored yesterday.
MAX_EVENT_AGE_LIMIT_DAYS = 31


def event_days_received_between(after: datetime, until: datetime) -> tuple[date, date]:
    """
    The event_date range that can hold an event RECEIVED in (after, until].

    Phase 8. The worker's jobs read "what arrived since the watermark", by
    received_at, which is NOT the partition key: such a query must plan and
    open EVERY partition. With 400 days of retention (~440 partitions) that
    was ~50 ms of planning per query, against 0.5 ms with 38 (see
    scripts/measure_partitions.py). Ingest's own rules bound the dates: an
    event received at R has its corrected time within [R - 31 days, R + the
    future limit] (TOO_OLD / IN_FUTURE), and event_date is that time's UTC
    day. One spare day on each side.

    The caller passes the two days as PARAMETERS (dates computed here): a
    cast in SQL (CAST(:after AS date)) depends on the session's time zone, so
    the planner can't prune with it, only the executor can, after planning
    every partition anyway (measured: 57 ms, no better).
    """
    first = (after.astimezone(UTC) - timedelta(days=MAX_EVENT_AGE_LIMIT_DAYS + 1)).date()
    last = (until.astimezone(UTC) + timedelta(hours=settings.max_event_future_hours, days=1)).date()
    return first, last


def days_to_keep_ready(today: date) -> list[date]:
    """Every day an event can be dated today: from 31 days ago to 7 days ahead."""
    first = today - timedelta(days=settings.max_event_age_days)
    last = today + timedelta(days=settings.partition_days_ahead)
    return [first + timedelta(days=offset) for offset in range((last - first).days + 1)]


async def existing_partitions(session: AsyncSession) -> set[str]:
    """The names of the tables attached to `events` (pg_inherits lists children of a parent)."""
    rows = await session.execute(
        text(
            """
            SELECT child.relname
            FROM pg_inherits
            JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid
            WHERE pg_inherits.inhparent = 'events'::regclass
            """
        )
    )
    return set(rows.scalars())


async def create_missing_partitions(session: AsyncSession, days: Iterable[date]) -> list[str]:
    """
    Create the partitions for `days` that don't exist yet. Returns the new
    names. Runs in the caller's transaction: the caller commits.
    """
    # Wait for any other process doing the same; released at COMMIT / ROLLBACK.
    await session.execute(text("SELECT pg_advisory_xact_lock(:lock_id)"), {"lock_id": PARTITION_LOCK_ID})
    # Read AFTER getting the lock: the process we waited for may have created some.
    existing = await existing_partitions(session)

    created: list[str] = []
    for day in sorted(set(days)):
        name = partition_name(day)
        if name in existing:
            continue
        # DDL can't take bind parameters (:name). The name and dates come
        # from a `date` object formatted by us, never from a request, so
        # putting them in the SQL text is safe.
        next_day = day + timedelta(days=1)
        await session.execute(text(f"CREATE TABLE {name} (LIKE events INCLUDING DEFAULTS)"))
        await session.execute(
            text(f"ALTER TABLE events ATTACH PARTITION {name} FOR VALUES FROM ('{day.isoformat()}') TO ('{next_day.isoformat()}')")
        )
        created.append(name)

    if created:
        logger.info("Created %d events partition(s): %s .. %s", len(created), created[0], created[-1])
    return created


async def ensure_partitions(session: AsyncSession, today: date) -> list[str]:
    """Make sure every partition from today - 31 days to today + 7 days exists. Caller commits."""
    return await create_missing_partitions(session, days_to_keep_ready(today))
