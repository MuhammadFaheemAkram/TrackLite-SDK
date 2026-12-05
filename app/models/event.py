"""
The raw data: `events` (partitioned by day) and `event_contexts`.

    TrackLite.track("purchase_completed", mapOf("plan" to "pro"))
        -> Room / SwiftData (on the phone)
        -> POST /v1/batch (up to 100 at a time)
        -> ONE row in `events` per event                        (this file)

Android analogy: this is the server's version of the SDK's Room `events`
table, except nobody ever edits a row. Events are written once and read
many times, in bulk ("how many purchases this week?"). It's a LOG, not a
list of things to update.


PARTITIONED BY DAY
------------------
`events` itself holds no rows. It is a PARENT table, split into one child
table per UTC day:

    events                    PARTITION BY RANGE (event_date)
      events_20261204         FOR VALUES FROM ('2026-12-04') TO ('2026-12-05')
      events_20261205         FOR VALUES FROM ('2026-12-05') TO ('2026-12-06')
      ...

An INSERT into `events` is routed by PostgreSQL to the right child. A
query with `WHERE event_date BETWEEN ...` only opens the children it needs
("partition pruning"). And deleting a day of old data is DROP TABLE on
one child: instant, and no dead rows for vacuum to clean up (Phase 6).
DevJourney partitioned its analytics by month; an analytics product writes
so much that a day is the usual unit.

The children are NOT models: app/services/partitions.py creates them (7
days ahead, by the worker and at startup), and alembic/env.py is told to
ignore them, or autogenerate would try to drop them.


THE PRIMARY KEY IS (project_id, event_date, id)
-----------------------------------------------
PostgreSQL's rule: a unique key on a partitioned table must include the
partition key. Each child checks uniqueness only among ITS rows, so the
day has to be part of "unique".

That matters for de-duplication: the SDK retries a batch until it gets an
answer, so the same event id can arrive two, three, ten times. `id` alone
would be the natural key, but it can't be one here. So:

  - event_date is the UTC day of the CORRECTED time (`ts`). Not of the
    phone's own clock (`client_ts`): a phone set to 2015 would need a 2015
    partition. Corrected times are always within [-31 days, +1 day] of
    "now", where the partitions are.
  - a retry of the same event is corrected with a slightly different skew
    (another sentAt, another network delay), so near midnight it could land
    on the NEIGHBOUR day. The ingest service therefore also looks for the
    id on the day before and the day after (app/services/ingest_service.py),
    and only then INSERTs with ON CONFLICT DO NOTHING.


NO FOREIGN KEYS ON EVENTS
-------------------------
`project_id` and `context_id` point at other tables, but without FOREIGN
KEY constraints. A foreign key costs a lookup in the parent table for
EVERY inserted row (100 per batch), and locks the parent row against
deletion meanwhile. Events are only written by the ingest service, which
got the project from a valid write key and the context id from the same
transaction, so the database check would only repeat ours. When a project
is deleted (Phase 6), its events are deleted explicitly. This is a
deliberate trade, common for append-only logs.


THREE TIMES PER EVENT
---------------------
    client_ts    when the event happened, by the PHONE's clock (as sent)
    ts           the same moment, CORRECTED for the phone's clock skew
    received_at  when the server received the batch (the server's clock)

Every chart uses `ts`. `client_ts` is kept to see how wrong phone clocks
are. `received_at` tells "late" events (sent days after they happened)
apart from on-time ones: Phase 4's rollups re-build the hours they touch.
"""

import uuid
from datetime import date, datetime
from typing import Any

from sqlalchemy import BigInteger, Date, DateTime, ForeignKey, Identity, Index, String, UniqueConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base

# The prefix of each day's child table: events_20261205.
EVENT_PARTITION_PREFIX = "events_"


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (
        # Charts ask "event X of project P between two times": this index
        # answers it inside each day's partition.
        Index("ix_events_project_name_ts", "project_id", "name", "ts"),
        # A BRIN index ("block range index") on received_at: instead of one
        # entry per ROW (a B-tree), it keeps the min/max per range of 128
        # disk pages. A few KB for millions of rows. It works because rows
        # are appended roughly in received_at order (the column grows with
        # time). Phase 4's "what arrived since the watermark?" uses it.
        Index("ix_events_received_at_brin", "received_at", postgresql_using="brin"),
        # Phase 3: "the events of install A" and "the events of user U", in
        # time order: a person's timeline, and re-computing an install's
        # inferred sessions. Each index makes every INSERT a little slower
        # (one more entry to write per event); docs/PHASE_3_SUMMARY.md has
        # the measurement. Partial on user_id: anonymous events (most of
        # them, in most apps) don't need an entry.
        Index("ix_events_project_install_ts", "project_id", "anonymous_id", "ts"),
        Index("ix_events_project_user_ts", "project_id", "user_id", "ts", postgresql_where=text("user_id IS NOT NULL")),
        # THE line that makes this table partitioned.
        {"postgresql_partition_by": "RANGE (event_date)"},
    )

    project_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    event_date: Mapped[date] = mapped_column(Date, primary_key=True)
    # Generated by the SDK on the phone (a UUID), NOT by the server: that's
    # what makes a retried event recognizable.
    id: Mapped[uuid.UUID] = mapped_column(primary_key=True)

    name: Mapped[str] = mapped_column(String(100))
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    client_ts: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    # WHO: at least one of the two (checked by the validator). The install id
    # the SDK made up, and the app's own user id after setUserId().
    anonymous_id: Mapped[str | None] = mapped_column(String(200))
    user_id: Mapped[str | None] = mapped_column(String(200))
    session_id: Mapped[str | None] = mapped_column(String(100))

    # Flat key -> value (strings, numbers, booleans, null). JSONB, not a
    # column per property: every app tracks different properties.
    properties: Mapped[dict[str, Any]] = mapped_column(JSONB, server_default="{}")

    # The SDK / app / OS / device the batch came from (no FOREIGN KEY: see above).
    context_id: Mapped[int | None] = mapped_column(BigInteger)

    def __repr__(self) -> str:
        return f"<Event {self.name} {self.ts:%Y-%m-%d %H:%M:%S}>"


class EventContext(Base):
    """
    One row per DIFFERENT combination of SDK, app, OS and device that sent
    events to a project. "TrackLite Android 1.0.0, app 2.3 (41), Android 15,
    Pixel 9, en-PK, Asia/Karachi" is stored ONCE; each event stores its id.

    Why not on every event? A batch of 100 events from one phone shares the
    same context. Repeating ~150 bytes 100 times per batch, billions of times,
    is the biggest waste in an events table. Normalizing it is a classic
    analytics-schema move (a "dimension table").

    `context_hash` = SHA-256 of the canonical JSON of the context, so "have we
    seen this one?" is one lookup in the unique index.
    """

    __tablename__ = "event_contexts"
    __table_args__ = (UniqueConstraint("project_id", "context_hash"),)

    # BIGINT, from a sequence: small (8 bytes on every event, not 16 for a
    # UUID) and nobody outside the server ever sees it.
    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"))
    context_hash: Mapped[str] = mapped_column(String(64))

    sdk_name: Mapped[str] = mapped_column(String(50))
    sdk_version: Mapped[str] = mapped_column(String(30))
    app_version: Mapped[str | None] = mapped_column(String(50))
    app_build: Mapped[str | None] = mapped_column(String(50))
    os: Mapped[str | None] = mapped_column(String(30))
    os_version: Mapped[str | None] = mapped_column(String(30))
    device_model: Mapped[str | None] = mapped_column(String(100))
    device_manufacturer: Mapped[str | None] = mapped_column(String(100))
    locale: Mapped[str | None] = mapped_column(String(35))
    time_zone: Mapped[str | None] = mapped_column(String(64))

    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:
        return f"<EventContext {self.sdk_name} {self.sdk_version} {self.os} {self.os_version}>"
