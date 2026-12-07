"""
Data lifecycle and governance (Phase 6): the tracking plan, what doesn't
match it, the day archives, and privacy requests.

    tracking_plan_events   (project, event name) -> description, its properties
    schema_violations      (project, day, event, kind, property) -> count
    event_archives         (project, day) -> the archive file of that day's events
    data_requests          one EXPORT or DELETE of one person, run by the worker

The project's own settings for all this (retention days, the plan's mode,
the PII rules and the salt for hashing) are columns of `projects`
(app/models/project.py).
"""

import uuid
from datetime import date, datetime
from typing import Any

from sqlalchemy import BigInteger, Date, DateTime, Enum, ForeignKey, Index, Integer, String, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, UUIDPrimaryKeyMixin
from app.models.enums import DataRequestKind, DataRequestStatus


class TrackingPlanEvent(Base):
    """
    One planned event. The plan is read and written WHOLE (GET / PUT
    /projects/{id}/tracking-plan), so its properties are one JSONB value
    instead of a second table:

        {"plan": {"type": "string", "required": true}, "amount": {"type": "number"}}

    Types: string, number, boolean. A property that isn't required may be
    missing or null.
    """

    __tablename__ = "tracking_plan_events"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    name: Mapped[str] = mapped_column(String(100), primary_key=True)
    description: Mapped[str | None] = mapped_column(String(500))
    properties: Mapped[dict[str, Any]] = mapped_column(JSONB, server_default="{}")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class SchemaViolation(Base):
    """
    How many events of one day didn't match the plan, and how.

    Counted per (day, event, kind, property), never per event: a buggy app
    can send millions of bad events, and this table stays small. The counts
    are made in Redis by ingestion and copied here every minute by the worker
    (the same path as the ingest stats, for the same reason: no hot row).

    kind: UNPLANNED_EVENT, UNPLANNED_PROPERTY, WRONG_TYPE, MISSING_PROPERTY.
    property is "" for UNPLANNED_EVENT (part of the primary key, so not NULL).
    """

    __tablename__ = "schema_violations"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)  # UTC day the events arrived
    event_name: Mapped[str] = mapped_column(String(100), primary_key=True)
    kind: Mapped[str] = mapped_column(String(30), primary_key=True)
    property: Mapped[str] = mapped_column(String(100), primary_key=True)
    count: Mapped[int] = mapped_column(BigInteger)
    blocked: Mapped[int] = mapped_column(BigInteger, server_default="0")  # of which REJECTED (mode BLOCK)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class EventArchive(Base):
    """
    One project's events of one UTC day, written to a gzipped NDJSON file
    before the day is deleted from PostgreSQL (app/services/archive_service.py).

    `path` is relative to ARCHIVE_DIR. `sha256` and `events` let anyone check
    that the file is the one written. `deleted_at`: when the day's raw rows
    left PostgreSQL (NULL: still there too). `rewritten_at`: a DELETE data
    request removed a person's lines from it.
    """

    __tablename__ = "event_archives"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    path: Mapped[str] = mapped_column(String(300))
    events: Mapped[int] = mapped_column(BigInteger)
    bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    rewritten_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DataRequest(UUIDPrimaryKeyMixin, Base):
    """
    A request to EXPORT or DELETE everything about one person, asked for by
    a project OWNER and carried out by the worker.

    The subject is a userId or an anonymousId (an install), as the app knows
    them. When a DELETE is done, both are cleared and only `subject_hash`
    (HMAC-SHA256 of the subject, keyed with the project's pii_salt) stays:
    proof of WHAT was deleted, without keeping the identifier the request
    was about. Keyed, because a plain SHA-256 of "user-42" or an email
    address can be found again by hashing guesses.
    """

    __tablename__ = "data_requests"
    __table_args__ = (
        Index("ix_data_requests_project_created", "project_id", "created_at"),
        # The worker's question: "what is waiting?" A partial index holds only those rows.
        Index("ix_data_requests_open", "created_at", postgresql_where=text("status IN ('PENDING', 'RUNNING')")),
    )

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"))
    kind: Mapped[DataRequestKind] = mapped_column(Enum(DataRequestKind, name="data_request_kind"))
    status: Mapped[DataRequestStatus] = mapped_column(
        Enum(DataRequestStatus, name="data_request_status"), default=DataRequestStatus.PENDING
    )
    user_id: Mapped[str | None] = mapped_column(String(200))
    anonymous_id: Mapped[str | None] = mapped_column(String(200))
    subject_hash: Mapped[str] = mapped_column(String(64))
    requested_by_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"))
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    error: Mapped[str | None] = mapped_column(String(500))
    # What was found / removed.
    people: Mapped[int | None] = mapped_column(Integer)
    events: Mapped[int | None] = mapped_column(BigInteger)
    archived_events: Mapped[int | None] = mapped_column(BigInteger)
    # EXPORT only: the file, relative to EXPORT_DIR, until expires_at.
    file_path: Mapped[str | None] = mapped_column(String(300))
    file_bytes: Mapped[int | None] = mapped_column(BigInteger)
    file_sha256: Mapped[str | None] = mapped_column(String(64))
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
