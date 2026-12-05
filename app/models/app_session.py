"""
`sessions` (Phase 3): one visit to the app. Rules: app/domain/sessions.py.

    id  source    sdk_session_id  anonymous_id  user_id  started_at  ended_at  event_count
    1   SDK       c8d2f1a4-...    e3a1c6f0-...  user-42  11:58:02    12:04:40  14
    2   INFERRED  -               0b9e4f12-...  -        18:00:00    18:04:12  3

The class is AppSession, not Session: "Session" in this code base already
means a database session (AsyncSession).

A DERIVED table, written only by the worker (app/services/derive_service.py):
  - SDK sessions are UPSERTED as chunks arrive: started = the earliest,
    ended = the latest, event_count adds up. One chunk is one transaction
    with the watermark, so a chunk is never counted twice.
  - INFERRED sessions are DELETED and RE-COMPUTED from the raw events
    around each new event, so a late event that falls in a gap can join
    two sessions into one (gaps and islands can't be patched with +1).

THE PERSON OF A SESSION follows the same rule as an event's: the person of
its user_id if it has one (the last user id seen in it), otherwise the
person its install belongs to. Nothing here points at `people`, so a merge
of two people never has to touch this table.
"""

import uuid
from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Enum, ForeignKey, Identity, Index, Integer, String, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base
from app.models.enums import SessionSource


class AppSession(Base):
    __tablename__ = "sessions"
    __table_args__ = (
        # One row per SDK session. The install is part of the key: if two
        # installs ever sent the same sessionId (a copied value, a broken
        # fork of the SDK), they get two sessions, not one mixed-up one.
        # NULLS NOT DISTINCT (PostgreSQL 15+): an SDK session without an
        # install still has only one row.
        Index(
            "uq_sessions_sdk_session",
            "project_id",
            "sdk_session_id",
            "anonymous_id",
            unique=True,
            postgresql_where=text("sdk_session_id IS NOT NULL"),
            postgresql_nulls_not_distinct=True,
        ),
        # "The sessions of install A around 10:00" (re-computing inferred
        # sessions) and "the sessions of a person" (the API).
        Index("ix_sessions_project_install_started", "project_id", "anonymous_id", "started_at"),
        Index(
            "ix_sessions_project_user_started",
            "project_id",
            "user_id",
            "started_at",
            postgresql_where=text("user_id IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"))
    source: Mapped[SessionSource] = mapped_column(Enum(SessionSource, name="session_source"))
    sdk_session_id: Mapped[str | None] = mapped_column(String(100))
    anonymous_id: Mapped[str | None] = mapped_column(String(200))
    user_id: Mapped[str | None] = mapped_column(String(200))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    event_count: Mapped[int] = mapped_column(Integer)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:
        return f"<AppSession {self.source.value} {self.started_at:%H:%M}-{self.ended_at:%H:%M} x{self.event_count}>"
