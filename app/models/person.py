"""
The identity graph (Phase 3): `people` and `identities`.
The rules that fill them are in app/domain/identity.py.

    people       id  user_id    first_seen_at     last_seen_at      merged_into_id
                 7   user-42    2026-11-20 09:12  2026-12-05 11:58  -
                 9   -          2026-12-01 18:00  2026-12-01 18:04  -     (never logged in)
                 8   -          2026-12-03 07:00  2026-12-03 07:10  7     (merged into Sara)

    identities   project  anonymous_id                          person_id
                 P        e3a1c6f0-9d2b-4f57-a8c4-61b0d7e2f913  7      (Sara's phone)
                 P        71c0a2d4-...                          7      (Sara's tablet)
                 P        0b9e4f12-...                          9

Both are DERIVED tables: the worker builds them from `events`
(app/services/derive_service.py). Nothing else writes them, and they could
be rebuilt from scratch by resetting the worker's watermark.

THE PERSON OF AN EVENT (one rule, used by every query):
    COALESCE(person whose user_id = event.user_id,
             person that identities maps event.anonymous_id to)

WHY BIGINT IDS HERE (not UUIDs like projects)? A person is referenced by
every row of Phase 4's daily-people rollups: 8 bytes instead of 16, and
an integer join is cheaper. They're only ever shown inside a project the
viewer belongs to, so the "guessable" argument for UUIDs doesn't apply.
"""

import uuid
from datetime import datetime

from sqlalchemy import BigInteger, DateTime, ForeignKey, Identity, Index, String, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class Person(Base):
    __tablename__ = "people"
    __table_args__ = (
        # At most ONE person per user id in a project. Partial: anonymous
        # people (user_id NULL) are many, and NULLs don't collide anyway.
        Index(
            "uq_people_project_user",
            "project_id",
            "user_id",
            unique=True,
            postgresql_where=text("user_id IS NOT NULL"),
        ),
        # "Recently active people" (GET /people): newest last_seen_at first.
        # Merged-away people are left out of the index (and of the list).
        Index(
            "ix_people_project_last_seen",
            "project_id",
            "last_seen_at",
            "id",
            postgresql_where=text("merged_into_id IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"))
    # The app's own user id, once known. Never two different ones (the rule
    # that never bends, app/domain/identity.py).
    user_id: Mapped[str | None] = mapped_column(String(200))
    # The corrected time (`ts`) of the earliest and latest event seen.
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # Set when this (anonymous) person was merged into another one. The row
    # stays so an old link still resolves; it owns no installs any more.
    merged_into_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("people.id", ondelete="CASCADE"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:
        return f"<Person {self.id} {self.user_id or 'anonymous'}>"


class Identity(Base):
    """One install (anonymous id) of a project, and the person it belongs to."""

    __tablename__ = "identities"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    anonymous_id: Mapped[str] = mapped_column(String(200), primary_key=True)
    # index: "the installs of person 7" (the profile; moving them in a merge).
    person_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("people.id", ondelete="CASCADE"), index=True)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    def __repr__(self) -> str:
        return f"<Identity {self.anonymous_id} -> {self.person_id}>"
