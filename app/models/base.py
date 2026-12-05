"""
Shared building blocks for every database model (carried over from RoamReady).
"""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, MetaData, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# Predictable constraint names (uq_users_email, fk_..., ck_...)
# make later migrations ("drop constraint X") easy. Without this, PostgreSQL invents names.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Parent of all models. Alembic reads Base.metadata to generate migrations."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class UUIDPrimaryKeyMixin:
    """
    `id` holding a random UUID that the SERVER generates (accounts, projects, keys).

    Why UUIDs and not 1, 2, 3? Sequential ids leak business facts ("there are
    1,042 projects") and invite guessing (GET /projects/1, /projects/2, ...).

    EVENTS are different (Phase 2): their id is a UUID the SDK generated on
    the phone, long before the server saw them. That id is how a retried
    batch is recognized as "already have it".
    """

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)


class TimestampMixin:
    """
    created_at / updated_at, filled by PostgreSQL itself (TIMESTAMPTZ, UTC).

    eager_defaults=True: PostgreSQL computes updated_at during the UPDATE, and
    SQLAlchemy fetches it IN THE SAME STATEMENT (UPDATE ... RETURNING
    updated_at). Without it, reading `user.updated_at` after a commit would
    need a hidden SELECT, which async code can't run (MissingGreenlet).
    """

    __mapper_args__ = {"eager_defaults": True}

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )
