"""
The `users` table: one row per DASHBOARD account.

A dashboard user is a person who looks at analytics: a developer or a
product manager. It is NOT the person using an app that has the SDK in it.
Those people never log in to TrackLite; the SDK only knows them by the
ids the app gives it (`anonymousId`, `userId`, from Phase 2), and they never
get a row here.

    email     private: only the owner sees it (GET /me), and the owners of a
              project they belong to (the member list)
    name      "Sara Ahmed", shown in member lists
    hashed_password   NEVER the password itself, only its Argon2 hash

There is no global role (RoamReady had TRAVELLER / EDITOR / ADMIN). What
you may do depends on the PROJECT: you can own one and only view another
(app/models/project.py).
"""

from datetime import datetime

from sqlalchemy import DateTime, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin


class User(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "users"

    # Stored lower-case (the schema normalizes it), so UNIQUE is enough to stop
    # "Ali@x.com" and "ali@x.com" from both registering. 320 = max email length.
    email: Mapped[str] = mapped_column(String(320), unique=True)
    name: Mapped[str] = mapped_column(String(50))
    hashed_password: Mapped[str] = mapped_column(String(255))

    # A disabled account can't use the API (403), but its data is kept.
    disabled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @property
    def is_active(self) -> bool:
        return self.disabled_at is None

    def __repr__(self) -> str:
        return f"<User {self.email}>"
