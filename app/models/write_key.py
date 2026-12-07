"""
The `write_keys` table: the credential the SDK sends with every request.

    TrackLite.initialize(context, TrackLiteConfig(apiKey = "tl_live_9fQx…"))
        -> Authorization: Bearer tl_live_9fQx…      (POST /v1/batch, GET /v1/config)

A WRITE KEY IS NOT A PASSWORD
It ships inside every copy of the app, and anyone can pull it out of the APK
or the IPA in a minute. So it must be harmless when it leaks: it can only
SEND events to its project and read the SDK config. It can never read data,
list members or change settings. (Segment, Mixpanel and Amplitude all work
this way; Firebase's API key in google-services.json too.) Reading needs a
dashboard login.

STORED AS A HASH ANYWAY
We store SHA-256(key), never the key, exactly like refresh tokens
(app/core/security.py). The plain key is shown ONCE, when it is created. A
leaked DATABASE backup then can't be used to send fake events into every
project. SHA-256 (fast) is fine here, unlike for passwords: the key has
~190 random bits, so there is nothing to guess.

    prefix      the first characters ("tl_live_9fQx"), stored in clear so the
                dashboard can show WHICH key is which ("tl_live_9fQx…")
    key_hash    SHA-256, hex, UNIQUE: how a request finds its key (one index lookup)
    name        a label the owner chooses: "Android 2.3", "iOS release"

ROTATION, NOT EDITING
A key never changes. To replace one: create a new key (two may be active at
the same time), ship it in the next app release, wait until old versions
fade away, then REVOKE the old one. Revoked rows stay, for the record.

Phase 7 does all of that in one call: POST /keys/{id}/rotate creates the new
key and gives the old one an `expires_at` (7 days by default). Until then
both work; after it, the old key is refused exactly like a revoked one,
without anyone having to remember to revoke it.

    expires_at        when a rotated key stops working (NULL = never)
    last_refused_at   when an app last sent this key AFTER it was revoked or
                      expired: "old app versions are still out there"
                      (written at most once an hour, like last_used_at)
"""

import uuid
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import DateTime, ForeignKey, Index, String, func, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.core import clock
from app.models.base import Base, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from app.models.project import Project

# Every key starts with this. "live" leaves room for a "tl_test_" kind later
# (a sandbox that never shows up in the real charts). A recognizable prefix
# also lets secret scanners (GitHub's, gitleaks) find keys pasted into code.
WRITE_KEY_PREFIX = "tl_live_"

# How many characters of the key are kept in clear: the prefix + 4.
SHOWN_PREFIX_LENGTH = len(WRITE_KEY_PREFIX) + 4


def key_is_active(revoked_at: datetime | None, expires_at: datetime | None, now: datetime) -> bool:
    """THE rule, used by the model and by the SDK's key check (app/core/write_keys.py)."""
    if revoked_at is not None:
        return False
    if expires_at is not None and expires_at <= now:
        return False
    return True


class WriteKey(UUIDPrimaryKeyMixin, Base):
    __tablename__ = "write_keys"
    __table_args__ = (
        # "The active keys of project X": a PARTIAL index holds only the rows
        # that aren't revoked, so it stays tiny however many keys were revoked.
        Index("ix_write_keys_active_by_project", "project_id", postgresql_where=text("revoked_at IS NULL")),
    )

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"))
    name: Mapped[str] = mapped_column(String(60))
    prefix: Mapped[str] = mapped_column(String(20))
    key_hash: Mapped[str] = mapped_column(String(64), unique=True)

    created_by_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # "Is anything still sending with this key?" - the question to ask before
    # revoking it. Updated at most once an hour (app/core/write_keys.py).
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Phase 7 (key rotation).
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_refused_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    project: Mapped["Project"] = relationship(lazy="raise")

    @property
    def is_active(self) -> bool:
        """Not revoked, and not past its rotation expiry."""
        return key_is_active(self.revoked_at, self.expires_at, clock.utc_now())

    def __repr__(self) -> str:
        return f"<WriteKey {self.prefix}… active={self.is_active}>"
