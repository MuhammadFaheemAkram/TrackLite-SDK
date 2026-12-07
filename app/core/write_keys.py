"""
WRITE KEYS: making them, and checking the one an SDK sends.

    Authorization: Bearer tl_live_9fQxv2…   ->   which PROJECT is this?

(What a write key is, and why it is stored as a hash: app/models/write_key.py.)

THE HOT PATH
From Phase 2, every POST /v1/batch from every phone runs this check. A
popular app sends thousands of batches a minute, all with the SAME key. One
SELECT per request would work, but it would be the same SELECT, with the same
answer, thousands of times. So each API process keeps a small in-memory
cache:

    key hash -> (project id, key id), remembered for WRITE_KEY_CACHE_SECONDS (60)

    request 1     cache miss -> SELECT -> remember it
    requests 2..N cache hit  -> no database at all

THE PRICE OF A CACHE: REVOCATION IS NOT INSTANT
A key revoked at 10:00:00 can still be accepted until 10:01:00 by a process
that checked it at 10:00:00 - 1 s. For a write key that's an acceptable
trade (the worst case is one more minute of events from an old app
version). The process that handles the revoke request forgets the key at
once (forget_key below); the others catch up when their copy expires. A
login token would never get this treatment (Phase 1 of every earlier
project: a disabled user is refused on the very next request).

Android analogy: an in-memory LruCache in front of a Room query, with a
time-to-live.

REFUSED KEYS ARE CACHED TOO (Phase 7)
After a rotation, the OLD key lives on in every copy of the old app
version. Thousands of phones keep sending it for weeks, and each request
used to cost a SELECT that found the key revoked. Now a refused key
(revoked, or past its rotation expiry) is remembered for the same 60
seconds: one SELECT per key per process per minute, however many phones.
Only keys that EXIST are cached this way, so a flood of random made-up keys
can't fill the cache (those cost one indexed lookup each, as before).

A ROTATED KEY STOPS ON TIME
A cached key with an `expires_at` is remembered only until that moment
(at most 60 s), so it is refused from its expiry on, not up to a minute
later.

THE CLOCK: the cache's expiry reads clock.utc_now() (app/core/clock.py),
so a test can move the time forward and see an entry expire.

"LAST USED" WITHOUT A WRITE PER REQUEST
The dashboard shows when a key was last used ("still in use? safe to
revoke?"). Updating that column on every request would turn every read into
a write. Instead it is written on a cache MISS, and only when the stored
value is more than an hour old: at most one small UPDATE per key per hour
per process.
"""

import hashlib
import logging
import secrets
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import UnauthorizedError
from app.models.project import Project
from app.models.write_key import SHOWN_PREFIX_LENGTH, WRITE_KEY_PREFIX, WriteKey, key_is_active

logger = logging.getLogger(__name__)

# Characters after the prefix: what secrets.token_urlsafe() produces.
_KEY_ALPHABET = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")
MIN_SECRET_LENGTH = 20
MAX_SECRET_LENGTH = 64

# The cache stops growing here. Real projects have a handful of keys each,
# so reaching it means someone is sending thousands of DIFFERENT valid keys:
# then we simply start over (simple and safe; an LRU would be fancier).
MAX_CACHED_KEYS = 10_000


class InvalidWriteKeyError(UnauthorizedError):
    """
    401 INVALID_WRITE_KEY: missing, malformed, unknown, revoked or expired.

    ONE code for all of them. The SDKs treat it as TERMINAL (stop sending,
    keep the queue, log a clear message for the developer), never as "retry
    later": retrying with a wrong key can't start working by itself.

    Phase 7: the MESSAGE says when a key was revoked or expired, because
    that's the developer's next step ("ship the new key"). This tells an
    attacker nothing: to see it, they must already hold a real (old) key,
    and 192 random bits can't be guessed either way. A key that never
    existed still gets the general message.
    """

    code = "INVALID_WRITE_KEY"


INVALID_KEY_MESSAGE = "Missing or invalid write key. Send 'Authorization: Bearer tl_live_…' with an active key of your project."
REVOKED_KEY_MESSAGE = "This write key was revoked. Ship the app with the project's current write key."
EXPIRED_KEY_MESSAGE = "This write key expired after a key rotation. Ship the app with the project's current write key."


@dataclass(frozen=True)
class WriteKeyIdentity:
    """Who is calling: the answer every SDK route gets from the check."""

    project_id: uuid.UUID
    key_id: uuid.UUID
    # Phase 4: the project's reporting time zone, so ingestion can file the
    # live (HyperLogLog) counts under the project's LOCAL day. Cached with
    # the key: a time-zone change reaches the live counts within a minute.
    time_zone: str = "UTC"


@dataclass(frozen=True)
class _CacheEntry:
    # None = a REFUSED key (revoked or expired): `refusal` says why.
    identity: WriteKeyIdentity | None
    expires_at: datetime
    refusal: str = ""


_cache: dict[str, _CacheEntry] = {}


# ------------------------------------------------------------------ making keys


def new_write_key() -> str:
    """'tl_live_' + 32 random URL-safe characters (24 bytes = 192 bits from the OS)."""
    return WRITE_KEY_PREFIX + secrets.token_urlsafe(24)


def hash_write_key(plain_key: str) -> str:
    """SHA-256, 64 hex characters: the only form of the key the database keeps."""
    return hashlib.sha256(plain_key.encode("utf-8")).hexdigest()


def shown_prefix(plain_key: str) -> str:
    """'tl_live_9fQxv2…' -> 'tl_live_9fQx': enough to tell two keys apart in a list."""
    return plain_key[:SHOWN_PREFIX_LENGTH]


def looks_like_a_write_key(candidate: str) -> bool:
    """
    The shape only: our prefix, then 20-64 URL-safe characters. Checked
    before hashing, so garbage (a JWT pasted by mistake, 10 KB of junk)
    never reaches the database.
    """
    if not candidate.startswith(WRITE_KEY_PREFIX):
        return False
    secret = candidate[len(WRITE_KEY_PREFIX):]
    if len(secret) < MIN_SECRET_LENGTH or len(secret) > MAX_SECRET_LENGTH:
        return False
    for character in secret:
        if character not in _KEY_ALPHABET:
            return False
    return True


# ------------------------------------------------------------------ checking keys


async def authenticate_write_key(db: AsyncSession, plain_key: str | None) -> WriteKeyIdentity:
    """The plain key from the request -> its project. Raises InvalidWriteKeyError (401)."""
    if plain_key is None or not looks_like_a_write_key(plain_key):
        raise InvalidWriteKeyError(INVALID_KEY_MESSAGE)

    key_hash = hash_write_key(plain_key)
    now = clock.utc_now()

    cached = _cache.get(key_hash)
    if cached is not None and cached.expires_at > now:
        if cached.identity is None:
            raise InvalidWriteKeyError(cached.refusal)
        return cached.identity

    # Revoked and expired keys are read too (Phase 7): to say so, and to
    # cache the refusal.
    row = (
        await db.execute(
            select(
                WriteKey.id,
                WriteKey.project_id,
                WriteKey.last_used_at,
                WriteKey.last_refused_at,
                WriteKey.revoked_at,
                WriteKey.expires_at,
                Project.time_zone,
            )
            .join(Project, Project.id == WriteKey.project_id)
            .where(WriteKey.key_hash == key_hash)
        )
    ).first()
    if row is None:
        _cache.pop(key_hash, None)
        raise InvalidWriteKeyError(INVALID_KEY_MESSAGE)

    remember_until = now + timedelta(seconds=settings.write_key_cache_seconds)
    if not key_is_active(row.revoked_at, row.expires_at, now):
        refusal = REVOKED_KEY_MESSAGE if row.revoked_at is not None else EXPIRED_KEY_MESSAGE
        await _touch(db, row.id, WriteKey.last_refused_at, row.last_refused_at, now)
        _remember(key_hash, _CacheEntry(identity=None, expires_at=remember_until, refusal=refusal))
        raise InvalidWriteKeyError(refusal)

    identity = WriteKeyIdentity(project_id=row.project_id, key_id=row.id, time_zone=row.time_zone)
    await _touch(db, row.id, WriteKey.last_used_at, row.last_used_at, now)
    # A rotated key: remembered only until it expires, so it stops on time.
    if row.expires_at is not None and row.expires_at < remember_until:
        remember_until = row.expires_at
    _remember(key_hash, _CacheEntry(identity=identity, expires_at=remember_until))
    return identity


def _remember(key_hash: str, entry: _CacheEntry) -> None:
    if len(_cache) >= MAX_CACHED_KEYS:
        logger.warning("Write-key cache full (%s entries): starting over.", len(_cache))
        _cache.clear()
    _cache[key_hash] = entry


async def _touch(db: AsyncSession, key_id: uuid.UUID, column, stored: datetime | None, now: datetime) -> None:
    """
    Record "used now" (last_used_at) or "refused now" (last_refused_at) if
    the stored value is older than the touch interval.

    The WHERE repeats the age check, so two processes missing the cache at
    the same moment don't both write: the second UPDATE matches 0 rows.
    Committed at once: the SDK route's own transaction (Phase 2) must not
    hold this row lock while it inserts events.
    """
    interval = timedelta(seconds=settings.write_key_touch_interval_seconds)
    if stored is not None and stored > now - interval:
        return
    await db.execute(
        update(WriteKey)
        .where(
            WriteKey.id == key_id,
            or_(column.is_(None), column <= now - interval),
        )
        .values({column.key: now})
    )
    await db.commit()


def forget_key(key_hash: str) -> None:
    """Called when a key is revoked or rotated: THIS process re-reads it at its next request."""
    _cache.pop(key_hash, None)


def clear_cache() -> None:
    """Tests: every test starts with an empty cache."""
    _cache.clear()
