"""
The per-minute ingest counters: counted in Redis, copied to PostgreSQL by
the worker (Phase 2). app/models/ingest_stats.py explains why not straight
into PostgreSQL (one hot row per project and minute).

    each batch (API):    HINCRBY tl:ingest:<project>:<minute>  accepted 18
                                                               duplicates 2
                                                               rej:TOO_OLD 1
                         SADD    tl:ingest:pending  <that key>

    every minute (worker): for each pending key of a minute that ENDED at
                         least 2 minutes ago: HGETALL -> upsert the row ->
                         COMMIT -> DEL the key        (12:00 is copied from 12:03)

SAFE TO RUN TWICE. The row gets the minute's TOTALS (INSERT ... ON CONFLICT
DO UPDATE SET accepted = EXCLUDED.accepted), not "+ these". If the worker
dies after the COMMIT but before the DEL, the next run writes the same
totals again: no double count.

WHY WAIT 2 MINUTES? Requests count into the minute of their OWN clock. A
request that started at 12:00:59 may count at 12:01:01; another API
server's clock may be a little ahead or behind. Two minutes is plenty
for both, and nothing ever counts into a minute that old. (The counters
are for a health screen, not billing: being a minute late is fine.)

Redis keys expire after a day, so a worker that never runs can't fill
Redis forever.

PHASE 7: PER SDK, AND HOW LATE
One hash per (project, minute, SDK): the key ends with a short hash of
the SDK's name and version, and the hash holds them in clear:

    tl:ingest:<project>:<minute>:<sdk hash>   sdk_name tracklite-android
                                              sdk_version 1.0.0
                                              accepted 18 · duplicates 2 · rej:TOO_OLD 1
                                              late:1m 17 · late:1h 1

(A hash of the two, not the two themselves: a version is free text and
could contain ':'.) A key in Phase 2's form (no SDK part, during a rolling
deploy) is still read, as SDK ''. The same pipeline also stores the moment
of the project's last accepted batch (tl:last_event:<project>): "is
anything arriving RIGHT NOW?", which the per-minute rows answer only 2-3
minutes late.
"""

import hashlib
import logging
import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import IngestStats

logger = logging.getLogger(__name__)

PENDING_KEYS = "tl:ingest:pending"
KEY_PREFIX = "tl:ingest:"
LAST_EVENT_PREFIX = "tl:last_event:"
REJECTED_PREFIX = "rej:"
LATE_PREFIX = "late:"
SDK_NAME_FIELD = "sdk_name"
SDK_VERSION_FIELD = "sdk_version"
KEY_TTL_SECONDS = 24 * 3600
# A minute is copied once it ENDED at least this long ago.
SETTLE_TIME = timedelta(minutes=2)


def minute_start(moment: datetime) -> datetime:
    return moment.astimezone(UTC).replace(second=0, microsecond=0)


def sdk_hash(sdk_name: str, sdk_version: str) -> str:
    """12 hex characters naming one (SDK, version): short, and safe whatever the version text is."""
    return hashlib.sha256(f"{sdk_name}\n{sdk_version}".encode("utf-8")).hexdigest()[:12]


def counter_key(project_id: uuid.UUID, minute: datetime, sdk_name: str = "", sdk_version: str = "") -> str:
    """tl:ingest:<project>:<unix seconds of the minute>:<sdk hash>."""
    return f"{KEY_PREFIX}{project_id}:{int(minute.timestamp())}:{sdk_hash(sdk_name, sdk_version)}"


def last_event_key(project_id: uuid.UUID) -> str:
    return f"{LAST_EVENT_PREFIX}{project_id}"


def parse_counter_key(key: str) -> tuple[uuid.UUID, datetime]:
    """The project and minute of a counter key, in Phase 7's form or Phase 2's (no SDK part)."""
    parts = key.removeprefix(KEY_PREFIX).split(":")
    return uuid.UUID(parts[0]), datetime.fromtimestamp(int(parts[1]), UTC)


async def record_batch(
    redis: Redis,
    project_id: uuid.UUID,
    now: datetime,
    accepted: int,
    duplicates: int,
    rejected_codes: Counter[str],
    sdk_name: str = "",
    sdk_version: str = "",
    lateness: Counter[str] | None = None,
) -> None:
    """Count one batch. Best effort: a Redis problem is logged, never raised."""
    key = counter_key(project_id, minute_start(now), sdk_name, sdk_version)
    try:
        # transaction=False: a pipeline only to send everything in ONE round
        # trip. Each HINCRBY is atomic on its own; nothing here needs MULTI.
        pipe = redis.pipeline(transaction=False)
        pipe.hset(key, mapping={SDK_NAME_FIELD: sdk_name, SDK_VERSION_FIELD: sdk_version})
        if accepted:
            pipe.hincrby(key, "accepted", accepted)
            pipe.set(last_event_key(project_id), int(now.timestamp()), ex=KEY_TTL_SECONDS * 7)
        if duplicates:
            pipe.hincrby(key, "duplicates", duplicates)
        for code, count in rejected_codes.items():
            pipe.hincrby(key, REJECTED_PREFIX + code, count)
        for bucket, count in (lateness or {}).items():
            pipe.hincrby(key, LATE_PREFIX + bucket, count)
        pipe.expire(key, KEY_TTL_SECONDS)
        pipe.sadd(PENDING_KEYS, key)
        await pipe.execute()
    except (RedisError, OSError) as error:
        logger.warning("Could not count a batch in Redis (%s); the stats miss it", type(error).__name__)


def _counts(values: dict[str, str], prefix: str) -> dict[str, int]:
    return {field.removeprefix(prefix): int(count) for field, count in values.items() if field.startswith(prefix)}


def _row_from_hash(project_id: uuid.UUID, minute: datetime, values: dict[str, str]) -> dict:
    by_code = _counts(values, REJECTED_PREFIX)
    return {
        "project_id": project_id,
        "minute": minute,
        # Phase 2's keys have no SDK fields: ''.
        "sdk_name": values.get(SDK_NAME_FIELD, ""),
        "sdk_version": values.get(SDK_VERSION_FIELD, ""),
        "accepted": int(values.get("accepted", 0)),
        "duplicates": int(values.get("duplicates", 0)),
        "rejected": sum(by_code.values()),
        "rejected_by_code": by_code,
        "lateness": _counts(values, LATE_PREFIX),
    }


async def flush_settled_minutes(redis: Redis, session: AsyncSession, now: datetime) -> int:
    """
    Copy every minute that ended SETTLE_TIME ago (or more) from Redis into ingest_stats.
    Returns how many rows were written. Commits.
    """
    cutoff = minute_start(now) - SETTLE_TIME
    keys = sorted(await redis.smembers(PENDING_KEYS))

    rows: list[dict] = []
    done: list[str] = []
    for key in keys:
        project_id, minute = parse_counter_key(key)
        if minute + timedelta(minutes=1) > cutoff:
            continue  # ended less than 2 minutes ago: may still be filling up
        values = await redis.hgetall(key)
        done.append(key)
        if values:  # empty = expired (a worker that was down for a day)
            rows.append(_row_from_hash(project_id, minute, values))

    if rows:
        statement = insert(IngestStats).values(rows)
        # OVERWRITE with the totals: running twice writes the same numbers.
        statement = statement.on_conflict_do_update(
            index_elements=[IngestStats.project_id, IngestStats.minute, IngestStats.sdk_name, IngestStats.sdk_version],
            set_={
                "accepted": statement.excluded.accepted,
                "duplicates": statement.excluded.duplicates,
                "rejected": statement.excluded.rejected,
                "rejected_by_code": statement.excluded.rejected_by_code,
                "lateness": statement.excluded.lateness,
            },
        )
        await session.execute(statement)
        await session.commit()

    # Only AFTER the commit: if we crash before this line, the keys are
    # still there and the next run copies them again (same totals).
    if done:
        pipe = redis.pipeline(transaction=False)
        pipe.delete(*done)
        pipe.srem(PENDING_KEYS, *done)
        await pipe.execute()
    return len(rows)
