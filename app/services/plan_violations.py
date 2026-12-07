"""
Counting tracking-plan violations (Phase 6): in Redis at ingest, copied to
`schema_violations` by the worker every minute. The same path as the ingest
stats (app/services/ingest_stats.py), for the same reason: a buggy release
can send thousands of bad events a second, all counting into ONE row
(project, day, event, kind, property). In PostgreSQL that row would be a
lock every batch waits for (Phase 2's "hot row"). HINCRBY in Redis never
waits.

    each batch (API):   HINCRBY tl:plan:<project>:<YYYYMMDD>  ["WRONG_TYPE","purchase","amount"]   3
                                                              b:["WRONG_TYPE","purchase","amount"] 3   (of which blocked)
                        SADD    tl:plan:pending <that key>

    every minute (worker): every pending key -> the day's TOTALS overwrite
                        the rows (safe to run twice) -> a day that ended
                        10 minutes ago is done: its key is deleted.

Best effort: if Redis is down, the batch is stored and the violation isn't
counted (logged). Counted: violations of events that were STORED or
BLOCKED, never of duplicates (a retried batch doesn't count twice).
"""

import json
import logging
import uuid
from collections import Counter
from datetime import UTC, date, datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.tracking_plan import Violation
from app.models import SchemaViolation

logger = logging.getLogger(__name__)

PENDING_KEYS = "tl:plan:pending"
KEY_PREFIX = "tl:plan:"
BLOCKED_PREFIX = "b:"
KEY_TTL_SECONDS = 3 * 24 * 3600
# A day's key is copied one last time, then deleted, this long after the day ended.
SETTLE_TIME = timedelta(minutes=10)


def violations_key(project_id: uuid.UUID, day: date) -> str:
    return f"{KEY_PREFIX}{project_id}:{day:%Y%m%d}"


def parse_violations_key(key: str) -> tuple[uuid.UUID, date]:
    project, day = key.removeprefix(KEY_PREFIX).rsplit(":", 1)
    return uuid.UUID(project), datetime.strptime(day, "%Y%m%d").date()


def _field(violation: Violation) -> str:
    # JSON, not "a|b|c": property keys may contain any character.
    return json.dumps([violation.kind.value, violation.event_name, violation.property], separators=(",", ":"))


async def record_violations(
    redis: Redis,
    project_id: uuid.UUID,
    now: datetime,
    counted: Counter[Violation],
    blocked: Counter[Violation],
) -> None:
    """Count one batch's violations. Never raises."""
    if not counted:
        return
    key = violations_key(project_id, now.astimezone(UTC).date())
    try:
        pipe = redis.pipeline(transaction=False)
        for violation, count in counted.items():
            pipe.hincrby(key, _field(violation), count)
        for violation, count in blocked.items():
            pipe.hincrby(key, BLOCKED_PREFIX + _field(violation), count)
        pipe.expire(key, KEY_TTL_SECONDS)
        pipe.sadd(PENDING_KEYS, key)
        await pipe.execute()
    except (RedisError, OSError) as error:
        logger.warning("Could not count tracking-plan violations in Redis (%s)", type(error).__name__)


def _rows(project_id: uuid.UUID, day: date, values: dict[str, str]) -> list[dict]:
    rows: dict[str, dict] = {}
    for field, count in values.items():
        is_blocked = field.startswith(BLOCKED_PREFIX)
        name = field.removeprefix(BLOCKED_PREFIX)
        kind, event_name, prop = json.loads(name)
        row = rows.setdefault(
            name,
            {"project_id": project_id, "day": day, "event_name": event_name, "kind": kind, "property": prop, "count": 0, "blocked": 0},
        )
        row["blocked" if is_blocked else "count"] = int(count)
    return list(rows.values())


async def flush_violations(redis: Redis, session: AsyncSession, now: datetime) -> int:
    """Copy every pending day's totals into schema_violations. Returns the rows written. Commits."""
    keys = sorted(await redis.smembers(PENDING_KEYS))
    rows: list[dict] = []
    finished: list[str] = []
    for key in keys:
        project_id, day = parse_violations_key(key)
        values = await redis.hgetall(key)
        rows.extend(_rows(project_id, day, values))
        day_end = datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(days=1)
        if now >= day_end + SETTLE_TIME:
            finished.append(key)
    if rows:
        statement = insert(SchemaViolation).values(rows)
        # OVERWRITE with the day's running totals: a second run writes the same numbers.
        statement = statement.on_conflict_do_update(
            index_elements=[
                SchemaViolation.project_id,
                SchemaViolation.day,
                SchemaViolation.event_name,
                SchemaViolation.kind,
                SchemaViolation.property,
            ],
            set_={"count": statement.excluded.count, "blocked": statement.excluded.blocked, "updated_at": now},
        )
        await session.execute(statement)
        await session.commit()
    if finished:  # only after the commit (as in ingest_stats.py)
        pipe = redis.pipeline(transaction=False)
        pipe.delete(*finished)
        pipe.srem(PENDING_KEYS, *finished)
        await pipe.execute()
    return len(rows)
