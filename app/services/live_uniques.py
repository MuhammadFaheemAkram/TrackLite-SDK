"""
LIVE UNIQUE USERS, APPROXIMATELY (Phase 4): HyperLogLog in Redis.

    PFADD   tl:hll:<project>:20261205  "a:install-1" "u:user-42" ...    (at ingest, per batch)
    PFCOUNT tl:hll:<project>:20261205                                     -> ~ daily active
    PFCOUNT tl:hll:<project>:20261129 ... tl:hll:<project>:20261205      -> ~ weekly active (a UNION, free)

WHAT A HYPERLOGLOG IS
---------------------
A counter of DISTINCT things that never stores the things. Each id is
hashed; the hash's leading zero bits are a coin-toss streak (a streak of
20 zeros needs about a million different tosses to show up). 16,384 small
registers keep the longest streak each saw, and their harmonic mean gives
the count. Redis uses 12 KB per key, whatever the count (1 or a billion),
with a standard error of 0.81 %. Two sketches merge by taking the larger
register of each pair, so "unique people this week" = PFCOUNT of 7 day
keys, with no double counting of someone active on 5 of those days.

    exact (Phase 4 rollups)                 approximate (this file)
    one row per person per day              12 KB per project per day
    2-3 minutes behind (the worker)         live: counted at ingest
    people (installs merged on login)       DISTINCT IDS: a person's install and
                                            user id count twice on the day they log in
    any past day                            the last 40 days (keys expire)

The dashboard's "people today" uses the live count; reports use the exact
one. docs/PHASE_4_SUMMARY.md measures the difference.

THE ID: "u:" + userId when the event has one, otherwise "a:" + anonymousId
(the prefixes keep a user id and an install id with the same text apart).
It can't be the PERSON: the person is decided later by the worker.

BEST EFFORT, like the ingest counters: a Redis problem is logged, never
raised. The events are already safe in PostgreSQL.
"""

import logging
import uuid
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import settings
from app.domain.events import ValidEvent

logger = logging.getLogger(__name__)

KEY_PREFIX = "tl:hll:"


def hll_key(project_id: uuid.UUID, day: date) -> str:
    return f"{KEY_PREFIX}{project_id}:{day:%Y%m%d}"


def distinct_id(event: ValidEvent) -> str:
    if event.user_id is not None:
        return "u:" + event.user_id
    return "a:" + event.anonymous_id


async def record_uniques(redis: Redis, project_id: uuid.UUID, time_zone: str, events: list[ValidEvent]) -> None:
    """PFADD each accepted event's id under its LOCAL day. One round trip. Never raises."""
    if not events:
        return
    zone = ZoneInfo(time_zone)
    ids_by_day: dict[date, set[str]] = {}
    for event in events:
        day = event.ts.astimezone(zone).date()
        ids_by_day.setdefault(day, set()).add(distinct_id(event))

    ttl = int(timedelta(days=settings.live_uniques_days).total_seconds())
    try:
        pipe = redis.pipeline(transaction=False)
        for day, ids in ids_by_day.items():
            key = hll_key(project_id, day)
            pipe.pfadd(key, *ids)
            pipe.expire(key, ttl)
        await pipe.execute()
    except (RedisError, OSError) as error:
        logger.warning("Could not add a batch to the live uniques (%s); they miss it", type(error).__name__)


async def count_uniques(redis: Redis, project_id: uuid.UUID, days: list[date]) -> int:
    """The approximate number of distinct ids over these days (a union). Raises on a Redis problem."""
    return await redis.pfcount(*[hll_key(project_id, day) for day in days])
