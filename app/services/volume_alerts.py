"""
The VOLUME ALERT (Phase 7): every hour, the worker compares each project's
stored events in the last complete hours with the same hours a week
earlier, and records an alert when one fell by more than half
(app/domain/ingestion_health.py has the rule and why "a week").

    12:05   check 09:00-10:00, 10:00-11:00, 11:00-12:00
            11:00-12:00: 180 events; last week's 11:00-12:00: 2 400  ->  ALERT (-92.5 %)

THE ALERT IS A ROW AND A LOG LINE, NOT AN EMAIL (yet)
`volume_alerts` (shown by GET /ingestion-health) and a WARNING in the
worker's log, which is where a log-based alert (Grafana Loki, CloudWatch)
would pick it up. Sending email or push is a later step: the decision
"is this an alert?" is the hard part, and it's here.

WHY THE LAST 3 HOURS, NOT ONLY THE LAST ONE
A worker that was down at 12:05 still checks 11:00 at 13:05. The alert
table is UNIQUE per (project, hour), so looking at an hour again never
reports it twice (INSERT ... ON CONFLICT DO NOTHING RETURNING tells which
rows are new, and only those are logged). Two workers running the job at
the same moment are safe for the same reason.

NEVER ON HALF-COPIED HOURS
The counts reach `ingest_stats` 2-3 minutes after each minute ends
(app/services/ingest_stats.py). If the worker was down, an hour's minutes
may still wait in Redis: judging that hour now would see a "drop" that is
only a delay. So an hour with a minute still pending in Redis is skipped
this run (and checked next run). If Redis can't be read, the whole run is
skipped.

A KILL SWITCH IS NOT AN OUTAGE
A project whose SDK config has `enabled: false` is expected to go quiet:
no alert.

Android analogy: a periodic WorkManager job that compares two Room
aggregates and writes a row + a Log.w, not a notification.
"""

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.domain.ingestion_health import VolumeCheck, drop_percent, is_volume_drop
from app.domain.sdk_config import settings_from_json
from app.services.ingest_stats import PENDING_KEYS, parse_counter_key

logger = logging.getLogger(__name__)

HOURS_CHECKED = 3
WEEK = timedelta(days=7)
HOUR = timedelta(hours=1)

HOURLY_ACCEPTED = text(
    """
    SELECT project_id, date_trunc('hour', minute) AS hour, sum(accepted)::bigint AS accepted
    FROM ingest_stats
    WHERE (minute >= :first AND minute < :last) OR (minute >= :first_before AND minute < :last_before)
    GROUP BY 1, 2
    """
)

LATEST_CONFIG = text(
    """
    SELECT DISTINCT ON (project_id) project_id, version, settings
    FROM sdk_config_versions WHERE project_id = ANY(:projects)
    ORDER BY project_id, version DESC
    """
)

SAVE_ALERT = text(
    """
    INSERT INTO volume_alerts (project_id, hour, expected, actual, created_at)
    VALUES (:project, :hour, :expected, :actual, :now)
    ON CONFLICT (project_id, hour) DO NOTHING
    RETURNING id
    """
)


@dataclass
class VolumeReport:
    hours_checked: list[datetime] = field(default_factory=list)
    hours_skipped: int = 0  # still pending in Redis
    new_alerts: int = 0
    redis_down: bool = False


def hour_start(moment: datetime) -> datetime:
    return moment.replace(minute=0, second=0, microsecond=0)


async def _pending_hours(redis: Redis) -> set[datetime]:
    """The hours that still have a minute in Redis, not yet in ingest_stats."""
    hours = set()
    for key in await redis.smembers(PENDING_KEYS):
        _, minute = parse_counter_key(key)
        hours.add(hour_start(minute))
    return hours


async def check_volume(session: AsyncSession, redis: Redis, now: datetime) -> VolumeReport:
    """Record an alert for every (project, hour) of the last 3 complete hours that dropped. Commits."""
    report = VolumeReport()
    this_hour = hour_start(now)
    candidates = [this_hour - HOUR * back for back in range(HOURS_CHECKED, 0, -1)]
    try:
        pending = await _pending_hours(redis)
    except (RedisError, OSError) as error:
        logger.warning("Volume alert: Redis unreadable (%s); skipping this run", type(error).__name__)
        report.redis_down = True
        return report
    hours = [hour for hour in candidates if hour not in pending]
    report.hours_skipped = len(candidates) - len(hours)
    report.hours_checked = hours
    if not hours:
        return report

    first, last = hours[0], hours[-1] + HOUR
    accepted: dict[tuple[uuid.UUID, datetime], int] = {}
    rows = await session.execute(
        HOURLY_ACCEPTED, {"first": first, "last": last, "first_before": first - WEEK, "last_before": last - WEEK}
    )
    for row in rows:
        accepted[(row.project_id, row.hour)] = row.accepted

    # Every (project, hour) whose hour LAST WEEK had events: this week's may
    # have no row at all (total silence, the case that matters most).
    drops: list[tuple[uuid.UUID, datetime, VolumeCheck]] = []
    for (project_id, hour_before), expected in accepted.items():
        hour = hour_before + WEEK
        if hour not in hours:
            continue  # a row of THIS week (or an hour skipped as pending)
        check = VolumeCheck(expected=expected, actual=accepted.get((project_id, hour), 0))
        if is_volume_drop(check, settings.volume_alert_drop_ratio, settings.volume_alert_min_events):
            drops.append((project_id, hour, check))
    if not drops:
        return report

    switched_off = set()
    for row in await session.execute(LATEST_CONFIG, {"projects": list({project for project, _, _ in drops})}):
        if not settings_from_json(row.settings, row.version).enabled:
            switched_off.add(row.project_id)

    for project_id, hour, check in sorted(drops, key=lambda drop: (drop[1], str(drop[0]))):
        if project_id in switched_off:
            continue
        saved = await session.scalar(
            SAVE_ALERT, {"project": project_id, "hour": hour, "expected": check.expected, "actual": check.actual, "now": now}
        )
        if saved is not None:
            report.new_alerts += 1
            logger.warning(
                "Volume alert: project %s stored %d events in %s UTC, %d in the same hour last week (-%.1f %%)",
                project_id,
                check.actual,
                f"{hour:%Y-%m-%d %H:00}",
                check.expected,
                drop_percent(check),
            )
    await session.commit()
    return report


@dataclass
class PruneReport:
    stats_rows: int
    alerts: int


async def prune_health_data(session: AsyncSession, now: datetime) -> PruneReport:
    """
    Daily: forget ingest stats older than INGEST_STATS_KEEP_DAYS (35) and
    alerts older than VOLUME_ALERTS_KEEP_DAYS (90). Without it, a busy
    project adds ~1 440 rows a day per SDK version, forever. Commits.
    """
    stats = await session.execute(
        text("DELETE FROM ingest_stats WHERE minute < :before"),
        {"before": now - timedelta(days=settings.ingest_stats_keep_days)},
    )
    alerts = await session.execute(
        text("DELETE FROM volume_alerts WHERE hour < :before"),
        {"before": now - timedelta(days=settings.volume_alerts_keep_days)},
    )
    await session.commit()
    return PruneReport(stats_rows=stats.rowcount, alerts=alerts.rowcount)
