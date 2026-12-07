"""
IngestionHealthService (Phase 7): GET /projects/{id}/ingestion-health.

Everything comes from `ingest_stats` (one row per project, minute and SDK
version) and never from the events table: a week of a busy project is
10 080 minutes x a few SDK versions = tens of thousands of small rows, read
through the primary key (project_id, minute, ...). Counting a week of raw
events would read millions.

FOUR SMALL QUERIES, ALL GROUPED IN POSTGRESQL
    per SDK version    sums + the last minute seen
    rejection codes    per SDK: jsonb_each_text unpacks {"TOO_OLD": 2} into rows
    lateness           the histogram summed over the window
    per hour           a chart of the window

Grouping in SQL sends a few dozen rows to Python instead of every minute.

THE PLANNER NEEDS TO KNOW THE DISK IS AN SSD (measured, docs/PHASE_7_SUMMARY.md)
With PostgreSQL's default `random_page_cost = 4` (a model of spinning
disks, where a random read costs 4 sequential ones), the planner priced
"50,000 rows of one project through the primary key" just above "read the
whole 2.9 GB table in parallel", and chose the full scan: ~670 ms for a
week, growing with EVERY project's rows. With 1.1, the usual value for SSDs
(every cloud database), it uses the index: ~55 ms, growing only with this
project's rows. The setting is changed for these queries only (SET LOCAL
lasts until the transaction ends); Phase 8 sets it for the whole server.
"""

import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta

from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.redis_client import get_redis
from app.domain.ingestion_health import LATENESS_LABELS, VolumeCheck, bucket_reaching, drop_percent
from app.models import ProjectRole, User
from app.schemas.ingestion_health import (
    Freshness,
    HourCounts,
    IngestCounts,
    IngestionHealth,
    LatenessBucket,
    SdkIngestCounts,
    VolumeAlertResponse,
)
from app.services.ingest_stats import last_event_key, minute_start
from app.services.project_access import ProjectAccess

ALERT_DAYS = 7
MAX_ALERTS = 50

PER_SDK = text(
    """
    SELECT sdk_name, sdk_version,
           sum(accepted)::bigint AS accepted, sum(duplicates)::bigint AS duplicates,
           sum(rejected)::bigint AS rejected, max(minute) AS last_seen
    FROM ingest_stats
    WHERE project_id = :project AND minute >= :first AND minute < :last
    GROUP BY sdk_name, sdk_version
    """
)

REJECTED_BY_CODE = text(
    """
    SELECT s.sdk_name, s.sdk_version, c.key AS code, sum(c.value::bigint)::bigint AS count
    FROM ingest_stats s CROSS JOIN LATERAL jsonb_each_text(s.rejected_by_code) c
    WHERE s.project_id = :project AND s.minute >= :first AND s.minute < :last
    GROUP BY s.sdk_name, s.sdk_version, c.key
    """
)

LATENESS = text(
    """
    SELECT l.key AS bucket, sum(l.value::bigint)::bigint AS count
    FROM ingest_stats s CROSS JOIN LATERAL jsonb_each_text(s.lateness) l
    WHERE s.project_id = :project AND s.minute >= :first AND s.minute < :last
    GROUP BY l.key
    """
)

HOURLY = text(
    """
    SELECT date_trunc('hour', minute) AS hour,
           sum(accepted)::bigint AS accepted, sum(duplicates)::bigint AS duplicates,
           sum(rejected)::bigint AS rejected
    FROM ingest_stats
    WHERE project_id = :project AND minute >= :first AND minute < :last
    GROUP BY 1 ORDER BY 1
    """
)

ALERTS = text(
    """
    SELECT hour, expected, actual, created_at FROM volume_alerts
    WHERE project_id = :project AND hour >= :since
    ORDER BY hour DESC LIMIT :limit
    """
)


class IngestionHealthService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.access = ProjectAccess(db, user)

    async def health(self, project_id: uuid.UUID, hours: int) -> IngestionHealth:
        await self.access.require(project_id, ProjectRole.VIEWER)
        # See the module docstring: index scans, not a full-table scan.
        await self.db.execute(text("SET LOCAL random_page_cost = 1.1"))
        now = clock.utc_now()
        last = minute_start(now)
        first = last - timedelta(hours=hours)
        window = {"project": project_id, "first": first, "last": last}

        # Per SDK version, with its rejection codes.
        codes: dict[tuple[str, str], dict[str, int]] = {}
        for row in await self.db.execute(REJECTED_BY_CODE, window):
            codes.setdefault((row.sdk_name, row.sdk_version), {})[row.code] = row.count
        by_sdk = [
            SdkIngestCounts(
                sdk_name=row.sdk_name,
                sdk_version=row.sdk_version,
                accepted=row.accepted,
                duplicates=row.duplicates,
                rejected=row.rejected,
                rejected_by_code=codes.get((row.sdk_name, row.sdk_version), {}),
                last_seen_at=row.last_seen,
            )
            for row in await self.db.execute(PER_SDK, window)
        ]
        # Most events first; the name and version break ties (a stable order for the screen and the tests).
        by_sdk.sort(key=lambda sdk: (-(sdk.accepted + sdk.duplicates + sdk.rejected), sdk.sdk_name, sdk.sdk_version))

        all_codes: Counter[str] = Counter()
        for sdk in by_sdk:
            all_codes.update(sdk.rejected_by_code)
        totals = IngestCounts(
            accepted=sum(sdk.accepted for sdk in by_sdk),
            duplicates=sum(sdk.duplicates for sdk in by_sdk),
            rejected=sum(sdk.rejected for sdk in by_sdk),
            rejected_by_code=dict(all_codes.most_common()),
        )

        hourly = [
            HourCounts(hour=row.hour, accepted=row.accepted, duplicates=row.duplicates, rejected=row.rejected)
            for row in await self.db.execute(HOURLY, window)
        ]

        lateness = {row.bucket: row.count for row in await self.db.execute(LATENESS, window)}
        freshness = await self._freshness(project_id, lateness)

        alerts = [
            VolumeAlertResponse(
                hour=row.hour,
                expected=row.expected,
                actual=row.actual,
                drop_percent=drop_percent(VolumeCheck(row.expected, row.actual)),
                created_at=row.created_at,
            )
            for row in await self.db.execute(
                ALERTS, {"project": project_id, "since": now - timedelta(days=ALERT_DAYS), "limit": MAX_ALERTS}
            )
        ]

        return IngestionHealth(
            first=first, to=last, totals=totals, by_sdk=by_sdk, hourly=hourly, freshness=freshness, volume_alerts=alerts
        )

    async def _freshness(self, project_id: uuid.UUID, lateness: dict[str, int]) -> Freshness:
        total = sum(lateness.values())
        buckets = [
            LatenessBucket(
                up_to=label,
                events=lateness.get(label, 0),
                share=round(lateness.get(label, 0) / total, 4) if total else 0.0,
            )
            for label in LATENESS_LABELS
        ]
        return Freshness(
            buckets=buckets,
            median_within=bucket_reaching(lateness, 0.5),
            p95_within=bucket_reaching(lateness, 0.95),
            last_event_received_at=await _last_event_at(project_id),
        )


async def _last_event_at(project_id: uuid.UUID) -> datetime | None:
    """From Redis (set by every batch with a stored event). Redis down: unknown (null), not an error."""
    try:
        value = await get_redis().get(last_event_key(project_id))
    except (RedisError, OSError):
        return None
    if value is None:
        return None
    return datetime.fromtimestamp(int(value), UTC)
