"""
A project's INGEST POLICY (Phase 6): its tracking plan and its PII rules,
remembered by each API process for a short time.

Every batch needs them, and they change maybe once a week. Reading them
from PostgreSQL for every batch would add two queries to the hottest
endpoint; reading them once every 30 seconds per project costs nothing.

    get_ingest_policy(db, project_id)   cached for INGEST_POLICY_CACHE_SECONDS (30)
    forget_policy(project_id)           this process: the change applies at once

THE PRICE (the same as the write-key cache, app/core/write_keys.py): after
an owner changes the plan or the rules, OTHER API processes keep the old
ones for up to 30 seconds. For a plan that's harmless. For a new PII rule it
means up to 30 s of events stored without it: said in the API's description
of PUT /pii-rules, so nobody relies on it being instant.

Android analogy: an in-memory cache with a TTL in front of a repository.
"""

import time
import uuid
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.domain.pii import PiiScrubber, rules_from_json
from app.domain.tracking_plan import TrackingPlan, plan_from_rows
from app.models.enums import TrackingPlanMode

MAX_CACHED_PROJECTS = 10_000


@dataclass(frozen=True)
class IngestPolicy:
    plan: TrackingPlan
    scrubber: PiiScrubber


@dataclass(frozen=True)
class _CacheEntry:
    policy: IngestPolicy
    expires_at: float  # time.monotonic()


_cache: dict[uuid.UUID, _CacheEntry] = {}


async def load_ingest_policy(db: AsyncSession, project_id: uuid.UUID) -> IngestPolicy:
    """From the database: one query, two when a plan is checked."""
    row = (
        await db.execute(
            text("SELECT tracking_plan_mode, pii_rules, pii_salt FROM projects WHERE id = :id"),
            {"id": project_id},
        )
    ).one()
    mode = TrackingPlanMode(row.tracking_plan_mode)
    rows: list = []
    if mode is not TrackingPlanMode.OFF:
        rows = (
            await db.execute(
                text("SELECT name, properties FROM tracking_plan_events WHERE project_id = :id"),
                {"id": project_id},
            )
        ).all()
    return IngestPolicy(
        plan=plan_from_rows(mode, [(name, properties) for name, properties in rows]),
        scrubber=PiiScrubber(rules_from_json(row.pii_rules), bytes(row.pii_salt)),
    )


async def get_ingest_policy(db: AsyncSession, project_id: uuid.UUID) -> IngestPolicy:
    now = time.monotonic()
    cached = _cache.get(project_id)
    if cached is not None and cached.expires_at > now:
        return cached.policy
    policy = await load_ingest_policy(db, project_id)
    if len(_cache) >= MAX_CACHED_PROJECTS:
        _cache.clear()
    _cache[project_id] = _CacheEntry(policy, now + settings.ingest_policy_cache_seconds)
    return policy


def forget_policy(project_id: uuid.UUID) -> None:
    """After a change through this process: its next batch reads the new policy."""
    _cache.pop(project_id, None)


def clear_policies() -> None:
    """Tests: start every test with an empty cache."""
    _cache.clear()
