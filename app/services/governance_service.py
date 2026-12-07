"""
The tracking plan, its violations and the PII rules, for the dashboard
(Phase 6). Ingestion applies them (app/core/ingest_policy.py); this file
reads and replaces them.

Both the plan and the rules are replaced WHOLE by a PUT, in one
transaction: a half-saved plan would make ingestion flag (or block) events
that the owner never meant to.
"""

import uuid
from datetime import date, timedelta
from pathlib import Path

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import InvalidRangeError, NotFoundError
from app.core.ingest_policy import forget_policy
from app.domain.pii import PiiAction, PiiRule, rules_from_json, rules_to_json
from app.models import EventArchive, ProjectRole, SchemaViolation, TrackingPlanEvent, User
from app.schemas.governance import (
    MAX_VIOLATION_DAYS,
    ArchiveResponse,
    PiiRules,
    PiiRuleSpec,
    PlannedEventSpec,
    PlannedPropertySpec,
    RetentionStatus,
    TrackingPlan,
    ViolationCount,
    ViolationReport,
)
from app.services.archive_service import resolve
from app.services.project_access import ProjectAccess

DEFAULT_VIOLATION_DAYS = 7
MAX_VIOLATION_ROWS = 500
MAX_ARCHIVE_ROWS = 400


class GovernanceService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.access = ProjectAccess(db, user)

    # --- the tracking plan ------------------------------------------------------

    async def get_plan(self, project_id: uuid.UUID) -> TrackingPlan:
        access = await self.access.require(project_id, ProjectRole.VIEWER)
        rows = await self.db.scalars(
            select(TrackingPlanEvent).where(TrackingPlanEvent.project_id == project_id).order_by(TrackingPlanEvent.name)
        )
        return TrackingPlan(
            mode=access.project.tracking_plan_mode,
            events=[
                PlannedEventSpec(
                    name=row.name,
                    description=row.description,
                    properties={key: PlannedPropertySpec.model_validate(spec) for key, spec in row.properties.items()},
                )
                for row in rows
            ],
        )

    async def put_plan(self, project_id: uuid.UUID, plan: TrackingPlan) -> TrackingPlan:
        # lock=True: two owners saving at once take turns (the second one's
        # plan wins, whole), instead of mixing their rows.
        access = await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        await self.db.execute(delete(TrackingPlanEvent).where(TrackingPlanEvent.project_id == project_id))
        if plan.events:
            self.db.add_all(
                TrackingPlanEvent(
                    project_id=project_id,
                    name=event.name,
                    description=event.description,
                    properties={key: spec.model_dump(mode="json") for key, spec in event.properties.items()},
                )
                for event in plan.events
            )
        access.project.tracking_plan_mode = plan.mode
        await self.db.commit()
        forget_policy(project_id)  # this process: at once; the others within INGEST_POLICY_CACHE_SECONDS
        return await self.get_plan(project_id)

    async def violations(self, project_id: uuid.UUID, first: date | None, last: date | None) -> ViolationReport:
        access = await self.access.require(project_id, ProjectRole.VIEWER)
        today = clock.utc_now().date()
        last = last or today
        first = first or last - timedelta(days=DEFAULT_VIOLATION_DAYS - 1)
        if first > last:
            raise InvalidRangeError("`from` must not be after `to`")
        if (last - first).days + 1 > MAX_VIOLATION_DAYS:
            raise InvalidRangeError(f"At most {MAX_VIOLATION_DAYS} days at a time")
        count = func.sum(SchemaViolation.count)
        rows = await self.db.execute(
            select(
                SchemaViolation.event_name,
                SchemaViolation.kind,
                SchemaViolation.property,
                count.label("count"),
                func.sum(SchemaViolation.blocked).label("blocked"),
            )
            .where(SchemaViolation.project_id == project_id, SchemaViolation.day.between(first, last))
            .group_by(SchemaViolation.event_name, SchemaViolation.kind, SchemaViolation.property)
            .order_by(count.desc(), SchemaViolation.event_name, SchemaViolation.kind, SchemaViolation.property)
            .limit(MAX_VIOLATION_ROWS)
        )
        return ViolationReport(
            first=first,
            last=last,
            mode=access.project.tracking_plan_mode,
            violations=[
                ViolationCount(event_name=row.event_name, kind=row.kind, property=row.property, count=row.count, blocked=row.blocked)
                for row in rows
            ],
        )

    # --- PII rules --------------------------------------------------------------

    async def get_pii_rules(self, project_id: uuid.UUID) -> PiiRules:
        access = await self.access.require(project_id, ProjectRole.VIEWER)
        return PiiRules(
            rules=[PiiRuleSpec(pattern=rule.pattern, action=rule.action) for rule in rules_from_json(access.project.pii_rules)]
        )

    async def put_pii_rules(self, project_id: uuid.UUID, body: PiiRules) -> PiiRules:
        access = await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        rules = [PiiRule(rule.pattern, PiiAction(rule.action)) for rule in body.rules]
        access.project.pii_rules = rules_to_json(rules)
        await self.db.commit()
        forget_policy(project_id)
        return await self.get_pii_rules(project_id)

    # --- retention and archives -----------------------------------------------

    async def retention(self, project_id: uuid.UUID) -> RetentionStatus:
        access = await self.access.require(project_id, ProjectRole.VIEWER)
        rows = await self.db.scalars(
            select(EventArchive)
            .where(EventArchive.project_id == project_id)
            .order_by(EventArchive.day.desc())
            .limit(MAX_ARCHIVE_ROWS)
        )
        return RetentionStatus(
            retention_days=access.project.retention_days,
            events_kept_from=access.project.events_kept_from,
            archives=[ArchiveResponse.model_validate(row, from_attributes=True) for row in rows],
        )

    async def archive_file(self, project_id: uuid.UUID, day: date) -> tuple[Path, EventArchive]:
        """OWNER only: the raw events, with user ids. The file of one day."""
        await self.access.require(project_id, ProjectRole.OWNER)
        archive = await self.db.get(EventArchive, (project_id, day))
        if archive is None:
            raise NotFoundError(f"No archive for {day.isoformat()}")
        path = resolve(settings.archive_dir, archive.path)
        if not path.is_file():
            # The row says it was written; the file isn't there (a lost volume).
            raise NotFoundError(f"The archive file of {day.isoformat()} is missing on this server")
        return path, archive
