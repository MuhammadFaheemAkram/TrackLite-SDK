"""
Projects and their members.

A PROJECT is one app (or one product) that sends analytics: "TrackLite
Sample", "SpendWise Android"... Every event (Phase 2) belongs to exactly one
project, chosen by the WRITE KEY the SDK sends (app/models/write_key.py).
That's how one TrackLite server keeps many apps' data apart.

    projects          id, name, time_zone; from Phase 6 also retention_days,
                      tracking_plan_mode, pii_rules, pii_salt, events_kept_from
    project_members   (project, user) -> role OWNER / VIEWER

THE REPORTING TIME ZONE
"Events per day" needs a definition of DAY. Phones are everywhere, the
server runs in UTC, and the people reading the chart sit in one office. So
each project chooses ONE IANA time zone ("Asia/Karachi"), and from Phase 4
every daily or weekly number is cut at midnight in that zone. (Mixpanel and
Amplitude do the same: a project setting, not a per-viewer one, so two
people looking at the same chart see the same numbers.)

Android analogy: a project is like a Firebase project: one google-services.json
per app, and the console groups the data by it.
"""

import json
import uuid
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import Date, DateTime, Enum, ForeignKey, Integer, LargeBinary, String, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.domain.pii import DEFAULT_PII_RULES, rules_to_json
from app.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin
from app.models.enums import ProjectRole, TrackingPlanMode

if TYPE_CHECKING:
    from app.models.user import User


class Project(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "projects"

    name: Mapped[str] = mapped_column(String(80))
    # An IANA name, checked by the schema (app/schemas/common.py, TimeZoneName).
    time_zone: Mapped[str] = mapped_column(String(64), default="UTC", server_default="UTC")

    # Who created it (kept for the record; ownership itself is a member row).
    # SET NULL: deleting that account must not delete the project of a whole team.
    created_by_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"))

    # --- Phase 6: data lifecycle and governance ---
    # Raw events are kept this many days, then archived and deleted
    # (app/services/archive_service.py). The rollups stay.
    retention_days: Mapped[int] = mapped_column(Integer, server_default="90")
    tracking_plan_mode: Mapped[TrackingPlanMode] = mapped_column(
        Enum(TrackingPlanMode, name="tracking_plan_mode"), server_default=TrackingPlanMode.OFF.value
    )
    # [{"pattern": "*email*", "action": "HASH"}, ...]: app/domain/pii.py
    pii_rules: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, server_default=text("'" + json.dumps(rules_to_json(DEFAULT_PII_RULES)) + "'::jsonb")
    )
    # The SECRET key of the HASH action: 32 random bytes per project, made by
    # PostgreSQL itself (gen_random_uuid() uses the system's strong random
    # source; two of them give 244 random bits). Never shown by the API.
    pii_salt: Mapped[bytes] = mapped_column(
        LargeBinary,
        server_default=text("decode(replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', ''), 'hex')"),
    )

    # Raw events of the days BEFORE this one have been deleted from PostgreSQL
    # (archived first: app/services/archive_service.py). None: nothing deleted
    # yet. It only moves forward (a longer retention doesn't bring days back).
    # A time-zone rebuild of the rollups starts after it (app/services/rollup_service.py).
    events_kept_from: Mapped[date | None] = mapped_column(Date)

    def __repr__(self) -> str:
        return f"<Project {self.name}>"


class ProjectMember(Base):
    """
    One row per (project, user). The OWNER is a member row too (the same
    choice as RoamReady's trips): "who may see this project?" is then ONE
    query on this table, with no special case for the owner.

    A project always has at least one OWNER: app/services/member_service.py
    refuses to remove or demote the last one.
    """

    __tablename__ = "project_members"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    # index: "my projects" looks rows up by user (the primary key starts with project_id).
    user_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), primary_key=True, index=True)
    role: Mapped[ProjectRole] = mapped_column(Enum(ProjectRole, name="project_role"))
    joined_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    # lazy="raise": async code must load it on purpose (a join), never by accident.
    user: Mapped["User"] = relationship(lazy="raise")

    def __repr__(self) -> str:
        return f"<ProjectMember {self.user_id} {self.role.value}>"
