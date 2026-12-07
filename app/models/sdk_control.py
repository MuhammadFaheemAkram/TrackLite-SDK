"""
The SDK control plane's tables (Phase 7).

    sdk_config_versions   every saved version of a project's SDK config
    volume_alerts         "this hour, events fell by more than half"

`sdk_config_versions` IS APPEND-ONLY
A PUT never updates a row: it adds version N + 1. The current config is the
row with the highest version (one index lookup: the primary key is
(project_id, version)). The older rows are the history: who switched the
kill switch off, and when. A project that never saved a config has no rows
and gets the defaults (version 0).

    project   version  settings                                  created_at        created_by
    Sample    1        {"enabled": true, "sampling_rate": 1.0,…} 2026-12-07 10:00  Faheem
    Sample    2        {"enabled": false, …}                     2026-12-07 10:02  Faheem

Android analogy: a Room table you only INSERT into, read with
`ORDER BY version DESC LIMIT 1`, like an event-sourced settings log.
"""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import BigInteger, DateTime, ForeignKey, Identity, Integer, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class SdkConfigVersion(Base):
    __tablename__ = "sdk_config_versions"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    version: Mapped[int] = mapped_column(Integer, primary_key=True)
    # Every setting, snake_case (app/domain/sdk_config.py, settings_to_json).
    settings: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    created_by_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("users.id", ondelete="SET NULL"))

    def __repr__(self) -> str:
        return f"<SdkConfigVersion v{self.version}>"


class VolumeAlert(Base):
    """
    One hour of one project whose stored events fell below half of the same
    hour a week earlier (app/services/volume_alerts.py). UNIQUE per (project,
    hour): the hourly job may look at an hour again (it checks the last 3),
    and an hour is reported once.
    """

    __tablename__ = "volume_alerts"
    __table_args__ = (UniqueConstraint("project_id", "hour", name="uq_volume_alerts_project_hour"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"))
    # The start of the UTC hour that dropped.
    hour: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # Events stored in the same hour 7 days earlier, and in this one.
    expected: Mapped[int] = mapped_column(Integer)
    actual: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    def __repr__(self) -> str:
        return f"<VolumeAlert {self.hour:%Y-%m-%d %H}:00 {self.actual}/{self.expected}>"
