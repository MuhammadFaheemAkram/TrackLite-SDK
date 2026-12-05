"""
`ingest_stats`: how many events each project sent per MINUTE, and how many
of them were accepted, duplicates or rejected (and why).

    project       minute             accepted  duplicates  rejected  rejected_by_code
    TrackLite..   2026-12-05 12:01   1830      12          3         {"TOO_OLD": 2, "INVALID_NAME": 1}

It answers "is my app sending events?" and "why are some refused?"
(Phase 7's ingestion-health screen) without counting the events table.

WHY NOT `UPDATE ingest_stats SET accepted = accepted + 20` IN EVERY REQUEST?
Every batch of a project would update the SAME row (this minute's). An
UPDATE locks its row until the transaction ends, so all the project's
batches would wait for each other, one at a time: a "hot row". ConnectHub
met the same problem with like counters.

Instead each request adds to a Redis hash (HINCRBY, atomic, no lock held),
and once a minute the worker copies the finished minutes into this table
(app/services/ingest_stats.py). The row is written with the minute's
TOTALS (overwrite, not add), so copying the same minute twice gives the
same row: the flush can safely be retried.

Android analogy: batching analytics writes in memory and flushing them
with WorkManager, instead of one Room transaction per tap.
"""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Integer
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class IngestStats(Base):
    __tablename__ = "ingest_stats"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    # The start of the minute, UTC (12:01:00).
    minute: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    accepted: Mapped[int] = mapped_column(Integer, default=0)
    duplicates: Mapped[int] = mapped_column(Integer, default=0)
    rejected: Mapped[int] = mapped_column(Integer, default=0)
    # {"TOO_OLD": 2, "INVALID_NAME": 1}
    rejected_by_code: Mapped[dict[str, int]] = mapped_column(JSONB, server_default="{}")

    def __repr__(self) -> str:
        return f"<IngestStats {self.minute:%Y-%m-%d %H:%M} +{self.accepted}>"
