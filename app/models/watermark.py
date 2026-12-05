"""
`worker_watermarks`: how far a worker job has read the `events` table.

    name                   position (received_at)
    people_and_sessions    2026-12-05 11:58:30.412+00

A WATERMARK turns "process every event" into "process the events received
after `position`, then move `position` forward", so each run reads only
what's new (the BRIN index on events.received_at finds it). Phase 4's
rollups get a row of their own.

The position moves IN THE SAME TRANSACTION as the rows the job writes: if
the worker crashes halfway, both roll back and the next run reads the same
events again. That's what "safe to crash" means here.

Android analogy: the "last synced" timestamp a sync adapter keeps, except
it's committed atomically with the data it describes.
"""

from datetime import datetime

from sqlalchemy import DateTime, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class Watermark(Base):
    __tablename__ = "worker_watermarks"

    name: Mapped[str] = mapped_column(String(50), primary_key=True)
    position: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
