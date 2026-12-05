"""
ROLLUPS (Phase 4): small tables of pre-counted numbers, so charts never
scan the raw events.

    rollup_hourly               project  hour (LOCAL)       name        events
                                P        2026-12-05 14:00  purchase    37

    rollup_daily_people         project  day (LOCAL)  person_id  events
                                P        2026-12-05   7          12            "who was active that day"

    rollup_daily_event_people   project  name      day (LOCAL)  person_id
                                P        purchase  2026-12-05   7              "who did THAT event that day"

    rollup_rebuilds             project  requested_at                          "recount this project from scratch"

WHY THREE TABLES, NOT ONE
-------------------------
Counts ADD UP: 37 purchases at 14:00 + 12 at 15:00 = 49 in those two
hours, so one row per hour is enough for every interval (day, week, month
are sums of hours).

UNIQUE PEOPLE DON'T: 30 buyers at 14:00 and 20 at 15:00 could be 30 to 50
different people. So "unique people" keeps one row per person per DAY
(never per hour: that would be almost as big as the events). A week's
unique people is then COUNT(DISTINCT person_id) over 7 days of rows.

Measured on 10M events (docs/PHASE_4_SUMMARY.md): rollup_hourly has ~700x
fewer rows than the events, rollup_daily_people ~7x (about 48,000 active
people a day), rollup_daily_event_people only ~1.6x: when people do a few
events a day, "who did what each day" is nearly as many rows as the events.
Their rows are small and fixed, though, with no JSON properties.

LOCAL TIME
----------
`hour` and `day` are the project's wall-clock time (TIMESTAMP / DATE
without a time zone), cut in its reporting time zone. A day in
Asia/Karachi starts at 19:00 UTC the day before, and a day in Asia/Kolkata
at 18:30 UTC: UTC hours couldn't be summed into Kolkata days at all. The
price: changing a project's time zone means counting it again
(rollup_rebuilds, done by the worker in one transaction).

MERGED PEOPLE are fixed when READING: a person merged into another after
their rows were written still has rows under the old id, and every query
counts COALESCE(people.merged_into_id, person_id). Merges are one step deep
(Phase 3), so one join is enough.

NO FOREIGN KEY on person_id (as on events): one lookup per inserted row
for a check the job already did. The project's foreign key stays, so
deleting a project deletes its rollups.
"""

import uuid
from datetime import date, datetime

from sqlalchemy import BigInteger, Date, DateTime, ForeignKey, Index, Integer, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class RollupHourly(Base):
    __tablename__ = "rollup_hourly"
    # The primary key serves "every event, these hours"; this one serves
    # "ONE event, these hours" (a chart of purchases) without reading the
    # other names' rows of each hour.
    __table_args__ = (Index("ix_rollup_hourly_project_name_hour", "project_id", "name", "hour"),)

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    # The local hour, e.g. 2026-12-05 14:00 in the project's time zone.
    hour: Mapped[datetime] = mapped_column(DateTime(timezone=False), primary_key=True)
    name: Mapped[str] = mapped_column(String(100), primary_key=True)
    events: Mapped[int] = mapped_column(BigInteger)


class RollupDailyPeople(Base):
    __tablename__ = "rollup_daily_people"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    person_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    events: Mapped[int] = mapped_column(Integer)


class RollupDailyEventPeople(Base):
    __tablename__ = "rollup_daily_event_people"

    # name before day: "the buyers of each day this month" is one index range.
    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    name: Mapped[str] = mapped_column(String(100), primary_key=True)
    day: Mapped[date] = mapped_column(Date, primary_key=True)
    person_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)


class RollupRebuild(Base):
    """A project whose rollups must be counted again (its time zone changed)."""

    __tablename__ = "rollup_rebuilds"

    project_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("projects.id", ondelete="CASCADE"), primary_key=True)
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
