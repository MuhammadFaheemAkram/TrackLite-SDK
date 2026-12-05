"""
Response shapes for insights: the dashboard's charts (Phase 4).

DATES IN, INSTANTS OUT
----------------------
A range is asked for in the project's OWN calendar: `?from=2026-11-06&to=2026-12-05`
means those whole days in its reporting time zone (Asia/Karachi for the
sample project), both included. Each bucket of the answer has:

    label   "2026-12-05" / "2026-12-05T14:00"   the bucket's local start, for the axis
    start   "2026-12-05T09:00:00.000Z"           the same moment in UTC (the API's rule:
                                                 every instant leaves in UTC)

A week starts on Monday (ISO), a month on the 1st. The first and last week
or month bucket can be partial: only the days inside the range count.

FRESHNESS
---------
Charts read the rollups (app/services/rollup_service.py), built by the
worker a few minutes behind arrival. `rolledUpTo`: every event RECEIVED up
to that moment is counted; `null` = the worker never ran. A phone that was
offline for a week adds to last week's bars when it comes back.
"""

from datetime import date
from enum import StrEnum

from pydantic import Field

from app.schemas.common import CamelModel, UtcDateTime


class Interval(StrEnum):
    HOUR = "hour"
    DAY = "day"
    WEEK = "week"
    MONTH = "month"


class CountMode(StrEnum):
    EXACT = "exact"
    APPROX = "approx"


class Bucket(CamelModel):
    label: str = Field(description="The local start: 2026-12-05 (day, week, month) or 2026-12-05T14:00 (hour).")
    start: UtcDateTime
    events: int
    people: int | None = Field(
        description="Unique people in the bucket. null for hour buckets (people are counted per day)."
    )


class Segment(CamelModel):
    """One value of the breakdown, with a count per bucket (same order as `buckets`)."""

    value: str = Field(description='The value; "$none" = not set, "$other" = everything after the top 10.')
    events: list[int]
    total: int


class EventInsights(CamelModel):
    event: str | None = Field(description="null = every event.")
    interval: Interval
    time_zone: str
    buckets: list[Bucket]
    total_events: int
    total_people: int = Field(description="Unique people over the whole range (not the sum of the buckets).")
    breakdown: str | None
    segments: list[Segment] | None = Field(description="Only with ?breakdown=. Their totals add up to totalEvents.")
    rolled_up_to: UtcDateTime | None


class ActiveUsersDay(CamelModel):
    day: date
    dau: int = Field(description="People active on this day.")
    wau: int = Field(description="People active in the 7 days ending on this day.")
    mau: int = Field(description="People active in the 30 days ending on this day.")


class ActiveUsers(CamelModel):
    mode: CountMode
    time_zone: str
    days: list[ActiveUsersDay]
    rolled_up_to: UtcDateTime | None = Field(description="For mode=exact. Approximate counts are live.")


class EventNameCount(CamelModel):
    name: str
    events: int


class EventNames(CamelModel):
    """The event names of the last 30 days, the most frequent first: the dashboard's event picker."""

    items: list[EventNameCount]
    rolled_up_to: UtcDateTime | None


class DayNumbers(CamelModel):
    day: date
    events: int
    people: int


class Overview(CamelModel):
    """The dashboard's first screen: today against yesterday (local days)."""

    time_zone: str
    today: DayNumbers
    yesterday: DayNumbers
    people_today_live: int | None = Field(
        description="Approximate and live (counted at ingest, HyperLogLog). Counts distinct ids, so someone "
        "who logged in today counts twice. null if Redis is down."
    )
    top_events_today: list[EventNameCount] = Field(description="The 5 most frequent events today.")
    rolled_up_to: UtcDateTime | None
