"""
INSIGHTS (Phase 4): the numbers behind the dashboard's charts.

    events over time        rollup_hourly                   SUM(events) per bucket
    unique people           rollup_daily_(event_)people     COUNT(DISTINCT person) per bucket
    breakdown               the raw events (top 10 values)  only these need `events`
    active users (exact)    rollup_daily_people             DAU / WAU / MAU, one sweep
    active users (approx)   Redis HyperLogLog               app/services/live_uniques.py

Why the rollups: a 30-day chart of one project with 10M events would read
10M event rows; the rollups answer it from about 30 x 24 x (event names)
small rows. docs/PHASE_4_SUMMARY.md has the EXPLAIN ANALYZE of both.


WHY A BREAKDOWN READS RAW EVENTS
--------------------------------
"Purchases by app version" or "by properties.plan": the values are
unknown in advance and unbounded (a property can be anything), so they
can't be pre-counted. The breakdown reads the events of ONE event name
(the (project_id, name, ts) index) and keeps the 10 most frequent values,
the rest summed as "$other". It only counts events the rollups have
counted too (received_at <= the rollups' watermark), so the segments add
up to exactly the chart's total.


UNIQUE PEOPLE DON'T ADD UP, SO THEY ARE COUNTED PER BUCKET
-----------------------------------------------------------
COUNT(DISTINCT person) per week is computed from the week's day rows, not
from the sum of 7 daily counts (someone active on 5 days is 1 person, not
5). `GROUP BY ROLLUP (bucket)` gives the whole range's unique people in
the same query: one extra row with bucket = NULL.

A person merged into another since their rows were written is counted as
the one they went into: COALESCE(people.merged_into_id, person_id).


DAU / WAU / MAU WITHOUT 30 x COUNT(DISTINCT)
--------------------------------------------
The obvious SQL joins every day to its 30 days before and counts distinct
people: every person-day row is read 30 times. Instead, a sweep:

    a person active on Dec 1 and Dec 4:
        Dec 1   +1 WAU  +1 MAU      (a start)
        Dec 4   +1 WAU  +1 MAU      (a start) and -1 WAU, -1 MAU: Dec 1 stops counting
                                    where Dec 4 takes over (its next active day)
        Dec 11  -1 WAU              (Dec 4 + 7)
        Jan 3           -1 MAU      (Dec 4 + 30)

DAU is just the starts of the day. The running total of (starts - ends),
day by day, IS the number of people inside each window: every person-day
is read once, then three GROUP BYs count starts and ends per day.
tests/test_insights.py checks it against counting the obvious way; on 10M
events it takes 1.5 s where COUNT(DISTINCT) per window takes 16 s
(docs/PHASE_4_SUMMARY.md).
"""

import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import BusinessRuleError, InvalidRangeError, LiveCountsUnavailableError
from app.core.redis_client import get_redis
from app.models import ProjectRole, User
from app.schemas.insights import (
    ActiveUsers,
    ActiveUsersDay,
    Bucket,
    CountMode,
    DayNumbers,
    EventInsights,
    EventNameCount,
    EventNames,
    Interval,
    Overview,
    Segment,
)
from app.services.live_uniques import count_uniques, hll_key
from app.services.project_access import ProjectAccess
from app.services.rollup_service import rolled_up_to

logger = logging.getLogger(__name__)

# ?breakdown= by the device or app (the event's context row). Column names
# come from THIS list, never from the request.
CONTEXT_BREAKDOWNS = {
    "appVersion": "c.app_version",
    "appBuild": "c.app_build",
    "os": "c.os",
    "osVersion": "c.os_version",
    "deviceModel": "c.device_model",
    "deviceManufacturer": "c.device_manufacturer",
    "locale": "c.locale",
    "sdkName": "c.sdk_name",
    "sdkVersion": "c.sdk_version",
}
# ?breakdown=properties.plan: the key is a bind parameter, never pasted into SQL.
PROPERTY_PREFIX = "properties."
BREAKDOWN_PATTERN = "^(" + "|".join(CONTEXT_BREAKDOWNS) + r"|properties\..{1,100})$"

TOP_SEGMENTS = 10
OTHER = "$other"
NONE = "$none"
TOP_EVENTS = 5
EVENT_NAMES_DAYS = 30
MAX_EVENT_NAMES = 500
DEFAULT_DAYS = {Interval.HOUR: 1, Interval.DAY: 30, Interval.WEEK: 84, Interval.MONTH: 365}


# --- SQL ---------------------------------------------------------------------------------
# date_trunc('day' | 'week' | 'month' | 'hour', a local timestamp): the
# bucket's local start. 'week' starts on Monday, as ISO weeks do.

EVENT_COUNTS = """
SELECT date_trunc(CAST(:unit AS text), hour) AS bucket, sum(events) AS events
FROM rollup_hourly
WHERE project_id = :project_id AND hour >= :start AND hour < :end {only_event}
GROUP BY 1
"""

PEOPLE_COUNTS = """
SELECT date_trunc(CAST(:unit AS text), CAST(r.day AS timestamp)) AS bucket,
       count(DISTINCT COALESCE(p.merged_into_id, r.person_id)) AS people
FROM {table} AS r
LEFT JOIN people AS p ON p.id = r.person_id
WHERE r.project_id = :project_id AND r.day >= :first AND r.day <= :last {only_event}
GROUP BY ROLLUP (1)
"""

BREAKDOWN = """
WITH seg AS (
    SELECT date_trunc(CAST(:unit AS text), e.ts AT TIME ZONE :time_zone) AS bucket,
           COALESCE(left({value}, 200), '$none') AS value
    FROM events AS e
    {join}
    WHERE e.project_id = :project_id
      AND e.name = :event
      -- The partitions (UTC days) the range touches, so the others are never opened.
      AND e.event_date BETWEEN :first_partition AND :last_partition
      AND e.ts >= :start AND e.ts < :end
      -- Only what the rollups have counted: the segments add up to the chart.
      AND e.received_at <= :until
),
top AS (
    SELECT value FROM seg GROUP BY value ORDER BY count(*) DESC, value LIMIT :top
)
SELECT bucket,
       CASE WHEN value IN (SELECT value FROM top) THEN value ELSE '$other' END AS value,
       count(*) AS events
FROM seg
GROUP BY 1, 2
"""

ACTIVE_USERS = """
WITH active AS (
    -- One row per person per day (two merged people active the same day are one).
    SELECT COALESCE(p.merged_into_id, r.person_id) AS person_id, r.day
    FROM rollup_daily_people AS r
    LEFT JOIN people AS p ON p.id = r.person_id
    WHERE r.project_id = :project_id AND r.day >= CAST(:first AS date) - 29 AND r.day <= :last
    GROUP BY 1, 2
),
spans AS (
    -- Each active day, and the same person's next one.
    SELECT day, lead(day) OVER (PARTITION BY person_id ORDER BY day) AS next_day
    FROM active
),
starts AS (
    SELECT day, count(*) AS n FROM spans GROUP BY day
),
week_ends AS (
    -- The day a person-day stops counting for WAU: 7 days later, or at the next active day.
    SELECT LEAST(day + 7, COALESCE(next_day, day + 7)) AS day, count(*) AS n FROM spans GROUP BY 1
),
month_ends AS (
    SELECT LEAST(day + 30, COALESCE(next_day, day + 30)) AS day, count(*) AS n FROM spans GROUP BY 1
),
days AS (
    SELECT CAST(d AS date) AS day
    FROM generate_series(CAST(:first AS date) - 29, CAST(:last AS date), interval '1 day') AS d
),
running AS (
    SELECT days.day,
           COALESCE(s.n, 0) AS dau,
           sum(COALESCE(s.n, 0) - COALESCE(w.n, 0)) OVER (ORDER BY days.day) AS wau,
           sum(COALESCE(s.n, 0) - COALESCE(m.n, 0)) OVER (ORDER BY days.day) AS mau
    FROM days
    LEFT JOIN starts AS s USING (day)
    LEFT JOIN week_ends AS w USING (day)
    LEFT JOIN month_ends AS m USING (day)
)
SELECT day, dau, wau, mau FROM running WHERE day >= :first ORDER BY day
"""

DAILY_EVENTS = """
SELECT CAST(hour AS date) AS day, sum(events) AS events
FROM rollup_hourly
WHERE project_id = :project_id AND hour >= :start AND hour < :end
GROUP BY 1
"""

DAILY_PEOPLE = """
SELECT r.day, count(DISTINCT COALESCE(p.merged_into_id, r.person_id)) AS people
FROM rollup_daily_people AS r
LEFT JOIN people AS p ON p.id = r.person_id
WHERE r.project_id = :project_id AND r.day >= :first AND r.day <= :last
GROUP BY 1
"""

NAME_COUNTS = """
SELECT name, sum(events) AS events
FROM rollup_hourly
WHERE project_id = :project_id AND hour >= :start AND hour < :end
GROUP BY name
ORDER BY 2 DESC, name
LIMIT :limit
"""


# --- the local calendar ------------------------------------------------------------------


@dataclass(frozen=True)
class DayRange:
    """Whole local days, `first` to `last` included, in one time zone."""

    first: date
    last: date
    zone: ZoneInfo

    @property
    def days(self) -> int:
        return (self.last - self.first).days + 1

    @property
    def local_start(self) -> datetime:
        return datetime.combine(self.first, time())

    @property
    def local_end(self) -> datetime:
        """Midnight after the last day (excluded)."""
        return datetime.combine(self.last + timedelta(days=1), time())

    def to_utc(self, local: datetime) -> datetime:
        return local.replace(tzinfo=self.zone).astimezone(UTC)


def local_today(zone: ZoneInfo) -> date:
    return clock.utc_now().astimezone(zone).date()


def resolve_range(zone: ZoneInfo, first: date | None, last: date | None, default_days: int, max_days: int) -> DayRange:
    """Fill in the defaults (the last `default_days` up to today) and check the range."""
    if last is None:
        last = local_today(zone)
    if first is None:
        first = last - timedelta(days=default_days - 1)
    span = DayRange(first, last, zone)
    if first > last:
        raise InvalidRangeError("`from` must be on or before `to`.")
    if span.days > max_days:
        raise InvalidRangeError(f"This query covers at most {max_days} days; asked for {span.days}.")
    return span


def bucket_starts(span: DayRange, interval: Interval) -> list[datetime]:
    """The local start of every bucket, oldest first (the chart's x axis, zero buckets included)."""
    starts = []
    if interval == Interval.HOUR:
        moment = span.local_start
        while moment < span.local_end:
            starts.append(moment)
            moment += timedelta(hours=1)
    elif interval == Interval.DAY:
        day = span.first
        while day <= span.last:
            starts.append(datetime.combine(day, time()))
            day += timedelta(days=1)
    elif interval == Interval.WEEK:
        day = span.first - timedelta(days=span.first.weekday())  # back to Monday
        while day <= span.last:
            starts.append(datetime.combine(day, time()))
            day += timedelta(days=7)
    else:
        day = span.first.replace(day=1)
        while day <= span.last:
            starts.append(datetime.combine(day, time()))
            day = (day + timedelta(days=32)).replace(day=1)  # the 1st of the next month
    return starts


def label(start: datetime, interval: Interval) -> str:
    if interval == Interval.HOUR:
        return f"{start:%Y-%m-%dT%H:%M}"
    return f"{start:%Y-%m-%d}"


# --- the service -------------------------------------------------------------------------


class InsightsService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def _zone(self, project_id: uuid.UUID) -> ZoneInfo:
        access = await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)
        return ZoneInfo(access.project.time_zone)

    # ------------------------------------------------------------------ events over time

    async def events(
        self,
        project_id: uuid.UUID,
        event: str | None,
        first: date | None,
        last: date | None,
        interval: Interval,
        breakdown: str | None,
    ) -> EventInsights:
        zone = await self._zone(project_id)
        if breakdown is not None and event is None:
            raise BusinessRuleError("A breakdown needs one event: add ?event=.")
        max_days = settings.insights_max_hour_days if interval == Interval.HOUR else settings.insights_max_days
        span = resolve_range(zone, first, last, DEFAULT_DAYS[interval], max_days)
        starts = bucket_starts(span, interval)
        position = {start: index for index, start in enumerate(starts)}

        # Events per bucket (sums of hours).
        only_event = "AND name = :event" if event is not None else ""
        rows = await self.db.execute(
            text(EVENT_COUNTS.format(only_event=only_event)),
            {"unit": interval.value, "project_id": project_id, "start": span.local_start, "end": span.local_end, "event": event},
        )
        events = [0] * len(starts)
        for bucket, count in rows:
            events[position[bucket]] = int(count)

        # Unique people per bucket (per day at the finest), and over the range.
        people: list[int | None] = [None] * len(starts)
        table = "rollup_daily_event_people" if event is not None else "rollup_daily_people"
        only_event = "AND r.name = :event" if event is not None else ""
        people_unit = Interval.DAY.value if interval == Interval.HOUR else interval.value
        rows = await self.db.execute(
            text(PEOPLE_COUNTS.format(table=table, only_event=only_event)),
            {"unit": people_unit, "project_id": project_id, "first": span.first, "last": span.last, "event": event},
        )
        total_people = 0
        if interval != Interval.HOUR:
            people = [0] * len(starts)
        for bucket, count in rows:
            if bucket is None:
                total_people = count  # the ROLLUP row: the whole range
            elif interval != Interval.HOUR:
                people[position[bucket]] = count

        until = await rolled_up_to(self.db)
        segments = None
        if breakdown is not None:
            segments = await self._breakdown(project_id, event, span, interval, breakdown, position, until)

        return EventInsights(
            event=event,
            interval=interval,
            time_zone=span.zone.key,
            buckets=[
                Bucket(label=label(start, interval), start=span.to_utc(start), events=events[i], people=people[i])
                for i, start in enumerate(starts)
            ],
            total_events=sum(events),
            total_people=total_people,
            breakdown=breakdown,
            segments=segments,
            rolled_up_to=until,
        )

    async def _breakdown(
        self,
        project_id: uuid.UUID,
        event: str,
        span: DayRange,
        interval: Interval,
        breakdown: str,
        position: dict[datetime, int],
        until: datetime | None,
    ) -> list[Segment]:
        if until is None:
            return []  # nothing rolled up yet, so nothing to break down
        if breakdown.startswith(PROPERTY_PREFIX):
            # CAST: `->>` also takes an integer (an array index); say it's a key.
            value, join = "e.properties ->> CAST(:property AS text)", ""
        else:
            value, join = CONTEXT_BREAKDOWNS[breakdown], "LEFT JOIN event_contexts AS c ON c.id = e.context_id"
        start = span.to_utc(span.local_start)
        end = span.to_utc(span.local_end)
        rows = await self.db.execute(
            text(BREAKDOWN.format(value=value, join=join)),
            {
                "unit": interval.value,
                "time_zone": span.zone.key,
                "project_id": project_id,
                "event": event,
                "first_partition": start.date(),
                "last_partition": (end - timedelta(microseconds=1)).date(),
                "start": start,
                "end": end,
                "until": until,
                "top": TOP_SEGMENTS,
                "property": breakdown.removeprefix(PROPERTY_PREFIX),
            },
        )
        series: dict[str, list[int]] = {}
        for bucket, segment, count in rows:
            series.setdefault(segment, [0] * len(position))[position[bucket]] = count
        segments = [Segment(value=key, events=counts, total=sum(counts)) for key, counts in series.items()]
        # Biggest first, "$other" always last.
        segments.sort(key=lambda segment: (segment.value == OTHER, -segment.total, segment.value))
        return segments

    # ------------------------------------------------------------------ active users

    async def active_users(
        self, project_id: uuid.UUID, first: date | None, last: date | None, mode: CountMode
    ) -> ActiveUsers:
        zone = await self._zone(project_id)
        span = resolve_range(zone, first, last, 30, settings.insights_max_active_days)
        if mode == CountMode.APPROX:
            days = await self._approx_active_users(project_id, span)
            return ActiveUsers(mode=mode, time_zone=zone.key, days=days, rolled_up_to=None)

        rows = await self.db.execute(
            text(ACTIVE_USERS), {"project_id": project_id, "first": span.first, "last": span.last}
        )
        days = [
            ActiveUsersDay(day=day, dau=int(dau or 0), wau=int(wau or 0), mau=int(mau or 0))
            for day, dau, wau, mau in rows
        ]
        return ActiveUsers(mode=mode, time_zone=zone.key, days=days, rolled_up_to=await rolled_up_to(self.db))

    async def _approx_active_users(self, project_id: uuid.UUID, span: DayRange) -> list[ActiveUsersDay]:
        # A day's MAU needs the 30 days before it, and Redis keeps live_uniques_days.
        oldest = local_today(span.zone) - timedelta(days=settings.live_uniques_days - 30)
        if span.first < oldest:
            raise InvalidRangeError(f"Approximate counts start on {oldest}; use mode=exact for older days.")

        days = [span.first + timedelta(days=n) for n in range(span.days)]
        try:
            pipe = get_redis().pipeline(transaction=False)
            for day in days:
                for window in (1, 7, 30):
                    pipe.pfcount(*[hll_key(project_id, day - timedelta(days=n)) for n in range(window)])
            counts = await pipe.execute()
        except (RedisError, OSError) as error:
            logger.warning("Live counts unavailable (%s)", type(error).__name__)
            raise LiveCountsUnavailableError("The live counts are unavailable right now; use mode=exact.") from error
        return [
            ActiveUsersDay(day=day, dau=counts[3 * i], wau=counts[3 * i + 1], mau=counts[3 * i + 2])
            for i, day in enumerate(days)
        ]

    # ------------------------------------------------------------------ overview, event names

    async def overview(self, project_id: uuid.UUID) -> Overview:
        zone = await self._zone(project_id)
        today = local_today(zone)
        span = DayRange(today - timedelta(days=1), today, zone)
        events = dict(
            (await self.db.execute(
                text(DAILY_EVENTS), {"project_id": project_id, "start": span.local_start, "end": span.local_end}
            )).all()
        )
        people = dict(
            (await self.db.execute(
                text(DAILY_PEOPLE), {"project_id": project_id, "first": span.first, "last": span.last}
            )).all()
        )
        top = await self.db.execute(
            text(NAME_COUNTS),
            {
                "project_id": project_id,
                "start": datetime.combine(today, time()),
                "end": span.local_end,
                "limit": TOP_EVENTS,
            },
        )

        def numbers(day: date) -> DayNumbers:
            return DayNumbers(day=day, events=int(events.get(day, 0)), people=people.get(day, 0))

        live = None
        try:
            live = await count_uniques(get_redis(), project_id, [today])
        except (RedisError, OSError) as error:
            logger.warning("Live count of today's people unavailable (%s)", type(error).__name__)

        return Overview(
            time_zone=zone.key,
            today=numbers(today),
            yesterday=numbers(span.first),
            people_today_live=live,
            top_events_today=[EventNameCount(name=name, events=int(count)) for name, count in top],
            rolled_up_to=await rolled_up_to(self.db),
        )

    async def event_names(self, project_id: uuid.UUID) -> EventNames:
        zone = await self._zone(project_id)
        today = local_today(zone)
        rows = await self.db.execute(
            text(NAME_COUNTS),
            {
                "project_id": project_id,
                "start": datetime.combine(today - timedelta(days=EVENT_NAMES_DAYS - 1), time()),
                "end": datetime.combine(today + timedelta(days=1), time()),
                "limit": MAX_EVENT_NAMES,
            },
        )
        return EventNames(
            items=[EventNameCount(name=name, events=int(count)) for name, count in rows],
            rolled_up_to=await rolled_up_to(self.db),
        )
