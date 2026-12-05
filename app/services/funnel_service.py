"""
FUNNELS (Phase 5): of the people who did step 1, how many did step 2
after it, then step 3, within the conversion window?

The rule is app/domain/funnels.py (plain Python, every start tried). This
file gets the same answer in ONE pass over the person's events, in SQL.


ONE PASS: KEEP THE LATEST START AT EACH STEP
--------------------------------------------
Walk a person's events in time order. For every step k, remember the
LATEST start among the attempts that have reached step k so far:

    09:00 app_opened        -> at step 1: an attempt that started at 09:00
    09:05 viewed_pricing    -> the latest attempt at step 1 started 09:00, and
                               09:05 is within its window: at step 2, started 09:00
    (next day) 10:00 app_opened   -> at step 1: started 10:00 (a later start)
    10:01 viewed_pricing    -> at step 2: started 10:00
    10:30 purchase          -> the latest attempt at step 2 started 10:00: at step 3

Why the LATEST start is enough: a later start has more of its window left,
so whatever an earlier attempt could still reach, the later one can too.
The person's result is the highest step any event reached.

(ClickHouse's windowFunnel() works the same way.)


IN SQL: ONE WINDOW FUNCTION PER STEP
------------------------------------
An attempt is an ARRAY of its step times: [09:00] at step 1, [09:00, 09:05]
at step 2. Arrays compare element by element, so max() of arrays picks the
latest START (the first element). For each event of step k:

    previous = max(path at step k-1) over THIS person's EARLIER events
               (strictly earlier: one event can't be two steps, and events
                at the same moment don't chain)
    path     = previous || ts       if ts - previous[1] <= window, else nothing

Each step is one more window function over the same sorted rows. The
arrays also give the time between steps of the attempt that is reported.

THE FRAME, AND WHY NOT `EXCLUDE GROUP`: "strictly earlier" is

    RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING

(timestamps have microsecond precision, so that's every row with a smaller
ts). The obvious spelling, `... AND CURRENT ROW EXCLUDE GROUP`, means the
same, but with a frame EXCLUSION PostgreSQL recomputes max() over the whole
frame for every row: quadratic in a person's events. On 10M events (a few
very active installs) the funnel took 101 s that way and 11 s this way:
the frame only grows, so max() is kept running.


WHICH EVENTS
------------
Only events of the step names (the (project_id, name, ts) index), from the
first day to the last day + the window (a person entering on the last day
has the whole window to finish), in the partitions those days touch. Only
events the people job has processed (received_at <= its watermark): an
event needs its PERSON, the same rule as Phase 3's timeline.
"""

import json
import uuid
from datetime import timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models import ProjectRole, User
from app.schemas.funnels import FunnelRequest, FunnelResponse, FunnelSegment, FunnelStepResult
from app.services.derive_service import read_watermark
from app.services.insights_service import CONTEXT_BREAKDOWNS, OTHER, PROPERTY_PREFIX, TOP_SEGMENTS, DayRange, resolve_range
from app.services.project_access import ProjectAccess

DEFAULT_DAYS = 30

CANDIDATES = """
candidates AS (
    -- The person, as the rollup job finds it. Never a merged-away one: a merge
    -- moves the install's identity to the person kept, and a dropped person
    -- never has a user id. (Retention does need merged_into_id: its rollup
    -- rows keep the person id they were written with.)
    SELECT COALESCE(user_person.id, install.person_id) AS person_id,
           e.ts,
           s.step,
           {segment} AS segment
    FROM events AS e
    -- One row per (event, step it matches): the steps' names and filters as rows.
    -- The filter is a CASE, not plain `e.properties @> s.filter`: the planner
    -- guesses that ANY @> keeps 0.1 % of the rows (it can't look inside the
    -- filters), expected 2,588 rows where 4.1M came, and chose 8M index
    -- lookups for the person joins. With the CASE it plans hash joins:
    -- 10.1 s -> 7.5 s on 10M events (scripts/measure_funnels.py).
    JOIN unnest(CAST(:names AS text[]), CAST(:filters AS jsonb[])) WITH ORDINALITY AS s(name, filter, step)
      ON s.name = e.name AND CASE WHEN s.filter = '{{}}' THEN true ELSE e.properties @> s.filter END
    LEFT JOIN people AS user_person ON user_person.project_id = e.project_id AND user_person.user_id = e.user_id
    LEFT JOIN identities AS install ON install.project_id = e.project_id AND install.anonymous_id = e.anonymous_id
    {join}
    WHERE e.project_id = :project_id
      AND e.name = ANY(CAST(:names AS text[]))
      AND e.event_date BETWEEN :first_partition AND :last_partition
      AND e.ts >= :start AND e.ts < :finish_by
      AND e.received_at <= :until
      AND COALESCE(user_person.id, install.person_id) IS NOT NULL
)"""

LEVEL_1 = """
level1 AS (
    -- An attempt starts at a step-1 event inside the range.
    SELECT person_id, ts, step, segment,
           CASE WHEN step = 1 AND ts < :end THEN ARRAY[ts] END AS path1
    FROM candidates
)"""

LEVEL_K = """
level{k} AS (
    SELECT *,
           CASE WHEN step = {k} AND ts - previous{k}[1] <= CAST(:window AS interval)
                THEN previous{k} || ts END AS path{k}
    FROM (
        SELECT *, max(path{j}) OVER earlier AS previous{k}
        FROM level{j}
        WINDOW earlier AS (PARTITION BY person_id ORDER BY ts
                           RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING)
    ) AS with_previous
)"""

CHOSEN = """
chosen AS (
    -- Each person's furthest attempt: the first event to reach their highest step.
    SELECT DISTINCT ON (person_id) person_id, {path} AS path
    FROM level{n}
    WHERE {path} IS NOT NULL
    ORDER BY person_id, cardinality({path}) DESC, ts
)"""

SEGMENTS = """,
segmented AS (
    -- The value of the step-1 event that started the reported attempt.
    SELECT DISTINCT ON (chosen.person_id) chosen.person_id, cardinality(chosen.path) AS reached, c.segment
    FROM chosen
    JOIN candidates AS c ON c.person_id = chosen.person_id AND c.step = 1 AND c.ts = chosen.path[1]
    ORDER BY chosen.person_id, c.segment
),
top AS (
    SELECT segment FROM segmented GROUP BY segment ORDER BY count(*) DESC, segment LIMIT :top
),
by_segment AS (
    SELECT CASE WHEN segment IN (SELECT segment FROM top) THEN segment ELSE '$other' END AS segment,
           reached, count(*) AS people
    FROM segmented
    GROUP BY 1, 2
)"""


def build_funnel_sql(step_count: int, breakdown: str | None) -> str:
    """The statement for `step_count` steps. Only fixed fragments and numbers go into the text."""
    if breakdown is None:
        segment, join = "NULL", ""
    elif breakdown.startswith(PROPERTY_PREFIX):
        segment, join = "COALESCE(left(e.properties ->> CAST(:property AS text), 200), '$none')", ""
    else:
        column = CONTEXT_BREAKDOWNS[breakdown]
        segment, join = f"COALESCE(left({column}, 200), '$none')", "LEFT JOIN event_contexts AS c ON c.id = e.context_id"

    parts = [CANDIDATES.format(segment=segment, join=join), LEVEL_1]
    for k in range(2, step_count + 1):
        parts.append(LEVEL_K.format(k=k, j=k - 1))
    # Only one path column can be set on a row (a row is one step), so COALESCE picks it.
    path = "COALESCE(" + ", ".join(f"path{k}" for k in range(step_count, 0, -1)) + ")"
    parts.append(CHOSEN.format(path=path, n=step_count))

    sql = "WITH " + ",".join(parts)
    if breakdown is not None:
        sql += SEGMENTS

    columns = []
    for k in range(1, step_count + 1):
        columns.append(f"count(*) FILTER (WHERE cardinality(path) >= {k}) AS people{k}")
        if k > 1:
            columns.append(
                f"percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM path[{k}] - path[{k - 1}])) "
                f"FILTER (WHERE cardinality(path) >= {k}) AS median{k}"
            )
    segments = "(SELECT json_agg(by_segment) FROM by_segment)" if breakdown is not None else "NULL"
    sql += "\nSELECT " + ",\n       ".join(columns) + f",\n       {segments} AS segments\nFROM chosen"
    return sql


def ratio(part: int, whole: int) -> float:
    return round(part / whole, 4) if whole else 0.0


class FunnelService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def run(self, project_id: uuid.UUID, request: FunnelRequest) -> FunnelResponse:
        access = await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)
        zone = ZoneInfo(access.project.time_zone)
        span: DayRange = resolve_range(zone, request.first, request.last, DEFAULT_DAYS, settings.funnel_max_days)
        window = timedelta(minutes=request.window_minutes)
        until = await read_watermark(self.db)

        step_count = len(request.steps)
        counts = [0] * step_count
        medians: list[float | None] = [None] * step_count
        segments = None
        if until is not None:
            start = span.to_utc(span.local_start)
            end = span.to_utc(span.local_end)
            finish_by = end + window
            row = (
                await self.db.execute(
                    text(build_funnel_sql(step_count, request.breakdown)),
                    {
                        "names": [step.event for step in request.steps],
                        # {} matches every event (@> an empty object is always true).
                        "filters": [json.dumps(step.where) for step in request.steps],
                        "project_id": project_id,
                        "first_partition": start.date(),
                        "last_partition": (finish_by - timedelta(microseconds=1)).date(),
                        "start": start,
                        "end": end,
                        "finish_by": finish_by,
                        "until": until,
                        "window": window,
                        "top": TOP_SEGMENTS,
                        "property": (request.breakdown or "").removeprefix(PROPERTY_PREFIX),
                    },
                )
            ).one()
            values = row._mapping
            for k in range(1, step_count + 1):
                counts[k - 1] = values[f"people{k}"]
                if k > 1 and values[f"median{k}"] is not None:
                    medians[k - 1] = round(float(values[f"median{k}"]), 3)
            if request.breakdown is not None:
                segments = self._segments(values["segments"], step_count)

        steps = []
        for i, step in enumerate(request.steps):
            previous = counts[i - 1] if i > 0 else counts[0]  # step 1 is 100 % of itself
            steps.append(
                FunnelStepResult(
                    event=step.event,
                    people=counts[i],
                    conversion_from_previous=ratio(counts[i], previous),
                    conversion_from_first=ratio(counts[i], counts[0]),
                    median_seconds_from_previous=medians[i],
                )
            )
        return FunnelResponse(
            time_zone=zone.key,
            first=span.first,
            last=span.last,
            window_minutes=request.window_minutes,
            steps=steps,
            breakdown=request.breakdown,
            segments=segments if request.breakdown is not None else None,
            processed_until=until,
        )

    @staticmethod
    def _segments(rows: list[dict] | str | None, step_count: int) -> list[FunnelSegment]:
        """(segment, reached, people) rows -> people at each step per segment (reaching step 3 counts for 1 and 2 too)."""
        if isinstance(rows, str):
            rows = json.loads(rows)
        reached: dict[str, list[int]] = {}
        for row in rows or []:
            people = reached.setdefault(row["segment"], [0] * step_count)
            for k in range(row["reached"]):
                people[k] += row["people"]
        segments = [FunnelSegment(value=value, people=people) for value, people in reached.items()]
        segments.sort(key=lambda segment: (segment.value == OTHER, -segment.people[0], segment.value))
        return segments
