"""
RETENTION (Phase 5): of the people who started on a given day (or week),
how many came back 1, 2, 3 ... days (or weeks) later?

    cohort       size   day 0   day 1   day 2   day 3
    Dec 1        120    100 %   42 %    31 %    25 %
    Dec 2         95    100 %   40 %    33 %     -      <- day 3 hasn't happened yet

PERIODS ARE COUNTED FROM EACH PERSON'S OWN START, not from the calendar:
someone who started on Dec 1 at 23:50 and came back on Dec 2 at 00:10 is
back on "day 1". For weeks: days 0-6 are week 0, days 7-13 week 1, ...
(the cohort is still named after its calendar week, starting Monday).

ALL FROM THE ROLLUPS (Phase 4), never the raw events:
    start   any event: people.first_seen_at, in the project's time zone
            ?startEvent: the first day in rollup_daily_event_people (all of
            history: rollups are kept, raw events only 31 days)
    return  any event: rollup_daily_people; ?returnEvent: rollup_daily_event_people

`complete` is false while a period is still running for anyone in the
cohort (the numbers can still grow). Periods that haven't started for
anyone aren't listed at all.
"""

import uuid
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models import ProjectRole, User
from app.schemas.funnels import RetentionCell, RetentionCohort, RetentionRequest, RetentionResponse, RetentionUnit
from app.services.insights_service import local_today, resolve_range
from app.services.project_access import ProjectAccess
from app.services.rollup_service import rolled_up_to

DEFAULT_DAYS = {RetentionUnit.DAY: 14, RetentionUnit.WEEK: 8 * 7}
PERIOD_DAYS = {RetentionUnit.DAY: 1, RetentionUnit.WEEK: 7}

# Each person's first day: from the people table (any event)...
FIRST_SEEN = """
    SELECT id AS person_id, CAST(first_seen_at AT TIME ZONE :time_zone AS date) AS first_day
    FROM people
    WHERE project_id = :project_id AND merged_into_id IS NULL
"""
# ... or from the rollups (their first `start_event`), merges resolved.
FIRST_EVENT = """
    SELECT COALESCE(p.merged_into_id, r.person_id) AS person_id, min(r.day) AS first_day
    FROM rollup_daily_event_people AS r
    LEFT JOIN people AS p ON p.id = r.person_id
    WHERE r.project_id = :project_id AND r.name = :start_event AND r.day <= :last
    GROUP BY 1
"""

RETURNS_ANY = """
    SELECT DISTINCT COALESCE(p.merged_into_id, r.person_id) AS person_id, r.day
    FROM rollup_daily_people AS r
    LEFT JOIN people AS p ON p.id = r.person_id
    WHERE r.project_id = :project_id AND r.day >= :first AND r.day <= :last_return
"""
RETURNS_EVENT = """
    SELECT DISTINCT COALESCE(p.merged_into_id, r.person_id) AS person_id, r.day
    FROM rollup_daily_event_people AS r
    LEFT JOIN people AS p ON p.id = r.person_id
    WHERE r.project_id = :project_id AND r.name = :return_event AND r.day >= :first AND r.day <= :last_return
"""

RETENTION = """
WITH firsts AS ({firsts}),
cohort AS (
    SELECT person_id, first_day,
           CAST(date_trunc(CAST(:unit AS text), CAST(first_day AS timestamp)) AS date) AS cohort
    FROM firsts
    WHERE first_day >= :first AND first_day <= :last
),
returns AS ({returns})
-- Period -1 carries each cohort's size; 0, 1, 2 ... the people back in that period.
SELECT cohort, -1 AS period, count(*) AS people FROM cohort GROUP BY cohort
UNION ALL
SELECT c.cohort, (r.day - c.first_day) / :period_days AS period, count(DISTINCT c.person_id)
FROM cohort AS c
JOIN returns AS r
  ON r.person_id = c.person_id
 AND r.day >= c.first_day
 AND r.day < c.first_day + :period_days * (:periods + 1)
GROUP BY 1, 2
"""


class RetentionService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def run(self, project_id: uuid.UUID, request: RetentionRequest) -> RetentionResponse:
        access = await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)
        zone = ZoneInfo(access.project.time_zone)
        span = resolve_range(zone, request.first, request.last, DEFAULT_DAYS[request.unit], settings.retention_max_days)
        period_days = PERIOD_DAYS[request.unit]
        today = local_today(zone)

        firsts = FIRST_EVENT if request.start_event is not None else FIRST_SEEN
        returns = RETURNS_EVENT if request.return_event is not None else RETURNS_ANY
        rows = await self.db.execute(
            text(RETENTION.format(firsts=firsts, returns=returns)),
            {
                "project_id": project_id,
                "time_zone": zone.key,
                "unit": request.unit.value,
                "first": span.first,
                "last": span.last,
                "last_return": span.last + timedelta(days=period_days * (request.periods + 1) - 1),
                "period_days": period_days,
                "periods": request.periods,
                "start_event": request.start_event,
                "return_event": request.return_event,
            },
        )
        sizes: dict[date, int] = {}
        back: dict[tuple[date, int], int] = {}
        for cohort, period, people in rows:
            if period == -1:
                sizes[cohort] = people
            else:
                back[(cohort, period)] = people

        cohorts = []
        for start in sorted(sizes):
            # The cohort's members started between `start` and `last_start`.
            cohort_days = period_days if request.unit == RetentionUnit.WEEK else 1
            last_start = min(start + timedelta(days=cohort_days - 1), span.last)
            cells = []
            for period in range(request.periods + 1):
                if start + timedelta(days=period * period_days) > today:
                    break  # hasn't started for anyone yet
                people = back.get((start, period), 0)
                cells.append(
                    RetentionCell(
                        period=period,
                        people=people,
                        rate=round(people / sizes[start], 4),
                        complete=last_start + timedelta(days=(period + 1) * period_days - 1) < today,
                    )
                )
            cohorts.append(RetentionCohort(start=start, size=sizes[start], periods=cells))
        return RetentionResponse(
            time_zone=zone.key, unit=request.unit, cohorts=cohorts, rolled_up_to=await rolled_up_to(self.db)
        )
