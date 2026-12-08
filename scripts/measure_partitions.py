"""
DOES A LONGER RETENTION SLOW EVERYTHING DOWN? (Phase 8)

    python -m scripts.measure_rollups --keep        first: 10M events in 30 daily partitions (+ rollups)
    python -m scripts.measure_partitions            then this (the TEST database it left behind)

Phase 6 lets a project keep raw events up to 400 days, and `events` has one
partition per day: up to ~440 partitions (400 + the 31 days ingest still
accepts + 7 made ahead), against the ~40 the data above sits in today. The
data doesn't change with the partition COUNT, but the work around it can:

  PRUNING: a query whose WHERE has the partition key (event_date) opens
  only those days' partitions; the planner removes the others before it
  plans them. A query that filters on anything else (received_at, ts,
  anonymous_id) must plan, open and probe EVERY partition: an index lookup
  in each, even in the empty ones. 40 lookups are nothing; 440 may not be.

THE QUERIES (EXPLAIN ANALYZE, median of 5; planning and execution apart)
  job window       the rollup and people jobs' read: events received in 10
                   minutes (received_at, a BRIN index per partition)
    + date cast    the same with an event_date bound computed IN SQL
    + date params  the same bound as date parameters (what the jobs do now:
                   app/services/partitions.py, event_days_received_between)
  dashboard days   events per day over 7 days (with event_date bounds, Phase 4)
  ingest dedupe    "are these 100 ids already stored?" (event_date IN the day
                   and its neighbours: Phase 2)
  timeline         an install's last 50 events (no lower date bound)

THE JOBS: one more hour of events (~14,000), then the people job and the
rollup job, timed as the worker runs them (their watermarks put back to just
before the hour first, the hour deleted after: every run reads the same).

All of it with the ~40 partitions, then again after creating the older
partitions down to 400 days back (empty, as a fresh project's would be:
an empty partition is the cheapest kind to probe, so this is a LOWER bound
of the cost).
"""

import asyncio
import json
import random
import statistics
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import settings
from app.core.database import create_db_engine
from app.services.derive_service import derive_people_and_sessions
from app.services.partitions import create_missing_partitions
from app.services.rollup_service import build_rollups
from scripts.measure_rollups import GENERATE_DAY, NAMES, RAW_EVENTS_PER_DAY, TIME_ZONE

RETENTION_DAYS = 400
QUERY_RUNS = 5

JOB_WINDOW = """
SELECT count(*), count(DISTINCT e.anonymous_id) FROM events AS e
WHERE e.received_at > :after AND e.received_at <= :until
"""
# The same read with the partition key bounded by ingest's own rules: an
# event received at R has its corrected time within [R - 31 days, R + 24 h]
# (TOO_OLD / IN_FUTURE), and event_date is that time's UTC day.
JOB_WINDOW_BOUNDED = JOB_WINDOW.rstrip() + """
  AND e.event_date BETWEEN CAST(:after AS date) - 32 AND CAST(:until AS date) + 2
"""
# The same bound with the days computed in Python: plain date parameters.
# (A timestamptz -> date cast depends on the session's TimeZone, so the
# planner can't prune with it: only the executor can, AFTER planning all.)
JOB_WINDOW_DAYS = JOB_WINDOW.rstrip() + """
  AND e.event_date BETWEEN :first_day AND :last_day
"""
DEDUPE = """
SELECT id FROM events
WHERE project_id = :project_id AND event_date IN (:d1, :d2, :d3) AND id = ANY(CAST(:ids AS uuid[]))
"""
TIMELINE = """
SELECT id, ts FROM events
WHERE project_id = :project_id AND anonymous_id = :install
ORDER BY ts DESC, id DESC LIMIT 51
"""


async def explain(session, query: str, params: dict) -> dict:
    """Median planning and execution time of QUERY_RUNS runs, and the partitions the plan kept."""
    planning, execution = [], []
    plan = None
    for _ in range(QUERY_RUNS):
        result = await session.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query), params)
        document = result.scalar()
        plan = (document if isinstance(document, list) else json.loads(document))[0]
        planning.append(plan["Planning Time"])
        execution.append(plan["Execution Time"])
    partitions = set()

    def walk(node):
        if node.get("Relation Name", "").startswith("events_"):
            partitions.add(node["Relation Name"])
        for child in node.get("Plans", []):
            walk(child)

    walk(plan["Plan"])
    buffers = plan["Plan"].get("Shared Hit Blocks", 0) + plan["Plan"].get("Shared Read Blocks", 0)
    return {"plan": statistics.median(planning), "run": statistics.median(execution), "partitions": len(partitions), "buffers": buffers}


async def measure_queries(session, facts: dict) -> dict:
    today = facts["today"]
    window_end = facts["last_loaded"] - timedelta(hours=6)
    day = facts["last_loaded"].date()
    rng = random.Random(8012)
    stored_ids = [str(row) for row in await session.scalars(
        text("SELECT id FROM events WHERE project_id = :p AND event_date = :d LIMIT 50"), {"p": facts["project_id"], "d": day}
    )]
    ids = stored_ids + [str(uuid.UUID(int=rng.getrandbits(128))) for _ in range(50)]
    queries = {
        "job window": (JOB_WINDOW, {"after": window_end - timedelta(minutes=10), "until": window_end}),
        "  + date cast": (JOB_WINDOW_BOUNDED, {"after": window_end - timedelta(minutes=10), "until": window_end}),
        "  + date params": (
            JOB_WINDOW_DAYS,
            {
                "after": window_end - timedelta(minutes=10), "until": window_end,
                "first_day": (window_end - timedelta(minutes=10, days=32)).date(), "last_day": (window_end + timedelta(days=2)).date(),
            },
        ),
        "dashboard days": (
            RAW_EVENTS_PER_DAY.format(only_event=""),
            {
                "project_id": facts["project_id"], "time_zone": TIME_ZONE,
                "start_utc": datetime.combine(today - timedelta(days=7), datetime.min.time(), UTC),
                "end_utc": datetime.combine(today, datetime.min.time(), UTC),
                "first_partition": today - timedelta(days=8), "last_partition": today,
            },
        ),
        "ingest dedupe": (DEDUPE, {"project_id": facts["project_id"], "d1": day - timedelta(days=1), "d2": day, "d3": day + timedelta(days=1), "ids": ids}),
        "timeline": (TIMELINE, {"project_id": facts["project_id"], "install": "i4242"}),
    }
    return {name: await explain(session, query, params) for name, (query, params) in queries.items()}


async def one_more_hour(sessions, facts: dict, hour_start: datetime) -> dict:
    """
    ~14,000 new events (received an hour after they happened), then the people
    job and the rollup job. Both jobs' watermarks are first put back to just
    before this hour's events: after a run they stand at "now", and an hour
    generated in the past would be behind them (never read). The hour is
    deleted afterwards, so the next run (or the next time this script runs)
    reads exactly the same amount again.
    """
    async with sessions() as session:
        await session.execute(
            text("UPDATE worker_watermarks SET position = :position WHERE name IN ('people_and_sessions', 'rollups')"),
            {"position": hour_start + timedelta(hours=1)},
        )
        await session.execute(
            text(GENERATE_DAY.replace("interval '1 day'", "interval '1 hour'")),
            {
                "project_id": facts["project_id"], "day": hour_start, "users": 20_000, "installs": 50_000, "names": NAMES,
                "first_context": facts["first_context"], "count": facts["per_hour"], "delay": timedelta(hours=1),
            },
        )
        await session.commit()
        people = await derive_people_and_sessions(session, datetime.now(UTC), max_chunks=1_000)
        rollups = await build_rollups(session, max_windows=1_000)
        await session.execute(
            text("DELETE FROM events WHERE received_at >= :start AND received_at < :end"),
            {"start": hour_start + timedelta(hours=1), "end": hour_start + timedelta(hours=2, seconds=10)},
        )
        await session.commit()
    return {"people": people, "rollups": rollups}


def show(label: str, before: dict, after: dict) -> None:
    print(
        f"  {label:<15} plan {before['plan']:6.2f} -> {after['plan']:6.2f} ms   run {before['run']:7.2f} -> {after['run']:7.2f} ms"
        f"   partitions {before['partitions']:3d} -> {after['partitions']:3d}   buffers {before['buffers']:5d} -> {after['buffers']:5d}"
    )


async def main() -> None:
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with sessions() as session:
        project_id = await session.scalar(text("SELECT id FROM projects WHERE name = 'Rollup benchmark'"))
        if project_id is None:
            raise SystemExit("No data: run `python -m scripts.measure_rollups --keep` first.")
        total = await session.scalar(text("SELECT count(*) FROM events"))
        facts = {
            "project_id": project_id,
            "today": datetime.now(UTC).date(),
            "last_loaded": await session.scalar(text("SELECT max(received_at) FROM events WHERE received_at < now() - interval '12 hours'")),
            "first_context": await session.scalar(text("SELECT min(id) FROM event_contexts")),
            "per_hour": total // (30 * 24),
        }
        partitions_before = await session.scalar(text("SELECT count(*) FROM pg_inherits WHERE inhparent = 'events'::regclass"))
        before = await measure_queries(session, facts)
    # Two hours in the recent past (the jobs never read past "now" minus a lag).
    this_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    jobs_before = await one_more_hour(sessions, facts, this_hour - timedelta(hours=4))

    # The older partitions, down to RETENTION_DAYS back.
    started = time.perf_counter()
    async with sessions() as session:
        days = [facts["today"] - timedelta(days=back) for back in range(RETENTION_DAYS, 0, -1)]
        created = await create_missing_partitions(session, days)
        await session.commit()
        await session.execute(text("ANALYZE events"))
        partitions_after = await session.scalar(text("SELECT count(*) FROM pg_inherits WHERE inhparent = 'events'::regclass"))
        print(f"{total:,} events; {len(created)} older partitions created in {time.perf_counter() - started:.1f} s "
              f"({partitions_before} -> {partitions_after} partitions)\n")
        after = await measure_queries(session, facts)
    jobs_after = await one_more_hour(sessions, facts, this_hour - timedelta(hours=4))

    print(f"Queries ({partitions_before} -> {partitions_after} partitions, median of {QUERY_RUNS}):")
    for name in before:
        show(name, before[name], after[name])
    print("\nThe worker's jobs, one more hour of events each time:")
    for label, report_of in (("people job", lambda jobs: jobs["people"]), ("rollup job", lambda jobs: jobs["rollups"])):
        first, second = report_of(jobs_before), report_of(jobs_after)
        print(f"  {label:<15} {first.events:,} events in {first.seconds * 1000:6.0f} ms  ->  {second.events:,} events in {second.seconds * 1000:6.0f} ms")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
