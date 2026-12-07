"""
Rollups against raw events, on 10 million events (Phase 4).

    python -m scripts.measure_rollups                       10,000,000 events, 50,000 installs, 30 days
    python -m scripts.measure_rollups --events 1000000      a quicker run

USES THE TEST DATABASE (TEST_DATABASE_URL) and Redis database 10, never
your dev data: it drops and re-creates every table, like the test suite
does. Don't run it while the tests are running. It needs ~6 GB of disk
for 10M events.

THE DATA (generated inside PostgreSQL: INSERT ... SELECT FROM generate_series,
one statement per day, the fastest way to make 10M rows):

    - a project in Asia/Karachi; 30 days of events, evenly spread
    - 50,000 installs; an event's install is random()^2 x 50,000, so a few
      installs are very active and many rarely are (like real apps)
    - the first 40 % of the installs are logged in (the event has a userId)
    - 20 event names, also skewed (random()^3: event_0 is the most common)
    - properties {"plan": plan-0..4}, 4 app versions (event contexts)
    - people and identities are written directly (one person per install)
      and the people job's watermark is set: this measures the ROLLUP job,
      Phase 3 measured the people job

THEN IT MEASURES
    1. building the rollups from scratch, and one more hour of events (the
       job's real, every-minute work)
    2. rows and disk: raw events against the three rollup tables
    3. the dashboard's queries, on raw events and on rollups (EXPLAIN ANALYZE,
       median of 3): server time, buffers, partitions read
    4. DAU/WAU/MAU: the sweep against COUNT(DISTINCT) per window
    5. HyperLogLog: approximate against exact, per day, week and month, and
       the memory of a key
"""

import argparse
import asyncio
import json
import statistics
import time
import uuid
from datetime import UTC, date, datetime, timedelta

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import settings
from app.core.database import create_db_engine
from app.models import Base
from app.services import insights_service as sql
from app.services.live_uniques import hll_key
from app.services.partitions import ensure_partitions
from app.services.rollup_service import build_rollups

TIME_ZONE = "Asia/Karachi"
DAYS = 30
NAMES = 20
REDIS_URL = "redis://localhost:6379/10"

# :day must be a timezone-aware datetime (UTC midnight), not a date: the
# subquery is analysed first, so PostgreSQL types the parameter as
# timestamptz, and asyncpg would send a plain date as LOCAL midnight (on a
# machine in UTC+5: 19:00 UTC the day before, so event_date one day early).
GENERATE_DAY = """
INSERT INTO events (project_id, event_date, id, name, ts, client_ts, received_at,
                    anonymous_id, user_id, properties, context_id)
SELECT :project_id, CAST(:day AS date), gen_random_uuid(), 'event_' || name_no, ts, ts,
       ts + interval '5 seconds' + CAST(:delay AS interval),
       'i' || install, CASE WHEN install < :users THEN 'u' || install END,
       jsonb_build_object('plan', 'plan-' || plan_no), :first_context + context_no
FROM (
    SELECT CAST(:day AS timestamptz) + random() * interval '1 day' AS ts,
           floor(power(random(), 2) * :installs)::int AS install,
           floor(power(random(), 3) * :names)::int AS name_no,
           floor(random() * 5)::int AS plan_no,
           floor(random() * 4)::int AS context_no
    FROM generate_series(1, :count)
) AS generated
"""

# --- the raw-event versions of the dashboard's queries (what Phase 4 avoids) -------------

RAW_EVENTS_PER_DAY = """
SELECT date_trunc('day', ts AT TIME ZONE :time_zone) AS bucket, count(*)
FROM events
WHERE project_id = :project_id AND ts >= :start_utc AND ts < :end_utc {only_event}
  AND event_date BETWEEN :first_partition AND :last_partition
GROUP BY 1
"""

RAW_PEOPLE_PER_DAY = """
SELECT date_trunc('day', e.ts AT TIME ZONE :time_zone) AS bucket,
       count(DISTINCT COALESCE(user_person.id, install.person_id))
FROM events AS e
LEFT JOIN people AS user_person ON user_person.project_id = e.project_id AND user_person.user_id = e.user_id
LEFT JOIN identities AS install ON install.project_id = e.project_id AND install.anonymous_id = e.anonymous_id
WHERE e.project_id = :project_id AND e.ts >= :start_utc AND e.ts < :end_utc
  AND e.event_date BETWEEN :first_partition AND :last_partition
GROUP BY ROLLUP (1)
"""

NAIVE_ACTIVE_USERS = """
SELECT CAST(d AS date),
       count(DISTINCT r.person_id) FILTER (WHERE r.day = CAST(d AS date)),
       count(DISTINCT r.person_id) FILTER (WHERE r.day > CAST(d AS date) - 7),
       count(DISTINCT r.person_id)
FROM generate_series(CAST(:first AS date), CAST(:last AS date), interval '1 day') AS d
JOIN rollup_daily_people AS r
  ON r.project_id = :project_id AND r.day > CAST(d AS date) - 30 AND r.day <= CAST(d AS date)
GROUP BY 1
ORDER BY 1
"""


async def explain(session, query: str, params: dict, runs: int = 3) -> dict:
    """EXPLAIN (ANALYZE, BUFFERS) `runs` times: the median server time, buffers and partitions of the last run."""
    times = []
    plan = None
    for _ in range(runs):
        result = await session.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query), params)
        document = result.scalar()
        plan = (document if isinstance(document, list) else json.loads(document))[0]
        times.append(plan["Planning Time"] + plan["Execution Time"])
    partitions = set()

    def walk(node):
        relation = node.get("Relation Name", "")
        if relation.startswith("events_"):
            partitions.add(relation)
        for child in node.get("Plans", []):
            walk(child)

    walk(plan["Plan"])
    buffers = plan["Plan"].get("Shared Hit Blocks", 0) + plan["Plan"].get("Shared Read Blocks", 0)
    return {"ms": statistics.median(times), "buffers": buffers, "partitions": len(partitions)}


def show(label: str, raw: dict, rollup: dict) -> None:
    print(
        f"  {label:<34} raw {raw['ms']:>9.1f} ms ({raw['buffers'] * 8 // 1024:>5} MB read, {raw['partitions']:>2} partitions)"
        f"   rollup {rollup['ms']:>7.1f} ms ({rollup['buffers'] * 8 // 1024:>3} MB)   x{raw['ms'] / rollup['ms']:,.0f}"
    )


async def main(total: int, installs: int, keep: bool) -> None:
    if settings.test_database_url is None:
        raise SystemExit("Set TEST_DATABASE_URL in .env first (this script only uses the test database).")
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)

    today = datetime.now(UTC).date()
    first_day = today - timedelta(days=DAYS)
    project_id = uuid.uuid4()
    users = installs * 4 // 10

    # --- the data ---------------------------------------------------------------------------
    started = time.perf_counter()
    async with sessions() as session:
        await ensure_partitions(session, today)
        await session.execute(
            text("INSERT INTO projects (id, name, time_zone) VALUES (:id, 'Rollup benchmark', :tz)"),
            {"id": project_id, "tz": TIME_ZONE},
        )
        for version in range(4):
            await session.execute(
                text(
                    "INSERT INTO event_contexts (project_id, context_hash, sdk_name, sdk_version, app_version, os) "
                    "VALUES (:p, :h, 'tracklite-android', '1.0.0', :v, 'Android')"
                ),
                {"p": project_id, "h": f"hash-{version}", "v": f"2.{version}.0"},
            )
        first_context = await session.scalar(text("SELECT min(id) FROM event_contexts"))
        # One person per install (person k+1 <-> install k); the first 40 % logged in.
        await session.execute(
            text(
                "INSERT INTO people (id, project_id, user_id, first_seen_at, last_seen_at) OVERRIDING SYSTEM VALUE "
                "SELECT k + 1, :p, CASE WHEN k < :users THEN 'u' || k END, now(), now() FROM generate_series(0, :n - 1) AS k"
            ),
            {"p": project_id, "users": users, "n": installs},
        )
        await session.execute(
            text(
                "INSERT INTO identities (project_id, anonymous_id, person_id, first_seen_at, last_seen_at) "
                "SELECT :p, 'i' || k, k + 1, now(), now() FROM generate_series(0, :n - 1) AS k"
            ),
            {"p": project_id, "n": installs},
        )
        await session.commit()

        per_day = total // DAYS
        for n in range(DAYS):
            await session.execute(
                text(GENERATE_DAY),
                {
                    "project_id": project_id,
                    "day": datetime.combine(first_day + timedelta(days=n), datetime.min.time(), UTC),
                    "users": users,
                    "installs": installs,
                    "names": NAMES,
                    "first_context": first_context,
                    "count": per_day,
                    "delay": timedelta(0),
                },
            )
            await session.commit()
            print(f"\r  generating: day {n + 1}/{DAYS}", end="", flush=True)
        await session.execute(text("ANALYZE"))
        last_received = await session.scalar(text("SELECT max(received_at) FROM events"))
        await session.execute(
            text("INSERT INTO worker_watermarks (name, position) VALUES ('people_and_sessions', :at)"),
            {"at": last_received},
        )
        await session.commit()
    print(f"\r{per_day * DAYS:,} events, {installs:,} installs, {DAYS} days loaded in {time.perf_counter() - started:.0f} s")

    # --- 1. building --------------------------------------------------------------------
    async with sessions() as session:
        report = await build_rollups(session, max_windows=1_000_000)
        await session.execute(text("ANALYZE"))
        await session.commit()
    print(
        f"\n1. Rollups from scratch: {report.events:,} events in {report.seconds:.1f} s "
        f"({report.events / report.seconds:,.0f} events/s), {report.windows} windows of {settings.rollup_window_minutes} min"
    )
    async with sessions() as session:
        hour_count = per_day // 24
        hour_start = datetime.combine(today, datetime.min.time(), tzinfo=UTC)
        await session.execute(
            text(GENERATE_DAY.replace("interval '1 day'", "interval '1 hour'")),
            {
                "project_id": project_id,
                "day": hour_start,
                "users": users,
                "installs": installs,
                "names": NAMES,
                "first_context": first_context,
                "count": hour_count,
                # Received an hour later: all after the rollups' watermark.
                "delay": timedelta(hours=1),
            },
        )
        new_last = await session.scalar(text("SELECT max(received_at) FROM events"))
        await session.execute(
            text("UPDATE worker_watermarks SET position = :at WHERE name = 'people_and_sessions'"), {"at": new_last}
        )
        await session.commit()
        report = await build_rollups(session)
    print(f"   One more hour ({report.events:,} events) added in {report.seconds * 1000:.0f} ms")

    # --- 2. rows and disk ---------------------------------------------------------------
    print("\n2. Rows and disk (tables + indexes)")
    async with sessions() as session:
        raw_rows = await session.scalar(text("SELECT count(*) FROM events"))
        raw_bytes = await session.scalar(
            text("SELECT sum(pg_total_relation_size(inhrelid)) FROM pg_inherits WHERE inhparent = 'events'::regclass")
        )
        print(f"  {'events':<28} {raw_rows:>12,} rows {raw_bytes / 2**20:>9,.0f} MB")
        for table in ("rollup_hourly", "rollup_daily_people", "rollup_daily_event_people"):
            rows = await session.scalar(text(f"SELECT count(*) FROM {table}"))
            size = await session.scalar(text(f"SELECT pg_total_relation_size('{table}')"))
            print(f"  {table:<28} {rows:>12,} rows {size / 2**20:>9,.0f} MB   ({raw_rows / rows:,.1f}x fewer rows)")

    # --- 3. the dashboard's queries -------------------------------------------------------
    print("\n3. The dashboard's queries over 30 days (server time, median of 3)")
    zone_span = sql.DayRange(today - timedelta(days=DAYS - 1), today, sql.ZoneInfo(TIME_ZONE))
    common = {
        "project_id": project_id,
        "time_zone": TIME_ZONE,
        "start_utc": zone_span.to_utc(zone_span.local_start),
        "end_utc": zone_span.to_utc(zone_span.local_end),
        "start": zone_span.local_start,
        "end": zone_span.local_end,
        "first": zone_span.first,
        "last": zone_span.last,
        "unit": "day",
        "event": "event_5",
    }
    # The partitions (UTC days) the range touches: raw queries get pruning too, to be fair.
    common["first_partition"] = common["start_utc"].date()
    common["last_partition"] = (common["end_utc"] - timedelta(microseconds=1)).date()
    async with sessions() as session:
        raw = await explain(session, RAW_EVENTS_PER_DAY.format(only_event=""), common)
        rolled = await explain(session, sql.EVENT_COUNTS.format(only_event=""), common)
        show("all events per day", raw, rolled)
        raw = await explain(session, RAW_EVENTS_PER_DAY.format(only_event="AND name = :event"), common)
        rolled = await explain(session, sql.EVENT_COUNTS.format(only_event="AND name = :event"), common)
        show("one event (event_5) per day", raw, rolled)
        raw = await explain(session, RAW_PEOPLE_PER_DAY, common)
        rolled = await explain(session, sql.PEOPLE_COUNTS.format(table="rollup_daily_people", only_event=""), common)
        show("unique people per day + total", raw, rolled)

        breakdown_params = {
            **common,
            "start": common["start_utc"],
            "end": common["end_utc"],
            "until": new_last,
            "top": 10,
            "property": "plan",
        }
        week_params = {**breakdown_params, "first_partition": today - timedelta(days=6), "start": datetime.combine(today - timedelta(days=6), datetime.min.time(), tzinfo=UTC)}
        for label, params in (("30 days", breakdown_params), ("7 days", week_params)):
            plan = await explain(session, sql.BREAKDOWN.format(value="e.properties ->> CAST(:property AS text)", join=""), params)
            print(f"  breakdown event_5 by plan, {label:<8} {plan['ms']:>9.1f} ms ({plan['buffers'] * 8 // 1024} MB, {plan['partitions']} partitions)")

        # --- 4. active users ---------------------------------------------------------------
        print("\n4. DAU / WAU / MAU for 30 days, from rollup_daily_people")
        sweep = await explain(session, sql.ACTIVE_USERS, common)
        naive = await explain(session, NAIVE_ACTIVE_USERS, common)
        print(f"  sweep (+1/-1, running sum)   {sweep['ms']:>8.1f} ms")
        print(f"  COUNT(DISTINCT) per window   {naive['ms']:>8.1f} ms   (x{naive['ms'] / sweep['ms']:.1f})")
        same_sweep = (await session.execute(text(sql.ACTIVE_USERS), common)).all()
        same_naive = (await session.execute(text(NAIVE_ACTIVE_USERS), common)).all()
        assert [tuple(map(int, row[1:])) for row in same_sweep] == [tuple(map(int, row[1:])) for row in same_naive]
        dau, wau, mau = (int(value) for value in same_sweep[-1][1:])
        print(f"  same answers: yes; last day DAU {dau:,}, WAU {wau:,}, MAU {mau:,}")

        # --- 5. HyperLogLog ----------------------------------------------------------------
        print("\n5. HyperLogLog (approximate distinct ids) against exact, per local day")
        redis = Redis.from_url(REDIS_URL)
        await redis.flushdb()
        ids = await session.stream(
            text(
                "SELECT CAST(ts AT TIME ZONE :time_zone AS date) AS day, "
                "CASE WHEN user_id IS NOT NULL THEN 'u:' || user_id ELSE 'a:' || anonymous_id END "
                "FROM events WHERE project_id = :project_id GROUP BY 1, 2"
            ),
            common,
        )
        exact_by_day: dict[date, set[str]] = {}
        started = time.perf_counter()
        pending = redis.pipeline(transaction=False)
        queued = 0
        async for day, distinct_id in ids:
            exact_by_day.setdefault(day, set()).add(distinct_id)
            pending.pfadd(hll_key(project_id, day), distinct_id)
            queued += 1
            if queued % 5000 == 0:
                await pending.execute()
        await pending.execute()
        print(f"  {queued:,} PFADDs in {time.perf_counter() - started:.1f} s")
        errors = []
        for day in sorted(exact_by_day):
            approx = await redis.pfcount(hll_key(project_id, day))
            errors.append(abs(approx - len(exact_by_day[day])) / len(exact_by_day[day]) * 100)
        print(f"  DAU error over {len(errors)} days: mean {statistics.mean(errors):.2f} %, worst {max(errors):.2f} %")
        last = max(exact_by_day)
        for window in (7, 30):
            days = [last - timedelta(days=n) for n in range(window)]
            exact = len(set().union(*(exact_by_day.get(d, set()) for d in days)))
            approx = await redis.pfcount(*[hll_key(project_id, d) for d in days])
            print(f"  {window:>2}-day union: exact {exact:,}, approx {approx:,} ({abs(approx - exact) / exact * 100:.2f} %)")
        memory = await redis.memory_usage(hll_key(project_id, last))
        print(f"  memory of one day's key: {memory / 1024:.1f} KB ({len(exact_by_day[last]):,} ids in it)")
        await redis.flushdb()
        await redis.aclose()

    if not keep:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.drop_all)
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--events", type=int, default=10_000_000)
    parser.add_argument("--installs", type=int, default=50_000)
    parser.add_argument("--keep", action="store_true", help="leave the data in the test database, to experiment")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.events, arguments.installs, arguments.keep))
