"""
Phase 6, measured: the cost of the ingest policy, archiving 10 million
events, DELETE against DROP for a day, and data requests at that size.

    python -m scripts.measure_retention                     10,000,000 events, 50,000 installs, 30 days
    python -m scripts.measure_retention --events 1000000    a quicker run

USES THE TEST DATABASE (TEST_DATABASE_URL), never your dev data: it drops
and re-creates every table, like the test suite. Archives and exports go to
a temporary folder (deleted at the end). Needs ~7 GB of disk for 10M events.

THE DATA: the shape of scripts/measure_rollups.py (installs random()^2, so a
few people are very active; 40 % logged in; 20 event names), on the 30 CLOSED
days that end 33 days ago, so all of it can be archived. The person of each
install is written directly, and so are the daily-people rollup rows that a
DELETE request uses to find a person's archives.

THEN
    1. the ingest policy (PII rules + tracking plan) per event, in Python
    2. archiving every day (the hourly job's first run): time, events/s,
       file size against the size in PostgreSQL
    3. data requests: EXPORT and DELETE of the most active person (~45,000
       events on every day) and of a light one
    4. one day of one project: DELETE (row by row) against DETACH + DROP
       (the whole partition): time, WAL written, disk after
    5. the job doing the rest: deletes, then drops
"""

import argparse
import asyncio
import shutil
import tempfile
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import settings
from app.core.database import create_db_engine
from app.domain.events import ValidEvent
from app.domain.pii import DEFAULT_PII_RULES, PiiScrubber
from app.domain.tracking_plan import PlannedEvent, PlannedProperty, PropertyType, TrackingPlan
from app.models import Base, DataRequest, DataRequestKind, DataRequestStatus, TrackingPlanMode
from app.core.ingest_policy import IngestPolicy
from app.services.archive_service import apply_retention
from app.services.data_request_service import run_data_requests, subject_hash
from app.services.ingest_service import apply_policy
from app.services.partitions import create_missing_partitions, partition_name
from scripts.measure_rollups import GENERATE_DAY, NAMES, TIME_ZONE

DAYS = 30


def mb(n: int) -> str:
    return f"{n / 1024 / 1024:,.1f} MB"


# ---------------------------------------------------------------- 1. the policy


def measure_policy() -> None:
    print("\n1. The ingest policy, per event (Python, no database)")
    properties = {"plan": "pro", "amount": "12.5", "screen": "checkout", "email": "Sara@Example.com", "build": "41"}
    event = ValidEvent(
        id=uuid.uuid4(),
        name="purchase",
        ts=datetime.now(UTC),
        client_ts=datetime.now(UTC),
        event_date=datetime.now(UTC).date(),
        anonymous_id="install-1",
        user_id=None,
        session_id=None,
        properties=properties,
    )
    planned = {
        f"event_{n}": PlannedEvent(f"event_{n}", {"plan": PlannedProperty(PropertyType.STRING)}) for n in range(19)
    }
    planned["purchase"] = PlannedEvent(
        "purchase",
        {
            "plan": PlannedProperty(PropertyType.STRING, required=True),
            "amount": PlannedProperty(PropertyType.NUMBER),
            "screen": PlannedProperty(PropertyType.STRING),
            "email": PlannedProperty(PropertyType.STRING),
        },
    )
    salt = b"0123456789abcdef0123456789abcdef"
    cases = {
        "no PII rules, plan OFF": IngestPolicy(TrackingPlan(TrackingPlanMode.OFF, {}), PiiScrubber((), salt)),
        "default PII rules, plan OFF": IngestPolicy(TrackingPlan(TrackingPlanMode.OFF, {}), PiiScrubber(DEFAULT_PII_RULES, salt)),
        "default PII rules, plan FLAG": IngestPolicy(TrackingPlan(TrackingPlanMode.FLAG, planned), PiiScrubber(DEFAULT_PII_RULES, salt)),
        "default PII rules, plan BLOCK": IngestPolicy(TrackingPlan(TrackingPlanMode.BLOCK, planned), PiiScrubber(DEFAULT_PII_RULES, salt)),
    }
    runs = 100_000
    for label, policy in cases.items():
        started = time.perf_counter()
        for _ in range(runs):
            apply_policy(policy, event)
        per_event = (time.perf_counter() - started) / runs * 1e6
        print(f"  {label:<32} {per_event:6.2f} µs per event   ({per_event * 100 / 1000:5.2f} ms per 100-event batch)")


# ---------------------------------------------------------------- helpers


async def wal_now(session) -> int:
    """The WAL position, as a byte count (asyncpg can't pass a pg_lsn back as a parameter)."""
    return int(await session.scalar(text("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')")))


async def wal_since(session, start: int) -> int:
    return await wal_now(session) - start


async def relation_size(session, name: str) -> int:
    return int(await session.scalar(text("SELECT pg_total_relation_size(CAST(:n AS regclass))"), {"n": name}))


# ---------------------------------------------------------------- main


async def main(total: int, installs: int, keep: bool) -> None:
    measure_policy()

    if settings.test_database_url is None:
        raise SystemExit("Set TEST_DATABASE_URL in .env first (this script only uses the test database).")
    folder = Path(tempfile.mkdtemp(prefix="tracklite-measure-"))
    settings.archive_dir = folder / "archives"
    settings.export_dir = folder / "exports"
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False, autoflush=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)

    today = datetime.now(UTC).date()
    last_day = today - timedelta(days=settings.max_event_age_days + 2)  # the newest closed day
    days = [last_day - timedelta(days=DAYS - 1 - n) for n in range(DAYS)]
    project_id = uuid.uuid4()
    keeper_id = uuid.uuid4()  # a second project that keeps 400 days: partitions stay, DELETE is the only way
    users = installs * 4 // 10

    print(f"\n   Generating {total:,} events over {days[0]} .. {days[-1]} ...")
    started = time.perf_counter()
    async with sessions() as session:
        await create_missing_partitions(session, days)
        for pid, name, retention in ((project_id, "Retention benchmark", 400), (keeper_id, "Keeps everything", 400)):
            await session.execute(
                text("INSERT INTO projects (id, name, time_zone, retention_days) VALUES (:id, :name, :tz, :r)"),
                {"id": pid, "name": name, "tz": TIME_ZONE, "r": retention},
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
        for day in days:
            await session.execute(
                text(GENERATE_DAY),
                {
                    "project_id": project_id,
                    "day": datetime.combine(day, datetime.min.time(), UTC),  # see GENERATE_DAY
                    "users": users,
                    "installs": installs,
                    "names": NAMES,
                    "first_context": first_context,
                    "count": total // DAYS,
                    "delay": timedelta(0),
                },
            )
            await session.commit()
        # The daily-people rows a DELETE request finds archives by (the rollup job would have written them).
        await session.execute(
            text(
                "INSERT INTO rollup_daily_people (project_id, day, person_id, events) "
                "SELECT project_id, CAST(ts AT TIME ZONE :tz AS date), CAST(substr(anonymous_id, 2) AS bigint) + 1, count(*) "
                "FROM events GROUP BY 1, 2, 3"
            ),
            {"tz": TIME_ZONE},
        )
        await session.commit()
    async with engine.connect() as connection:
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        await connection.execute(text("VACUUM ANALYZE events"))
    print(f"   ... {time.perf_counter() - started:,.0f} s")

    async with sessions() as session:
        in_postgres = sum([await relation_size(session, partition_name(day)) for day in days])
        heaviest = await session.scalar(text("SELECT count(*) FROM events WHERE user_id = 'u0'"))

    # --- 2. archiving ---------------------------------------------------------------------------
    print("\n2. Archiving every closed day (the job's first run)")
    report = await apply_retention(sessions, today)
    rate = report.archived_events / report.seconds
    print(f"  {report.archived_files} files, {report.archived_events:,} events in {report.seconds:,.1f} s ({rate:,.0f} events/s)")
    print(f"  in PostgreSQL (table + indexes): {mb(in_postgres)}   archives (.ndjson.gz): {mb(report.archived_bytes)}"
          f"   x{in_postgres / report.archived_bytes:,.1f} smaller")
    print(f"  per event: {in_postgres / report.archived_events:,.0f} bytes in PostgreSQL, {report.archived_bytes / report.archived_events:,.0f} bytes archived")
    again = await apply_retention(sessions, today)
    print(f"  second run (nothing to do): {again.seconds * 1000:,.0f} ms")

    # --- 3. data requests ------------------------------------------------------------------------
    print("\n3. Data requests (the events are in PostgreSQL AND in the archives)")
    async with sessions() as session:
        salt = await session.scalar(text("SELECT pii_salt FROM projects WHERE id = :p"), {"p": project_id})
    light = f"u{users - 1}"  # the least active of the logged-in installs
    for label, user in ((f"light person ({light})", light), ("most active person (u0)", "u0")):
        for kind in (DataRequestKind.EXPORT, DataRequestKind.DELETE):
            async with sessions() as session:
                request = DataRequest(
                    project_id=project_id,
                    kind=kind,
                    status=DataRequestStatus.PENDING,
                    user_id=user,
                    subject_hash=subject_hash(salt, user, None),
                    attempts=0,
                    created_at=datetime.now(UTC),
                )
                session.add(request)
                await session.commit()
                wal = await wal_now(session)
            started = time.perf_counter()
            run = await run_data_requests(sessions, datetime.now(UTC))
            seconds = time.perf_counter() - started
            async with sessions() as session:
                done = await session.get(DataRequest, request.id)
                written = await wal_since(session, wal)
            assert run.done == 1, (run, done.error)
            files = f", file {mb(done.file_bytes)}" if done.file_bytes else ""
            print(
                f"  {kind.value:<6} {label:<26} {seconds:6.1f} s   {done.events:>6,} events in PostgreSQL, "
                f"{done.archived_events:>6,} in archives{files}, WAL {mb(written)}"
            )
    print(f"  (u0 had {heaviest:,} events; deleting them rewrote every archive she appears in)")

    # --- 4. one day: DELETE against DROP -------------------------------------------------------
    print("\n4. One full day of one project: DELETE (row by row) against DETACH + DROP")
    delete_day, drop_day = days[0], days[1]
    async with sessions() as session:
        rows = await session.scalar(text(f"SELECT count(*) FROM {partition_name(delete_day)}"))
        size_before = await relation_size(session, partition_name(delete_day))
        wal = await wal_now(session)
        started = time.perf_counter()
        await session.execute(text(f"DELETE FROM {partition_name(delete_day)} WHERE project_id = :p"), {"p": project_id})
        await session.commit()
        delete_seconds = time.perf_counter() - started
        delete_wal = await wal_since(session, wal)
        size_after = await relation_size(session, partition_name(delete_day))
    async with engine.connect() as connection:
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        started = time.perf_counter()
        await connection.execute(text(f"VACUUM {partition_name(delete_day)}"))
        vacuum_seconds = time.perf_counter() - started
    async with sessions() as session:
        size_vacuumed = await relation_size(session, partition_name(delete_day))
        drop_rows = await session.scalar(text(f"SELECT count(*) FROM {partition_name(drop_day)}"))
        started = time.perf_counter()
        await session.execute(text(f"SELECT project_id, count(*) FROM {partition_name(drop_day)} GROUP BY project_id"))
        check_seconds = time.perf_counter() - started
        await session.rollback()
        wal = await wal_now(session)
    async with engine.connect() as connection:
        await connection.execution_options(isolation_level="AUTOCOMMIT")
        started = time.perf_counter()
        await connection.execute(text(f"ALTER TABLE events DETACH PARTITION {partition_name(drop_day)} CONCURRENTLY"))
        await connection.execute(text(f"DROP TABLE {partition_name(drop_day)}"))
        drop_seconds = time.perf_counter() - started
    async with sessions() as session:
        drop_wal = await wal_since(session, wal)
        # The job would have done this itself; the script did it by hand.
        await session.execute(text("UPDATE event_archives SET deleted_at = now() WHERE day IN (:a, :b)"), {"a": delete_day, "b": drop_day})
        await session.commit()
    print(f"  DELETE {rows:,} rows      {delete_seconds * 1000:8,.0f} ms   WAL {mb(delete_wal):>10}   disk {mb(size_before)} -> {mb(size_after)} (VACUUM {vacuum_seconds:,.1f} s -> {mb(size_vacuumed)})")
    print(f"  DETACH + DROP {drop_rows:,} rows {drop_seconds * 1000:5,.0f} ms   WAL {mb(drop_wal):>10}   disk -> 0   (+ the count check first: {check_seconds * 1000:,.0f} ms)")

    # --- 5. the job: deletes, then drops ----------------------------------------------------------
    print("\n5. The job doing the rest")
    async with sessions() as session:
        await session.execute(text("UPDATE projects SET retention_days = 50 WHERE id = :p"), {"p": project_id})
        await session.commit()
    report = await apply_retention(sessions, today)
    print(f"  retention 50 days, the other project keeps 400: deleted {report.deleted_days} day(s), {report.deleted_events:,} events, "
          f"{report.seconds:,.1f} s ({report.seconds / max(report.deleted_days, 1):,.1f} s per day)")
    async with sessions() as session:
        await session.execute(text("UPDATE projects SET retention_days = 35"))
        await session.commit()
    report = await apply_retention(sessions, today)
    print(f"  every project 35 days: dropped {report.dropped_partitions} partition(s), deleted {report.deleted_days} day(s), "
          f"{report.seconds:,.1f} s ({report.seconds * 1000 / max(report.dropped_partitions, 1):,.0f} ms per partition)")

    if keep:
        print(f"\n   --keep: the data stays in the test database; the files in {folder}")
    else:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.drop_all)
        shutil.rmtree(folder)
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--events", type=int, default=10_000_000)
    parser.add_argument("--installs", type=int, default=50_000)
    parser.add_argument("--keep", action="store_true", help="leave the data and files, to experiment")
    arguments = parser.parse_args()
    asyncio.run(main(arguments.events, arguments.installs, arguments.keep))
