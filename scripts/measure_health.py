"""
Phase 7, measured: sampling, the key check with refused keys, GET /v1/config
with and without the policy cache, the health screen and the volume alert
on millions of ingest_stats rows, and the daily prune.

    python -m scripts.measure_health                       1 big project + 1,000 others
    python -m scripts.measure_health --projects 100        a quicker run

USES THE TEST DATABASE (TEST_DATABASE_URL) and Redis database 10, never
your dev data: it drops and re-creates every table, like the test suite.

THE DATA (ingest_stats rows, written with generate_series):
  - one BIG project: 36 days x 1,440 minutes x 5 SDK versions = 259,200 rows
    (every minute busy, 2 rejection codes, a lateness histogram);
  - N other projects: 8 days x 1,440 minutes, one SDK = 11,520 rows each
    (8 days: what the volume alert reads); every 10th one's last hour is
    down to a fifth, so the alert has something to find.
"""

import argparse
import asyncio
import statistics
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import settings

settings.redis_url = "redis://localhost:6379/10"  # before anything connects

from app.core import write_keys  # noqa: E402
from app.core.database import create_db_engine, get_db  # noqa: E402
from app.core.ingest_policy import clear_policies  # noqa: E402
from app.core.redis_client import close_redis, get_redis  # noqa: E402
from app.core.write_keys import authenticate_write_key, hash_write_key, new_write_key, shown_prefix  # noqa: E402
from app.domain.sdk_config import install_bucket, install_is_sampled  # noqa: E402
from app.main import app  # noqa: E402
from app.models import Base, Project, User, WriteKey  # noqa: E402
from app.services.ingest_stats import record_batch  # noqa: E402
from app.services.ingestion_health_service import IngestionHealthService  # noqa: E402
from app.services.volume_alerts import check_volume, prune_health_data  # noqa: E402

SDKS = [("tracklite-android", "1.0.0"), ("tracklite-android", "1.1.0"), ("tracklite-ios", "1.0.0"),
        ("tracklite-ios", "1.0.1"), ("tracklite-android", "0.9.0")]
NOW = datetime.now(UTC).replace(second=30, microsecond=0)
# When the hourly job would run (:05:30), at or before NOW; it checks the 3 hours before it.
CHECK_AT = NOW.replace(minute=5, second=30) if NOW.minute >= 6 else NOW.replace(minute=5, second=30) - timedelta(hours=1)


def ms(seconds: float) -> str:
    return f"{seconds * 1000:,.1f} ms"


def timed(samples: list[float]) -> str:
    samples = sorted(samples)
    p95 = samples[int(len(samples) * 0.95) - 1]
    return f"median {ms(statistics.median(samples))}, p95 {ms(p95)}"


# ---------------------------------------------------------------- 1. sampling


def measure_sampling() -> None:
    print("\n1. Sampling per install (Python)")
    ids = [str(uuid.uuid4()) for _ in range(1_000_000)]
    started = time.perf_counter()
    for anonymous_id in ids:
        install_is_sampled(anonymous_id, 0.1)
    per_call = (time.perf_counter() - started) / len(ids) * 1e6
    print(f"  one decision: {per_call:.2f} µs (the SDK makes it once per install, not per event)")
    buckets = [install_bucket(anonymous_id) for anonymous_id in ids]
    for rate in (0.01, 0.1, 0.5):
        share = sum(bucket < rate * 2**32 for bucket in buckets) / len(buckets)
        print(f"  rate {rate:<5} -> {share:.4%} of 1,000,000 installs (off by {abs(share - rate) / rate:.2%} of the rate)")
    nested = all(not (bucket < 0.1 * 2**32) or bucket < 0.2 * 2**32 for bucket in buckets)
    print(f"  every install in at 0.1 is still in at 0.2: {nested}")


# ---------------------------------------------------------------- data


async def generate(session, others: int) -> tuple[uuid.UUID, User]:
    user = User(email="measure@example.com", name="Measure", hashed_password="x")
    session.add(user)
    big = Project(name="Big", time_zone="UTC")
    session.add(big)
    small = [Project(name=f"Small {n}", time_zone="UTC") for n in range(others)]
    session.add_all(small)
    await session.flush()
    await session.commit()

    minute_now = NOW.replace(second=0)
    started = time.perf_counter()
    for name, version in SDKS:
        await session.execute(
            text(
                """
                INSERT INTO ingest_stats (project_id, minute, sdk_name, sdk_version, accepted, duplicates,
                                          rejected, rejected_by_code, lateness)
                SELECT :project, m, :name, :version, 40 + (random() * 20)::int, (random() * 2)::int, 2,
                       '{"TOO_OLD": 1, "INVALID_NAME": 1}'::jsonb,
                       '{"1m": 45, "5m": 3, "1h": 1, "1d": 1}'::jsonb
                FROM generate_series(CAST(:first AS timestamptz), CAST(:last AS timestamptz), interval '1 minute') m
                """
            ),
            {"project": big.id, "name": name, "version": version,
             "first": minute_now - timedelta(days=36), "last": minute_now - timedelta(minutes=1)},
        )
    # The others: 8 days; in every 10th project, the last hour the job checks drops to a fifth.
    last_hour = CHECK_AT.replace(minute=0, second=0)
    await session.execute(
        text(
            """
            INSERT INTO ingest_stats (project_id, minute, sdk_name, sdk_version, accepted, duplicates, rejected, lateness)
            SELECT p.id, m, 'tracklite-android', '1.0.0',
                   CASE WHEN p.n % 10 = 0 AND m >= :drop_from AND m < :drop_to THEN 4 ELSE 20 END, 0, 0,
                   '{"1m": 20}'::jsonb
            FROM (SELECT id, row_number() OVER (ORDER BY id) AS n FROM projects WHERE name LIKE 'Small %') p
            CROSS JOIN generate_series(CAST(:first AS timestamptz), CAST(:last AS timestamptz), interval '1 minute') m
            """
        ),
        {"first": minute_now - timedelta(days=8), "last": minute_now - timedelta(minutes=1),
         "drop_from": last_hour - timedelta(hours=1), "drop_to": last_hour},
    )
    await session.commit()
    rows = await session.scalar(text("SELECT count(*) FROM ingest_stats"))
    await session.execute(text("ANALYZE ingest_stats"))
    await session.commit()
    size = await session.scalar(text("SELECT pg_total_relation_size('ingest_stats')"))
    print(f"\n   generated {rows:,} ingest_stats rows ({size / 1024 / 1024:,.0f} MB with indexes) in {time.perf_counter() - started:.1f} s")
    return big.id, user


# ---------------------------------------------------------------- 2. the health screen


async def measure_health(sessions, big: uuid.UUID, user: User) -> None:
    print("\n2. GET /ingestion-health of the big project (5 SDK versions, every minute busy)")
    import app.core.clock as clock_module

    original = clock_module.utc_now
    clock_module.utc_now = lambda: NOW
    try:
        for hours in (1, 24, 168):
            samples = []
            for _ in range(8):
                async with sessions() as session:
                    service = IngestionHealthService(session, user)
                    service.access.require = _allow  # measure the queries, not the membership check
                    started = time.perf_counter()
                    report = await service.health(big, hours)
                    samples.append(time.perf_counter() - started)
            print(f"  {hours:>3} h ({hours * 60 * 5:>6,} rows): first call {ms(samples[0])}, {timed(samples)}; "
                  f"{len(report.by_sdk)} SDK versions, {len(report.hourly)} hours, {report.totals.accepted:,} events")
    finally:
        clock_module.utc_now = original

    # The per-SDK query for 168 h, warm, with PostgreSQL's default page cost
    # and with the SSD value the service sets (SET LOCAL random_page_cost = 1.1).
    print("  plan of the per-SDK query, 168 h (warm):")
    for label, page_cost in (("random_page_cost 4 (default)", "4"), ("random_page_cost 1.1 (the service)", "1.1")):
        async with sessions() as session:
            await session.execute(text(f"SET LOCAL random_page_cost = {page_cost}"))
            lines: list[str] = []
            for _ in range(2):  # the second run is the warm one
                plan = await session.execute(
                    text(
                        """
                        EXPLAIN (ANALYZE)
                        SELECT sdk_name, sdk_version, sum(accepted), sum(duplicates), sum(rejected), max(minute)
                        FROM ingest_stats WHERE project_id = :p AND minute >= :first AND minute < :last
                        GROUP BY sdk_name, sdk_version
                        """
                    ),
                    {"p": big, "first": NOW.replace(second=0) - timedelta(hours=168), "last": NOW.replace(second=0)},
                )
                lines = [row[0] for row in plan]
        scan = next(line.strip() for line in lines if "Scan" in line).split("  (")[0].removeprefix("->  ")
        took = next(line.strip() for line in lines if "Execution" in line)
        print(f"    {label:<36} {scan:<55} {took}")


async def _allow(project_id, minimum, lock=False):
    return None


# ---------------------------------------------------------------- 3. the volume alert


async def measure_volume(sessions, projects: int) -> None:
    print(f"\n3. The volume alert job over {projects + 1:,} projects (3 hours vs the same hours last week)")
    check_at = CHECK_AT
    async with sessions() as session:
        started = time.perf_counter()
        report = await check_volume(session, get_redis(), check_at)
        first = time.perf_counter() - started
        started = time.perf_counter()
        again = await check_volume(session, get_redis(), check_at)
        second = time.perf_counter() - started
    print(f"  first run: {ms(first)}, {report.new_alerts} alerts ({len(report.hours_checked)} hours checked)")
    print(f"  second run (nothing new): {ms(second)}, {again.new_alerts} alerts")
    async with sessions() as session:
        plan = await session.execute(
            text(
                """
                EXPLAIN (ANALYZE)
                SELECT project_id, date_trunc('hour', minute), sum(accepted) FROM ingest_stats
                WHERE (minute >= :a AND minute < :b) OR (minute >= :c AND minute < :d) GROUP BY 1, 2
                """
            ),
            {"a": check_at.replace(minute=0) - timedelta(hours=3), "b": check_at.replace(minute=0),
             "c": check_at.replace(minute=0) - timedelta(hours=3, days=7), "d": check_at.replace(minute=0) - timedelta(days=7)},
        )
        for row in plan:
            if any(word in row[0] for word in ("Scan", "Execution")):
                print("    " + row[0].strip()[:110])


# ---------------------------------------------------------------- 4. keys and the config


async def measure_keys_and_config(sessions, big: uuid.UUID) -> None:
    print("\n4. The key check and GET /v1/config")
    live, revoked = new_write_key(), new_write_key()
    async with sessions() as session:
        for plain, revoked_at in ((live, None), (revoked, NOW - timedelta(days=1))):
            session.add(WriteKey(project_id=big, name="k", prefix=shown_prefix(plain), key_hash=hash_write_key(plain),
                                 created_at=NOW, revoked_at=revoked_at, last_used_at=NOW, last_refused_at=NOW))
        await session.commit()

    for label, plain in (("an active key", live), ("a REVOKED key", revoked)):
        write_keys.clear_cache()
        async with sessions() as session:
            started = time.perf_counter()
            try:
                await authenticate_write_key(session, plain)
            except write_keys.InvalidWriteKeyError:
                pass
            miss = time.perf_counter() - started
            started = time.perf_counter()
            for _ in range(10_000):
                try:
                    await authenticate_write_key(session, plain)
                except write_keys.InvalidWriteKeyError:
                    pass
            hit = (time.perf_counter() - started) / 10_000
        print(f"  {label:<14} first check {ms(miss)} (SELECT), then {hit * 1e6:.1f} µs from the cache")

    # GET /v1/config through the ASGI app, with and without the 30 s policy cache.
    import httpx

    async def override_get_db():
        async with sessions() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    transport = httpx.ASGITransport(app=app)
    write_keys.clear_cache()
    clear_policies()
    async with httpx.AsyncClient(transport=transport, base_url="http://m", headers={"Authorization": f"Bearer {live}"}) as client:
        for label, seconds in (("policy cached (30 s)", 30), ("no policy cache", 0)):
            settings.ingest_policy_cache_seconds = seconds
            clear_policies()
            await client.get("/v1/config")
            count = 500
            started = time.perf_counter()
            for _ in range(count):
                response = await client.get("/v1/config")
            elapsed = time.perf_counter() - started
            assert response.status_code == 200
            print(f"  GET /v1/config, {label:<22}: {count / elapsed:,.0f} requests/s in one process ({ms(elapsed / count)} each)")
    settings.ingest_policy_cache_seconds = 30
    app.dependency_overrides.clear()

    # The batch counters: one pipeline, now with the SDK and lateness fields.
    from collections import Counter

    redis = get_redis()
    project = uuid.uuid4()
    started = time.perf_counter()
    for _ in range(2000):
        await record_batch(redis, project, NOW, 18, 2, Counter({"TOO_OLD": 1}), "tracklite-android", "1.0.0",
                           Counter({"1m": 16, "1h": 2}))
    print(f"  counting one batch in Redis (SDK + lateness): {(time.perf_counter() - started) / 2000 * 1000:.2f} ms")


# ---------------------------------------------------------------- 5. the prune


async def measure_prune(sessions) -> None:
    print("\n5. The daily prune (stats older than 35 days)")
    async with sessions() as session:
        started = time.perf_counter()
        report = await prune_health_data(session, NOW)
        print(f"  deleted {report.stats_rows:,} rows in {ms(time.perf_counter() - started)}")


async def main(projects: int) -> None:
    if settings.test_database_url is None:
        raise SystemExit("TEST_DATABASE_URL is not set")
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    await get_redis().flushdb()
    try:
        measure_sampling()
        async with sessions() as session:
            big, user = await generate(session, projects)
        await measure_health(sessions, big, user)
        await measure_volume(sessions, projects)
        await measure_keys_and_config(sessions, big)
        await measure_prune(sessions)
    finally:
        await get_redis().flushdb()
        await close_redis()
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.drop_all)
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--projects", type=int, default=1000)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.projects))
