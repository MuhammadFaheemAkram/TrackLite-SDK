"""
HOW SHOULD A BATCH REACH THE DISK? (Phase 8)

    .venv/bin/python -m scripts.measure_ingest_paths              # the write paths, on the TEST database
    .venv/bin/python -m scripts.measure_ingest_paths --loss       # + what a Redis crash loses (Docker)
    .venv/bin/python -m scripts.measure_ingest_paths --docker     # in the Compose PostgreSQL (Linux), its own database

WHY --docker: on macOS, Postgres.app's COMMIT "fsync" (wal_sync_method
open_datasync) doesn't force the drive's cache to flush, so a commit costs
almost nothing and synchronous_commit=off has nothing to save. Linux (the
Compose database, like a real server) really waits for the disk. The run
uses a database of its own there (tracklite_measure), never the Compose data.

The API answers 200 only after PostgreSQL has COMMITTED the events (the plan
review's decision 3). This script measures that choice against the usual
alternatives, with the same 200,000 events written by 8 writers at once
(like 8 API connections), 100 events per batch (the largest a phone sends):

  insert          ONE multi-row INSERT ... VALUES (...), (...) ON CONFLICT DO
                  NOTHING RETURNING id per batch: what /v1/batch does today
  insert-async    the same with `SET LOCAL synchronous_commit = off`: COMMIT
                  returns before the WAL reaches the disk (PostgreSQL's own
                  "acknowledge first, write a moment later")
  copy-staging    COPY the batch into a temporary table, then INSERT ... SELECT
                  ... ON CONFLICT DO NOTHING (COPY itself can't skip duplicates)
  copy-direct     COPY straight into `events`: the fastest, and UNUSABLE as
                  is: one duplicate (a retried batch!) fails the whole COPY
  stream          the API only XADDs the batch to a Redis Stream and answers;
                  2 consumers (the worker) read up to 20 batches at a time and
                  write them with copy-staging, then XACK

For each: events per second, the ACK latency of one batch (what the phone
waits for), and, for the stream, how long an event waits until it is really
in PostgreSQL (the LAG: insights can't count it before that).

WHAT CAN BE LOST (--loss, needs Docker)
A throwaway Redis container with the append-only file, written to disk
once a second (`appendfsync everysec`, Redis' default and Compose's). A
producer XADDs batches as fast as it can, counting every one Redis
acknowledged; the container is KILLED (-9) mid-stream and started again;
XLEN says how many acknowledged batches survived. Then the same with
`appendfsync always` (fsync before every answer): the price of losing nothing.

Every path here de-duplicates by (project_id, event_date, id) only: the
neighbour-day lookup of the real ingest (app/services/ingest_service.py)
is the same for all of them and left out.

Android analogy: Room's insert in a transaction (the batch is safe when the
call returns) vs. writing to an in-memory queue that a WorkManager job
persists later (faster, and a process death loses what was only in memory).
"""

import argparse
import asyncio
import json
import random
import subprocess
import time
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg
from redis.asyncio import Redis

from app.core.config import settings

COLUMNS = ["project_id", "event_date", "id", "name", "ts", "client_ts", "received_at",
           "anonymous_id", "user_id", "session_id", "properties", "context_id"]
STREAM = "tl:measure:batches"
GROUP = "writers"
MEASURE_REDIS = "redis://localhost:6379/10"


# The SQLAlchemy URL of the database to measure in (set in main_async).
DATABASE_URL = ""


def asyncpg_url() -> str:
    return DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")


def docker_database_url() -> str:
    """tracklite_measure in the Compose PostgreSQL, created on first use (never the app's database)."""
    exists = subprocess.run(
        ["docker", "exec", "tracklite-api-db-1", "psql", "-U", "tracklite_api_user", "-d", "tracklite_db", "-Atc",
         "SELECT 1 FROM pg_database WHERE datname = 'tracklite_measure'"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    if not exists:
        subprocess.run(["docker", "exec", "tracklite-api-db-1", "createdb", "-U", "tracklite_api_user", "tracklite_measure"], check=True)
    return f"postgresql+asyncpg://tracklite_api_user:{settings.postgres_password}@127.0.0.1:5452/tracklite_measure"


async def prepare_database() -> None:
    """Fresh tables + today's partitions, like the test suite."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.core import clock
    from app.core.database import create_db_engine
    from app.models import Base
    from app.services.partitions import ensure_partitions

    engine = create_db_engine(DATABASE_URL)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with async_sessionmaker(bind=engine, expire_on_commit=False)() as db:
        await ensure_partitions(db, clock.utc_now().date())
        await db.commit()
    await engine.dispose()


async def init_connection(connection: asyncpg.Connection) -> None:
    # jsonb <-> dict, for both the VALUES parameters and COPY's rows. COPY sends
    # rows in the BINARY format, so the codec is binary too: jsonb's binary
    # form is a version byte (1) followed by the JSON text.
    await connection.set_type_codec(
        "jsonb",
        encoder=lambda value: b"\x01" + json.dumps(value).encode(),
        decoder=lambda data: json.loads(data[1:]),
        schema="pg_catalog",
        format="binary",
    )


def make_batches(total: int, size: int, seed: int) -> list[list[tuple]]:
    """Built BEFORE the clock starts: only the writing is measured."""
    rng = random.Random(seed)
    project = uuid.uuid4()
    now = datetime.now(UTC)
    batches = []
    for _ in range(total // size):
        batch = []
        for _ in range(size):
            ts = now - timedelta(seconds=rng.randint(0, 3600))
            install = rng.randint(1, 5000)
            batch.append((
                project, ts.date(), uuid.uuid4(), rng.choice(["app_opened", "screen_viewed", "purchase"]),
                ts, ts, now, f"install-{install}", None, f"session-{install}", {"screen": f"s{rng.randint(1, 20)}"}, None,
            ))
        batches.append(batch)
    return batches


def values_insert_sql(rows: int) -> str:
    """INSERT ... VALUES ($1..$12), ($13..$24), ...: the statement SQLAlchemy builds for insert().values(rows)."""
    width = len(COLUMNS)
    groups = ", ".join("(" + ", ".join(f"${row * width + column + 1}" for column in range(width)) + ")" for row in range(rows))
    return f"INSERT INTO events ({', '.join(COLUMNS)}) VALUES {groups} ON CONFLICT DO NOTHING RETURNING id"


async def write_insert(connection, batch, asynchronous: bool = False) -> None:
    async with connection.transaction():
        if asynchronous:
            await connection.execute("SET LOCAL synchronous_commit = off")
        await connection.fetch(values_insert_sql(len(batch)), *[value for row in batch for value in row])


async def write_copy_staging(connection, batch) -> None:
    async with connection.transaction():
        # ON COMMIT DROP: the staging table lives for this transaction only.
        await connection.execute("CREATE TEMP TABLE staging (LIKE events INCLUDING DEFAULTS) ON COMMIT DROP")
        await connection.copy_records_to_table("staging", records=batch, columns=COLUMNS)
        await connection.fetch(
            f"INSERT INTO events ({', '.join(COLUMNS)}) SELECT {', '.join(COLUMNS)} FROM staging ON CONFLICT DO NOTHING RETURNING id"
        )


async def write_copy_direct(connection, batch) -> None:
    async with connection.transaction():
        await connection.copy_records_to_table("events", records=batch, columns=COLUMNS)


async def run_writers(pool, batches, writers: int, write) -> tuple[float, list[float]]:
    """`writers` tasks share the batches; returns (seconds, ack latency of each batch)."""
    queue = list(reversed(batches))
    latencies: list[float] = []

    async def writer():
        async with pool.acquire() as connection:
            while queue:
                batch = queue.pop()
                started = time.perf_counter()
                await write(connection, batch)
                latencies.append(time.perf_counter() - started)

    started = time.perf_counter()
    await asyncio.gather(*(writer() for _ in range(writers)))
    return time.perf_counter() - started, latencies


async def run_stream(pool, redis: Redis, batches, writers: int, consumers: int) -> dict:
    """Producers XADD (that's the ack); consumers read up to 20 batches, COPY them, XACK."""
    await redis.delete(STREAM)
    await redis.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    queue = list(reversed(batches))
    acks: list[float] = []
    lags: list[float] = []
    produced_all = asyncio.Event()
    written = 0

    def encode(batch) -> str:
        return json.dumps([[str(row[0]), row[1].isoformat(), str(row[2]), row[3], row[4].isoformat(), row[5].isoformat(),
                            row[6].isoformat(), row[7], row[8], row[9], row[10], row[11]] for row in batch])

    def decode(text: str) -> list[tuple]:
        return [(uuid.UUID(r[0]), datetime.fromisoformat(r[1]).date(), uuid.UUID(r[2]), r[3], datetime.fromisoformat(r[4]),
                 datetime.fromisoformat(r[5]), datetime.fromisoformat(r[6]), r[7], r[8], r[9], r[10], r[11]) for r in json.loads(text)]

    async def producer():
        while queue:
            batch = queue.pop()
            started = time.perf_counter()
            # The whole "write": one Redis command. `t` = when it was acknowledged.
            await redis.xadd(STREAM, {"events": encode(batch), "t": repr(time.time())})
            acks.append(time.perf_counter() - started)

    async def consumer(name: str):
        nonlocal written
        async with pool.acquire() as connection:
            while True:
                reply = await redis.xreadgroup(GROUP, name, {STREAM: ">"}, count=20, block=100)
                entries = reply[0][1] if reply else []
                if not entries:
                    if produced_all.is_set() and written >= len(batches):
                        return
                    continue
                rows = [row for _, fields in entries for row in decode(fields[b"events"].decode())]
                await write_copy_staging(connection, rows)  # 20 batches = up to 2,000 rows in ONE transaction
                await redis.xack(STREAM, GROUP, *[entry_id for entry_id, _ in entries])
                now = time.time()
                lags.extend(now - float(fields[b"t"]) for _, fields in entries)
                written += len(entries)

    started = time.perf_counter()
    readers = [asyncio.create_task(consumer(f"c{number}")) for number in range(consumers)]
    await asyncio.gather(*(producer() for _ in range(writers)))
    acked_after = time.perf_counter() - started
    produced_all.set()
    await asyncio.gather(*readers)
    stored_after = time.perf_counter() - started
    await redis.delete(STREAM)
    return {"acked_after": acked_after, "stored_after": stored_after, "acks": acks, "lags": lags}


def ms(values: list[float], share: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(share * len(ordered)))] * 1000


async def measure_paths(args) -> None:
    await prepare_database()
    pool = await asyncpg.create_pool(asyncpg_url(), min_size=args.writers, max_size=args.writers + 2, init=init_connection)
    total = args.events
    where = "the Compose PostgreSQL (Linux)" if args.docker else "the TEST database (Postgres.app, macOS)"
    print(f"{total:,} events, {args.writers} writers, {args.batch_size} per batch, in {where}\n")
    print(f"{'path':14} {'events/s':>10} {'ack p50':>9} {'ack p99':>9}   in PostgreSQL when acknowledged?")
    rows = [
        ("insert", lambda c, b: write_insert(c, b), "yes (COMMIT waited for the WAL fsync)"),
        ("insert-async", lambda c, b: write_insert(c, b, asynchronous=True), "COMMITTED, on disk within ~0.6 s (a crash loses that)"),
        ("copy-staging", write_copy_staging, "yes"),
        ("copy-direct", write_copy_direct, "yes, but a retried batch FAILS whole"),
    ]
    for seed, (name, write, durable) in enumerate(rows):
        async with pool.acquire() as connection:
            await connection.execute("TRUNCATE events")
        batches = make_batches(total, args.batch_size, seed)
        seconds, latencies = await run_writers(pool, batches, args.writers, write)
        print(f"{name:14} {total / seconds:10,.0f} {ms(latencies, 0.5):8.1f}  {ms(latencies, 0.99):8.1f}   {durable}")

    # copy-direct with ONE duplicate in the batch: what a retry looks like to it.
    batch = make_batches(args.batch_size, args.batch_size, 99)[0]
    async with pool.acquire() as connection:
        await write_copy_direct(connection, batch[:1])
        try:
            await write_copy_direct(connection, batch)
            print("               copy-direct with a retried event: stored?!")
        except asyncpg.UniqueViolationError:
            print(f"{'':14} copy-direct, a batch with 1 event already stored: UniqueViolationError, all {len(batch)} refused")

    redis = Redis.from_url(MEASURE_REDIS)
    async with pool.acquire() as connection:
        await connection.execute("TRUNCATE events")
    result = await run_stream(pool, redis, make_batches(total, args.batch_size, 7), args.writers, consumers=2)
    await redis.aclose()
    acked = total / result["acked_after"]
    stored = total / result["stored_after"]
    print(f"{'stream':14} {acked:10,.0f} {ms(result['acks'], 0.5):8.1f}  {ms(result['acks'], 0.99):8.1f}   "
          f"NO: only in Redis (see --loss); in PostgreSQL at {stored:,.0f}/s, "
          f"lag p50 {ms(result['lags'], 0.5) / 1000:.1f} s, max {ms(result['lags'], 1.0) / 1000:.1f} s")
    async with pool.acquire() as connection:
        count = await connection.fetchval("SELECT count(*) FROM events")
    print(f"{'':14} stream: {count:,} of {total:,} events in PostgreSQL after the consumers finished")
    await pool.close()


# How Redis keeps (or doesn't keep) what it acknowledged.
PERSISTENCE = {
    # The image's default, and many managed caches': a snapshot now and then
    # (disabled here: --save ""), nothing per command.
    "none": ["--appendonly", "no", "--save", ""],
    # Every command is written (write()) to the append-only file BEFORE the
    # answer; the file is fsynced once a second. A killed PROCESS loses
    # nothing (the operating system has the bytes); a crashed MACHINE loses
    # up to the last second.
    "everysec": ["--appendonly", "yes", "--appendfsync", "everysec"],
    # fsync before every answer: nothing lost even by a machine crash.
    "always": ["--appendonly", "yes", "--appendfsync", "always"],
}


async def measure_loss(persistence: str, seconds: float) -> tuple[int, int, float]:
    """A throwaway Redis; XADD for `seconds`, kill -9 mid-stream, restart: (acknowledged, survived, XADDs/s)."""
    name = "tracklite-loss-redis"
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", name, "-p", "127.0.0.1:6391:6379", "redis:8-alpine",
                    "redis-server", *PERSISTENCE[persistence]], check=True, capture_output=True)
    redis = Redis(host="127.0.0.1", port=6391)
    for _ in range(50):
        try:
            await redis.ping()
            break
        except Exception:
            await asyncio.sleep(0.2)
    payload = json.dumps([{"id": str(uuid.uuid4()), "name": "app_opened"} for _ in range(100)])
    acknowledged = 0
    stop = time.monotonic() + seconds

    async def producer():
        nonlocal acknowledged
        while time.monotonic() < stop:
            await redis.xadd("batches", {"events": payload})
            acknowledged += 1  # Redis said OK: the API would now answer 200

    started = time.monotonic()
    tasks = [asyncio.create_task(producer()) for _ in range(8)]
    await asyncio.sleep(seconds * 0.8)
    subprocess.run(["docker", "kill", "--signal", "KILL", name], check=True, capture_output=True)  # mid-stream
    await asyncio.gather(*tasks, return_exceptions=True)
    rate = acknowledged / (time.monotonic() - started)
    await redis.aclose()
    subprocess.run(["docker", "start", name], check=True, capture_output=True)
    redis = Redis(host="127.0.0.1", port=6391)
    for _ in range(50):
        try:
            survived = await redis.xlen("batches")
            break
        except Exception:
            await asyncio.sleep(0.2)
    await redis.aclose()
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    return acknowledged, survived, rate


async def main_async(args) -> None:
    global DATABASE_URL
    if args.docker:
        DATABASE_URL = docker_database_url()
    else:
        if settings.test_database_url is None or settings.test_database_url == settings.database_url:
            raise SystemExit("Set TEST_DATABASE_URL (a separate database): this script empties it.")
        DATABASE_URL = settings.test_database_url
    await measure_paths(args)
    if args.loss:
        print("\nA Redis PROCESS crash (kill -9) while batches are acknowledged from it:")
        for persistence in PERSISTENCE:
            acknowledged, survived, rate = await measure_loss(persistence, 5)
            print(f"  persistence {persistence:8}  {rate:7,.0f} batches/s acknowledged; after the crash "
                  f"{survived:,} of {acknowledged:,} survived: {acknowledged - survived:,} LOST ({(acknowledged - survived) * 100:,} events)")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=200_000)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--loss", action="store_true", help="also measure what a Redis crash loses (needs Docker)")
    parser.add_argument("--docker", action="store_true", help="measure in the Compose PostgreSQL (its own database)")
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
