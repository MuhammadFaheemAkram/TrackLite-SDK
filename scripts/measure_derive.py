"""
How fast does the worker turn events into people and sessions? (Phase 3)

    python -m scripts.measure_derive                    100,000 events, 10,000 installs
    python -m scripts.measure_derive --events 300000 --installs 30000

USES THE TEST DATABASE (TEST_DATABASE_URL), never your dev data: it drops
and re-creates every table there, like the test suite does. Don't run it
while the tests are running.

The data is a hard mix on purpose (the Benchmark project of
scripts/measure_ingest.py is the easy one: 50 installs, all with SDK sessions):

    - `--installs` installs, ~events/installs events each, over 2 hours
    - 40 % of the installs log in at some point (anonymous events first);
      every 5th logged-in user also has a second install -> merges
    - half the installs send an SDK sessionId, half don't (inferred sessions)
    - events arrive in batches of 5 per install (an app sent to the
      background flushes what it has), interleaved, the way many phones
      flushing at random times would; so an install's anonymous person is
      usually stored BEFORE its login arrives, and later installs of the
      same user cause real merges

Then it runs the job until it is caught up and prints events per second.
"""

import argparse
import asyncio
import random
import time
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import settings
from app.core.database import create_db_engine
from app.models import Base
from app.services.derive_service import derive_people_and_sessions
from app.services.partitions import ensure_partitions


BATCH = 5


def make_events(total: int, installs: int, project_id: uuid.UUID, start: datetime) -> list[tuple]:
    """Rows for COPY: (project_id, event_date, id, name, ts, client_ts, received_at, anonymous_id, user_id, session_id)."""
    rng = random.Random(7)
    per_install = max(1, total // installs)
    batches = []
    for install in range(installs):
        anonymous_id = f"install-{install}"
        logs_in = rng.random() < 0.4
        user_id = f"user-{install // 2}" if logs_in and install % 5 == 0 else f"user-{install}"
        login_at = rng.randint(1, per_install)
        sdk_session = rng.random() < 0.5
        moment = start + timedelta(minutes=rng.randint(0, 60))
        events = []
        for n in range(per_install):
            moment += timedelta(seconds=rng.choice([5, 30, 60, 300, 2400]))
            events.append(
                {
                    "anonymous_id": anonymous_id,
                    "user_id": user_id if logs_in and n >= login_at else None,
                    "session_id": f"{anonymous_id}-s{n // 15}" if sdk_session else None,
                    "ts": moment,
                }
            )
        for first in range(0, len(events), BATCH):
            batches.append(events[first : first + BATCH])
    rng.shuffle(batches)

    rows = []
    received = start + timedelta(hours=2)
    for batch in batches:
        received += timedelta(milliseconds=rng.randint(1, 40))
        for event in batch:
            rows.append(
                (
                    project_id,
                    event["ts"].date(),
                    uuid.uuid4(),
                    "screen_viewed",
                    event["ts"],
                    event["ts"],
                    received,
                    event["anonymous_id"],
                    event["user_id"],
                    event["session_id"],
                )
            )
    return rows


async def main(total: int, installs: int) -> None:
    if settings.test_database_url is None:
        raise SystemExit("Set TEST_DATABASE_URL in .env first (this script only uses the test database).")
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)

    start = datetime.now(UTC).replace(microsecond=0) - timedelta(hours=6)
    project_id = uuid.uuid4()
    async with sessions() as session:
        await ensure_partitions(session, start.date())
        await session.execute(
            text("INSERT INTO projects (id, name, time_zone) VALUES (:id, 'Derive benchmark', 'UTC')"), {"id": project_id}
        )
        await session.commit()

    rows = make_events(total, installs, project_id, start)
    # COPY: the fastest way into PostgreSQL (Phase 8 compares it with INSERT).
    async with engine.connect() as connection:
        raw = await connection.get_raw_connection()
        await raw.driver_connection.copy_records_to_table(
            "events",
            records=rows,
            columns=[
                "project_id", "event_date", "id", "name", "ts", "client_ts", "received_at",
                "anonymous_id", "user_id", "session_id",
            ],
        )
    print(f"{len(rows):,} events from {installs:,} installs loaded into the TEST database")

    started = time.perf_counter()
    async with sessions() as session:
        report = await derive_people_and_sessions(session, datetime.now(UTC), max_chunks=100_000)
    elapsed = time.perf_counter() - started
    print(
        f"derived in {elapsed:.1f} s: {report.events / elapsed:,.0f} events/s, {report.chunks} chunks of up to "
        f"{settings.derive_chunk_events:,}; {report.people_created:,} people created, {report.merges:,} merges, "
        f"{report.sessions_written:,} session writes"
    )
    async with sessions() as session:
        for label, query in [
            ("people (not merged)", "SELECT count(*) FROM people WHERE merged_into_id IS NULL"),
            ("installs", "SELECT count(*) FROM identities"),
            ("SDK sessions", "SELECT count(*) FROM sessions WHERE source = 'SDK'"),
            ("inferred sessions", "SELECT count(*) FROM sessions WHERE source = 'INFERRED'"),
        ]:
            print(f"  {label:>20}: {await session.scalar(text(query)):,}")

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
    await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--installs", type=int, default=10_000)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.events, arguments.installs))
