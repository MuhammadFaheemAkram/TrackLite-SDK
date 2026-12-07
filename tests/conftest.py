"""
Shared test setup (pytest fixtures), carried over from RoamReady.

  - a SEPARATE test database (TEST_DATABASE_URL), never your real data
  - tables created once from the models, emptied after every test
  - the app's get_db dependency swapped for one using the test database
  - httpx.AsyncClient sends requests straight into the app on the TEST's
    event loop, so tests can fire requests AT THE SAME TIME (asyncio.gather)
  - `frozen_clock`: every test runs at 2026-12-05 12:00:30 UTC unless it
    moves the clock (frozen_clock.set("...")); the rate limiter and the
    write-key cache read the same clock
  - the write-key cache starts empty in every test
  - Phase 2: Redis database 11 (never TrackLite's 8), emptied before every
    test; the events partitions around the frozen date are created once

Clients (dashboard users):
  client          anonymous
  user_client     sara@example.com
  other_client    omar@example.com
  third_client    ali@example.com

Helpers:
  create_project(client, name)  -> (project json, plain write key)
  sdk_client(write_key)         an SDK-style client: Authorization: Bearer tl_live_…
  make_batch(...) / make_event(...)   POST /v1/batch bodies (tests/batches.py)
"""

import asyncio
from datetime import UTC, datetime

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

import app.core.clock as clock_module
from app.core.config import settings

# Phase 2: the tests' own Redis database, set BEFORE anything creates the
# client (app/core/redis_client.py reads the URL on first use).
TEST_REDIS_URL = "redis://localhost:6379/11"
settings.redis_url = TEST_REDIS_URL

from app.core.database import create_db_engine, get_db  # noqa: E402
from app.core.security import hash_password  # noqa: E402
from app.core.write_keys import clear_cache  # noqa: E402
from app.core.live_hub import close_live_hub  # noqa: E402
from app.core.redis_client import close_redis, get_redis  # noqa: E402
from app.services.live_events import forget_quiet_projects  # noqa: E402
from app.core.ingest_policy import clear_policies  # noqa: E402
from app.services.partitions import ensure_partitions  # noqa: E402
from app.main import app  # noqa: E402
from app.models import Base, User  # noqa: E402

if settings.test_database_url is None:
    raise RuntimeError("Set TEST_DATABASE_URL in .env before running the tests.")

test_engine = create_db_engine(settings.test_database_url)
TestSessionLocal = async_sessionmaker(bind=test_engine, autoflush=False, expire_on_commit=False)

TEST_PASSWORD = "a-long-test-password"
_test_password_hash: str | None = None

API = "/api/v1"
SDK = "/v1"


async def shared_password_hash() -> str:
    """One Argon2 hash for every test user (hashing costs ~40 ms each)."""
    global _test_password_hash
    if _test_password_hash is None:
        _test_password_hash = await hash_password(TEST_PASSWORD)
    return _test_password_hash


@pytest.fixture(scope="session", autouse=True)
async def create_test_tables():
    """Once per test run: fresh tables built from the models (sync DDL via run_sync)."""
    async with test_engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    # The daily partitions of `events` (no partition = no INSERT), around
    # the frozen date: 2026-11-04 .. 2026-12-12.
    async with TestSessionLocal() as session:
        await ensure_partitions(session, FROZEN_NOW.date())
        await session.commit()
    yield
    await close_live_hub()
    await close_redis()
    async with test_engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
    await test_engine.dispose()


# Every test starts at this moment (frozen_clock below).
FROZEN_NOW = datetime(2026, 12, 5, 12, 0, 30, tzinfo=UTC)


class FrozenClock:
    """Replaces app.core.clock.utc_now with a fixed instant that a test can move."""

    def __init__(self, instant: datetime):
        self.instant = instant

    def set(self, iso: str) -> None:
        self.instant = datetime.fromisoformat(iso)
        assert self.instant.tzinfo is not None, "give the instant an offset or Z"

    def now(self) -> datetime:
        return self.instant


@pytest.fixture(autouse=True)
def frozen_clock(monkeypatch) -> FrozenClock:
    """30 seconds into a minute: the rate limiter's window never flips during a test."""
    frozen = FrozenClock(FROZEN_NOW)
    monkeypatch.setattr(clock_module, "utc_now", frozen.now)
    return frozen


@pytest.fixture(autouse=True)
def empty_write_key_cache():
    """The cache is per PROCESS: without this, a key cached in one test would leak into the next."""
    clear_cache()
    yield
    clear_cache()


@pytest.fixture(autouse=True)
async def empty_redis():
    """Before every test: Redis database 11 empty (token buckets, ingest counters)."""
    await get_redis().flushdb()
    forget_quiet_projects()  # the live view's "nobody watching" memory (Phase 5)
    clear_policies()  # each process's cached tracking plans and PII rules (Phase 6)
    yield
    # A fresh live hub for the next test: a test that failed with a viewer
    # still subscribed would otherwise leave it there for the next one.
    await close_live_hub()


@pytest.fixture(autouse=True)
def file_dirs(tmp_path, monkeypatch):
    """Day archives and data-request exports (Phase 6) go to this test's own temporary folder, never var/."""
    monkeypatch.setattr(settings, "archive_dir", tmp_path / "archives")
    monkeypatch.setattr(settings, "export_dir", tmp_path / "exports")


@pytest.fixture
async def drop_old_partitions():
    """Phase 6 tests send events on old days: remove every events_ table before the test window afterwards."""
    yield
    async with TestSessionLocal() as session:
        names = await session.scalars(
            text("SELECT relname FROM pg_class WHERE relkind IN ('r', 'p') AND relname ~ '^events_[0-9]{8}$' AND relname < 'events_20261104'")
        )
        for name in list(names):
            await session.execute(text(f"DROP TABLE IF EXISTS {name}"))
        await session.commit()


@pytest.fixture
async def redis_down(monkeypatch):
    """Point the app at a port where no Redis listens: every Redis call fails fast."""
    await close_live_hub()
    await close_redis()
    monkeypatch.setattr(settings, "redis_url", "redis://127.0.0.1:1/11")
    yield
    await close_live_hub()
    await close_redis()
    monkeypatch.setattr(settings, "redis_url", TEST_REDIS_URL)


@pytest.fixture(autouse=True)
async def clean_tables():
    """After every test: remove all rows."""
    yield
    async with test_engine.begin() as connection:
        await connection.execute(
            text("TRUNCATE users, refresh_tokens, rate_limit_counters, projects, project_members, write_keys, "
                "events, event_contexts, ingest_stats, people, identities, sessions, worker_watermarks, "
                "rollup_hourly, rollup_daily_people, rollup_daily_event_people, rollup_rebuilds "
                "RESTART IDENTITY CASCADE")
        )


async def override_get_db():
    """Same as app.core.database.get_db, but connected to the TEST database."""
    async with TestSessionLocal() as session:
        yield session


def make_client(headers: dict | None = None) -> AsyncClient:
    """
    Calls the app in memory. raise_app_exceptions=False: when the app crashes,
    give us the 500 response (as a real client would get).
    """
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    return AsyncClient(transport=transport, base_url="http://test", headers=headers)


@pytest.fixture
async def client():
    app.dependency_overrides[get_db] = override_get_db
    async with make_client() as test_client:
        yield test_client
    app.dependency_overrides.clear()


async def create_user(email: str, name: str = "Test User") -> User:
    """Insert a dashboard user directly, with TEST_PASSWORD."""
    async with TestSessionLocal() as session:
        user = User(email=email, name=name, hashed_password=await shared_password_hash())
        session.add(user)
        await session.commit()
        return user


async def login(client: AsyncClient, email: str) -> dict:
    """Log in through the API; returns the token response."""
    response = await client.post(f"{API}/auth/login", data={"username": email, "password": TEST_PASSWORD})
    assert response.status_code == 200, response.text
    return response.json()


def bearer(tokens: dict) -> dict:
    return {"Authorization": f"Bearer {tokens['access_token']}"}


async def logged_in_client(client: AsyncClient, email: str, name: str) -> AsyncClient:
    await create_user(email, name=name)
    tokens = await login(client, email)
    return make_client(bearer(tokens))


@pytest.fixture
async def user_client(client):
    """Sara."""
    async with await logged_in_client(client, "sara@example.com", "Sara Ahmed") as logged_in:
        yield logged_in


@pytest.fixture
async def other_client(client):
    """Omar, a second account."""
    async with await logged_in_client(client, "omar@example.com", "Omar Khan") as logged_in:
        yield logged_in


@pytest.fixture
async def third_client(client):
    """Ali, a third account."""
    async with await logged_in_client(client, "ali@example.com", "Ali Raza") as logged_in:
        yield logged_in


async def create_project(owner: AsyncClient, name: str = "SpendWise Android", time_zone: str = "UTC") -> tuple[dict, str]:
    """POST /projects as `owner`: returns (the project, its first write key in full)."""
    response = await owner.post(f"{API}/projects", json={"name": name, "timeZone": time_zone})
    assert response.status_code == 201, response.text
    body = response.json()
    return body["project"], body["writeKey"]["key"]


async def add_member(owner: AsyncClient, project_id: str, email: str, role: str = "VIEWER") -> dict:
    response = await owner.post(f"{API}/projects/{project_id}/members", json={"email": email, "role": role})
    assert response.status_code == 201, response.text
    return response.json()


def sdk_client(write_key: str | None) -> AsyncClient:
    """What the Android / iOS SDK will look like to the server: a write key, no login."""
    headers = {}
    if write_key is not None:
        headers["Authorization"] = f"Bearer {write_key}"
    return make_client(headers)


async def warm_up_pool(connections: int) -> None:
    """
    Open `connections` connections AT THE SAME TIME (pg_sleep makes them
    overlap); the pool keeps them. Race tests need this: on a cold pool each
    request first spends ~30 ms opening a connection, which spreads
    "simultaneous" requests apart so they never actually collide
    (ConnectHub's Phase 1 and 3 lesson).
    """

    async def hold_one():
        async with TestSessionLocal() as session:
            await session.execute(text("SELECT pg_sleep(0.05)"))

    tasks = []
    for _ in range(connections):
        tasks.append(hold_one())
    await asyncio.gather(*tasks)


class QueryCounter:
    """Counts the SQL statements sent to the test database."""

    def __init__(self):
        self.count = 0
        self.statements: list[str] = []

    def reset(self) -> None:
        """Start counting again (both the number AND the list of statements)."""
        self.count = 0
        self.statements = []

    def __call__(self, conn, cursor, statement, parameters, context, executemany):
        self.count = self.count + 1
        self.statements.append(statement)


@pytest.fixture
def query_counter():
    """
    Hooks SQLAlchemy's before_cursor_execute event on the test engine:

        query_counter.reset()
        await client.get(...)
        assert query_counter.count == 1
    """
    from sqlalchemy import event

    counter = QueryCounter()
    event.listen(test_engine.sync_engine, "before_cursor_execute", counter)
    yield counter
    event.remove(test_engine.sync_engine, "before_cursor_execute", counter)


@pytest.fixture
async def db():
    """A session on the test database, for tests that look at rows directly."""
    async with TestSessionLocal() as session:
        yield session
