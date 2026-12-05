"""
Funnels and retention on 10 million events (Phase 5).

    python -m scripts.measure_rollups --keep     first: load 10M events and build the rollups
    python -m scripts.measure_funnels            then: time funnels and retention on them

USES THE TEST DATABASE that measure_rollups left behind (see its docstring
for the data: 50,000 installs, 20 event names skewed so event_0 is the most
common, 30 days). Running the test suite drops it again.

It runs the real services (FunnelService, RetentionService), as a member
of the project, and reports the median of 3 runs of each.
"""

import asyncio
import statistics
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import settings
from app.core.database import create_db_engine
from app.models import ProjectMember, ProjectRole, User
from app.schemas.funnels import FunnelRequest, RetentionRequest
from app.services.funnel_service import FunnelService
from app.services.retention_service import RetentionService


async def timed(run, runs: int = 3):
    times, result = [], None
    for _ in range(runs):
        started = time.perf_counter()
        result = await run()
        times.append((time.perf_counter() - started) * 1000)
    return statistics.median(times), result


async def main() -> None:
    if settings.test_database_url is None:
        raise SystemExit("Set TEST_DATABASE_URL in .env first.")
    engine = create_db_engine(settings.test_database_url)
    sessions = async_sessionmaker(bind=engine, expire_on_commit=False)
    async with sessions() as session:
        try:
            project_id = await session.scalar(text("SELECT id FROM projects WHERE name = 'Rollup benchmark'"))
        except Exception:
            project_id = None
        if project_id is None:
            raise SystemExit("No data: run `python -m scripts.measure_rollups --keep` first.")
        events = await session.scalar(text("SELECT count(*) FROM events"))
        if await session.scalar(text("SELECT id FROM users WHERE email = 'measure@tracklite.app'")) is None:
            user = User(email="measure@tracklite.app", name="Measure", hashed_password="-")
            session.add(user)
            await session.flush()
            session.add(ProjectMember(project_id=project_id, user_id=user.id, role=ProjectRole.VIEWER))
        # measure_rollups writes every person with first_seen_at = now(). Retention's
        # cohorts need the real first day: take it from the rollups (noon, local).
        await session.execute(
            text(
                "UPDATE people SET first_seen_at = (firsts.day + time '12:00') AT TIME ZONE projects.time_zone "
                "FROM (SELECT person_id, min(day) AS day FROM rollup_daily_people GROUP BY person_id) AS firsts, projects "
                "WHERE people.id = firsts.person_id AND projects.id = people.project_id"
            )
        )
        await session.commit()
    print(f"{events:,} events in the test database\n")

    today = datetime.now(UTC).date()
    month = {"from": (today - timedelta(days=29)).isoformat(), "to": today.isoformat()}
    week = {"from": (today - timedelta(days=6)).isoformat(), "to": today.isoformat()}
    funnels = [
        ("3 steps, common start (event_0 -> 5 -> 15), 30 days", {"steps": [{"event": "event_0"}, {"event": "event_5"}, {"event": "event_15"}], **month}),
        ("  the same, 7 days", {"steps": [{"event": "event_0"}, {"event": "event_5"}, {"event": "event_15"}], **week}),
        ("3 steps, rarer start (event_5 -> 10 -> 15), 30 days", {"steps": [{"event": "event_5"}, {"event": "event_10"}, {"event": "event_15"}], **month}),
        ("  + breakdown by properties.plan", {"steps": [{"event": "event_5"}, {"event": "event_10"}, {"event": "event_15"}], "breakdown": "properties.plan", **month}),
        ("  + a property filter on step 2", {"steps": [{"event": "event_5"}, {"event": "event_10", "where": {"plan": "plan-1"}}, {"event": "event_15"}], **month}),
        ("6 steps (event_5 .. event_10), 30 days", {"steps": [{"event": f"event_{n}"} for n in range(5, 11)], **month}),
    ]
    print("Funnels (window 1 day; the whole service: SQL + Python), median of 3")
    async with sessions() as session:
        user = await session.scalar(text("SELECT id FROM users WHERE email = 'measure@tracklite.app'"))
        user = await session.get(User, user)
        for label, body in funnels:
            request = FunnelRequest.model_validate(body)
            ms, result = await timed(lambda: FunnelService(session, user).run(project_id, request))
            people = " -> ".join(f"{step.people:,}" for step in result.steps)
            print(f"  {label:<55} {ms:>8.0f} ms   {people}")

        print("\nRetention (from the rollups), median of 3")
        for label, body in [
            # The data's 50,000 people are nearly all first seen in its first days (a
            # few installs send most events), so the cohorts start where the data does.
            ("14 daily cohorts, 7 days each", {"unit": "day", "periods": 7, "from": (today - timedelta(days=30)).isoformat(), "to": (today - timedelta(days=17)).isoformat()}),
            ("5 weekly cohorts, 3 weeks each", {"unit": "week", "periods": 3, "from": (today - timedelta(days=30)).isoformat(), "to": today.isoformat()}),
            ("first event_5 -> back with event_5, daily", {"unit": "day", "periods": 7, "startEvent": "event_5", "returnEvent": "event_5", **month}),
        ]:
            request = RetentionRequest.model_validate(body)
            ms, result = await timed(lambda: RetentionService(session, user).run(project_id, request))
            cohorts = len(result.cohorts)
            people = sum(cohort.size for cohort in result.cohorts)
            print(f"  {label:<55} {ms:>8.0f} ms   {cohorts} cohorts, {people:,} people")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
