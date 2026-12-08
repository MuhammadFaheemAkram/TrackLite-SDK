"""
The daily partitions of `events` (app/services/partitions.py).

The test database already has 2026-11-04 .. 2026-12-12 (conftest). These
tests make partitions around OTHER dates and drop them again afterwards.
"""

import asyncio
from datetime import UTC, date, datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from app.services.partitions import (
    days_to_keep_ready,
    ensure_partitions,
    event_days_received_between,
    existing_partitions,
    is_events_partition,
    partition_name,
)
from tests.conftest import TestSessionLocal

FAR_DAY = date(2027, 6, 15)


@pytest.fixture
async def drop_far_partitions():
    """Remove every partition this test made for 2027."""
    yield
    async with TestSessionLocal() as session:
        for name in await existing_partitions(session):
            if name.startswith("events_2027"):
                await session.execute(text(f"DROP TABLE {name}"))
        await session.commit()


def test_names_and_the_window():
    assert partition_name(date(2026, 12, 5)) == "events_20261205"
    days = days_to_keep_ready(date(2026, 12, 5))
    assert (days[0], days[-1], len(days)) == (date(2026, 11, 4), date(2026, 12, 12), 39)


async def test_ensure_creates_the_missing_days_once(drop_far_partitions):
    async with TestSessionLocal() as session:
        created = await ensure_partitions(session, FAR_DAY)
        await session.commit()
        again = await ensure_partitions(session, FAR_DAY)
        await session.commit()
    assert (len(created), created[0], created[-1]) == (39, "events_20270515", "events_20270622")
    assert again == []


async def test_a_new_partition_gets_the_parent_indexes(drop_far_partitions):
    async with TestSessionLocal() as session:
        await ensure_partitions(session, FAR_DAY)
        await session.commit()
        rows = await session.execute(text("SELECT indexdef FROM pg_indexes WHERE tablename = 'events_20270615' ORDER BY indexname"))
        definitions = list(rows.scalars())
    assert len(definitions) == 5
    assert any("UNIQUE INDEX" in d and "(project_id, event_date, id)" in d for d in definitions)
    assert any("(project_id, name, ts)" in d for d in definitions)
    assert any("USING brin (received_at)" in d for d in definitions)
    # Phase 3: a person's timeline (by install, by user; the second is partial).
    assert any("(project_id, anonymous_id, ts)" in d for d in definitions)
    assert any("(project_id, user_id, ts) WHERE (user_id IS NOT NULL)" in d for d in definitions)


async def test_two_processes_at_once_do_not_collide(drop_far_partitions):
    """Without the advisory lock, the second CREATE TABLE of the same name fails."""

    async def one_process():
        async with TestSessionLocal() as session:
            created = await ensure_partitions(session, FAR_DAY)
            await session.commit()
            return created

    first, second = await asyncio.gather(one_process(), one_process())
    assert sorted([len(first), len(second)]) == [0, 39]


async def test_a_query_for_one_day_reads_only_that_partition():
    """PARTITION PRUNING: the plan names one child table out of 39."""
    async with TestSessionLocal() as session:
        rows = await session.execute(
            text("EXPLAIN SELECT count(*) FROM events WHERE event_date = DATE '2026-12-05' AND name = 'app_opened'")
        )
        plan = "\n".join(rows.scalars())
    assert "events_20261205" in plan
    assert "events_20261204" not in plan


def test_the_days_an_event_received_in_a_window_can_have():
    """Phase 8: 31 days back + 1 spare, 24 h ahead + 1 spare, in UTC days."""
    after = datetime(2026, 12, 5, 0, 0, 30, tzinfo=UTC)
    assert event_days_received_between(after, after + timedelta(minutes=10)) == (date(2026, 11, 3), date(2026, 12, 7))
    # 04:00 in Karachi on the 6th is 23:00 UTC on the 5th: UTC days, like event_date.
    karachi = timezone(timedelta(hours=5))
    late = datetime(2026, 12, 6, 4, 0, tzinfo=karachi)
    assert event_days_received_between(late, late) == (date(2026, 11, 3), date(2026, 12, 7))


def test_alembic_can_tell_the_partitions_apart():
    assert is_events_partition("events_20261205")
    assert not is_events_partition("events")
    assert not is_events_partition("event_contexts")
    assert not is_events_partition("events_20261205_pkey")
    assert not is_events_partition(None)
