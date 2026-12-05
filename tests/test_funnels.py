"""
POST /projects/{id}/insights/funnel (app/services/funnel_service.py).

By hand first, then Hypothesis: random event streams, the SQL against the
plain Python rule (app/domain/funnels.py).
"""

import itertools
import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import HealthCheck, given, settings as hypothesis_settings, strategies as st
from sqlalchemy import text

from app.domain.funnels import FunnelEvent, steps_reached
from tests.batches import make_event
from tests.conftest import API, TestSessionLocal, create_project, make_client
from tests.test_derive import LAG, derive, minutes, send

STEPS = [{"event": "app_opened"}, {"event": "viewed_pricing"}, {"event": "purchase"}]
TODAY = {"from": "2026-12-05", "to": "2026-12-05"}


async def process(received_by: datetime) -> None:
    await derive(received_by + LAG + timedelta(seconds=1))


async def funnel(client, project: dict, **body) -> dict:
    response = await client.post(f"{API}/projects/{project['id']}/insights/funnel", json=body)
    assert response.status_code == 200, response.text
    return response.json()


def people(body: dict) -> list[int]:
    return [step["people"] for step in body["steps"]]


def event(name: str, at_minute: float, who: str = "install-1", **fields) -> dict:
    return make_event(name, at=minutes(at_minute), anonymous_id=who, **fields)


# --- the rule, by hand -------------------------------------------------------------


async def test_steps_in_order_within_the_window(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = [
        # a: all three
        event("app_opened", 0, "a"), event("viewed_pricing", 5, "a"), event("purchase", 9, "a"),
        # b: two
        event("app_opened", 0, "b"), event("viewed_pricing", 1, "b"),
        # c: entered only
        event("app_opened", 0, "c"),
        # d: never entered (no step 1)
        event("viewed_pricing", 0, "d"), event("purchase", 1, "d"),
        # e: purchase BEFORE pricing: only pricing counts
        event("app_opened", 0, "e"), event("purchase", 2, "e"), event("viewed_pricing", 3, "e"),
    ]
    await send(frozen_clock, key, events, at=minutes(10))
    await process(minutes(10))

    body = await funnel(user_client, project, steps=STEPS, **TODAY)
    assert people(body) == [4, 3, 1]
    assert [s["conversionFromPrevious"] for s in body["steps"]] == [1.0, 0.75, 0.3333]
    assert [s["conversionFromFirst"] for s in body["steps"]] == [1.0, 0.75, 0.25]
    assert body["steps"][0]["medianSecondsFromPrevious"] is None
    assert body["steps"][1]["medianSecondsFromPrevious"] == 180.0  # a: 300 s, b: 60 s, e: 180 s
    assert body["steps"][2]["medianSecondsFromPrevious"] == 240.0  # a: 4 minutes
    assert (body["timeZone"], body["from"], body["to"], body["windowMinutes"]) == ("UTC", "2026-12-05", "2026-12-05", 1440)
    assert body["processedUntil"] is not None
    assert body["segments"] is None


async def test_the_window_counts_from_step_1_and_includes_its_end(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = [
        event("app_opened", 0, "on-time"), event("viewed_pricing", 30, "on-time"), event("purchase", 60, "on-time"),
        event("app_opened", 0, "late"), event("viewed_pricing", 30, "late"), event("purchase", 61, "late"),
    ]
    await send(frozen_clock, key, events, at=minutes(62))
    await process(minutes(62))
    body = await funnel(user_client, project, steps=STEPS, windowMinutes=60, **TODAY)
    assert people(body) == [2, 2, 1]


async def test_the_best_attempt_counts(user_client, frozen_clock):
    """Yesterday's attempt stopped at pricing; today's bought. One person, 3 steps, today's times."""
    project, key = await create_project(user_client)
    events = [
        event("app_opened", -24 * 60), event("viewed_pricing", -24 * 60 + 2),
        event("app_opened", 0), event("viewed_pricing", 1), event("purchase", 11),
    ]
    await send(frozen_clock, key, events, at=minutes(12))
    await process(minutes(12))
    body = await funnel(user_client, project, steps=STEPS, windowMinutes=60, **{"from": "2026-12-04", "to": "2026-12-05"})
    assert people(body) == [1, 1, 1]
    assert [s["medianSecondsFromPrevious"] for s in body["steps"]] == [None, 60.0, 600.0]


async def test_a_later_start_can_reach_further(user_client, frozen_clock):
    """Window 10 minutes: the 09:00 start is too early for the 09:15 purchase, the 09:08 start isn't."""
    project, key = await create_project(user_client)
    events = [event("app_opened", 0), event("app_opened", 8), event("viewed_pricing", 9), event("purchase", 15)]
    await send(frozen_clock, key, events, at=minutes(16))
    await process(minutes(16))
    body = await funnel(user_client, project, steps=STEPS, windowMinutes=10, **TODAY)
    assert people(body) == [1, 1, 1]


async def test_the_same_moment_is_not_after(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [event("app_opened", 0), event("viewed_pricing", 0)], at=minutes(1))
    await process(minutes(1))
    body = await funnel(user_client, project, steps=STEPS[:2], **TODAY)
    assert people(body) == [1, 0]


async def test_a_repeated_step_needs_two_events(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [event("screen_view", 0, "once"), event("screen_view", 0, "twice"), event("screen_view", 3, "twice")], at=minutes(4))
    await process(minutes(4))
    body = await funnel(user_client, project, steps=[{"event": "screen_view"}, {"event": "screen_view"}], **TODAY)
    assert people(body) == [2, 1]


async def test_property_filters_match_exact_values_and_types(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = [
        event("app_opened", 0, "pro"), event("purchase", 1, "pro", properties={"plan": "pro", "seats": 3}),
        event("app_opened", 0, "free"), event("purchase", 1, "free", properties={"plan": "free", "seats": 3}),
        event("app_opened", 0, "text"), event("purchase", 1, "text", properties={"plan": "pro", "seats": "3"}),
    ]
    await send(frozen_clock, key, events, at=minutes(2))
    await process(minutes(2))
    steps = [{"event": "app_opened"}, {"event": "purchase", "where": {"plan": "pro"}}]
    assert people(await funnel(user_client, project, steps=steps, **TODAY)) == [3, 2]
    steps[1]["where"]["seats"] = 3
    assert people(await funnel(user_client, project, steps=steps, **TODAY)) == [3, 1]  # "3" is text, not 3


async def test_only_step_1_must_be_inside_the_range(user_client, frozen_clock):
    """Entered on the last day at 23:50, bought at 00:10 the next day: counted."""
    project, key = await create_project(user_client)
    events = [
        make_event("app_opened", at=datetime(2026, 12, 4, 23, 50, tzinfo=UTC)),
        make_event("viewed_pricing", at=datetime(2026, 12, 5, 0, 5, tzinfo=UTC)),
        make_event("purchase", at=datetime(2026, 12, 5, 0, 10, tzinfo=UTC)),
        make_event("app_opened", at=datetime(2026, 12, 5, 0, 1, tzinfo=UTC), anonymous_id="enters-too-late"),
    ]
    await send(frozen_clock, key, events, at=minutes(0))
    await process(minutes(0))
    body = await funnel(user_client, project, steps=STEPS, **{"from": "2026-12-04", "to": "2026-12-04"})
    assert people(body) == [1, 1, 1]


async def test_a_person_across_devices_is_one_person(user_client, frozen_clock):
    """Anonymous on the phone (opened, pricing), then logged in on the tablet (purchase): one person."""
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [event("app_opened", 0, "tablet", userId="sara")], at=minutes(1))
    await send(frozen_clock, key, [event("app_opened", 10, "phone"), event("viewed_pricing", 11, "phone")], at=minutes(12))
    await process(minutes(12))
    assert people(await funnel(user_client, project, steps=STEPS, **TODAY)) == [2, 1, 0]  # not merged yet

    await send(frozen_clock, key, [event("purchase", 20, "phone", userId="sara")], at=minutes(21))
    await process(minutes(21))
    assert people(await funnel(user_client, project, steps=STEPS, **TODAY)) == [1, 1, 1]
    async with TestSessionLocal() as session:  # it really was a merge: the phone's person went into Sara's
        merged = await session.scalar(text("SELECT count(*) FROM people WHERE merged_into_id IS NOT NULL"))
    assert merged == 1


async def test_events_the_worker_has_not_seen_are_left_out(user_client, frozen_clock):
    project, key = await create_project(user_client)
    body = await funnel(user_client, project, steps=STEPS, **TODAY)
    assert (people(body), body["processedUntil"]) == ([0, 0, 0], None)

    await send(frozen_clock, key, [event("app_opened", 0)], at=minutes(1))
    await process(minutes(1))
    await send(frozen_clock, key, [event("app_opened", 5, "new")], at=minutes(6))
    assert people(await funnel(user_client, project, steps=STEPS, **TODAY))[0] == 1


# --- breakdown ---------------------------------------------------------------------


async def test_breakdown_by_a_property_of_step_1(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = []
    for n, source in enumerate(["ad", "ad", "ad", "search", "search", None]):
        props = {"source": source} if source else {}
        events.append(event("app_opened", 0, f"p{n}", properties=props))
        if n % 2 == 0:
            events.append(event("purchase", 5, f"p{n}"))
    await send(frozen_clock, key, events, at=minutes(6))
    await process(minutes(6))

    body = await funnel(user_client, project, steps=[STEPS[0], STEPS[2]], breakdown="properties.source", **TODAY)
    assert [(s["value"], s["people"]) for s in body["segments"]] == [("ad", [3, 2]), ("search", [2, 1]), ("$none", [1, 0])]
    assert [sum(s["people"][k] for s in body["segments"]) for k in range(2)] == people(body)


async def test_breakdown_by_app_version(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [event("app_opened", 0), event("viewed_pricing", 1)], at=minutes(2))
    await process(minutes(2))
    body = await funnel(user_client, project, steps=STEPS, breakdown="appVersion", **TODAY)
    assert body["segments"] == [{"value": "2.3.0", "people": [1, 1, 0]}]


# --- validation and access ---------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "code"),
    [
        ({"steps": [{"event": "a"}]}, "VALIDATION_ERROR"),
        ({"steps": [{"event": "a"}] * 7}, "VALIDATION_ERROR"),
        ({"steps": STEPS, "windowMinutes": 0}, "VALIDATION_ERROR"),
        ({"steps": STEPS, "windowMinutes": 30 * 24 * 60 + 1}, "VALIDATION_ERROR"),
        ({"steps": [{"event": "a", "where": {"a": 1, "b": 2, "c": 3, "d": 4}}, {"event": "b"}]}, "VALIDATION_ERROR"),
        ({"steps": [{"event": "a", "where": {"a": {"nested": 1}}}, {"event": "b"}]}, "VALIDATION_ERROR"),
        ({"steps": STEPS, "breakdown": "password"}, "VALIDATION_ERROR"),
        ({"steps": STEPS, "from": "2026-10-01", "to": "2026-12-05"}, "INVALID_RANGE"),
        ({"steps": STEPS, "from": "2026-12-05", "to": "2026-12-01"}, "INVALID_RANGE"),
    ],
)
async def test_bad_funnels_are_422(body, code, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.post(f"{API}/projects/{project['id']}/insights/funnel", json=body)
    assert (response.status_code, response.json()["code"]) == (422, code), response.text


async def test_funnels_are_for_members_only(user_client, other_client):
    project, _ = await create_project(user_client)
    path = f"{API}/projects/{project['id']}/insights/funnel"
    assert (await other_client.post(path, json={"steps": STEPS})).status_code == 404
    async with make_client() as anonymous:
        assert (await anonymous.post(path, json={"steps": STEPS})).status_code == 401


# --- Hypothesis: the SQL agrees with the plain Python rule -----------------------------

DAY_START = datetime(2026, 12, 1, tzinfo=UTC)
# (person 0-2, step 0-3 where 0 is an unrelated event, minute 0 .. 2 days).
# Times and windows on a 2-hour grid (25 moments in 2 days): then events at the SAME moment and
# a step EXACTLY at the window's end come up often (the edges where SQL goes
# wrong); random minutes would almost never hit them.
GRID = 120
EVENT = st.tuples(st.integers(0, 2), st.integers(0, 3), st.integers(0, 2 * 24 * 60 // GRID).map(lambda n: n * GRID))
# Each example's events arrive a minute after the last one's: the people job's
# watermark only moves forward, so a second example "received" at the same
# moment would never be processed.
ARRIVALS = itertools.count()


@given(rows=st.lists(EVENT, min_size=20, max_size=60), window=st.integers(1, 24 * 60 // GRID).map(lambda n: n * GRID))
@hypothesis_settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
async def test_the_sql_matches_the_plain_rule(rows, window, user_client):
    """Random events for 3 people over 2 days (many at the same minute), entering on Dec 1 only."""
    project, _ = await create_project(user_client)
    project_id = uuid.UUID(project["id"])
    names = ["noise", "app_opened", "viewed_pricing", "purchase"]
    received = datetime(2026, 12, 5, 9, 0, tzinfo=UTC) + timedelta(minutes=next(ARRIVALS))
    async with TestSessionLocal() as session:
        if rows:
            await session.execute(
                text(
                    "INSERT INTO events (project_id, event_date, id, name, ts, client_ts, received_at, anonymous_id) "
                    "VALUES (:project_id, :event_date, :id, :name, :ts, :ts, :received_at, :anonymous_id)"
                ),
                [
                    {
                        "project_id": project_id,
                        "event_date": (DAY_START + timedelta(minutes=minute)).date(),
                        "id": uuid.uuid4(),
                        "name": names[step],
                        "ts": DAY_START + timedelta(minutes=minute),
                        "received_at": received,
                        "anonymous_id": f"person-{person}",
                    }
                    for person, step, minute in rows
                ],
            )
            await session.commit()
    await process(received)

    body = await funnel(user_client, project, steps=STEPS, windowMinutes=window, **{"from": "2026-12-01", "to": "2026-12-01"})

    by_person = defaultdict(list)
    for person, step, minute in rows:
        if step:
            by_person[person].append(FunnelEvent(DAY_START + timedelta(minutes=minute), step))
    reached = [
        steps_reached(events, 3, timedelta(minutes=window), DAY_START, DAY_START + timedelta(days=1))
        for events in by_person.values()
    ]
    assert people(body) == [sum(1 for r in reached if r >= k) for k in (1, 2, 3)]
