"""
GET /projects/{id}/insights/... (app/services/insights_service.py): events
go in through POST /v1/batch, the two worker jobs run, then the API answers.

The frozen "now" is 2026-12-05 12:00:30 UTC (17:00 in Karachi).
"""

import random
import uuid
from datetime import date, timedelta

import pytest
from sqlalchemy import text

from app.services.live_uniques import hll_key
from tests.batches import make_event
from app.core.redis_client import get_redis
from tests.conftest import API, TestSessionLocal, add_member, create_project, make_client
from tests.test_derive import LAG, derive, minutes, send
from tests.test_rollups import at, process, roll_up


def url(project: dict, path: str) -> str:
    return f"{API}/projects/{project['id']}/insights/{path}"


async def get(client, project: dict, path: str, **params) -> dict:
    response = await client.get(url(project, path), params=params)
    assert response.status_code == 200, response.text
    return response.json()


# --- events over time ------------------------------------------------------------------


async def test_days_are_zero_filled_and_cut_at_local_midnight(user_client, frozen_clock):
    project, key = await create_project(user_client, time_zone="Asia/Karachi")
    events = [make_event(at=at("2026-12-03 18:30")), make_event(at=at("2026-12-03 19:30")), make_event(at=minutes(0))]
    await send(frozen_clock, key, events, at=minutes(1))
    await process(minutes(1))

    body = await get(user_client, project, "events", **{"from": "2026-12-02", "to": "2026-12-05"})
    assert body["timeZone"] == "Asia/Karachi"
    assert [(b["label"], b["start"], b["events"], b["people"]) for b in body["buckets"]] == [
        ("2026-12-02", "2026-12-01T19:00:00.000Z", 0, 0),
        ("2026-12-03", "2026-12-02T19:00:00.000Z", 1, 1),  # 18:30 UTC = 23:30 local
        ("2026-12-04", "2026-12-03T19:00:00.000Z", 1, 1),  # 19:30 UTC = 00:30 the next day
        ("2026-12-05", "2026-12-04T19:00:00.000Z", 1, 1),
    ]
    assert (body["totalEvents"], body["totalPeople"], body["event"], body["segments"]) == (3, 1, None, None)
    assert body["rolledUpTo"] is not None


async def test_the_default_range_is_the_last_30_days(user_client, frozen_clock):
    project, _ = await create_project(user_client)
    body = await get(user_client, project, "events")
    assert len(body["buckets"]) == 30
    assert (body["buckets"][0]["label"], body["buckets"][-1]["label"]) == ("2026-11-06", "2026-12-05")
    assert body["rolledUpTo"] is None  # the worker never ran


async def test_hours_have_events_but_no_people(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(5)), make_event(at=minutes(65), anonymous_id="other")], at=minutes(66))
    await process(minutes(66))

    body = await get(user_client, project, "events", interval="hour", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert len(body["buckets"]) == 24
    by_label = {b["label"]: b for b in body["buckets"]}
    assert (by_label["2026-12-05T10:00"]["events"], by_label["2026-12-05T11:00"]["events"]) == (1, 1)
    assert by_label["2026-12-05T10:00"]["start"] == "2026-12-05T10:00:00.000Z"
    assert {b["people"] for b in body["buckets"]} == {None}
    assert (body["totalEvents"], body["totalPeople"]) == (2, 2)


async def test_one_event_name_only(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = [make_event("purchase", at=minutes(0)), make_event("purchase", at=minutes(1)), make_event(at=minutes(2))]
    await send(frozen_clock, key, events, at=minutes(3))
    await process(minutes(3))
    body = await get(user_client, project, "events", event="purchase", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert (body["event"], body["totalEvents"], body["buckets"][0]["people"]) == ("purchase", 2, 1)
    nothing = await get(user_client, project, "events", event="refund", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert (nothing["totalEvents"], nothing["totalPeople"]) == (0, 0)


async def test_weekly_people_are_counted_not_summed(user_client, frozen_clock):
    """The same person on Monday and Tuesday: 2 daily people, 1 weekly person."""
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=at("2026-11-30 09:00")), make_event(at=at("2026-12-01 09:00"))], at=minutes(0))
    await process(minutes(0))

    days = await get(user_client, project, "events", **{"from": "2026-11-30", "to": "2026-12-06"})
    assert sum(b["people"] for b in days["buckets"]) == 2
    weeks = await get(user_client, project, "events", interval="week", **{"from": "2026-11-26", "to": "2026-12-06"})
    # Thursday the 26th belongs to the week of Monday the 23rd (a partial first week).
    assert [(b["label"], b["events"], b["people"]) for b in weeks["buckets"]] == [("2026-11-23", 0, 0), ("2026-11-30", 2, 1)]
    assert weeks["totalPeople"] == 1


async def test_months_start_on_the_first(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=at("2026-11-20 09:00")), make_event(at=minutes(0))], at=minutes(1))
    await process(minutes(1))
    body = await get(user_client, project, "events", interval="month", **{"from": "2026-11-15", "to": "2026-12-05"})
    assert [(b["label"], b["events"]) for b in body["buckets"]] == [("2026-11-01", 1), ("2026-12-01", 1)]


async def test_a_merged_person_counts_once(user_client, frozen_clock):
    """Sara on her phone, then on a new phone anonymously, then logs in there: one person that day."""
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0), userId="sara")], at=minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(20), anonymous_id="new-phone")], at=minutes(21))
    await process(minutes(21))
    before = await get(user_client, project, "events", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert before["totalPeople"] == 2

    await send(frozen_clock, key, [make_event(at=minutes(30), anonymous_id="new-phone", userId="sara")], at=minutes(31))
    await process(minutes(31))
    after = await get(user_client, project, "events", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert (after["totalEvents"], after["totalPeople"], after["buckets"][0]["people"]) == (3, 1, 1)
    active = await get(user_client, project, "active-users", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert active["days"][0]["dau"] == 1


# --- breakdown -------------------------------------------------------------------------


async def test_breakdown_by_a_property_keeps_the_top_10(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = []
    for plan in range(12):  # plan-00 once ... plan-11 twelve times: 78 events
        events += [make_event("purchase", at=minutes(plan), properties={"plan": f"plan-{plan:02d}"}) for _ in range(plan + 1)]
    events += [make_event("purchase", at=minutes(20)), make_event("purchase", at=minutes(20), properties={"plan": None})]
    await send(frozen_clock, key, events, at=minutes(25))
    await process(minutes(25))

    body = await get(user_client, project, "events", event="purchase", breakdown="properties.plan", **{"from": "2026-12-05", "to": "2026-12-05"})
    segments = [(s["value"], s["total"]) for s in body["segments"]]
    assert segments[:3] == [("plan-11", 12), ("plan-10", 11), ("plan-09", 10)]
    assert segments[-1] == ("$other", 1 + 2 + 2)  # plan-00 (1) + plan-01 (2) + "$none" (2): outside the top 10
    assert len(segments) == 11
    assert sum(total for _, total in segments) == body["totalEvents"] == len(events)


async def test_breakdown_by_app_version_with_hours(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event("purchase", at=minutes(0)), make_event("purchase", at=minutes(70))], at=minutes(71))
    await process(minutes(71))
    body = await get(
        user_client, project, "events", event="purchase", interval="hour", breakdown="appVersion",
        **{"from": "2026-12-05", "to": "2026-12-05"},
    )
    [segment] = body["segments"]
    assert (segment["value"], segment["total"], len(segment["events"])) == ("2.3.0", 2, 24)
    assert (segment["events"][10], segment["events"][11]) == (1, 1)


async def test_breakdown_counts_only_what_the_chart_counts(user_client, frozen_clock):
    """Events not rolled up yet are left out of the segments too, so they add up to the total."""
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event("purchase", at=minutes(0), properties={"plan": "pro"})], at=minutes(1))
    await process(minutes(1))
    await send(frozen_clock, key, [make_event("purchase", at=minutes(5), properties={"plan": "pro"})], at=minutes(6))

    body = await get(user_client, project, "events", event="purchase", breakdown="properties.plan", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert body["totalEvents"] == 1
    assert [(s["value"], s["total"]) for s in body["segments"]] == [("pro", 1)]


async def test_breakdown_before_any_rollup_is_empty(user_client, frozen_clock):
    project, _ = await create_project(user_client)
    body = await get(user_client, project, "events", event="purchase", breakdown="os")
    assert body["segments"] == []


async def test_a_property_key_is_never_sql(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event("purchase", at=minutes(0), properties={"a'b": "x"})], at=minutes(1))
    await process(minutes(1))
    body = await get(user_client, project, "events", event="purchase", breakdown="properties.a'b", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert [(s["value"], s["total"]) for s in body["segments"]] == [("x", 1)]


# --- validation and access -------------------------------------------------------------


@pytest.mark.parametrize(
    ("params", "code"),
    [
        ({"from": "2026-12-05", "to": "2026-12-01"}, "INVALID_RANGE"),
        ({"from": "2025-01-01", "to": "2026-12-05"}, "INVALID_RANGE"),  # more than 400 days
        ({"interval": "hour", "from": "2026-10-01", "to": "2026-12-05"}, "INVALID_RANGE"),  # more than 31 days
        ({"breakdown": "os"}, "BUSINESS_RULE"),  # a breakdown needs ?event=
        ({"event": "purchase", "breakdown": "password"}, "VALIDATION_ERROR"),
        ({"interval": "minute"}, "VALIDATION_ERROR"),
        ({"from": "yesterday"}, "VALIDATION_ERROR"),
    ],
)
async def test_bad_queries_are_422(params, code, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.get(url(project, "events"), params=params)
    assert response.status_code == 422, response.text
    assert response.json()["code"] == code


async def test_active_users_range_limits(user_client):
    project, _ = await create_project(user_client)
    response = await user_client.get(url(project, "active-users"), params={"from": "2026-08-01", "to": "2026-12-05"})
    assert (response.status_code, response.json()["code"]) == (422, "INVALID_RANGE")
    approx = await user_client.get(url(project, "active-users"), params={"from": "2026-10-01", "mode": "approx"})
    assert (approx.status_code, approx.json()["code"]) == (422, "INVALID_RANGE")


@pytest.mark.parametrize("path", ["events", "active-users", "overview", "event-names"])
async def test_insights_are_for_project_members_only(path, user_client, other_client, third_client):
    project, _ = await create_project(user_client)
    assert (await other_client.get(url(project, path))).status_code == 404
    async with make_client() as anonymous:
        assert (await anonymous.get(url(project, path))).status_code == 401
    await add_member(user_client, project["id"], "ali@example.com", "VIEWER")
    assert (await third_client.get(url(project, path))).status_code == 200


# --- active users ----------------------------------------------------------------------


async def test_dau_wau_mau_by_hand(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = [
        make_event(at=at("2026-11-20 09:00"), anonymous_id="a"),
        make_event(at=at("2026-12-01 09:00"), anonymous_id="b"),
        make_event(at=at("2026-12-04 09:00"), anonymous_id="b"),
        make_event(at=at("2026-12-04 10:00"), anonymous_id="c"),
    ]
    await send(frozen_clock, key, events, at=minutes(0))
    await process(minutes(0))
    body = await get(user_client, project, "active-users", **{"from": "2026-12-03", "to": "2026-12-05"})
    assert body["mode"] == "exact"
    assert [(d["day"], d["dau"], d["wau"], d["mau"]) for d in body["days"]] == [
        ("2026-12-03", 0, 1, 2),  # b (Dec 1) this week; a (Nov 20) and b this month
        ("2026-12-04", 2, 2, 3),
        ("2026-12-05", 0, 2, 3),
    ]


@pytest.mark.parametrize("seed", range(4))
async def test_active_users_match_counting_the_obvious_way(seed, user_client, db):
    """The sweep (+1 / -1 changes) against COUNT(DISTINCT) over each day's window."""
    rng = random.Random(seed)
    project, _ = await create_project(user_client)
    project_id = uuid.UUID(project["id"])
    async with TestSessionLocal() as session:
        for person in range(1, 41):
            await session.execute(
                text("INSERT INTO people (id, project_id, first_seen_at, last_seen_at) OVERRIDING SYSTEM VALUE "
                     "VALUES (:id, :project_id, now(), now())"),
                {"id": person, "project_id": project_id},
            )
        rows = set()
        for _ in range(rng.randint(50, 300)):
            rows.add((date(2026, 10, 1) + timedelta(days=rng.randint(0, 65)), rng.randint(1, 40)))
        await session.execute(
            text("INSERT INTO rollup_daily_people (project_id, day, person_id, events) VALUES (:project_id, :day, :person, 1)"),
            [{"project_id": project_id, "day": day, "person": person} for day, person in rows],
        )
        # Some people merged into others: counted as the one they went into.
        for merged in rng.sample(range(1, 41), 5):
            target = rng.choice([p for p in range(1, 41) if p != merged])
            await session.execute(
                text("UPDATE people SET merged_into_id = :target WHERE id = :id AND NOT EXISTS "
                     "(SELECT 1 FROM people WHERE merged_into_id = :id) AND :target NOT IN "
                     "(SELECT id FROM people WHERE merged_into_id IS NOT NULL)"),
                {"target": target, "id": merged},
            )
        await session.commit()

    body = await get(user_client, project, "active-users", **{"from": "2026-10-20", "to": "2026-12-05"})
    resolved = dict((await db.execute(text("SELECT id, COALESCE(merged_into_id, id) FROM people"))).all())

    def window(day: date, days: int) -> int:
        return len({resolved[p] for d, p in rows if day - timedelta(days=days) < d <= day})

    expected = []
    day = date(2026, 10, 20)
    while day <= date(2026, 12, 5):
        expected.append((day.isoformat(), window(day, 1), window(day, 7), window(day, 30)))
        day += timedelta(days=1)
    assert [(d["day"], d["dau"], d["wau"], d["mau"]) for d in body["days"]] == expected


async def test_approximate_counts_are_close_and_live(user_client, frozen_clock):
    """
    200 installs today, 150 of them also yesterday. No worker run at all:
    the live counts come from ingest. HyperLogLog's error is ~0.8 %, so at
    these sizes the answer is exact or off by one or two.
    """
    project, key = await create_project(user_client)
    today = [make_event(at=minutes(0), anonymous_id=f"install-{n}") for n in range(200)]
    yesterday = [make_event(at=minutes(-24 * 60), anonymous_id=f"install-{n}") for n in range(150)]
    for chunk in range(0, 350, 100):
        await send(frozen_clock, key, (today + yesterday)[chunk : chunk + 100], at=minutes(1))

    body = await get(user_client, project, "active-users", mode="approx", **{"from": "2026-12-04", "to": "2026-12-05"})
    assert body["rolledUpTo"] is None
    [day_before, day] = body["days"]
    assert abs(day_before["dau"] - 150) <= 3
    assert abs(day["dau"] - 200) <= 3
    assert abs(day["wau"] - 200) <= 3  # a union: the 150 are not counted twice

    ttl = await get_redis().ttl(hll_key(uuid.UUID(project["id"]), date(2026, 12, 5)))
    assert 61 * 86400 < ttl <= 62 * 86400


async def test_live_counts_use_the_local_day_and_skip_duplicates(user_client, frozen_clock):
    project, key = await create_project(user_client, time_zone="Asia/Karachi")
    late_evening = make_event(at=at("2026-12-04 19:30"), userId="sara")  # Dec 5 in Karachi
    await send(frozen_clock, key, [late_evening], at=minutes(0))
    await send(frozen_clock, key, [late_evening], at=minutes(1))  # a retry: DUPLICATE
    redis = get_redis()
    project_id = uuid.UUID(project["id"])
    assert await redis.pfcount(hll_key(project_id, date(2026, 12, 5))) == 1
    assert await redis.exists(hll_key(project_id, date(2026, 12, 4))) == 0


async def test_live_counts_fail_open_at_ingest_and_503_when_asked(user_client, frozen_clock, redis_down):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))  # still 200
    response = await user_client.get(url(project, "active-users"), params={"mode": "approx"})
    assert (response.status_code, response.json()["code"]) == (503, "LIVE_COUNTS_UNAVAILABLE")
    exact = await user_client.get(url(project, "active-users"))
    assert exact.status_code == 200
    overview = await get(user_client, project, "overview")
    assert overview["peopleTodayLive"] is None


# --- overview and event names ----------------------------------------------------------


async def test_the_overview_compares_today_with_yesterday(user_client, frozen_clock):
    project, key = await create_project(user_client, time_zone="Asia/Karachi")
    events = (
        [make_event("purchase", at=minutes(n)) for n in range(3)]
        + [make_event("app_opened", at=minutes(5), anonymous_id="b")]
        + [make_event("app_opened", at=at("2026-12-04 10:00"))]
    )
    await send(frozen_clock, key, events, at=minutes(10))
    await process(minutes(10))

    body = await get(user_client, project, "overview")
    assert body["today"] == {"day": "2026-12-05", "events": 4, "people": 2}
    assert body["yesterday"] == {"day": "2026-12-04", "events": 1, "people": 1}
    assert body["topEventsToday"] == [{"name": "purchase", "events": 3}, {"name": "app_opened", "events": 1}]
    assert body["peopleTodayLive"] == 2


async def test_event_names_cover_the_last_30_days(user_client, frozen_clock):
    project, key = await create_project(user_client)
    events = [make_event("purchase", at=minutes(0)), make_event("purchase", at=minutes(1)), make_event("signed_up", at=at("2026-11-20 10:00"))]
    await send(frozen_clock, key, events, at=minutes(2))
    await process(minutes(2))
    body = await get(user_client, project, "event-names")
    assert body["items"] == [{"name": "purchase", "events": 2}, {"name": "signed_up", "events": 1}]


async def test_charts_wait_for_the_worker(user_client, frozen_clock):
    """Sent but not processed: not in the chart yet, and rolledUpTo says how far it is."""
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await process(minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(10))], at=minutes(11))
    body = await get(user_client, project, "events", **{"from": "2026-12-05", "to": "2026-12-05"})
    assert body["totalEvents"] == 1
    assert body["rolledUpTo"] == "2026-12-05T10:01:01.000Z"
    await derive(minutes(11) + LAG + timedelta(seconds=1))
    await roll_up()
    assert (await get(user_client, project, "events", **{"from": "2026-12-05", "to": "2026-12-05"}))["totalEvents"] == 2

