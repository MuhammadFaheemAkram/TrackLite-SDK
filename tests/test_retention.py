"""
POST /projects/{id}/insights/retention (app/services/retention_service.py).

Retention reads only people and the rollups, so most tests write those
rows directly (fast and exact); one test goes all the way from POST /v1/batch.
The frozen "today" is 2026-12-05.
"""

import random
import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import text

from tests.batches import make_event
from tests.conftest import API, TestSessionLocal, create_project, make_client
from tests.test_derive import minutes, send
from tests.test_rollups import at, process


async def retention(client, project: dict, **body) -> dict:
    response = await client.post(f"{API}/projects/{project['id']}/insights/retention", json=body)
    assert response.status_code == 200, response.text
    return response.json()


def table(body: dict) -> list[tuple]:
    """[(cohort start, size, [people per period])]"""
    return [(c["start"], c["size"], [cell["people"] for cell in c["periods"]]) for c in body["cohorts"]]


class Rows:
    """People and rollup rows written straight into the tables, as the worker would."""

    def __init__(self, project_id: uuid.UUID):
        self.project_id = project_id
        self.people: list[dict] = []
        self.active: set[tuple[date, int]] = set()
        self.did: set[tuple[str, date, int]] = set()

    def person(self, person_id: int, first_day: date, merged_into: int | None = None, hour: int = 12) -> None:
        seen = datetime(first_day.year, first_day.month, first_day.day, hour, tzinfo=UTC)
        self.people.append({"id": person_id, "first": seen, "merged": merged_into})
        self.active_on(person_id, first_day)

    def active_on(self, person_id: int, day: date, event: str = "app_opened") -> None:
        self.active.add((day, person_id))
        self.did.add((event, day, person_id))

    async def save(self) -> None:
        async with TestSessionLocal() as session:
            for row in self.people:  # merged ones after the people they point at
                await session.execute(
                    text(
                        "INSERT INTO people (id, project_id, first_seen_at, last_seen_at, merged_into_id) "
                        "OVERRIDING SYSTEM VALUE VALUES (:id, :p, :first, :first, :merged)"
                    ),
                    {"id": row["id"], "p": self.project_id, "first": row["first"], "merged": row["merged"]},
                )
            if self.active:
                await session.execute(
                    text("INSERT INTO rollup_daily_people (project_id, day, person_id, events) VALUES (:p, :day, :person, 1)"),
                    [{"p": self.project_id, "day": day, "person": person} for day, person in self.active],
                )
                await session.execute(
                    text("INSERT INTO rollup_daily_event_people (project_id, name, day, person_id) VALUES (:p, :name, :day, :person)"),
                    [{"p": self.project_id, "name": name, "day": day, "person": person} for name, day, person in self.did],
                )
            await session.commit()


async def project_with_rows(client) -> tuple[dict, Rows]:
    project, _ = await create_project(client)
    return project, Rows(uuid.UUID(project["id"]))


def d(day: int) -> date:
    return date(2026, 12, day)


# --- by hand -----------------------------------------------------------------------


async def test_daily_cohorts_by_hand(user_client):
    project, rows = await project_with_rows(user_client)
    rows.person(1, d(1)); rows.active_on(1, d(2)); rows.active_on(1, d(4))
    rows.person(2, d(1)); rows.active_on(2, d(2))
    rows.person(3, d(1))
    rows.person(4, d(3)); rows.active_on(4, d(5))
    await rows.save()

    body = await retention(user_client, project, unit="day", periods=3, **{"from": "2026-12-01", "to": "2026-12-04"})
    assert body["timeZone"] == "UTC"
    assert table(body) == [
        ("2026-12-01", 3, [3, 2, 0, 1]),
        ("2026-12-03", 1, [1, 0, 1]),  # day 3 (Dec 6) hasn't started
    ]
    first = body["cohorts"][0]["periods"]
    assert [c["rate"] for c in first] == [1.0, 0.6667, 0.0, 0.3333]
    assert [c["complete"] for c in first] == [True, True, True, True]
    assert [c["complete"] for c in body["cohorts"][1]["periods"]] == [True, True, False]  # Dec 5 is today


async def test_weeks_are_counted_from_each_persons_own_start(user_client):
    """Both start in the week of Monday Nov 23; Sunday's person is back 1 day later: still their week 0."""
    project, rows = await project_with_rows(user_client)
    rows.person(1, date(2026, 11, 23)); rows.active_on(1, date(2026, 11, 30))  # 7 days later: week 1
    rows.person(2, date(2026, 11, 29)); rows.active_on(2, date(2026, 11, 30))  # 1 day later: week 0
    await rows.save()
    body = await retention(user_client, project, unit="week", periods=2, **{"from": "2026-11-23", "to": "2026-11-29"})
    # Week 2 (from Dec 7) hasn't started. Not even week 0 is complete: the
    # Sunday starter's first week runs Nov 29 - Dec 5, and Dec 5 is today.
    assert table(body) == [("2026-11-23", 2, [2, 1])]
    assert [c["complete"] for c in body["cohorts"][0]["periods"]] == [False, False]


async def test_merged_people_are_one_person(user_client):
    project, rows = await project_with_rows(user_client)
    rows.person(1, d(1))
    rows.person(2, d(1), merged_into=1)  # the same person on a second device, merged later
    rows.active_on(2, d(2))  # came back on the second device
    await rows.save()
    body = await retention(user_client, project, periods=1, **{"from": "2026-12-01", "to": "2026-12-01"})
    assert table(body) == [("2026-12-01", 1, [1, 1])]


async def test_a_start_event_and_a_return_event(user_client):
    """Cohort = first purchase; coming back = purchasing again."""
    project, rows = await project_with_rows(user_client)
    rows.person(1, d(1)); rows.active_on(1, d(2), "purchase"); rows.active_on(1, d(3), "purchase")
    rows.person(2, d(1)); rows.active_on(2, d(2), "purchase"); rows.active_on(2, d(3))  # opened, didn't buy
    rows.person(3, d(1)); rows.active_on(3, d(1), "purchase")  # bought before the range
    await rows.save()
    body = await retention(
        user_client, project, periods=1, startEvent="purchase", returnEvent="purchase", **{"from": "2026-12-02", "to": "2026-12-04"}
    )
    assert table(body) == [("2026-12-02", 2, [2, 1])]


async def test_from_events_to_retention(user_client, frozen_clock):
    """The whole way: batches, the people job, the rollups, then retention (in Karachi time)."""
    project, key = await create_project(user_client, time_zone="Asia/Karachi")
    await send(frozen_clock, key, [make_event(at=at("2026-12-03 10:00"), anonymous_id="a"), make_event(at=at("2026-12-03 20:00"), anonymous_id="b")], at=minutes(0))
    await send(frozen_clock, key, [make_event(at=at("2026-12-04 10:00"), anonymous_id="a"), make_event(at=at("2026-12-04 09:00"), anonymous_id="b")], at=minutes(1))
    await process(minutes(1))
    body = await retention(user_client, project, periods=1, **{"from": "2026-12-03", "to": "2026-12-04"})
    # b's first event, 20:00 UTC, is Dec 4 in Karachi: b is in the Dec 4 cohort and never came back.
    assert table(body) == [("2026-12-03", 1, [1, 1]), ("2026-12-04", 1, [1, 0])]
    assert body["rolledUpTo"] is not None


async def test_an_empty_project_has_no_cohorts(user_client):
    project, _ = await create_project(user_client)
    body = await retention(user_client, project)
    assert (body["cohorts"], body["unit"]) == ([], "day")


@pytest.mark.parametrize(
    ("body", "code"),
    [
        ({"periods": 0}, "VALIDATION_ERROR"),
        ({"periods": 31}, "VALIDATION_ERROR"),
        ({"unit": "month"}, "VALIDATION_ERROR"),
        ({"from": "2026-12-05", "to": "2026-12-01"}, "INVALID_RANGE"),
        ({"from": "2025-01-01", "to": "2026-12-05"}, "INVALID_RANGE"),
    ],
)
async def test_bad_retention_queries_are_422(body, code, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.post(f"{API}/projects/{project['id']}/insights/retention", json=body)
    assert (response.status_code, response.json()["code"]) == (422, code), response.text


async def test_retention_is_for_members_only(user_client, other_client):
    project, _ = await create_project(user_client)
    path = f"{API}/projects/{project['id']}/insights/retention"
    assert (await other_client.post(path, json={})).status_code == 404
    async with make_client() as anonymous:
        assert (await anonymous.post(path, json={})).status_code == 401


# --- random: the SQL against counting in Python --------------------------------------


@pytest.mark.parametrize(("seed", "unit"), [(seed, unit) for seed in range(4) for unit in ("day", "week")])
async def test_retention_matches_counting_in_python(seed, unit, user_client):
    rng = random.Random(seed)
    project, rows = await project_with_rows(user_client)
    first_days = {}
    for person in range(1, 61):
        first = date(2026, 10, 1) + timedelta(days=rng.randint(0, 60))
        first_days[person] = first
        merged = None
        if person > 40 and rng.random() < 0.5:
            merged = rng.randint(1, 40)  # merged into a survivor: its days count for the survivor
        rows.person(person, first, merged_into=merged)
        for _ in range(rng.randint(0, 12)):
            rows.active_on(person, first + timedelta(days=rng.randint(0, 70)))
    await rows.save()

    period_days = 7 if unit == "week" else 1
    periods = 5
    body = await retention(user_client, project, unit=unit, periods=periods, **{"from": "2026-10-10", "to": "2026-11-20"})

    survivors = {row["id"]: row["merged"] or row["id"] for row in rows.people}
    today = date(2026, 12, 5)
    expected = {}
    for person, first in first_days.items():
        if survivors[person] != person or not date(2026, 10, 10) <= first <= date(2026, 11, 20):
            continue  # merged-away people aren't cohort members; their days count for the survivor
        cohort = first - timedelta(days=first.weekday()) if unit == "week" else first
        size, back = expected.setdefault(cohort, [0, [set() for _ in range(periods + 1)]])
        expected[cohort][0] += 1
        for day, who in rows.active:
            if survivors[who] == person and first <= day < first + timedelta(days=period_days * (periods + 1)):
                back[(day - first).days // period_days].add(person)
    wanted = []
    for cohort in sorted(expected):
        size, back = expected[cohort]
        started = [n for n in range(periods + 1) if cohort + timedelta(days=n * period_days) <= today]
        wanted.append((cohort.isoformat(), size, [len(back[n]) for n in started]))
    assert table(body) == wanted
