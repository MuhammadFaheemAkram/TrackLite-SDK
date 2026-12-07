"""
The tracking plan and the PII rules (Phase 6): app/domain/tracking_plan.py,
app/domain/pii.py, their use in ingestion, and their API.
"""

import uuid

import pytest
from sqlalchemy import select

from app.core.redis_client import get_redis
from app.domain.pii import DEFAULT_PII_RULES, PiiAction, PiiRule, PiiScrubber
from app.domain.tracking_plan import PlannedEvent, PlannedProperty, PropertyType, TrackingPlan, ViolationKind, matches_type
from app.models import Event, TrackingPlanMode
from app.services.plan_violations import flush_violations
from tests.batches import FROZEN_NOW, make_batch, make_event
from tests.conftest import API, SDK, TestSessionLocal, add_member, create_project, make_client, sdk_client

PLAN = {
    "mode": "FLAG",
    "events": [
        {"name": "app_opened"},
        {
            "name": "purchase",
            "description": "A completed purchase",
            "properties": {"plan": {"type": "string", "required": True}, "amount": {"type": "number"}, "trial": {"type": "boolean"}},
        },
    ],
}


async def post_batch(key: str, events: list[dict]) -> dict:
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch(events))
    assert response.status_code == 200, response.text
    return response.json()


async def stored_properties(project: dict) -> dict[str, dict]:
    """event name -> its stored properties (one event per name in these tests)."""
    async with TestSessionLocal() as session:
        rows = await session.execute(select(Event.name, Event.properties).where(Event.project_id == uuid.UUID(project["id"])))
        return {name: properties for name, properties in rows}


async def violations(client, project: dict, **params) -> list[tuple]:
    async with TestSessionLocal() as session:
        await flush_violations(get_redis(), session, FROZEN_NOW)
    response = await client.get(f"{API}/projects/{project['id']}/tracking-plan/violations", params=params)
    assert response.status_code == 200, response.text
    # sorted: with equal counts the API orders by name in the database's collation (purchase before Purchase)
    return sorted((v["eventName"], v["kind"], v["property"], v["count"], v["blocked"]) for v in response.json()["violations"])


async def put_plan(client, project: dict, plan: dict) -> dict:
    response = await client.put(f"{API}/projects/{project['id']}/tracking-plan", json=plan)
    assert response.status_code == 200, response.text
    return response.json()


# --- the rules, in plain Python ------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "kind", "expected"),
    [
        ("pro", PropertyType.STRING, True),
        (12, PropertyType.STRING, False),
        (12, PropertyType.NUMBER, True),
        (12.5, PropertyType.NUMBER, True),
        ("12.5", PropertyType.NUMBER, True),  # the SDKs send text
        ("-1e3", PropertyType.NUMBER, True),
        (" 12", PropertyType.NUMBER, False),
        ("0x10", PropertyType.NUMBER, False),
        ("NaN", PropertyType.NUMBER, False),
        (True, PropertyType.NUMBER, False),  # bool is an int in Python, not a number here
        (True, PropertyType.BOOLEAN, True),
        ("false", PropertyType.BOOLEAN, True),
        ("yes", PropertyType.BOOLEAN, False),
        (0, PropertyType.BOOLEAN, False),
    ],
)
def test_property_types(value, kind, expected):
    assert matches_type(value, kind) is expected


def plan(mode: TrackingPlanMode) -> TrackingPlan:
    purchase = PlannedEvent("purchase", {"plan": PlannedProperty(PropertyType.STRING, required=True), "amount": PlannedProperty(PropertyType.NUMBER)})
    return TrackingPlan(mode, {"purchase": purchase})


def test_flag_mode_counts_and_keeps_everything():
    check = plan(TrackingPlanMode.FLAG).check("purchase", {"amount": "lots", "coupon": "X1"})
    assert {(v.kind, v.property) for v in check.violations} == {
        (ViolationKind.WRONG_TYPE, "amount"),
        (ViolationKind.UNPLANNED_PROPERTY, "coupon"),
        (ViolationKind.MISSING_PROPERTY, "plan"),
    }
    assert (check.blocked, check.properties) == (False, {"amount": "lots", "coupon": "X1"})


def test_block_mode_removes_unplanned_properties_and_rejects_the_rest():
    blocking = plan(TrackingPlanMode.BLOCK)
    kept = blocking.check("purchase", {"plan": "pro", "coupon": "X1"})
    assert (kept.blocked, kept.properties, [v.kind for v in kept.violations]) == (False, {"plan": "pro"}, [ViolationKind.UNPLANNED_PROPERTY])
    assert blocking.check("purchase", {"plan": None}).blocked  # null = not sent: a required one is missing
    assert blocking.check("refund", {}).blocked
    assert blocking.check("purchase", {"plan": "pro", "amount": None}).violations == ()  # optional and null: fine


def test_off_checks_nothing():
    assert plan(TrackingPlanMode.OFF).check("anything", {"x": 1}).violations == ()


def test_pii_rules_first_match_wins_and_hash_is_keyed():
    rules = (PiiRule("user_email_verified", PiiAction.HASH), *DEFAULT_PII_RULES)
    scrubber = PiiScrubber(rules, b"k" * 32)
    other = PiiScrubber(rules, b"o" * 32)
    result, changed = scrubber.scrub({"Email": " Sara@Example.com", "password": "x", "plan": "pro", "phone": 3005551234})
    assert changed == 3 and set(result) == {"Email", "plan", "phone"}
    assert result["Email"] == scrubber.hash_value("sara@example.com")  # trimmed, lower case
    assert result["Email"].startswith("h:") and len(result["Email"]) == 34
    assert result["Email"] != other.hash_value("sara@example.com")  # another project's key, another hash
    assert scrubber.action_for("user_email_verified") is PiiAction.HASH
    untouched = {"plan": "pro"}
    assert scrubber.scrub(untouched) == (untouched, 0)


# --- ingestion -------------------------------------------------------------------------


async def test_new_projects_hash_emails_and_drop_passwords(user_client, frozen_clock):
    project, key = await create_project(user_client)
    other, other_key = await create_project(user_client, name="Other app")
    event = {"properties": {"email": "sara@example.com", "user_password": "hunter2", "plan": "pro"}}
    await post_batch(key, [make_event("signed_up", **event), make_event("again", properties={"contact_email": "SARA@example.com "})])
    await post_batch(other_key, [make_event("signed_up", **event)])

    stored = await stored_properties(project)
    assert set(stored["signed_up"]) == {"email", "plan"}  # the password never reached the database
    assert stored["signed_up"]["email"].startswith("h:")
    assert stored["again"]["contact_email"] == stored["signed_up"]["email"]  # same person, same hash
    assert (await stored_properties(other))["signed_up"]["email"] != stored["signed_up"]["email"]  # per-project key


async def test_the_owner_changes_the_pii_rules(user_client, other_client, frozen_clock):
    project, key = await create_project(user_client)
    path = f"{API}/projects/{project['id']}/pii-rules"
    assert len((await user_client.get(path)).json()["rules"]) == 5

    rules = {"rules": [{"pattern": "plan", "action": "DROP"}]}
    assert (await user_client.put(path, json=rules)).json() == rules
    await post_batch(key, [make_event("signed_up", properties={"plan": "pro", "email": "a@b.c"})])
    assert (await stored_properties(project))["signed_up"] == {"email": "a@b.c"}  # the defaults are gone, as asked

    await add_member(user_client, project["id"], "omar@example.com")
    assert (await other_client.get(path)).status_code == 200
    assert (await other_client.put(path, json=rules)).status_code == 403


@pytest.mark.parametrize("pattern", ["*", "**", "Email", "e/mail", ""])
async def test_bad_pii_patterns_are_422(pattern, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.put(f"{API}/projects/{project['id']}/pii-rules", json={"rules": [{"pattern": pattern, "action": "DROP"}]})
    assert response.status_code == 422


async def test_a_new_project_has_an_empty_plan_that_is_off(user_client):
    project, _ = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}/tracking-plan")
    assert response.json() == {"mode": "OFF", "events": []}


async def test_put_replaces_the_whole_plan(user_client, other_client):
    project, _ = await create_project(user_client)
    body = await put_plan(user_client, project, PLAN)
    assert body["mode"] == "FLAG"
    assert [e["name"] for e in body["events"]] == ["app_opened", "purchase"]
    assert body["events"][1]["properties"]["amount"] == {"type": "number", "required": False}

    body = await put_plan(user_client, project, {"mode": "BLOCK", "events": [{"name": "purchase"}]})
    assert [e["name"] for e in body["events"]] == ["purchase"]

    await add_member(user_client, project["id"], "omar@example.com")
    assert (await other_client.put(f"{API}/projects/{project['id']}/tracking-plan", json=PLAN)).status_code == 403


@pytest.mark.parametrize(
    "plan",
    [
        {"mode": "FLAG", "events": [{"name": "a"}, {"name": "a"}]},
        {"mode": "FLAG", "events": [{"name": " bad"}]},
        {"mode": "LOUD", "events": []},
        {"mode": "FLAG", "events": [{"name": "a", "properties": {"x": {"type": "date"}}}]},
    ],
)
async def test_bad_plans_are_422(plan, user_client):
    project, _ = await create_project(user_client)
    response = await user_client.put(f"{API}/projects/{project['id']}/tracking-plan", json=plan)
    assert response.status_code == 422, response.text


async def test_flag_mode_stores_everything_and_counts_what_is_wrong(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await put_plan(user_client, project, PLAN)
    batch = [
        make_event("app_opened"),
        make_event("purchase", properties={"plan": "pro", "amount": "12.50", "trial": "false"}),  # all fine (text numbers)
        make_event("purchase", properties={"amount": "a lot", "coupon": "X1"}),
        make_event("Purchase"),
    ]
    body = await post_batch(key, batch)
    assert (body["accepted"], body["rejected"]) == (4, 0)
    await post_batch(key, batch)  # the SDK's retry: all DUPLICATE, nothing counted twice

    assert await violations(user_client, project) == [
        ("Purchase", "UNPLANNED_EVENT", "", 1, 0),
        ("purchase", "MISSING_PROPERTY", "plan", 1, 0),
        ("purchase", "UNPLANNED_PROPERTY", "coupon", 1, 0),
        ("purchase", "WRONG_TYPE", "amount", 1, 0),
    ]


async def test_block_mode_rejects_with_a_reason_and_strips_unplanned_properties(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await put_plan(user_client, project, {**PLAN, "mode": "BLOCK"})
    body = await post_batch(
        key,
        [
            make_event("purchase", properties={"plan": "pro", "coupon": "X1"}),
            # The unplanned coupon comes first; the REASON is the wrong amount.
            make_event("purchase", properties={"coupon": "X2", "plan": "pro", "amount": "a lot"}),
            make_event("Purchase"),
            make_event("app_opened"),
        ],
    )
    assert [(r["status"], r.get("code")) for r in body["results"]] == [
        ("ACCEPTED", None),
        ("REJECTED", "PLAN_VIOLATION"),
        ("REJECTED", "PLAN_VIOLATION"),
        ("ACCEPTED", None),
    ]
    assert body["results"][1]["message"] == "Property 'amount' has the wrong type for the tracking plan"
    assert body["results"][2]["message"] == "'Purchase' is not in the project's tracking plan"
    assert (await stored_properties(project))["purchase"] == {"plan": "pro"}  # the coupon was removed
    assert await violations(user_client, project) == [
        ("Purchase", "UNPLANNED_EVENT", "", 1, 1),
        ("purchase", "UNPLANNED_PROPERTY", "coupon", 2, 1),
        ("purchase", "WRONG_TYPE", "amount", 1, 1),
    ]


async def test_violations_add_up_over_days_and_check_the_range(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await put_plan(user_client, project, PLAN)
    for day in (3, 4):
        frozen_clock.instant = FROZEN_NOW.replace(day=day)
        await post_batch(key, [make_event("Purchase", at=frozen_clock.instant)])
    frozen_clock.instant = FROZEN_NOW
    async with TestSessionLocal() as session:
        await flush_violations(get_redis(), session, FROZEN_NOW)  # Dec 3's key: copied, then deleted
    assert await get_redis().exists(f"tl:plan:{project['id']}:20261203") == 0
    assert await violations(user_client, project) == [("Purchase", "UNPLANNED_EVENT", "", 2, 0)]
    assert await violations(user_client, project, **{"from": "2026-12-04", "to": "2026-12-04"}) == [("Purchase", "UNPLANNED_EVENT", "", 1, 0)]
    path = f"{API}/projects/{project['id']}/tracking-plan/violations"
    assert (await user_client.get(path, params={"from": "2026-12-05", "to": "2026-12-01"})).json()["code"] == "INVALID_RANGE"
    assert (await user_client.get(path, params={"from": "2026-01-01"})).json()["code"] == "INVALID_RANGE"


async def test_flushing_twice_writes_the_same_totals(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await put_plan(user_client, project, PLAN)
    await post_batch(key, [make_event("Purchase"), make_event("Purchase")])
    async with TestSessionLocal() as session:
        await flush_violations(get_redis(), session, FROZEN_NOW)
    assert await violations(user_client, project) == [("Purchase", "UNPLANNED_EVENT", "", 2, 0)]


async def test_todays_counts_keep_growing_between_flushes(user_client, frozen_clock):
    """The running day's key stays in Redis after a flush: the next one writes the new TOTAL."""
    project, key = await create_project(user_client)
    await put_plan(user_client, project, PLAN)
    await post_batch(key, [make_event("Purchase")])
    assert await violations(user_client, project) == [("Purchase", "UNPLANNED_EVENT", "", 1, 0)]
    await post_batch(key, [make_event("Purchase"), make_event("Purchase")])
    assert await violations(user_client, project) == [("Purchase", "UNPLANNED_EVENT", "", 3, 0)]


async def test_a_plan_change_applies_at_once_on_this_server(user_client, frozen_clock):
    """This process had the old policy cached (30 seconds): the PUT forgets it."""
    project, key = await create_project(user_client)
    assert (await post_batch(key, [make_event("Purchase")]))["accepted"] == 1  # OFF, now cached
    await put_plan(user_client, project, {**PLAN, "mode": "BLOCK"})
    assert (await post_batch(key, [make_event("Purchase")]))["rejected"] == 1
    await user_client.put(f"{API}/projects/{project['id']}/pii-rules", json={"rules": [{"pattern": "plan", "action": "DROP"}]})
    await post_batch(key, [make_event("purchase", properties={"plan": "pro"})])
    # The new rule dropped "plan" at once, so the (now BLOCKing) plan finds it missing.
    assert await violations(user_client, project) == [
        ("Purchase", "UNPLANNED_EVENT", "", 1, 1),
        ("purchase", "MISSING_PROPERTY", "plan", 1, 1),
    ]


async def test_redis_down_still_stores_the_batch(user_client, redis_down, frozen_clock):
    project, key = await create_project(user_client)
    await put_plan(user_client, project, PLAN)
    assert (await post_batch(key, [make_event("Purchase")]))["accepted"] == 1


async def test_the_plan_is_for_members_only(user_client, other_client):
    project, _ = await create_project(user_client)
    for path in ("tracking-plan", "tracking-plan/violations", "pii-rules"):
        assert (await other_client.get(f"{API}/projects/{project['id']}/{path}")).status_code == 404
        async with make_client() as anonymous:
            assert (await anonymous.get(f"{API}/projects/{project['id']}/{path}")).status_code == 401

