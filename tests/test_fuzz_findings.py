"""
Phase 8: what Schemathesis found (scripts/fuzz_api.py), each kept as a test
so it can't come back. docs/PHASE_8_SUMMARY.md tells the story of each one.
"""

import pytest

from app.api.params import BIGINT_MAX
from app.main import app
from tests.batches import make_batch, make_event
from tests.conftest import API, SDK, create_project, sdk_client

VALID_CONFIG = {
    "enabled": True,
    "batchSize": 20,
    "flushIntervalSeconds": 900,
    "samplingRate": 1.0,
    "blockedEvents": [],
    "sessionTimeoutSeconds": 1800,
}


@pytest.mark.parametrize("suffix", ["", "/events", "/sessions"])
async def test_a_person_id_past_bigint_is_a_422_not_a_500(user_client, suffix):
    """asyncpg can't send 2^63 as a BIGINT: it raised, and the API answered 500."""
    project, _ = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}/people/{BIGINT_MAX + 1}{suffix}")
    assert response.status_code == 422
    assert (await user_client.get(f"{API}/projects/{project['id']}/people/{BIGINT_MAX}{suffix}")).status_code == 404


@pytest.mark.parametrize(
    "path",
    ["/insights/events?event=app_opened&to=0", "/insights/active-users?to=0", "/tracking-plan/violations?from=0", "/archives/0"],
)
async def test_a_number_is_not_a_day(user_client, path):
    """Pydantic's lax mode read ?to=0 as 1970-01-01 (seconds since 1970) and answered 31 empty days."""
    project, _ = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}{path}")
    assert response.status_code == 422
    assert "YYYY-MM-DD" in response.text


async def test_a_number_is_not_a_day_in_a_body_either(user_client):
    project, _ = await create_project(user_client)
    url = f"{API}/projects/{project['id']}/insights"
    funnel = {"steps": [{"event": "a"}, {"event": "b"}], "from": 0}
    for path, body in (("funnel", funnel), ("retention", {"from": 20261201})):
        response = await user_client.post(f"{url}/{path}", json=body)
        assert response.status_code == 422
        assert "YYYY-MM-DD" in response.text
    # A real day still works.
    funnel["from"] = "2026-12-01"
    assert (await user_client.post(f"{url}/funnel", json=funnel)).status_code == 200


@pytest.mark.parametrize(
    "change",
    [{"samplingRate": False}, {"enabled": 1}, {"batchSize": "20"}, {"batchSize": True}, {"sessionTimeoutSeconds": 1800.5}],
)
async def test_the_sdk_config_takes_no_lax_values(user_client, change):
    """This config reaches every phone: `false` sampled everyone OUT (0.0), `1` meant true."""
    project, _ = await create_project(user_client)
    response = await user_client.put(f"{API}/projects/{project['id']}/sdk-config", json={**VALID_CONFIG, **change})
    assert response.status_code == 422


async def test_json_numbers_are_numbers_whatever_their_spelling(user_client):
    """1 is a valid rate, 900.0 a valid whole number: JSON has one number type (strict int refused 900.0)."""
    project, _ = await create_project(user_client)
    change = {"samplingRate": 1, "flushIntervalSeconds": 900.0, "batchSize": 50.0}
    response = await user_client.put(f"{API}/projects/{project['id']}/sdk-config", json={**VALID_CONFIG, **change})
    assert response.status_code == 200
    body = response.json()
    assert (body["samplingRate"], body["flushIntervalSeconds"], body["batchSize"]) == (1.0, 900, 50)


async def test_a_planned_property_is_required_only_by_a_real_boolean(user_client):
    project, _ = await create_project(user_client)
    plan = {"mode": "FLAG", "events": [{"name": "purchase", "properties": {"plan": {"type": "string", "required": 0}}}]}
    response = await user_client.put(f"{API}/projects/{project['id']}/tracking-plan", json=plan)
    assert response.status_code == 422


async def test_a_result_without_an_id_matches_the_schema(user_client):
    """The schema said `id` was required; for an event with no usable id the answer left it out."""
    _, key = await create_project(user_client)
    event = make_event()
    event["id"] = 12345
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch([event]))
    [result] = response.json()["results"]
    assert "id" not in result and result["code"] == "INVALID_ID"
    assert app.openapi()["components"]["schemas"]["EventResult"]["required"] == ["status"]


def test_event_names_carry_their_rule_in_the_schema():
    """A client generator (or a fuzzer) knows "" or "bad name!" is wrong before sending it."""
    schemas = app.openapi()["components"]["schemas"]
    blocked = schemas["SdkConfigUpdate"]["properties"]["blockedEvents"]["items"]
    planned = schemas["PlannedEventSpec"]["properties"]["name"]
    for schema in (blocked, planned):
        assert schema["pattern"] == "^[A-Za-z0-9_$][A-Za-z0-9_ .:$-]{0,99}$"
        assert (schema["minLength"], schema["maxLength"]) == (1, 100)
