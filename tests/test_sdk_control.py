"""
Phase 7, the SDK control plane: the remote config and key rotation.

    remote config     defaults (version 0), PUT -> version N + 1, the same settings = no new
                      version, roles, validation, history, ETag, two saves at once
    enforcement       the kill switch (SDK_DISABLED) and blocked events (EVENT_BLOCKED)
                      apply at once on this process, and are counted
    compatibility     an SDK that knows only Phase 1's fields reads today's answer
                      (and tomorrow's: tests/fixtures/contract/config_response.json)
    sampling          the shared test vectors, consistent per install, nested rates
    key rotation      new key + both work + the old one expires on time + 401 says why
                      + lastRefusedAt; refused keys are cached; limits and errors
"""

import asyncio
import json
import uuid
from datetime import timedelta
from pathlib import Path

from hypothesis import given, settings as hypothesis_settings, strategies as st
from pydantic import BaseModel, ConfigDict
from sqlalchemy import func, select

from app.domain.sdk_config import BUCKETS, install_bucket, install_is_sampled, settings_from_json
from app.models import Event, WriteKey
from app.schemas.sdk import SdkConfigResponse
from app.services.ingest_stats import counter_key
from app.core.redis_client import get_redis
from tests.batches import FROZEN_NOW, make_batch, make_event
from tests.conftest import API, SDK, add_member, create_project, sdk_client

CONTRACT = Path(__file__).parent / "fixtures" / "contract"

CONFIG = {
    "enabled": True,
    "batchSize": 50,
    "flushIntervalSeconds": 900,
    "samplingRate": 0.25,
    "blockedEvents": ["screen:debug", "debug_tap", "debug_tap"],
    "sessionTimeoutSeconds": 1800,
}


def config_path(project: dict) -> str:
    return f"{API}/projects/{project['id']}/sdk-config"


async def put_config(owner, project: dict, **changes) -> dict:
    response = await owner.put(config_path(project), json={**CONFIG, **changes})
    assert response.status_code == 200, response.text
    return response.json()


async def send(key: str, events: list[dict]):
    async with sdk_client(key) as sdk:
        return await sdk.post(f"{SDK}/batch", json=make_batch(events))


# --- the remote config ----------------------------------------------------------------


async def test_a_new_project_has_the_defaults_as_version_0(user_client):
    project, _ = await create_project(user_client)
    body = (await user_client.get(config_path(project))).json()
    assert body == {
        "enabled": True,
        "batchSize": 20,
        "flushIntervalSeconds": 900,
        "samplingRate": 1.0,
        "blockedEvents": [],
        "sessionTimeoutSeconds": 1800,
        "version": 0,
        "updatedAt": None,
        "updatedBy": None,
    }
    assert (await user_client.get(f"{config_path(project)}/history")).json() == []


async def test_saving_makes_a_new_version_that_the_sdk_reads(user_client):
    project, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        before = await sdk.get(f"{SDK}/config")  # caches the policy on this process

        saved = await put_config(user_client, project)
        assert saved["version"] == 1
        assert saved["blockedEvents"] == ["debug_tap", "screen:debug"]  # sorted, without repeats
        assert saved["updatedBy"] == "Sara Ahmed"
        assert saved["updatedAt"] == "2026-12-05T12:00:30.000Z"

        after = await sdk.get(f"{SDK}/config")  # the PUT forgot this process's copy
    assert after.json() == {
        "enabled": True,
        "batchSize": 50,
        "flushIntervalSeconds": 900,
        "samplingRate": 0.25,
        "blockedEvents": ["debug_tap", "screen:debug"],
        "sessionTimeoutSeconds": 1800,
        "version": 1,
    }
    assert after.headers["ETag"] != before.headers["ETag"]
    # The ETag of the old version no longer gives a 304.
    async with sdk_client(key) as sdk:
        assert (await sdk.get(f"{SDK}/config", headers={"If-None-Match": before.headers["ETag"]})).status_code == 200
        assert (await sdk.get(f"{SDK}/config", headers={"If-None-Match": after.headers["ETag"]})).status_code == 304


async def test_saving_the_same_settings_makes_no_new_version(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await put_config(user_client, project)
    frozen_clock.set("2026-12-05T13:00:00Z")
    again = await put_config(user_client, project, blockedEvents=["debug_tap", "screen:debug"])
    assert again["version"] == 1
    assert again["updatedAt"] == "2026-12-05T12:00:30.000Z"  # the first save's
    changed = await put_config(user_client, project, samplingRate=0.5)
    assert changed["version"] == 2

    history = (await user_client.get(f"{config_path(project)}/history")).json()
    assert [(item["version"], item["samplingRate"]) for item in history] == [(2, 0.5), (1, 0.25)]


async def test_a_later_save_starts_from_the_defaults_for_fields_it_never_stored(user_client, db):
    """A version row written before a setting existed: the setting reads as its default."""
    from app.models import SdkConfigVersion

    project, key = await create_project(user_client)
    db.add(SdkConfigVersion(project_id=uuid.UUID(project["id"]), version=1, settings={"enabled": False, "unknown_later": 1}))
    await db.commit()
    async with sdk_client(key) as sdk:
        body = (await sdk.get(f"{SDK}/config")).json()
    assert body["enabled"] is False
    assert body["batchSize"] == 20  # never stored: the default
    assert body["version"] == 1


async def test_only_an_owner_saves_and_members_read(user_client, other_client, third_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com")
    assert (await other_client.get(config_path(project))).status_code == 200
    assert (await other_client.get(f"{config_path(project)}/history")).status_code == 200
    assert (await other_client.put(config_path(project), json=CONFIG)).status_code == 403
    for path in ("", "/history"):
        assert (await third_client.get(config_path(project) + path)).status_code == 404
    assert (await third_client.put(config_path(project), json=CONFIG)).status_code == 404


async def test_the_whole_config_is_checked(user_client):
    project, _ = await create_project(user_client)
    without_one = {key: value for key, value in CONFIG.items() if key != "samplingRate"}
    bad = [
        without_one,  # every field is required: a PUT replaces the config
        {**CONFIG, "batchSize": 0},
        {**CONFIG, "batchSize": 101},
        {**CONFIG, "flushIntervalSeconds": 59},
        {**CONFIG, "flushIntervalSeconds": 86_401},
        {**CONFIG, "samplingRate": 1.01},
        {**CONFIG, "samplingRate": -0.1},
        {**CONFIG, "sessionTimeoutSeconds": 59},
        {**CONFIG, "blockedEvents": ["bad name!"]},
        {**CONFIG, "blockedEvents": [f"event_{n}" for n in range(101)]},
        {**CONFIG, "extra": True},
    ]
    for body in bad:
        response = await user_client.put(config_path(project), json=body)
        assert response.status_code == 422, body
    # The limits themselves are allowed.
    edge = {**CONFIG, "batchSize": 100, "flushIntervalSeconds": 60, "samplingRate": 0, "sessionTimeoutSeconds": 86_400}
    assert (await user_client.put(config_path(project), json=edge)).status_code == 200


async def test_two_saves_at_the_same_moment_get_two_versions(user_client):
    project, _ = await create_project(user_client)
    first, second = await asyncio.gather(
        user_client.put(config_path(project), json={**CONFIG, "batchSize": 30}),
        user_client.put(config_path(project), json={**CONFIG, "batchSize": 40}),
    )
    assert (first.status_code, second.status_code) == (200, 200)
    assert sorted([first.json()["version"], second.json()["version"]]) == [1, 2]


async def test_each_project_has_its_own_config_and_etag(user_client):
    first, first_key = await create_project(user_client, "One")
    _, second_key = await create_project(user_client, "Two")
    await put_config(user_client, first, enabled=False)
    async with sdk_client(first_key) as one, sdk_client(second_key) as two:
        one_config = await one.get(f"{SDK}/config")
        two_config = await two.get(f"{SDK}/config")
    assert (one_config.json()["enabled"], two_config.json()["enabled"]) == (False, True)
    assert one_config.headers["ETag"] != two_config.headers["ETag"]


# --- enforcement on POST /v1/batch -----------------------------------------------------


async def test_the_kill_switch_refuses_every_event_at_once(user_client, db):
    project, key = await create_project(user_client)
    assert (await send(key, [make_event()])).json()["accepted"] == 1  # the policy is now cached here

    await put_config(user_client, project, enabled=False)
    events = [make_event("purchase"), make_event("bad name!"), make_event()]
    response = await send(key, events)
    body = response.json()
    assert response.status_code == 200
    assert (body["accepted"], body["duplicates"], body["rejected"]) == (0, 0, 3)
    assert [result["code"] for result in body["results"]] == ["SDK_DISABLED"] * 3
    assert [result["id"] for result in body["results"]] == [event["id"] for event in events]
    assert await db.scalar(select(func.count()).select_from(Event)) == 1

    counters = await get_redis().hgetall(counter_key(project["id"], FROZEN_NOW.replace(second=0), "tracklite-android", "1.0.0"))
    assert counters["rej:SDK_DISABLED"] == "3"

    await put_config(user_client, project, enabled=True)
    assert (await send(key, [make_event()])).json()["accepted"] == 1


async def test_blocked_events_are_refused_and_the_others_stored(user_client, db):
    project, key = await create_project(user_client)
    await put_config(user_client, project, blockedEvents=["debug_tap"])
    response = await send(key, [make_event("debug_tap"), make_event("purchase"), make_event("Debug_Tap")])
    body = response.json()
    assert [(result["status"], result.get("code")) for result in body["results"]] == [
        ("REJECTED", "EVENT_BLOCKED"),
        ("ACCEPTED", None),
        ("ACCEPTED", None),  # names are case-sensitive, like everywhere else
    ]
    assert "debug_tap" in body["results"][0]["message"]
    assert await db.scalar(select(func.count()).select_from(Event)) == 2


async def test_an_invalid_event_keeps_its_own_code_even_if_its_name_is_blocked(user_client):
    """Validation first: a broken event is reported as broken (the SDK has a bug to fix)."""
    project, key = await create_project(user_client)
    await put_config(user_client, project, blockedEvents=["debug_tap"])
    body = (await send(key, [make_event("debug_tap", anonymous_id=None)])).json()
    assert body["results"][0]["code"] == "MISSING_IDENTITY"


# --- forward compatibility --------------------------------------------------------------


class PhaseOneSdkConfig(BaseModel):
    """
    What an SDK built against Phase 1 decodes: the six original fields, and
    nothing else. extra="ignore" is how kotlinx.serialization
    (ignoreUnknownKeys), org.json and Swift's Codable behave by default.
    """

    model_config = ConfigDict(extra="ignore")

    enabled: bool
    batchSize: int
    flushIntervalSeconds: int
    samplingRate: float
    blockedEvents: list[str]
    sessionTimeoutSeconds: int


async def test_an_sdk_from_phase_1_reads_todays_answer(user_client):
    project, key = await create_project(user_client)
    await put_config(user_client, project)
    async with sdk_client(key) as sdk:
        body = (await sdk.get(f"{SDK}/config")).json()
    old = PhaseOneSdkConfig.model_validate(body)
    assert (old.batchSize, old.samplingRate) == (50, 0.25)
    # Every Phase 1 field is still there, with the same JSON type.
    phase_one = {"enabled": bool, "batchSize": int, "flushIntervalSeconds": int, "samplingRate": float,
                 "blockedEvents": list, "sessionTimeoutSeconds": int}
    for field, kind in phase_one.items():
        assert isinstance(body[field], kind), field


async def test_the_contract_file_has_fields_no_sdk_knows_yet(user_client):
    """
    tests/fixtures/contract/config_response.json: today's answer PLUS two
    made-up future fields. Android 7B and iOS 7B decode this exact file in
    their tests, so an SDK that chokes on a new field fails there, not in
    an app on someone's phone.
    """
    contract = json.loads((CONTRACT / "config_response.json").read_text())
    known = {field.alias for field in SdkConfigResponse.model_fields.values()}
    unknown = set(contract) - known
    assert unknown == {"minimumSdkVersion", "remoteFlags"}
    # Our own model and a Phase 1 SDK both read it, ignoring what they don't know.
    assert SdkConfigResponse.model_validate(contract).version == 3
    assert PhaseOneSdkConfig.model_validate(contract).batchSize == 50

    # And the known part is exactly what the server answers for those settings.
    project, key = await create_project(user_client)
    for _ in range(3):  # versions 1, 2, 3
        await put_config(user_client, project, batchSize=_ + 48)
    async with sdk_client(key) as sdk:
        body = (await sdk.get(f"{SDK}/config")).json()
    assert body == {field: value for field, value in contract.items() if field in known}


# --- sampling ---------------------------------------------------------------------------


def test_the_shared_sampling_vectors():
    """The same file Android and iOS check their copy of the rule against."""
    vectors = json.loads((CONTRACT / "sampling_vectors.json").read_text())["vectors"]
    assert len(vectors) >= 16
    for vector in vectors:
        assert install_bucket(vector["anonymousId"]) == vector["bucket"]
        for rate, sampled in vector["sampled"].items():
            assert install_is_sampled(vector["anonymousId"], float(rate)) is sampled, (vector["anonymousId"], rate)
    # The file covers both answers at every rate in between.
    for rate in ("0.1", "0.25", "0.5", "0.9"):
        answers = {vector["sampled"][rate] for vector in vectors}
        assert answers == {True, False}, rate


def test_ios_and_android_spellings_of_an_install_get_the_same_answer():
    lower = "e3a1c6f0-9d2b-4f57-a8c4-61b0d7e2f913"
    assert install_bucket(lower) == install_bucket(lower.upper()) == install_bucket(f" {lower} ")


def test_rate_0_samples_nobody_and_rate_1_everybody():
    for n in range(2000):
        anonymous_id = str(uuid.uuid5(uuid.NAMESPACE_OID, str(n)))
        assert not install_is_sampled(anonymous_id, 0.0)
        assert install_is_sampled(anonymous_id, 1.0)


def test_a_rate_samples_about_that_share_of_installs():
    ids = [str(uuid.uuid5(uuid.NAMESPACE_DNS, str(n))) for n in range(20_000)]
    share = sum(install_is_sampled(anonymous_id, 0.1) for anonymous_id in ids) / len(ids)
    assert 0.09 < share < 0.11


@hypothesis_settings(max_examples=300, deadline=None)
@given(
    anonymous_id=st.uuids().map(str),
    low=st.floats(min_value=0, max_value=1, allow_nan=False),
    high=st.floats(min_value=0, max_value=1, allow_nan=False),
)
def test_raising_the_rate_never_drops_an_install(anonymous_id, low, high):
    low, high = min(low, high), max(low, high)
    if install_is_sampled(anonymous_id, low):
        assert install_is_sampled(anonymous_id, high)


def test_the_bucket_boundary():
    """sampled = bucket < rate x 2^32: an install exactly AT the threshold is out."""
    anonymous_id = "5b0f8a52-7c1e-4b9a-8f3d-2a6c1e9b7d40"
    bucket = install_bucket(anonymous_id)
    assert not install_is_sampled(anonymous_id, bucket / BUCKETS)
    assert install_is_sampled(anonymous_id, (bucket + 1) / BUCKETS)


# --- key rotation, end to end ---------------------------------------------------------


async def keys_of(owner, project: dict) -> dict[str, dict]:
    return {key["name"]: key for key in (await owner.get(f"{API}/projects/{project['id']}/keys")).json()}


async def rotate(owner, project: dict, key_id: str, **body):
    return await owner.post(
        f"{API}/projects/{project['id']}/keys/{key_id}/rotate", json={"name": "Android 2.4", **body}
    )


async def test_rotation_end_to_end(user_client, frozen_clock, db):
    project, old_key = await create_project(user_client)
    assert (await send(old_key, [make_event()])).json()["accepted"] == 1  # A is now cached on this process
    first = (await keys_of(user_client, project))["Default"]

    # 1. Rotate: a new key now, the old one stops in 24 hours.
    response = await rotate(user_client, project, first["id"], expiresInHours=24)
    assert response.status_code == 201, response.text
    rotation = response.json()
    new_key = rotation["newKey"]["key"]
    assert rotation["newKey"]["name"] == "Android 2.4"
    assert rotation["oldKey"]["active"] is True
    assert rotation["oldKey"]["expiresAt"] == "2026-12-06T12:00:30.000Z"
    assert rotation["oldKey"]["revokedAt"] is None

    # 2. Both work, into the same project.
    frozen_clock.set("2026-12-06T12:00:29Z")
    assert (await send(old_key, [make_event(at=frozen_clock.instant - timedelta(seconds=5))])).json()["accepted"] == 1
    assert (await send(new_key, [make_event(at=frozen_clock.instant - timedelta(seconds=5))])).json()["accepted"] == 1
    assert await db.scalar(select(func.count()).select_from(Event).where(Event.project_id == uuid.UUID(project["id"]))) == 3

    # 3. One second after the expiry, the old key is refused, though this
    # process cached it a second ago (the cache keeps it only until expiresAt).
    frozen_clock.set("2026-12-06T12:00:31Z")
    async with sdk_client(old_key) as sdk:
        refused = await sdk.post(f"{SDK}/batch", json=make_batch([make_event(at=frozen_clock.instant)]))
        refused_config = await sdk.get(f"{SDK}/config")
    # 4. ...with a 401 the SDK can show the developer as it is.
    assert refused.status_code == refused_config.status_code == 401
    assert refused.json()["code"] == "INVALID_WRITE_KEY"
    assert refused.json()["detail"] == (
        "This write key expired after a key rotation. Ship the app with the project's current write key."
    )
    assert (await send(new_key, [make_event(at=frozen_clock.instant)])).status_code == 200

    # 5. The dashboard: the old key is inactive, and "still being sent".
    keys = await keys_of(user_client, project)
    assert keys["Default"]["active"] is False
    assert keys["Default"]["lastRefusedAt"] == "2026-12-06T12:00:31.000Z"
    assert keys["Android 2.4"]["active"] is True


async def test_rotating_with_0_hours_stops_the_old_key_at_once(user_client):
    project, old_key = await create_project(user_client)
    assert (await send(old_key, [make_event()])).status_code == 200  # cached
    first = (await keys_of(user_client, project))["Default"]
    rotation = (await rotate(user_client, project, first["id"], expiresInHours=0)).json()
    assert rotation["oldKey"]["active"] is False
    assert rotation["oldKey"]["revokedAt"] == "2026-12-05T12:00:30.000Z"
    response = await send(old_key, [make_event()])
    assert response.status_code == 401
    assert response.json()["detail"].startswith("This write key was revoked")


async def test_rotation_refusals(user_client, other_client):
    project, _ = await create_project(user_client)
    first = (await keys_of(user_client, project))["Default"]
    second = (await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "Second"})).json()

    # Two active keys: no room for a third, even for a moment.
    response = await rotate(user_client, project, first["id"])
    assert (response.status_code, response.json()["code"]) == (409, "KEY_LIMIT")

    await user_client.post(f"{API}/projects/{project['id']}/keys/{second['id']}/revoke")
    response = await rotate(user_client, project, second["id"])
    assert (response.status_code, response.json()["code"]) == (409, "KEY_NOT_ACTIVE")

    assert (await rotate(user_client, project, str(uuid.uuid4()))).status_code == 404
    for hours in (-1, 721):
        assert (await rotate(user_client, project, first["id"], expiresInHours=hours)).status_code == 422
    await add_member(user_client, project["id"], "omar@example.com")
    assert (await rotate(other_client, project, first["id"])).status_code == 403

    # The default: 7 days.
    rotation = (await rotate(user_client, project, first["id"])).json()
    assert rotation["oldKey"]["expiresAt"] == "2026-12-12T12:00:30.000Z"


async def test_an_expired_key_frees_its_place(user_client, frozen_clock):
    project, _ = await create_project(user_client)
    first = (await keys_of(user_client, project))["Default"]
    await rotate(user_client, project, first["id"], expiresInHours=1)
    create = f"{API}/projects/{project['id']}/keys"
    assert (await user_client.post(create, json={"name": "Third"})).status_code == 409  # the expiring key counts
    frozen_clock.set("2026-12-05T13:00:30Z")  # exactly at the expiry: no longer active
    assert (await user_client.post(create, json={"name": "Third"})).status_code == 201


async def test_a_refused_key_costs_one_lookup_a_minute(user_client, query_counter, frozen_clock):
    """Old app versions keep sending a revoked key for weeks: the refusal is cached too."""
    project, key = await create_project(user_client)
    first = (await keys_of(user_client, project))["Default"]
    await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "Second"})
    await user_client.post(f"{API}/projects/{project['id']}/keys/{first['id']}/revoke")

    async with sdk_client(key) as sdk:
        query_counter.reset()
        assert (await sdk.get(f"{SDK}/config")).status_code == 401
        assert query_counter.count >= 1  # the lookup (+ lastRefusedAt, its first refusal)
        query_counter.reset()
        for _ in range(5):
            assert (await sdk.get(f"{SDK}/config")).status_code == 401
        assert query_counter.count == 0
        frozen_clock.instant = frozen_clock.instant + timedelta(seconds=61)
        query_counter.reset()
        assert (await sdk.get(f"{SDK}/config")).status_code == 401
        assert any("FROM write_keys" in statement for statement in query_counter.statements)


async def test_last_refused_at_is_written_at_most_hourly(user_client, frozen_clock, db):
    project, key = await create_project(user_client)
    first = (await keys_of(user_client, project))["Default"]
    await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "Second"})
    await user_client.post(f"{API}/projects/{project['id']}/keys/{first['id']}/revoke")

    async def refused_at():
        row = await db.scalar(select(WriteKey.last_refused_at).where(WriteKey.id == uuid.UUID(first["id"])))
        await db.commit()
        return row

    async with sdk_client(key) as sdk:
        await sdk.get(f"{SDK}/config")
        assert (await refused_at()).isoformat() == "2026-12-05T12:00:30+00:00"
        frozen_clock.set("2026-12-05T12:30:30Z")  # cache expired, but less than an hour
        await sdk.get(f"{SDK}/config")
        assert (await refused_at()).isoformat() == "2026-12-05T12:00:30+00:00"
        frozen_clock.set("2026-12-05T13:01:00Z")
        await sdk.get(f"{SDK}/config")
        assert (await refused_at()).isoformat() == "2026-12-05T13:01:00+00:00"


def test_stored_blocked_events_are_read_sorted_and_without_repeats():
    """A row written by hand (or an older server): the same set must give the same config, so the same ETag."""
    first = settings_from_json({"blocked_events": ["b", "a", "b"]}, 1)
    second = settings_from_json({"blocked_events": ["a", "b"]}, 1)
    assert first.blocked_events == ("a", "b")
    assert first == second


async def test_a_rotated_key_stops_exactly_at_its_expiry(user_client, frozen_clock):
    project, old_key = await create_project(user_client)
    first = (await keys_of(user_client, project))["Default"]
    await rotate(user_client, project, first["id"], expiresInHours=1)
    frozen_clock.set("2026-12-05T13:00:29.999Z")
    async with sdk_client(old_key) as sdk:
        assert (await sdk.get(f"{SDK}/config")).status_code == 200
    frozen_clock.set("2026-12-05T13:00:30Z")  # expiresAt itself: no longer valid
    async with sdk_client(old_key) as sdk:
        assert (await sdk.get(f"{SDK}/config")).status_code == 401
    assert (await keys_of(user_client, project))["Default"]["active"] is False
