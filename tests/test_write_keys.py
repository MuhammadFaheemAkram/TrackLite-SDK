"""
Write keys from the dashboard side: list, create (the limit of 2 active,
also under a race), revoke, and the rotation story end to end.

The SDK side of a key (what GET /v1/config does with it) is in test_sdk_config.py.
"""

import asyncio

from tests.conftest import API, SDK, add_member, create_project, sdk_client, warm_up_pool


async def test_keys_are_listed_without_their_secret(user_client):
    project, plain_key = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}/keys")
    assert response.status_code == 200
    keys = response.json()
    assert len(keys) == 1
    assert "key" not in keys[0]
    assert plain_key not in response.text  # nowhere in the answer
    assert keys[0]["prefix"] == plain_key[:12]
    assert keys[0]["lastUsedAt"] is None
    assert keys[0]["revokedAt"] is None


async def test_a_second_key_then_the_limit(user_client):
    project, _ = await create_project(user_client)
    second = await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "iOS release"})
    assert second.status_code == 201
    assert second.json()["key"].startswith("tl_live_")
    assert second.json()["name"] == "iOS release"

    third = await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "One too many"})
    assert third.status_code == 409
    assert third.json()["code"] == "KEY_LIMIT"


async def test_two_creates_at_once_cannot_pass_the_limit(user_client, monkeypatch):
    """
    Count-then-insert under the project lock: of two simultaneous creates,
    one gets KEY_LIMIT. Both requests wait at a barrier after COUNTING and
    before INSERTING (see test_members.py for why): without the lock both
    would count 1 and insert, leaving 3 active keys.
    """
    import app.services.write_key_service as key_service_module

    project, _ = await create_project(user_client)
    barrier = asyncio.Barrier(2)
    original_add = key_service_module.add_write_key

    async def wait_for_the_other_request_then_add(db, project_row, name, created_by):
        try:
            await asyncio.wait_for(barrier.wait(), timeout=0.5)
        except TimeoutError:
            pass  # the other request is blocked on the lock
        return await original_add(db, project_row, name, created_by)

    monkeypatch.setattr(key_service_module, "add_write_key", wait_for_the_other_request_then_add)

    await warm_up_pool(4)
    url = f"{API}/projects/{project['id']}/keys"
    results = await asyncio.gather(
        user_client.post(url, json={"name": "A"}),
        user_client.post(url, json={"name": "B"}),
    )
    codes = sorted([results[0].status_code, results[1].status_code])
    assert codes == [201, 409]
    active = 0
    for key in (await user_client.get(url)).json():
        if key["active"]:
            active = active + 1
    assert active == 2


async def test_viewers_cannot_see_or_manage_keys(user_client, other_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com", "VIEWER")
    url = f"{API}/projects/{project['id']}/keys"
    assert (await other_client.get(url)).status_code == 403
    assert (await other_client.post(url, json={"name": "Sneaky"})).status_code == 403


async def test_revoke_is_idempotent_and_keeps_the_row(user_client, frozen_clock):
    project, _ = await create_project(user_client)
    key_id = (await user_client.get(f"{API}/projects/{project['id']}/keys")).json()[0]["id"]
    url = f"{API}/projects/{project['id']}/keys/{key_id}/revoke"

    first = await user_client.post(url)
    assert first.status_code == 200
    assert first.json()["active"] is False
    assert first.json()["revokedAt"] == "2026-12-05T12:00:30.000Z"

    frozen_clock.set("2026-12-05T13:00:00Z")
    again = await user_client.post(url)
    assert again.status_code == 200
    assert again.json()["revokedAt"] == "2026-12-05T12:00:30.000Z"  # the first revocation stays

    # The history is kept: the revoked key is still listed.
    assert len((await user_client.get(f"{API}/projects/{project['id']}/keys")).json()) == 1


async def test_revoking_another_projects_key_is_404(user_client):
    first_project, _ = await create_project(user_client, "First")
    second_project, _ = await create_project(user_client, "Second")
    second_key = (await user_client.get(f"{API}/projects/{second_project['id']}/keys")).json()[0]["id"]
    response = await user_client.post(f"{API}/projects/{first_project['id']}/keys/{second_key}/revoke")
    assert response.status_code == 404
    assert response.json()["detail"] == "Write key not found."


async def test_rotation_end_to_end(user_client):
    """Create B while A still works, both work, revoke A: A gets 401, B keeps working."""
    project, key_a = await create_project(user_client)
    key_b = (await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "B"})).json()["key"]

    async with sdk_client(key_a) as app_a, sdk_client(key_b) as app_b:
        assert (await app_a.get(f"{SDK}/config")).status_code == 200
        assert (await app_b.get(f"{SDK}/config")).status_code == 200

        keys = (await user_client.get(f"{API}/projects/{project['id']}/keys")).json()
        key_a_id = None
        for key in keys:
            if key["name"] == "Default":
                key_a_id = key["id"]
        await user_client.post(f"{API}/projects/{project['id']}/keys/{key_a_id}/revoke")

        # The revoke ran in this process, so its cache forgot key A at once.
        refused = await app_a.get(f"{SDK}/config")
        assert refused.status_code == 401
        assert refused.json()["code"] == "INVALID_WRITE_KEY"
        assert (await app_b.get(f"{SDK}/config")).status_code == 200

    # With A revoked there's room for a new key again.
    third = await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "C"})
    assert third.status_code == 201
