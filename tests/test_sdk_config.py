"""
The SDK side: write-key authentication and GET /v1/config.

    no key / not a key / unknown / revoked       -> 401 INVALID_WRITE_KEY (one answer for all)
    a dashboard JWT sent to the SDK API          -> 401 (it's not a write key)
    a write key sent to the dashboard API        -> 401 (it's not a JWT)
    valid key                                    -> the config, ETag, 304 on If-None-Match
    the per-process cache                        -> 1 query, then 0; expires after 60 s
    last_used_at                                 -> written at most once an hour
"""

from datetime import timedelta

from sqlalchemy import select

from app.core.write_keys import new_write_key
from app.models import WriteKey
from tests.conftest import API, SDK, create_project, make_client, sdk_client


async def test_config_with_a_valid_key(user_client):
    _, key = await create_project(user_client)
    async with sdk_client(key) as app:
        response = await app.get(f"{SDK}/config")
    assert response.status_code == 200
    assert response.json() == {
        "enabled": True,
        "batchSize": 20,
        "flushIntervalSeconds": 900,
        "samplingRate": 1.0,
        "blockedEvents": [],
        "sessionTimeoutSeconds": 1800,
        "version": 0,  # Phase 7: never changed = the defaults
    }
    assert response.headers["Cache-Control"] == "private, max-age=300"
    assert response.headers["ETag"].startswith('"cfg-')


async def test_if_none_match_gives_304_without_a_body(user_client):
    _, key = await create_project(user_client)
    async with sdk_client(key) as app:
        first = await app.get(f"{SDK}/config")
        etag = first.headers["ETag"]
        second = await app.get(f"{SDK}/config", headers={"If-None-Match": etag})
        weak = await app.get(f"{SDK}/config", headers={"If-None-Match": f"W/{etag}"})
        other = await app.get(f"{SDK}/config", headers={"If-None-Match": '"cfg-0000000000000000"'})
    assert second.status_code == 304
    assert second.content == b""
    assert second.headers["ETag"] == etag  # the same validators on a 304
    assert weak.status_code == 304  # weak comparison
    assert other.status_code == 200


async def test_the_same_config_has_the_same_etag_for_every_project(user_client):
    """Phase 1: defaults for all. The ETag is a hash of the content, not of the project."""
    _, first_key = await create_project(user_client, "First")
    _, second_key = await create_project(user_client, "Second")
    async with sdk_client(first_key) as first, sdk_client(second_key) as second:
        assert (await first.get(f"{SDK}/config")).headers["ETag"] == (await second.get(f"{SDK}/config")).headers["ETag"]


async def test_bad_keys_all_get_401_and_only_a_revoked_key_says_so(client, user_client):
    project, key = await create_project(user_client)
    keys = (await user_client.get(f"{API}/projects/{project['id']}/keys")).json()
    revoked_key_id = keys[0]["id"]
    second = (await user_client.post(f"{API}/projects/{project['id']}/keys", json={"name": "Second"})).json()["key"]
    await user_client.post(f"{API}/projects/{project['id']}/keys/{revoked_key_id}/revoke")

    candidates = [
        None,  # no header at all
        "demo_key",  # what the sample apps send today
        "tl_live_short",  # the right prefix, too short
        "tl_live_" + "!" * 32,  # characters a key never has
        new_write_key(),  # well-formed but never issued
        key,  # revoked
    ]
    details = []
    for candidate in candidates:
        async with sdk_client(candidate) as app:
            response = await app.get(f"{SDK}/config")
        assert response.status_code == 401, candidate
        assert response.json()["code"] == "INVALID_WRITE_KEY"
        assert response.headers["WWW-Authenticate"] == "Bearer"
        details.append(response.json()["detail"])
    # One message for everything that was never a key of ours...
    assert len(set(details[:-1])) == 1
    # ...and Phase 7: a key that WAS one says what happened (only its holder can see it).
    assert details[-1] == "This write key was revoked. Ship the app with the project's current write key."

    async with sdk_client(second) as app:
        assert (await app.get(f"{SDK}/config")).status_code == 200


async def test_the_two_credentials_never_mix(client, user_client):
    _, key = await create_project(user_client)
    # A write key can't use the dashboard API...
    async with sdk_client(key) as app:
        response = await app.get(f"{API}/projects")
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHORIZED"
    # ...and a dashboard login can't use the SDK API.
    response = await user_client.get(f"{SDK}/config")
    assert response.status_code == 401
    assert response.json()["code"] == "INVALID_WRITE_KEY"


async def test_the_key_never_appears_in_the_logs(user_client, caplog):
    _, key = await create_project(user_client)
    caplog.set_level("DEBUG")
    async with sdk_client(key) as app:
        await app.get(f"{SDK}/config")
        await app.get(f"{SDK}/config?key={key}")  # even a careless client putting it in the URL
    # Only the SERVER's lines (app.*): httpx, the test's own HTTP client,
    # logs the full URL it called, which is the client's business.
    server_lines = []
    for record in caplog.records:
        if record.name.startswith("app"):
            server_lines.append(record.getMessage())
    assert len(server_lines) >= 2
    assert key not in "\n".join(server_lines)


async def test_the_cache_skips_the_database_until_it_expires(user_client, query_counter, frozen_clock):
    _, key = await create_project(user_client)
    async with sdk_client(key) as app:
        query_counter.reset()
        await app.get(f"{SDK}/config")
        # A miss: SELECT the key + UPDATE last_used_at (its first use) + COMMIT.
        first_cost = query_counter.count
        assert first_cost >= 1

        query_counter.reset()
        await app.get(f"{SDK}/config")
        await app.get(f"{SDK}/config")
        assert query_counter.count == 0  # served from the cache

        frozen_clock.instant = frozen_clock.instant + timedelta(seconds=61)
        query_counter.reset()
        await app.get(f"{SDK}/config")
        # Count only the key lookups: the pool also sends its own "SELECT 1"
        # ping when it hands out a connection (pool_pre_ping, app/core/database.py).
        key_selects = 0
        key_updates = 0
        for statement in query_counter.statements:
            if "write_keys" in statement and statement.lstrip().upper().startswith("SELECT"):
                key_selects = key_selects + 1
            if statement.lstrip().upper().startswith("UPDATE"):
                key_updates = key_updates + 1
        assert key_selects == 1  # expired: checked again...
        assert key_updates == 0  # ...but last_used_at is only 61 s old: not rewritten


async def test_another_process_still_accepts_a_revoked_key_until_its_cache_expires(user_client, frozen_clock, db):
    """
    The documented price of the cache. We play "another API process" by
    revoking the key straight in the database (no forget_key call).
    """
    _, key = await create_project(user_client)
    async with sdk_client(key) as app:
        assert (await app.get(f"{SDK}/config")).status_code == 200

        row = (await db.scalars(select(WriteKey))).one()
        row.revoked_at = frozen_clock.now()
        await db.commit()

        assert (await app.get(f"{SDK}/config")).status_code == 200  # still cached here
        frozen_clock.instant = frozen_clock.instant + timedelta(seconds=61)
        assert (await app.get(f"{SDK}/config")).status_code == 401  # caught up


async def test_last_used_is_written_at_most_hourly(user_client, frozen_clock, db):
    project, key = await create_project(user_client)
    keys_url = f"{API}/projects/{project['id']}/keys"
    async with sdk_client(key) as app:
        await app.get(f"{SDK}/config")
        assert (await user_client.get(keys_url)).json()[0]["lastUsedAt"] == "2026-12-05T12:00:30.000Z"

        # 10 minutes later, after the cache expired: checked again, NOT rewritten.
        frozen_clock.set("2026-12-05T12:10:30Z")
        await app.get(f"{SDK}/config")
        assert (await user_client.get(keys_url)).json()[0]["lastUsedAt"] == "2026-12-05T12:00:30.000Z"

        # More than an hour after the stored value: written again.
        frozen_clock.set("2026-12-05T13:01:00Z")
        await app.get(f"{SDK}/config")
        assert (await user_client.get(keys_url)).json()[0]["lastUsedAt"] == "2026-12-05T13:01:00.000Z"


async def test_the_sdk_config_is_documented_with_both_security_schemes(client):
    schema = (await client.get("/openapi.json")).json()
    schemes = schema["components"]["securitySchemes"]
    assert "WriteKey" in schemes
    assert "OAuth2PasswordBearer" in schemes
    operation = schema["paths"]["/v1/config"]["get"]
    assert operation["security"] == [{"WriteKey": []}]
    assert "401" in operation["responses"]


async def test_make_client_is_the_same_app(client):
    """Health stays outside both APIs, open to load balancers."""
    async with make_client() as anonymous:
        response = await anonymous.get("/health")
    assert response.status_code == 200
