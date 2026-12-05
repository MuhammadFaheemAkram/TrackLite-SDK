"""
The plumbing every route shares: the one error shape, request ids, 405s,
health checks, and PATCH /me.
"""

from tests.conftest import API


async def test_health_and_ready(client):
    health = await client.get("/health")
    assert health.json() == {"status": "ok", "database": "ok"}
    ready = await client.get("/ready")
    assert ready.status_code == 200
    assert ready.json() == {"status": "ready", "postgres": "ok"}


async def test_every_error_has_the_one_shape_and_a_request_id(client):
    response = await client.get(f"{API}/nowhere")
    assert response.status_code == 404
    body = response.json()
    assert body["code"] == "NOT_FOUND"
    assert body["requestId"] == response.headers["X-Request-ID"]


async def test_a_client_request_id_is_kept_if_it_is_safe(client):
    kept = await client.get("/health", headers={"X-Request-ID": "android-42.abc"})
    assert kept.headers["X-Request-ID"] == "android-42.abc"
    replaced = await client.get("/health", headers={"X-Request-ID": "no spaces <script>"})
    assert replaced.headers["X-Request-ID"] != "no spaces <script>"


async def test_405_lists_every_allowed_method(user_client):
    response = await user_client.delete(f"{API}/me")
    assert response.status_code == 405
    assert response.json()["code"] == "METHOD_NOT_ALLOWED"
    assert response.headers["Allow"] == "GET, HEAD, PATCH"


async def test_a_body_that_is_not_json_is_a_clean_error(user_client):
    response = await user_client.post(f"{API}/projects", content=b"{not json", headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"


async def test_nul_characters_are_a_422_not_a_500(user_client):
    response = await user_client.post(f"{API}/projects", json={"name": "Bad\u0000name"})
    assert response.status_code == 422


async def test_rename_me(user_client):
    response = await user_client.patch(f"{API}/me", json={"name": "  Sara A. "})
    assert response.status_code == 200
    assert response.json()["name"] == "Sara A."
    assert (await user_client.get(f"{API}/me")).json()["name"] == "Sara A."
