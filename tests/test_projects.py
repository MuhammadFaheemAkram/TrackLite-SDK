"""
Projects: create, list, read, update, and who may see what.

The access rule (app/services/project_access.py):
    stranger -> 404 (the project might as well not exist)
    VIEWER   -> reads only (403 on changes)
    OWNER    -> everything
"""

from sqlalchemy import func, select

from app.models import ProjectMember, ProjectRole, WriteKey
from app.core.write_keys import hash_write_key
from tests.conftest import API, add_member, create_project


async def test_create_project_makes_you_owner_and_gives_one_write_key(user_client, db):
    response = await user_client.post(f"{API}/projects", json={"name": "  SpendWise Android ", "timeZone": "Asia/Karachi"})
    assert response.status_code == 201, response.text
    body = response.json()

    project = body["project"]
    assert project["name"] == "SpendWise Android"  # trimmed
    assert project["timeZone"] == "Asia/Karachi"
    assert project["role"] == "OWNER"
    assert project["createdAt"].endswith("Z")

    key = body["writeKey"]
    assert key["key"].startswith("tl_live_")
    assert len(key["key"]) == len("tl_live_") + 32
    assert key["prefix"] == key["key"][:12]
    assert key["active"] is True
    assert key["name"] == "Default"

    # The database keeps the HASH, never the key itself.
    stored = (await db.scalars(select(WriteKey))).one()
    assert stored.key_hash == hash_write_key(key["key"])
    assert key["key"] not in (stored.key_hash, stored.prefix)

    owner_rows = await db.scalar(select(func.count()).select_from(ProjectMember).where(ProjectMember.role == ProjectRole.OWNER))
    assert owner_rows == 1


async def test_time_zone_defaults_to_utc_and_must_be_real(user_client):
    response = await user_client.post(f"{API}/projects", json={"name": "No zone"})
    assert response.status_code == 201
    assert response.json()["project"]["timeZone"] == "UTC"

    bad = await user_client.post(f"{API}/projects", json={"name": "Bad zone", "timeZone": "Mars/Olympus"})
    assert bad.status_code == 422
    assert bad.json()["errors"][0]["field"] == "timeZone"


async def test_project_fields_are_validated(user_client):
    response = await user_client.post(f"{API}/projects", json={"name": "x", "owner": "me"})
    assert response.status_code == 422
    fields = set()
    for error in response.json()["errors"]:
        fields.add(error["field"])
    assert fields == {"name", "owner"}  # too short + unknown field (extra="forbid")


async def test_list_shows_only_my_projects_with_my_role(user_client, other_client):
    mine, _ = await create_project(user_client, "Beta app")
    await create_project(user_client, "Alpha app")
    omars, _ = await create_project(other_client, "Omar's app")
    await add_member(other_client, omars["id"], "sara@example.com", "VIEWER")

    listed = (await user_client.get(f"{API}/projects")).json()
    names = []
    roles = []
    for project in listed:
        names.append(project["name"])
        roles.append(project["role"])
    assert names == ["Alpha app", "Beta app", "Omar's app"]  # by name
    assert roles == ["OWNER", "OWNER", "VIEWER"]

    omar_sees = (await other_client.get(f"{API}/projects")).json()
    assert len(omar_sees) == 1


async def test_strangers_get_404_not_403(user_client, other_client):
    """A stranger can't even learn that the project exists."""
    project, _ = await create_project(user_client)
    for path in ("", "/keys", "/members"):
        response = await other_client.get(f"{API}/projects/{project['id']}{path}")
        assert response.status_code == 404, path
        assert response.json()["detail"] == "Project not found."

    unknown = await other_client.get(f"{API}/projects/00000000-0000-4000-8000-000000000000")
    assert unknown.status_code == 404
    assert unknown.json()["detail"] == "Project not found."


async def test_owner_updates_a_viewer_cannot(user_client, other_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com", "VIEWER")

    viewer_read = await other_client.get(f"{API}/projects/{project['id']}")
    assert viewer_read.status_code == 200
    assert viewer_read.json()["role"] == "VIEWER"

    refused = await other_client.patch(f"{API}/projects/{project['id']}", json={"name": "Mine now"})
    assert refused.status_code == 403
    assert refused.json()["code"] == "FORBIDDEN"

    updated = await user_client.patch(f"{API}/projects/{project['id']}", json={"timeZone": "Europe/London"})
    assert updated.status_code == 200
    assert updated.json()["timeZone"] == "Europe/London"
    assert updated.json()["name"] == "SpendWise Android"  # untouched


async def test_project_answers_are_never_shared_cacheable(user_client):
    project, _ = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}")
    assert response.headers["Cache-Control"] == "private, no-store"


async def test_projects_need_a_login(client):
    response = await client.get(f"{API}/projects")
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHORIZED"
