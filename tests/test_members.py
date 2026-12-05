"""
Members: add by email, change roles, remove, leave, and the last-owner rule,
including the race where two owners demote each other at the same moment.
"""

import asyncio

from sqlalchemy import func, select

from app.models import ProjectMember, ProjectRole
from app.services.member_service import MemberService
from tests.conftest import API, add_member, create_project, warm_up_pool


async def ids_by_email(owner, project_id: str) -> dict[str, str]:
    members = (await owner.get(f"{API}/projects/{project_id}/members")).json()
    found = {}
    for member in members:
        found[member["email"]] = member["userId"]
    return found


async def test_add_list_and_roles(user_client, other_client):
    project, _ = await create_project(user_client)
    added = await add_member(user_client, project["id"], "  OMAR@example.com ", "VIEWER")
    assert added["email"] == "omar@example.com"
    assert added["name"] == "Omar Khan"
    assert added["role"] == "VIEWER"
    assert added["joinedAt"].endswith("Z")

    # Any member can see the list (oldest first: the owner).
    listed = (await other_client.get(f"{API}/projects/{project['id']}/members")).json()
    emails = []
    for member in listed:
        emails.append(member["email"])
    assert emails == ["sara@example.com", "omar@example.com"]


async def test_add_needs_an_existing_account_and_no_duplicates(user_client, other_client):
    project, _ = await create_project(user_client)
    unknown = await user_client.post(f"{API}/projects/{project['id']}/members", json={"email": "nobody@example.com"})
    assert unknown.status_code == 422
    assert unknown.json()["code"] == "USER_NOT_FOUND"

    await add_member(user_client, project["id"], "omar@example.com")
    again = await user_client.post(f"{API}/projects/{project['id']}/members", json={"email": "omar@example.com", "role": "OWNER"})
    assert again.status_code == 409
    assert again.json()["code"] == "ALREADY_MEMBER"


async def test_viewers_cannot_manage_members(user_client, other_client, third_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com", "VIEWER")
    url = f"{API}/projects/{project['id']}/members"
    assert (await other_client.post(url, json={"email": "ali@example.com"})).status_code == 403
    sara_id = (await ids_by_email(user_client, project["id"]))["sara@example.com"]
    assert (await other_client.patch(f"{url}/{sara_id}", json={"role": "VIEWER"})).status_code == 403
    assert (await other_client.delete(f"{url}/{sara_id}")).status_code == 403


async def test_promote_then_the_old_owner_may_leave(user_client, other_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com", "VIEWER")
    ids = await ids_by_email(user_client, project["id"])
    url = f"{API}/projects/{project['id']}/members"

    # The only owner can't leave...
    refused = await user_client.delete(f"{url}/{ids['sara@example.com']}")
    assert refused.status_code == 422
    assert refused.json()["code"] == "LAST_OWNER"

    # ...until someone else is an owner.
    promoted = await user_client.patch(f"{url}/{ids['omar@example.com']}", json={"role": "OWNER"})
    assert promoted.json()["role"] == "OWNER"
    left = await user_client.delete(f"{url}/{ids['sara@example.com']}")
    assert left.status_code == 204

    # Sara is now a stranger to it.
    assert (await user_client.get(f"{API}/projects/{project['id']}")).status_code == 404


async def test_the_last_owner_cannot_be_demoted(user_client):
    project, _ = await create_project(user_client)
    sara_id = (await ids_by_email(user_client, project["id"]))["sara@example.com"]
    response = await user_client.patch(f"{API}/projects/{project['id']}/members/{sara_id}", json={"role": "VIEWER"})
    assert response.status_code == 422
    assert response.json()["code"] == "LAST_OWNER"


async def test_a_viewer_may_leave_and_an_owner_may_remove(user_client, other_client, third_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com")
    await add_member(user_client, project["id"], "ali@example.com")
    ids = await ids_by_email(user_client, project["id"])
    url = f"{API}/projects/{project['id']}/members"

    assert (await other_client.delete(f"{url}/{ids['omar@example.com']}")).status_code == 204  # Omar leaves
    assert (await user_client.delete(f"{url}/{ids['ali@example.com']}")).status_code == 204  # Sara removes Ali
    assert (await third_client.get(f"{API}/projects/{project['id']}")).status_code == 404
    gone = await user_client.delete(f"{url}/{ids['ali@example.com']}")
    assert gone.status_code == 404


async def test_two_owners_demoting_each_other_at_once_keep_one_owner(user_client, other_client, db, monkeypatch):
    """
    THE RACE (app/services/project_access.py): Sara and Omar, the only two
    owners, demote each other at the same moment. Without the project lock,
    both count "2 owners, one may go", both succeed, and the project has
    none left.

    Firing two requests with asyncio.gather isn't enough to PROVE the lock
    matters: the first request often commits before the second even reads
    (this test passed without the lock until the barrier below was added).
    So both requests wait at a BARRIER right after counting the owners:
      - without the lock, both arrive, both counted 2, both write: 0 owners;
      - with the lock, the second request is still waiting for the project
        row, never arrives; the barrier gives up after 0.5 s and the first
        request goes on and commits. Then the second reads the fresh state.
    (RoamReady's race tests use the same trick.)
    """
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com", "OWNER")
    ids = await ids_by_email(user_client, project["id"])
    url = f"{API}/projects/{project['id']}/members"

    barrier = asyncio.Barrier(2)
    original_check = MemberService._refuse_if_last_owner

    async def check_then_wait_for_the_other_request(self, project_id):
        await original_check(self, project_id)
        try:
            await asyncio.wait_for(barrier.wait(), timeout=0.5)
        except TimeoutError:
            pass  # the other request is blocked on the lock: go on alone

    monkeypatch.setattr(MemberService, "_refuse_if_last_owner", check_then_wait_for_the_other_request)

    await warm_up_pool(4)
    results = await asyncio.gather(
        user_client.patch(f"{url}/{ids['omar@example.com']}", json={"role": "VIEWER"}),
        other_client.patch(f"{url}/{ids['sara@example.com']}", json={"role": "VIEWER"}),
    )
    codes = sorted([results[0].status_code, results[1].status_code])
    # One demotion wins. The other request then finds that its caller is no
    # longer an owner (403), because the role is read AFTER the lock.
    assert codes == [200, 403]

    owners = await db.scalar(
        select(func.count())
        .select_from(ProjectMember)
        .where(ProjectMember.project_id == project["id"], ProjectMember.role == ProjectRole.OWNER)
    )
    assert owners == 1
