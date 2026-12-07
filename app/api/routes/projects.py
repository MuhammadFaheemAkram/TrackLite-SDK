"""
Projects, their write keys and their members (under /api/v1, login required).

    GET    /projects                                  your projects, with your role in each
    POST   /projects                                  create one (you're OWNER; first write key shown ONCE)
    GET    /projects/{id}                             one project (any member)
    PATCH  /projects/{id}                             name / time zone (OWNER)

    GET    /projects/{id}/keys                        write keys, without secrets (OWNER)
    POST   /projects/{id}/keys                        a new key, shown ONCE (OWNER; 409 KEY_LIMIT)
    POST   /projects/{id}/keys/{keyId}/revoke         stop a key (OWNER; idempotent)
    POST   /projects/{id}/keys/{keyId}/rotate         a new key + the old one expires later (OWNER, Phase 7)

    GET    /projects/{id}/members                     who's in it (any member)
    POST   /projects/{id}/members                     add an account by email (OWNER)
    PATCH  /projects/{id}/members/{userId}            change a role (OWNER)
    DELETE /projects/{id}/members/{userId}            remove someone (OWNER), or leave (yourself)

Every route checks access through ONE place, app/services/project_access.py:
404 if you aren't a member (the project might as well not exist), 403 if
your role is too low.

WHY "POST .../revoke" AND NOT "DELETE .../keys/{id}"?
The key isn't deleted: the row stays, with revoked_at set, so the history
("which key did Android 2.1 use, and when did it stop?") survives. A verb
for a state change is a common REST choice (Stripe: POST /subscriptions/{id}/cancel).
"""

import uuid

from fastapi import APIRouter, status

from app.api.deps import MemberServiceDep, ProjectServiceDep, WriteKeyServiceDep
from app.api.openapi_errors import errors
from app.schemas import (
    MemberAdd,
    MemberResponse,
    MemberUpdate,
    ProjectCreate,
    ProjectCreated,
    ProjectResponse,
    ProjectUpdate,
    WriteKeyCreate,
    WriteKeyCreated,
    WriteKeyResponse,
    WriteKeyRotate,
    WriteKeyRotation,
)

router = APIRouter(prefix="/projects", tags=["Projects"])


# ---------------------------------------------------------------- projects


@router.get("", response_model=list[ProjectResponse])
async def list_projects(service: ProjectServiceDep):
    """Every project you belong to, by name, with YOUR role in each."""
    return await service.list_mine()


@router.post("", response_model=ProjectCreated, status_code=status.HTTP_201_CREATED)
async def create_project(body: ProjectCreate, service: ProjectServiceDep):
    """
    You become the OWNER. The answer contains the project's first **write key**,
    in full, for the only time: put it in your app's SDK config now.
    """
    return await service.create(body)


@router.get("/{project_id}", response_model=ProjectResponse)
async def read_project(project_id: uuid.UUID, service: ProjectServiceDep):
    return await service.get(project_id)


@router.patch("/{project_id}", response_model=ProjectResponse)
async def update_project(project_id: uuid.UUID, body: ProjectUpdate, service: ProjectServiceDep):
    """OWNER. `{"name": "…"}` and/or `{"timeZone": "Asia/Karachi"}`."""
    return await service.update(project_id, body)


# ---------------------------------------------------------------- write keys


@router.get("/{project_id}/keys", response_model=list[WriteKeyResponse])
async def list_write_keys(project_id: uuid.UUID, service: WriteKeyServiceDep):
    """OWNER. Newest first, revoked ones included. Never the secret: only its prefix."""
    return await service.list(project_id)


@router.post("/{project_id}/keys", response_model=WriteKeyCreated, status_code=status.HTTP_201_CREATED, responses=errors(409))
async def create_write_key(project_id: uuid.UUID, body: WriteKeyCreate, service: WriteKeyServiceDep):
    """
    OWNER. The answer holds the whole key (`key`), shown this once.
    **409** `KEY_LIMIT`: two keys are already active (revoke one first).
    """
    return await service.create(project_id, body.name)


@router.post("/{project_id}/keys/{key_id}/revoke", response_model=WriteKeyResponse)
async def revoke_write_key(project_id: uuid.UUID, key_id: uuid.UUID, service: WriteKeyServiceDep):
    """
    OWNER. SDKs sending this key get **401 INVALID_WRITE_KEY** from then on
    (within a minute on every server: each keeps a short cache). Idempotent.
    """
    return await service.revoke(project_id, key_id)


@router.post(
    "/{project_id}/keys/{key_id}/rotate",
    response_model=WriteKeyRotation,
    status_code=status.HTTP_201_CREATED,
    responses=errors(404, 409),
)
async def rotate_write_key(project_id: uuid.UUID, key_id: uuid.UUID, body: WriteKeyRotate, service: WriteKeyServiceDep):
    """
    OWNER. Key rotation in one step: a NEW key (`newKey.key`, shown this
    once) and the OLD key keeps working until `oldKey.expiresAt`
    (`expiresInHours`, default 168 = 7 days; **0** = stop it now, for a
    leaked key). Ship the new key in the next app release; after the expiry,
    apps still sending the old key get **401 INVALID_WRITE_KEY**, and the old
    key's `lastRefusedAt` shows that they exist.

    **409** `KEY_LIMIT`: two keys are already active (revoke the other one) ·
    `KEY_NOT_ACTIVE`: this key is already revoked or expired.
    """
    return await service.rotate(project_id, key_id, body.name, body.expires_in_hours)


# ---------------------------------------------------------------- members


@router.get("/{project_id}/members", response_model=list[MemberResponse])
async def list_members(project_id: uuid.UUID, service: MemberServiceDep):
    """Any member. Oldest member first."""
    return await service.list(project_id)


@router.post("/{project_id}/members", response_model=MemberResponse, status_code=status.HTTP_201_CREATED, responses=errors(409))
async def add_member(project_id: uuid.UUID, body: MemberAdd, service: MemberServiceDep):
    """
    OWNER. `{"email": "omar@example.com", "role": "VIEWER"}`.
    **422** `USER_NOT_FOUND`: no account uses that email · **409** `ALREADY_MEMBER`.
    """
    return await service.add(project_id, body)


@router.patch("/{project_id}/members/{user_id}", response_model=MemberResponse)
async def change_member_role(project_id: uuid.UUID, user_id: uuid.UUID, body: MemberUpdate, service: MemberServiceDep):
    """OWNER. **422** `LAST_OWNER`: the only owner can't become a viewer."""
    return await service.change_role(project_id, user_id, body.role)


@router.delete("/{project_id}/members/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
async def remove_member(project_id: uuid.UUID, user_id: uuid.UUID, service: MemberServiceDep):
    """
    OWNER removes anyone; anyone may remove THEMSELF (leave the project).
    **422** `LAST_OWNER`: the only owner can't leave (make someone else owner first).
    """
    await service.remove(project_id, user_id)
