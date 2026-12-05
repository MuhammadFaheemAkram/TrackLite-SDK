"""
Your own dashboard account (under /api/v1, login required):

    GET    /me     who am I?
    PATCH  /me     change your display name

Your projects are under /projects (app/api/routes/projects.py).
"""

from fastapi import APIRouter

from app.api.deps import CurrentUser, MeServiceDep
from app.schemas import MeResponse, MeUpdate

router = APIRouter(prefix="/me", tags=["Me"])


@router.get("", response_model=MeResponse)
async def read_me(user: CurrentUser):
    return user


@router.patch("", response_model=MeResponse)
async def update_me(body: MeUpdate, service: MeServiceDep):
    """`{"name": "Sara Ahmed"}`."""
    return await service.update(body)
