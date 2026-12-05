"""
MemberService: who can see a project, and who can change it.

    list    every member with name, email and role (any member)
    add     an existing TrackLite account, by email (OWNER)
    change  a member's role (OWNER)
    remove  a member (OWNER), or yourself ("leave", any member)

THE LAST-OWNER RULE
A project must always have at least one OWNER: without one, nobody could
manage its keys or members ever again. So demoting or removing the last
owner is refused (422 LAST_OWNER), including an owner leaving their own
project. Every change locks the project row first (app/services/project_access.py
explains the race this prevents).

ADDING BY EMAIL: the person must have signed up already (422 USER_NOT_FOUND).
A real product would send an invitation email instead; there is no email in
this project (RoamReady used invite LINKS, which suit phones better than a
dashboard).
"""

import uuid

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AlreadyMemberError, LastOwnerError, NotFoundError, UnknownUserError
from app.models import ProjectMember, ProjectRole, User
from app.repositories import UserRepository
from app.schemas import MemberAdd, MemberResponse
from app.services.project_access import ProjectAccess

MEMBER_NOT_FOUND = "This person isn't a member of the project."
LAST_OWNER_MESSAGE = "A project needs at least one owner. Make someone else an owner first."


def as_response(member: ProjectMember, user: User) -> MemberResponse:
    return MemberResponse(user_id=user.id, name=user.name, email=user.email, role=member.role, joined_at=member.joined_at)


class MemberService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user
        self.access = ProjectAccess(db, user)

    async def list(self, project_id: uuid.UUID) -> list[MemberResponse]:
        await self.access.require(project_id, ProjectRole.VIEWER)
        rows = await self.db.execute(
            select(ProjectMember, User)
            .join(User, User.id == ProjectMember.user_id)
            .where(ProjectMember.project_id == project_id)
            .order_by(ProjectMember.joined_at, User.id)
        )
        results = []
        for member, user in rows:
            results.append(as_response(member, user))
        return results

    async def add(self, project_id: uuid.UUID, data: MemberAdd) -> MemberResponse:
        await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        new_user = await UserRepository(self.db).get_by_email(data.email)
        if new_user is None:
            raise UnknownUserError("No TrackLite account uses this email. Ask them to sign up first.")
        if await self._find(project_id, new_user.id) is not None:
            raise AlreadyMemberError("This person is already a member. Change their role instead.")
        member = ProjectMember(project_id=project_id, user_id=new_user.id, role=data.role)
        self.db.add(member)
        await self.db.flush()  # joined_at comes back from the database
        await self.db.refresh(member)
        await self.db.commit()
        return as_response(member, new_user)

    async def change_role(self, project_id: uuid.UUID, user_id: uuid.UUID, role: ProjectRole) -> MemberResponse:
        await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        member = await self._find(project_id, user_id)
        if member is None:
            raise NotFoundError(MEMBER_NOT_FOUND)
        if member.role == ProjectRole.OWNER and role != ProjectRole.OWNER:
            await self._refuse_if_last_owner(project_id)
        member.role = role
        await self.db.commit()
        user = await UserRepository(self.db).get_by_id(user_id)
        return as_response(member, user)

    async def remove(self, project_id: uuid.UUID, user_id: uuid.UUID) -> None:
        """An OWNER may remove anyone; any member may remove THEMSELF (leave)."""
        if user_id == self.user.id:
            await self.access.require(project_id, ProjectRole.VIEWER, lock=True)
        else:
            await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        member = await self._find(project_id, user_id)
        if member is None:
            raise NotFoundError(MEMBER_NOT_FOUND)
        if member.role == ProjectRole.OWNER:
            await self._refuse_if_last_owner(project_id)
        await self.db.delete(member)
        await self.db.commit()

    # ------------------------------------------------------------ helpers

    async def _find(self, project_id: uuid.UUID, user_id: uuid.UUID) -> ProjectMember | None:
        return (
            await self.db.scalars(
                select(ProjectMember).where(ProjectMember.project_id == project_id, ProjectMember.user_id == user_id)
            )
        ).first()

    async def _refuse_if_last_owner(self, project_id: uuid.UUID) -> None:
        """Counted under the project lock, so two owners demoting each other can't both pass."""
        owners = await self.db.scalar(
            select(func.count())
            .select_from(ProjectMember)
            .where(ProjectMember.project_id == project_id, ProjectMember.role == ProjectRole.OWNER)
        )
        if owners <= 1:
            raise LastOwnerError(LAST_OWNER_MESSAGE)
