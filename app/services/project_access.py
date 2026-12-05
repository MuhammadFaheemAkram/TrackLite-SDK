"""
PROJECT ACCESS: THE one check "may this person do this in this project?".
(RoamReady's TripAccess, for projects.)

    access = await ProjectAccess(db, user).require(project_id, ProjectRole.VIEWER)
    access.project      the Project row
    access.role         the caller's role in it

Every /projects/{id}/... route goes through here. One place means one rule:
a route added in Phase 5 can't invent a slightly different check.

THE ANSWERS
    not a member (or no such project)   404 NOT_FOUND    - the SAME answer for both:
                                                          a stranger can't even learn
                                                          that the project exists
    a member, but the role is too low   403 FORBIDDEN    - members know the project
                                                          exists, so 403 hides nothing
    allowed                             the project + your role

LOCKING (lock=True)
Changes to the member list and to the keys must not interleave. Example: a
project has two owners, and each demotes the other at the same moment. Each
request counts "2 owners, so one may go", both succeed, and the project has
NO owner left. With lock=True the PROJECT row is locked (SELECT ... FOR
UPDATE) before the membership is read, so the second request waits until
the first commits, then counts again and sees only one owner.
(tests/test_members.py runs exactly that race; an asyncio.Barrier makes sure
the two requests really overlap, and the test fails if the lock is removed.)

The membership row is read AFTER the lock, so a member removed by the
request we waited for is refused too.
"""

import uuid
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ForbiddenError, NotFoundError
from app.models import Project, ProjectMember, ProjectRole, User

PROJECT_NOT_FOUND = "Project not found."

# OWNER can do everything VIEWER can.
ROLE_RANK = {ProjectRole.VIEWER: 0, ProjectRole.OWNER: 1}


@dataclass(frozen=True)
class Access:
    project: Project
    role: ProjectRole


class ProjectAccess:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    async def require(self, project_id: uuid.UUID, minimum: ProjectRole, lock: bool = False) -> Access:
        project_query = select(Project).where(Project.id == project_id)
        if lock:
            # populate_existing: overwrite a copy this session already holds
            # with the freshly locked values (the identity-map gotcha).
            project_query = project_query.with_for_update().execution_options(populate_existing=True)
        project = (await self.db.scalars(project_query)).first()
        if project is None:
            raise NotFoundError(PROJECT_NOT_FOUND)

        role = await self.db.scalar(
            select(ProjectMember.role).where(
                ProjectMember.project_id == project_id,
                ProjectMember.user_id == self.user.id,
            )
        )
        if role is None:
            raise NotFoundError(PROJECT_NOT_FOUND)  # same answer as "no such project"
        if ROLE_RANK[role] < ROLE_RANK[minimum]:
            raise ForbiddenError(f"This needs the {minimum.value} role in this project.")
        return Access(project=project, role=role)
