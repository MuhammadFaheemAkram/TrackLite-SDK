"""
ProjectService: the projects you belong to.

    list_mine   every project you're a member of, with YOUR role in each
    create      a new project: you become its OWNER, and it gets its first write key
    get         one project (any member)
    update      rename it or change its reporting time zone (OWNER)
"""

import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models import Project, ProjectMember, ProjectRole, User
from app.schemas import ProjectCreate, ProjectCreated, ProjectResponse, ProjectUpdate
from app.services.project_access import ProjectAccess
from app.services.rollup_service import request_rebuild
from app.services.write_key_service import add_write_key

FIRST_KEY_NAME = "Default"


def as_response(project: Project, role: ProjectRole) -> ProjectResponse:
    """A project + the caller's role -> the API shape (role isn't a column of projects)."""
    return ProjectResponse(
        id=project.id,
        name=project.name,
        time_zone=project.time_zone,
        retention_days=project.retention_days,
        role=role,
        created_at=project.created_at,
    )


class ProjectService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user
        self.access = ProjectAccess(db, user)

    async def list_mine(self) -> list[ProjectResponse]:
        """One query: projects JOIN my membership rows (the index on project_members.user_id)."""
        rows = await self.db.execute(
            select(Project, ProjectMember.role)
            .join(ProjectMember, ProjectMember.project_id == Project.id)
            .where(ProjectMember.user_id == self.user.id)
            .order_by(Project.name, Project.id)
        )
        results = []
        for project, role in rows:
            results.append(as_response(project, role))
        return results

    async def create(self, data: ProjectCreate) -> ProjectCreated:
        """
        Project + OWNER member row + first write key, in ONE transaction: a
        project without an owner, or an owner without a key to start with,
        can never exist.
        """
        project = Project(
            name=data.name,
            time_zone=data.time_zone,
            created_by_id=self.user.id,
            retention_days=settings.default_retention_days,
        )
        self.db.add(project)
        await self.db.flush()  # project.id and created_at are needed below
        self.db.add(ProjectMember(project_id=project.id, user_id=self.user.id, role=ProjectRole.OWNER))
        write_key = await add_write_key(self.db, project, FIRST_KEY_NAME, self.user)
        await self.db.commit()
        return ProjectCreated(project=as_response(project, ProjectRole.OWNER), write_key=write_key)

    async def get(self, project_id: uuid.UUID) -> ProjectResponse:
        access = await self.access.require(project_id, ProjectRole.VIEWER)
        return as_response(access.project, access.role)

    async def update(self, project_id: uuid.UUID, data: ProjectUpdate) -> ProjectResponse:
        access = await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        project = access.project
        if data.name is not None:
            project.name = data.name
        if data.time_zone is not None and data.time_zone != project.time_zone:
            # The rollups are cut at midnight in this zone (Phase 4): the
            # worker counts the project again, in one transaction, within a
            # minute. Until then the charts show the old zone's days.
            project.time_zone = data.time_zone
            await request_rebuild(self.db, project.id)
        if data.retention_days is not None:
            # Shorter takes effect at the worker's next archive run (hourly):
            # days past it are archived, then deleted. Longer keeps what's
            # still there; days already deleted are only in the archives.
            project.retention_days = data.retention_days
        await self.db.commit()
        return as_response(project, access.role)
