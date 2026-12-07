"""
SdkConfigService: a project's remote SDK config, for the dashboard (Phase 7).

    get       the current version (any member); version 0 = the defaults
    put       save a new version (OWNER); the same settings again = no new version
    history   the saved versions, newest first (any member)

The SDK reads the config through GET /v1/config (app/api/routes/sdk.py);
ingestion enforces its kill switch and blocked events. Both read it through
each API process's 30-second policy cache (app/core/ingest_policy.py).

THE NEXT VERSION NUMBER IS TAKEN UNDER A LOCK
"Read the highest version, insert + 1" is a check-then-act: two owners
saving at the same moment would both read 4 and both insert 5 (the primary
key would refuse the second with an error). The project row is locked
first (ProjectAccess lock=True), so the second save waits and becomes 6.
"""

import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.ingest_policy import forget_policy
from app.domain.sdk_config import DEFAULT_SETTINGS, SdkSettings, same_settings, settings_from_json, settings_to_json
from app.models import ProjectRole, SdkConfigVersion, User
from app.schemas.sdk import MAX_CONFIG_HISTORY, SdkConfigResponse, SdkConfigUpdate, SdkConfigVersionResponse
from app.services.project_access import ProjectAccess


def _response(row: SdkConfigVersion | None, author: str | None) -> SdkConfigVersionResponse:
    """One version row (or None: the defaults) -> what the dashboard shows."""
    if row is None:
        settings = DEFAULT_SETTINGS
        return SdkConfigVersionResponse(**SdkConfigResponse.of(settings).model_dump(), updated_at=None, updated_by=None)
    settings = settings_from_json(row.settings, row.version)
    return SdkConfigVersionResponse(
        **SdkConfigResponse.of(settings).model_dump(), updated_at=row.created_at, updated_by=author
    )


class SdkConfigService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user
        self.access = ProjectAccess(db, user)

    async def get(self, project_id: uuid.UUID) -> SdkConfigVersionResponse:
        await self.access.require(project_id, ProjectRole.VIEWER)
        versions = await self._versions(project_id, limit=1)
        if not versions:
            return _response(None, None)
        row, author = versions[0]
        return _response(row, author)

    async def put(self, project_id: uuid.UUID, update: SdkConfigUpdate) -> SdkConfigVersionResponse:
        await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        versions = await self._versions(project_id, limit=1)
        current: SdkSettings = DEFAULT_SETTINGS
        current_row, current_author = None, None
        if versions:
            current_row, current_author = versions[0]
            current = settings_from_json(current_row.settings, current_row.version)

        wanted = update.to_settings()
        if same_settings(current, wanted):
            # Saving the same settings twice is not a change: no new version,
            # no new ETag, no SDK downloads anything. (The project lock is let
            # go when the request's session closes, right after this.)
            return _response(current_row, current_author)

        row = SdkConfigVersion(
            project_id=project_id,
            version=current.version + 1,
            settings=settings_to_json(wanted),
            created_at=clock.utc_now(),
            created_by_id=self.user.id,
        )
        self.db.add(row)
        await self.db.commit()
        forget_policy(project_id)  # this process: at once; the others within INGEST_POLICY_CACHE_SECONDS
        return _response(row, self.user.name)

    async def history(self, project_id: uuid.UUID) -> list[SdkConfigVersionResponse]:
        await self.access.require(project_id, ProjectRole.VIEWER)
        return [_response(row, author) for row, author in await self._versions(project_id, limit=MAX_CONFIG_HISTORY)]

    async def _versions(self, project_id: uuid.UUID, limit: int) -> list[tuple[SdkConfigVersion, str | None]]:
        """The newest `limit` versions with their author's name (None: the account was deleted)."""
        rows = await self.db.execute(
            select(SdkConfigVersion, User.name)
            .outerjoin(User, User.id == SdkConfigVersion.created_by_id)
            .where(SdkConfigVersion.project_id == project_id)
            .order_by(SdkConfigVersion.version.desc())
            .limit(limit)
        )
        return [(row, name) for row, name in rows.all()]
