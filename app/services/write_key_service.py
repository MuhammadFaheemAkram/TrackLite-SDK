"""
WriteKeyService: a project's write keys (OWNER only).

    list     every key, newest first, revoked ones too (the history), WITHOUT secrets
    create   a new key, shown ONCE; at most 2 active (409 KEY_LIMIT)
    revoke   stops the key (idempotent); revoked keys can't come back

ROTATING A KEY, STEP BY STEP (README, "Write keys")
    1. create key B           both A and B now work
    2. ship B in the next app release
    3. watch A's lastUsedAt   still moving = old app versions still send with it
    4. revoke A               old versions get 401 and stop sending

THE LIMIT IS CHECKED UNDER A LOCK
"Count the active keys, then insert" is a check-then-act. Two "create key"
clicks at the same moment would both count 1 and both insert: 3 keys. The
project row is locked first (ProjectAccess lock=True), so the second request
waits, then counts 2.
"""

import uuid

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import KeyLimitError, NotFoundError
from app.core.write_keys import forget_key, hash_write_key, new_write_key, shown_prefix
from app.models import Project, ProjectRole, User, WriteKey
from app.schemas import WriteKeyCreated, WriteKeyResponse
from app.services.project_access import ProjectAccess

KEY_NOT_FOUND = "Write key not found."


async def add_write_key(db: AsyncSession, project: Project, name: str, created_by: User) -> WriteKeyCreated:
    """
    Create a key row and return it WITH the plain key (the only time it exists).
    Shared by "create key" and "create project" (whose first key is made here too).
    The caller commits.
    """
    plain_key = new_write_key()
    row = WriteKey(
        project_id=project.id,
        name=name,
        prefix=shown_prefix(plain_key),
        key_hash=hash_write_key(plain_key),
        created_by_id=created_by.id,
        created_at=clock.utc_now(),
    )
    db.add(row)
    await db.flush()
    shown = WriteKeyResponse.model_validate(row)
    return WriteKeyCreated(**shown.model_dump(), key=plain_key)


class WriteKeyService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user
        self.access = ProjectAccess(db, user)

    async def list(self, project_id: uuid.UUID) -> list[WriteKey]:
        # OWNER: a viewer has no use for keys (and the prefix + last use is
        # still a small hint for someone hunting a leaked key).
        await self.access.require(project_id, ProjectRole.OWNER)
        rows = await self.db.scalars(
            select(WriteKey).where(WriteKey.project_id == project_id).order_by(WriteKey.created_at.desc(), WriteKey.id)
        )
        return list(rows)

    async def create(self, project_id: uuid.UUID, name: str) -> WriteKeyCreated:
        access = await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        active_count = await self.db.scalar(
            select(func.count()).select_from(WriteKey).where(WriteKey.project_id == project_id, WriteKey.revoked_at.is_(None))
        )
        if active_count >= settings.max_active_write_keys:
            raise KeyLimitError(
                f"A project can have {settings.max_active_write_keys} active write keys. Revoke the old one first."
            )
        created = await add_write_key(self.db, access.project, name, self.user)
        await self.db.commit()
        return created

    async def revoke(self, project_id: uuid.UUID, key_id: uuid.UUID) -> WriteKey:
        """Idempotent: revoking a revoked key returns it unchanged (the first revoked_at stays)."""
        await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        key = (
            await self.db.scalars(select(WriteKey).where(WriteKey.id == key_id, WriteKey.project_id == project_id))
        ).first()
        if key is None:
            raise NotFoundError(KEY_NOT_FOUND)
        if key.revoked_at is None:
            key.revoked_at = clock.utc_now()
            await self.db.commit()
            # THIS process stops accepting it now; other API processes within
            # WRITE_KEY_CACHE_SECONDS (app/core/write_keys.py).
            forget_key(key.key_hash)
        return key
