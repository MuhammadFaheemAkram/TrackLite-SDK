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

    Phase 7: `rotate` does 1 and schedules 4 in ONE call (A gets an
    expiresAt, 7 days by default), so step 4 can't be forgotten. After it,
    A's lastRefusedAt shows whether old versions still try.

"ACTIVE" = not revoked and not past expiresAt. The limit of 2 counts every
active key, the expiring ones too: rotating while 2 keys are active is a
409 KEY_LIMIT (revoke the other one first). A key the project doesn't need
can't hide behind an expiry.

THE LIMIT IS CHECKED UNDER A LOCK
"Count the active keys, then insert" is a check-then-act. Two "create key"
clicks at the same moment would both count 1 and both insert: 3 keys. The
project row is locked first (ProjectAccess lock=True), so the second request
waits, then counts 2.
"""

import uuid
from datetime import timedelta

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.exceptions import KeyLimitError, KeyNotActiveError, NotFoundError
from app.core.write_keys import forget_key, hash_write_key, new_write_key, shown_prefix
from app.models import Project, ProjectRole, User, WriteKey
from app.schemas import WriteKeyCreated, WriteKeyResponse, WriteKeyRotation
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
        await self._check_key_limit(project_id)
        created = await add_write_key(self.db, access.project, name, self.user)
        await self.db.commit()
        return created

    async def rotate(self, project_id: uuid.UUID, key_id: uuid.UUID, name: str, expires_in_hours: int) -> WriteKeyRotation:
        """
        A new key now, and the old one stops in `expires_in_hours` (0 = now).
        One transaction: both happen, or neither.
        """
        access = await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        old = await self._get(project_id, key_id)
        if not old.is_active:
            raise KeyNotActiveError("This key is already revoked or expired: create a new key instead.")
        await self._check_key_limit(project_id)

        now = clock.utc_now()
        if expires_in_hours == 0:
            old.revoked_at = now  # a leak: stop it at once, as a REVOKE
        else:
            old.expires_at = now + timedelta(hours=expires_in_hours)
        created = await add_write_key(self.db, access.project, name, self.user)
        await self.db.commit()
        # This process re-reads the old key at its next request (and so caches
        # it only until its expiry); the others within WRITE_KEY_CACHE_SECONDS.
        forget_key(old.key_hash)
        return WriteKeyRotation(new_key=created, old_key=WriteKeyResponse.model_validate(old))

    async def _check_key_limit(self, project_id: uuid.UUID) -> None:
        """409 KEY_LIMIT when the project already has its maximum of ACTIVE keys (expiring ones count)."""
        now = clock.utc_now()
        active_count = await self.db.scalar(
            select(func.count())
            .select_from(WriteKey)
            .where(
                WriteKey.project_id == project_id,
                WriteKey.revoked_at.is_(None),
                or_(WriteKey.expires_at.is_(None), WriteKey.expires_at > now),
            )
        )
        if active_count >= settings.max_active_write_keys:
            raise KeyLimitError(
                f"A project can have {settings.max_active_write_keys} active write keys. Revoke the old one first."
            )

    async def _get(self, project_id: uuid.UUID, key_id: uuid.UUID) -> WriteKey:
        key = (
            await self.db.scalars(select(WriteKey).where(WriteKey.id == key_id, WriteKey.project_id == project_id))
        ).first()
        if key is None:
            raise NotFoundError(KEY_NOT_FOUND)
        return key

    async def revoke(self, project_id: uuid.UUID, key_id: uuid.UUID) -> WriteKey:
        """Idempotent: revoking a revoked key returns it unchanged (the first revoked_at stays)."""
        await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        key = await self._get(project_id, key_id)
        if key.revoked_at is None:
            key.revoked_at = clock.utc_now()
            await self.db.commit()
            # THIS process stops accepting it now; other API processes within
            # WRITE_KEY_CACHE_SECONDS (app/core/write_keys.py).
            forget_key(key.key_hash)
        return key
