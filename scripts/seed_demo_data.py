"""
Demo data for trying the API, Swagger and (from 7A) the sample apps.

    python -m scripts.seed_demo_data

Creates, if missing (running it again changes nothing):

  1. two dashboard accounts, both with the password DEMO_USER_PASSWORD from .env:
       demo@tracklite.app     "Demo Owner"
       viewer@tracklite.app   "Demo Viewer"
  2. the project "TrackLite Sample" (time zone Asia/Karachi), with a FIXED id
     so the docs and scripts can name it: demo is OWNER, viewer is VIEWER
  3. its write key, "Sample apps": the value of DEMO_WRITE_KEY in .env.
     Only its hash is stored. The Android and iOS sample apps keep the same
     key in their own UNTRACKED config files (local.properties / an
     .xcconfig), never in git.
  4. (Phase 2) the daily partitions of `events`, 31 days back to 7 days ahead

Why a key from .env instead of a new random one? A key's plain text exists
only when it is created. If the seed made a new key each run, the sample
apps' config would have to change after every database reset. With the key
in .env, resetting the database and re-seeding keeps every app working.
"""

import asyncio
import sys
import uuid

from sqlalchemy import select

from app.core import clock
from app.core.config import settings
from app.core.database import SessionLocal, engine
from app.core.security import hash_password
from app.core.write_keys import hash_write_key, shown_prefix
from app.models import Project, ProjectMember, ProjectRole, User, WriteKey
from app.services.partitions import ensure_partitions

OWNER_EMAIL = "demo@tracklite.app"
OWNER_NAME = "Demo Owner"
VIEWER_EMAIL = "viewer@tracklite.app"
VIEWER_NAME = "Demo Viewer"

DEMO_PROJECT_ID = uuid.UUID("7e1a1c4e-5b0d-4c1e-9a3f-2d6b8c0e4f17")
DEMO_PROJECT_NAME = "TrackLite Sample"
DEMO_TIME_ZONE = "Asia/Karachi"
DEMO_KEY_NAME = "Sample apps"


async def ensure_user(session, email: str, name: str, password_hash: str) -> User:
    user = (await session.scalars(select(User).where(User.email == email))).first()
    if user is None:
        user = User(email=email, name=name, hashed_password=password_hash)
        session.add(user)
        await session.flush()
        print(f"  created {email}")
    return user


async def ensure_member(session, project_id: uuid.UUID, user: User, role: ProjectRole) -> None:
    member = await session.get(ProjectMember, (project_id, user.id))
    if member is None:
        session.add(ProjectMember(project_id=project_id, user_id=user.id, role=role))
        print(f"  {user.email} joined as {role.value}")


async def seed() -> None:
    if settings.demo_user_password is None or settings.demo_write_key is None:
        print("Set DEMO_USER_PASSWORD and DEMO_WRITE_KEY in .env first (README, Setup).")
        sys.exit(1)

    async with SessionLocal() as session:
        password_hash = await hash_password(settings.demo_user_password)
        owner = await ensure_user(session, OWNER_EMAIL, OWNER_NAME, password_hash)
        viewer = await ensure_user(session, VIEWER_EMAIL, VIEWER_NAME, password_hash)

        project = await session.get(Project, DEMO_PROJECT_ID)
        if project is None:
            project = Project(id=DEMO_PROJECT_ID, name=DEMO_PROJECT_NAME, time_zone=DEMO_TIME_ZONE, created_by_id=owner.id)
            session.add(project)
            await session.flush()
            print(f"  created project {DEMO_PROJECT_NAME} ({DEMO_PROJECT_ID})")
        await ensure_member(session, project.id, owner, ProjectRole.OWNER)
        await ensure_member(session, project.id, viewer, ProjectRole.VIEWER)

        key_hash = hash_write_key(settings.demo_write_key)
        key = (await session.scalars(select(WriteKey).where(WriteKey.key_hash == key_hash))).first()
        if key is None:
            session.add(
                WriteKey(
                    project_id=project.id,
                    name=DEMO_KEY_NAME,
                    prefix=shown_prefix(settings.demo_write_key),
                    key_hash=key_hash,
                    created_by_id=owner.id,
                )
            )
            print(f"  added write key {shown_prefix(settings.demo_write_key)}… (DEMO_WRITE_KEY)")
        elif key.project_id != project.id or key.revoked_at is not None:
            print("DEMO_WRITE_KEY belongs to another project or was revoked: put a new key in .env.")
            sys.exit(1)

        await session.commit()

        created = await ensure_partitions(session, clock.utc_now().date())
        await session.commit()
        if created:
            print(f"  created {len(created)} events partitions")
    await engine.dispose()
    print("Demo data ready.")


if __name__ == "__main__":
    asyncio.run(seed())
