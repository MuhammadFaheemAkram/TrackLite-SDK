"""
Request / response shapes for projects, their write keys and their members.
"""

import uuid
from typing import Annotated

from pydantic import ConfigDict, Field, StringConstraints

from app.models import ProjectRole
from app.schemas.auth import Email
from app.schemas.common import CamelModel, TimeZoneName, UtcDateTime

ProjectName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=2, max_length=80)]
KeyName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=60)]


# ---------------------------------------------------------------- projects


class ProjectCreate(CamelModel):
    """POST /projects. You become its OWNER, and it starts with one write key."""

    model_config = ConfigDict(extra="forbid")

    name: ProjectName = Field(examples=["SpendWise Android"])
    time_zone: TimeZoneName = Field(
        default="UTC",
        examples=["Asia/Karachi"],
        description="Where a reporting DAY starts and ends (from Phase 4, every daily chart).",
    )


class ProjectUpdate(CamelModel):
    """PATCH /projects/{id} (OWNER). Send only what changes."""

    model_config = ConfigDict(extra="forbid")

    name: ProjectName | None = None
    time_zone: TimeZoneName | None = None
    retention_days: int | None = Field(
        default=None,
        ge=35,
        le=400,
        description="Phase 6: days of RAW events kept (35-400). Older days are archived to files, then deleted. Charts (rollups) are kept.",
    )


class ProjectResponse(CamelModel):
    """A project, as seen by one member: `role` is YOUR role in it."""

    id: uuid.UUID
    name: str
    time_zone: str
    retention_days: int
    role: ProjectRole
    created_at: UtcDateTime


# ---------------------------------------------------------------- write keys


class WriteKeyCreate(CamelModel):
    """POST /projects/{id}/keys (OWNER)."""

    model_config = ConfigDict(extra="forbid")

    name: KeyName = Field(examples=["Android 2.3 release"])


class WriteKeyResponse(CamelModel):
    """A write key WITHOUT its secret: only the prefix, to tell keys apart."""

    id: uuid.UUID
    name: str
    prefix: str = Field(examples=["tl_live_9fQx"], description="The first characters of the key.")
    active: bool = Field(validation_alias="is_active")
    created_at: UtcDateTime
    last_used_at: UtcDateTime | None = Field(description="Updated at most once an hour: 'is anything still sending with it?'")
    revoked_at: UtcDateTime | None


class WriteKeyCreated(WriteKeyResponse):
    """
    The ONLY answer that ever contains the whole key. The server keeps a hash
    of it, so it can't show it again: copy it into the app's config now.
    """

    key: str = Field(examples=["tl_live_9fQxv2Lk3t0aWq8yR1zN5bC7dE4fG6hJ"])


class ProjectCreated(CamelModel):
    """POST /projects: the new project and its first write key (shown once)."""

    project: ProjectResponse
    write_key: WriteKeyCreated


# ---------------------------------------------------------------- members


class MemberAdd(CamelModel):
    """POST /projects/{id}/members (OWNER): someone who already has a TrackLite account."""

    model_config = ConfigDict(extra="forbid")

    email: Email = Field(examples=["omar@example.com"])
    role: ProjectRole = ProjectRole.VIEWER


class MemberUpdate(CamelModel):
    """PATCH /projects/{id}/members/{userId} (OWNER)."""

    model_config = ConfigDict(extra="forbid")

    role: ProjectRole


class MemberResponse(CamelModel):
    user_id: uuid.UUID
    name: str
    email: str
    role: ProjectRole
    joined_at: UtcDateTime
