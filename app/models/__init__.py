"""
Every model, imported in one place.

Importing `app.models` registers every table on Base.metadata, which is what
Alembic's autogenerate and the tests' create_all() read.
"""

from app.models.base import Base
from app.models.enums import ProjectRole
from app.models.event import EVENT_PARTITION_PREFIX, Event, EventContext
from app.models.ingest_stats import IngestStats
from app.models.project import Project, ProjectMember
from app.models.rate_limit import RateLimitCounter
from app.models.refresh_token import RefreshToken
from app.models.user import User
from app.models.write_key import WRITE_KEY_PREFIX, WriteKey

__all__ = [
    "Base",
    "EVENT_PARTITION_PREFIX",
    "Event",
    "EventContext",
    "IngestStats",
    "Project",
    "ProjectMember",
    "ProjectRole",
    "RateLimitCounter",
    "RefreshToken",
    "User",
    "WRITE_KEY_PREFIX",
    "WriteKey",
]
