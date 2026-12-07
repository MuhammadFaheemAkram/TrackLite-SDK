"""
Every model, imported in one place.

Importing `app.models` registers every table on Base.metadata, which is what
Alembic's autogenerate and the tests' create_all() read.
"""

from app.models.app_session import AppSession
from app.models.base import Base
from app.models.enums import DataRequestKind, DataRequestStatus, ProjectRole, SessionSource, TrackingPlanMode
from app.models.event import EVENT_PARTITION_PREFIX, Event, EventContext
from app.models.governance import DataRequest, EventArchive, SchemaViolation, TrackingPlanEvent
from app.models.ingest_stats import IngestStats
from app.models.person import Identity, Person
from app.models.project import Project, ProjectMember
from app.models.rate_limit import RateLimitCounter
from app.models.refresh_token import RefreshToken
from app.models.sdk_control import SdkConfigVersion, VolumeAlert
from app.models.rollups import RollupDailyEventPeople, RollupDailyPeople, RollupHourly, RollupRebuild
from app.models.user import User
from app.models.watermark import Watermark
from app.models.write_key import WRITE_KEY_PREFIX, WriteKey

__all__ = [
    "AppSession",
    "Base",
    "DataRequest",
    "DataRequestKind",
    "DataRequestStatus",
    "EVENT_PARTITION_PREFIX",
    "Event",
    "EventArchive",
    "EventContext",
    "Identity",
    "IngestStats",
    "Person",
    "Project",
    "ProjectMember",
    "ProjectRole",
    "RateLimitCounter",
    "RefreshToken",
    "SdkConfigVersion",
    "VolumeAlert",
    "RollupDailyEventPeople",
    "RollupDailyPeople",
    "RollupHourly",
    "RollupRebuild",
    "SchemaViolation",
    "SessionSource",
    "TrackingPlanEvent",
    "TrackingPlanMode",
    "User",
    "Watermark",
    "WRITE_KEY_PREFIX",
    "WriteKey",
]
