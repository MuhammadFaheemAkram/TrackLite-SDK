"""
Enumerations stored in the database.

Stored as PostgreSQL ENUM types (like RoamReady): the database itself refuses
a value that isn't in the list, so a typo in code can't write "OWENR".
"""

import enum


class ProjectRole(str, enum.Enum):
    """
    What a dashboard user may do in ONE project (app/models/project.py).

        OWNER    everything: rename the project, manage write keys and members,
                 and (later) change the tracking plan, retention and SDK config
        VIEWER   read: the project, its charts and queries (Phases 4-5).
                 Never the write keys: a viewer doesn't need them.

    Ordered: OWNER can do everything VIEWER can (app/services/project_access.py).
    """

    OWNER = "OWNER"
    VIEWER = "VIEWER"


class SessionSource(str, enum.Enum):
    """
    Where a session's boundaries came from (app/domain/sessions.py).

        SDK        the events carried the SDK's sessionId: grouped by it
        INFERRED   no sessionId: the server cut the install's events at 30-minute gaps
    """

    SDK = "SDK"
    INFERRED = "INFERRED"


class TrackingPlanMode(str, enum.Enum):
    """
    What ingestion does with events that don't match the project's tracking
    plan (Phase 6, app/domain/tracking_plan.py).

        OFF     the plan is documentation only; nothing is checked
        FLAG    every event is stored; mismatches are COUNTED (schema_violations)
        BLOCK   unplanned events and events with a wrong or missing property
                are REJECTED (PLAN_VIOLATION); unplanned PROPERTIES are
                removed from the event, which is kept. Counted as well.
    """

    OFF = "OFF"
    FLAG = "FLAG"
    BLOCK = "BLOCK"


class DataRequestKind(str, enum.Enum):
    """A privacy request about ONE person (Phase 6, app/services/data_request_service.py)."""

    EXPORT = "EXPORT"  # everything stored about them, as one file
    DELETE = "DELETE"  # all of it removed: events, archives, people, sessions, rollup rows


class DataRequestStatus(str, enum.Enum):
    """PENDING -> RUNNING -> DONE or FAILED. The worker picks PENDING ones every minute."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"
