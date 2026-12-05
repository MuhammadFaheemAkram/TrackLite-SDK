"""
Response shapes for people, their timelines and their sessions (Phase 3).

PAGES
-----
Long lists come in pages with an opaque `nextCursor` (keyset pagination,
as in DevJourney's notes): pass it back as `?cursor=` for the next page;
`null` means there is no next page. Never OFFSET: new events arrive all the
time, and OFFSET would repeat or skip rows between two page loads.

FRESHNESS
---------
People and sessions are built by the worker a couple of minutes after the
events arrive (app/services/derive_service.py). `processedUntil` says how
far: every event received up to that moment is included. `null` = the
worker has never run. (The TIMELINE reads raw events, so it is always up
to date for the installs and user id a person already has.)
"""

import uuid
from typing import Any

from pydantic import Field

from app.models import SessionSource
from app.schemas.common import CamelModel, UtcDateTime


class InstallResponse(CamelModel):
    """One install (anonymous id) of a person: a phone, a tablet, a reinstall."""

    anonymous_id: str
    first_seen_at: UtcDateTime
    last_seen_at: UtcDateTime


class PersonSummary(CamelModel):
    id: int
    user_id: str | None = Field(description="The app's own user id; null for someone who never logged in.")
    first_seen_at: UtcDateTime
    last_seen_at: UtcDateTime


class PersonResponse(PersonSummary):
    """GET /people/{id}. If you asked for a merged-away id, this is the person it went into."""

    installs: list[InstallResponse] = Field(description="Most recently seen first (at most 100).")
    merged_ids: list[int] = Field(description="Earlier person ids that were merged into this one.")


class PeoplePage(CamelModel):
    items: list[PersonSummary]
    next_cursor: str | None
    processed_until: UtcDateTime | None


class EventContextSummary(CamelModel):
    sdk_name: str
    sdk_version: str
    app_version: str | None
    os: str | None
    os_version: str | None
    device_model: str | None


class TimelineEvent(CamelModel):
    id: uuid.UUID
    name: str
    timestamp: UtcDateTime = Field(description="When it happened (the phone's time, corrected for clock skew).")
    received_at: UtcDateTime
    anonymous_id: str | None
    user_id: str | None
    session_id: str | None
    properties: dict[str, Any]
    context: EventContextSummary | None


class TimelinePage(CamelModel):
    items: list[TimelineEvent]
    next_cursor: str | None


class SessionResponse(CamelModel):
    id: int
    source: SessionSource
    sdk_session_id: str | None
    anonymous_id: str | None
    user_id: str | None
    started_at: UtcDateTime
    ended_at: UtcDateTime
    duration_seconds: float = Field(description="From the first event to the last one. 0 for a one-event session.")
    event_count: int


class SessionPage(CamelModel):
    items: list[SessionResponse]
    next_cursor: str | None
    processed_until: UtcDateTime | None
