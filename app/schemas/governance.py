"""
Request / response shapes of Phase 6: the tracking plan, its violations,
the PII rules, the day archives and the data requests.
"""

import uuid
from datetime import date
from typing import Annotated

from pydantic import Field, StringConstraints, field_validator, model_validator

from app.domain.events import EVENT_NAME, MAX_PROPERTY_KEY_LENGTH, is_clean_text
from app.domain.pii import MAX_RULES, PiiAction, is_valid_pattern
from app.domain.tracking_plan import PropertyType, ViolationKind
from app.models.enums import DataRequestKind, DataRequestStatus, TrackingPlanMode
from app.schemas.common import CamelModel, EventNameText, UtcDateTime

MIN_RETENTION_DAYS = 35  # the 31 days ingest accepts, plus a margin: never delete a day that can still grow
MAX_RETENTION_DAYS = 400
MAX_PLAN_EVENTS = 500
MAX_PLAN_PROPERTIES = 50
MAX_VIOLATION_DAYS = 92

RetentionDays = Annotated[int, Field(ge=MIN_RETENTION_DAYS, le=MAX_RETENTION_DAYS)]
Identifier = Annotated[str, StringConstraints(min_length=1, max_length=200)]


# ---------------------------------------------------------------- tracking plan


class PlannedPropertySpec(CamelModel):
    type: PropertyType = Field(description='"string", "number" or "boolean". A number may arrive as text ("12.5").')
    # Strict (Phase 8): 0 or "yes" is a client bug, not False / True.
    required: bool = Field(default=False, strict=True, description="Missing or null counts as MISSING_PROPERTY.")


class PlannedEventSpec(CamelModel):
    name: EventNameText = Field(examples=["purchase"])
    description: Annotated[str, StringConstraints(max_length=500)] | None = None
    properties: dict[str, PlannedPropertySpec] = Field(
        default_factory=dict,
        max_length=MAX_PLAN_PROPERTIES,
        examples=[{"plan": {"type": "string", "required": True}, "amount": {"type": "number"}}],
    )

    @field_validator("name")
    @classmethod
    def a_valid_event_name(cls, value: str) -> str:
        if not EVENT_NAME.fullmatch(value):
            raise ValueError("an event name as the SDK may send it: 1 to 100 letters, digits, spaces or _ . : $ -")
        return value

    @field_validator("properties")
    @classmethod
    def valid_property_keys(cls, value: dict[str, PlannedPropertySpec]) -> dict[str, PlannedPropertySpec]:
        for key in value:
            if not key or len(key) > MAX_PROPERTY_KEY_LENGTH or not is_clean_text(key):
                raise ValueError(f"property key {key!r}: 1 to {MAX_PROPERTY_KEY_LENGTH} characters")
        return value


class TrackingPlan(CamelModel):
    """GET and PUT /projects/{id}/tracking-plan: the WHOLE plan, and what ingestion does with it."""

    mode: TrackingPlanMode = Field(description="OFF (not checked), FLAG (counted) or BLOCK (rejected).")
    events: list[PlannedEventSpec] = Field(default_factory=list, max_length=MAX_PLAN_EVENTS)

    @model_validator(mode="after")
    def names_are_unique(self) -> "TrackingPlan":
        names = [event.name for event in self.events]
        if len(names) != len(set(names)):
            raise ValueError("each event may appear once in the plan")
        return self


class ViolationCount(CamelModel):
    event_name: str
    kind: ViolationKind
    property: str = Field(description='"" for UNPLANNED_EVENT.')
    count: int = Field(description="Events with this violation in the range (stored or blocked).")
    blocked: int = Field(description="Of which REJECTED (BLOCK mode).")


class ViolationReport(CamelModel):
    first: date = Field(serialization_alias="from")
    last: date = Field(serialization_alias="to")
    mode: TrackingPlanMode
    violations: list[ViolationCount] = Field(description="Most frequent first. Copied from Redis every minute: up to a minute behind.")


# ---------------------------------------------------------------- PII rules


class PiiRuleSpec(CamelModel):
    pattern: str = Field(examples=["*email*"], description="A property key, lower case; * = any characters.")
    action: PiiAction = Field(description="DROP: the key is removed. HASH: the value becomes h:<HMAC>.")

    @field_validator("pattern")
    @classmethod
    def a_valid_pattern(cls, value: str) -> str:
        if not is_valid_pattern(value):
            raise ValueError("lower-case letters, digits, _ . : $ - space and *, not only *")
        return value


class PiiRules(CamelModel):
    """GET and PUT /projects/{id}/pii-rules. The first matching rule wins."""

    rules: list[PiiRuleSpec] = Field(max_length=MAX_RULES)


# ---------------------------------------------------------------- archives


class ArchiveResponse(CamelModel):
    day: date = Field(description="The UTC day the events were filed under (their partition).")
    events: int
    bytes: int
    sha256: str = Field(description="Of the .ndjson.gz file, to check a download.")
    created_at: UtcDateTime
    deleted_at: UtcDateTime | None = Field(description="When the day's raw events left PostgreSQL (null: still there too).")
    rewritten_at: UtcDateTime | None = Field(description="A DELETE data request removed a person's events from it.")


class RetentionStatus(CamelModel):
    """GET /projects/{id}/archives: what is kept where."""

    retention_days: int
    events_kept_from: date | None = Field(
        description="Raw events of the days before this one were deleted from PostgreSQL; they are in the archives. "
        "null: nothing deleted yet."
    )
    archives: list[ArchiveResponse] = Field(description="Newest first, at most 400.")


# ---------------------------------------------------------------- data requests


class DataRequestCreate(CamelModel):
    """POST /projects/{id}/data-requests (OWNER). Name the person as the app knows them: one of the two."""

    kind: DataRequestKind
    user_id: Identifier | None = None
    anonymous_id: Identifier | None = None

    @model_validator(mode="after")
    def exactly_one_subject(self) -> "DataRequestCreate":
        if (self.user_id is None) == (self.anonymous_id is None):
            raise ValueError("give either userId or anonymousId")
        return self


class DataRequestResponse(CamelModel):
    id: uuid.UUID
    kind: DataRequestKind
    status: DataRequestStatus
    user_id: str | None = Field(description="Cleared when a DELETE is done (subjectHash stays).")
    anonymous_id: str | None
    subject_hash: str = Field(
        description="HMAC-SHA256 of the subject with the project's secret: proof of what a DELETE was about, "
        "without keeping the identifier (and not reversible by hashing guessed ids)."
    )
    attempts: int
    error: str | None
    people: int | None = Field(description="People found (a person merged from installs counts once per row).")
    events: int | None = Field(description="Events exported / deleted from PostgreSQL.")
    archived_events: int | None = Field(description="Events exported / deleted from the day archives.")
    file_bytes: int | None
    file_sha256: str | None
    expires_at: UtcDateTime | None = Field(description="EXPORT: the file can be downloaded until then.")
    created_at: UtcDateTime
    started_at: UtcDateTime | None
    finished_at: UtcDateTime | None
