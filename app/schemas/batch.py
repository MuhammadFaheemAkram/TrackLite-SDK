"""
POST /v1/batch: what the SDKs send and what they get back (Phase 2).

    {
      "sentAt": "2026-12-05T12:00:30.000Z",          the phone's clock, at sending
      "context": {                                   the same for every event of the batch
        "sdkName": "tracklite-android", "sdkVersion": "1.0.0",
        "appVersion": "2.3.0", "appBuild": "41",
        "os": "Android", "osVersion": "15",
        "deviceModel": "Pixel 9", "deviceManufacturer": "Google",
        "locale": "en-PK", "timeZone": "Asia/Karachi"
      },
      "events": [
        {"id": "…uuid…", "name": "purchase_completed", "timestamp": "2026-12-05T12:00:01.250Z",
         "anonymousId": "…install id…", "userId": "u-42", "sessionId": "…",
         "properties": {"plan": "pro"}}
      ]
    }

TWO LEVELS OF VALIDATION
  - The ENVELOPE (sentAt, context, that `events` is a list): this Pydantic
    model. If it's wrong, the SDK itself is broken: 422 for the whole request.
  - Each EVENT: app/domain/events.py, one result per event. `events` is
    typed `list[Any]` on purpose, so one bad event can't fail the others.

Result for each event, IN THE ORDER SENT (results[i] is events[i]):
    ACCEPTED    stored
    DUPLICATE   already stored (a retry): the SDK treats it as sent
    REJECTED    refused for good, with a `code`: the SDK drops it, no retry
"""

from enum import StrEnum
from typing import Annotated, Any

from pydantic import AfterValidator, AwareDatetime, BeforeValidator, ConfigDict, Field, StringConstraints

from app.domain.events import REJECTION_CODES, is_clean_text
from app.schemas.common import CamelModel


def _refuse_non_iso(value: object) -> object:
    """sentAt must be ISO-8601 text. A NUMBER (epoch ms, the classic SDK bug) is refused, not guessed."""
    if not isinstance(value, str):
        raise ValueError('Use an ISO-8601 date-time with its offset, e.g. "2026-12-05T12:00:30.000Z"')
    return value


def _clean(value: str | None) -> str | None:
    if value is not None and not is_clean_text(value):
        raise ValueError("Text can't contain NUL or broken UTF-16 characters")
    return value


def _text(max_length: int) -> Any:
    return Annotated[str, StringConstraints(min_length=1, max_length=max_length), AfterValidator(_clean)]


# Text of 1 to N characters, without NUL / broken UTF-16 (PostgreSQL can't store those).
Text30 = _text(30)
Text35 = _text(35)
Text50 = _text(50)
Text64 = _text(64)
Text100 = _text(100)


class BatchContext(CamelModel):
    """
    Where the batch comes from. Stored ONCE per distinct combination
    (event_contexts), not on every event.

    Unknown fields are IGNORED (a newer SDK may add some). Only the SDK's
    name and version are required: everything else depends on what the
    platform lets the SDK read.
    """

    model_config = ConfigDict(extra="ignore")

    sdk_name: Text50 = Field(examples=["tracklite-android"])
    sdk_version: Text30 = Field(examples=["1.0.0"])
    app_version: Text50 | None = Field(default=None, examples=["2.3.0"])
    app_build: Text50 | None = Field(default=None, examples=["41"])
    os: Text30 | None = Field(default=None, examples=["Android"])
    os_version: Text30 | None = Field(default=None, examples=["15"])
    device_model: Text100 | None = Field(default=None, examples=["Pixel 9"])
    device_manufacturer: Text100 | None = Field(default=None, examples=["Google"])
    locale: Text35 | None = Field(default=None, examples=["en-PK"])
    time_zone: Text64 | None = Field(default=None, examples=["Asia/Karachi"])


class BatchRequest(CamelModel):
    model_config = ConfigDict(extra="ignore")

    sent_at: Annotated[AwareDatetime, BeforeValidator(_refuse_non_iso)] = Field(
        description="The phone's clock when this request was SENT (not when the events happened). "
        "Used to correct the phone's clock skew: ts = timestamp + (server time - sentAt)."
    )
    context: BatchContext
    events: list[Any] = Field(
        description="Up to 100 events. Each one is checked on its own: see `results` in the answer. "
        "Event fields: id (UUID, made by the SDK), name, timestamp (ISO-8601 with offset), "
        "anonymousId and/or userId, sessionId, properties (flat: text, number, true/false, null)."
    )


class EventStatus(StrEnum):
    ACCEPTED = "ACCEPTED"
    DUPLICATE = "DUPLICATE"
    REJECTED = "REJECTED"


class EventResult(CamelModel):
    # The id as the SDK sent it; LEFT OUT when it wasn't a short string (the
    # response drops null fields). Phase 8: the schema said "required", the
    # answer didn't have it: found by Schemathesis (response_schema_conformance).
    # The SDK matches results by position, not by id.
    id: str | None = None
    status: EventStatus
    # Only for REJECTED.
    code: str | None = Field(default=None, description=f"One of: {', '.join(REJECTION_CODES)}.")
    message: str | None = None


class BatchResponse(CamelModel):
    accepted: int
    duplicates: int
    rejected: int
    results: list[EventResult] = Field(description="One per event sent, in the same order.")
