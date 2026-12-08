"""
Building blocks shared by all schemas (carried over from RoamReady).

DATES ON THE WIRE
-----------------
Every instant leaves the API as ISO-8601 in UTC: "2026-12-05T09:30:00.123Z".
PostgreSQL returns TIMESTAMPTZ values as aware datetimes in UTC (the engine
sets the session time zone, app/core/database.py), and `UtcDateTime` below
writes them with a "Z". The client parses that into an Instant / Date and
formats it in ITS OWN time zone. The server never sends pre-formatted text
like "2h ago".

Phase 2 adds the INPUT side for events (the SDKs' timestamps), with the
same rule: ISO-8601 with an offset, never a bare number.
"""

import re
from datetime import UTC, date, datetime
from typing import Annotated
from zoneinfo import available_timezones

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, PlainSerializer, StringConstraints, WithJsonSchema
from pydantic.alias_generators import to_camel


class CamelModel(BaseModel):
    """
    snake_case in Python (`time_zone`), camelCase in JSON (`timeZone`), the
    keys the Android and iOS DTOs use. Converted automatically both ways.

      from_attributes=True  -> can be built straight from a SQLAlchemy object
      populate_by_name=True -> snake_case input also accepted (handy in tests)
    """

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        from_attributes=True,
    )


def _as_utc_z(value: datetime) -> str:
    """2026-12-05 09:30:00.123+00:00 -> "2026-12-05T09:30:00.123Z" (milliseconds, UTC, "Z")."""
    if value.tzinfo is None:
        raise ValueError("Naive datetime reached the API: every instant must be timezone-aware")
    utc = value.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


# Out: always "YYYY-MM-DDTHH:MM:SS.mmmZ". Milliseconds: both platforms' ISO
# parsers handle them (java.time.Instant.parse; ISO8601FormatStyle with
# fractional seconds on iOS), and the SDKs' own timestamps are milliseconds.
UtcDateTime = Annotated[datetime, PlainSerializer(_as_utc_z, return_type=str)]


# Loaded once: the set of IANA names this Python knows ("Asia/Karachi", ...).
KNOWN_TIME_ZONES = available_timezones()


def check_time_zone(value: str) -> str:
    if value not in KNOWN_TIME_ZONES:
        raise ValueError("Unknown time zone. Use an IANA name such as Asia/Karachi or Europe/London")
    return value


TimeZoneName = Annotated[str, StringConstraints(strip_whitespace=True, max_length=64), AfterValidator(check_time_zone)]


# A DAY, as "2026-12-05" and nothing else (Phase 8). Pydantic's lax mode also
# reads a NUMBER as seconds since 1970: `?to=0` became 1970-01-01 and the
# query answered 31 empty days instead of a 422 (found by Schemathesis:
# "schema-violating request accepted"). A dashboard that sends a number
# has a bug; tell it.
ISO_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


def _iso_day_only(value: object) -> object:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value  # already a day (built in Python, e.g. by a test)
    if isinstance(value, str) and ISO_DAY.fullmatch(value):
        return value  # Pydantic turns it into a date (and checks it exists)
    raise ValueError("a day as YYYY-MM-DD")


IsoDay = Annotated[date, BeforeValidator(_iso_day_only)]


# AN EVENT NAME in a request body (blocked events, the tracking plan). The
# rule itself is checked by each model's validator (with a message that says
# what is allowed); this puts the same rule IN THE SCHEMA, so a client
# generator or a fuzzer knows "" or "bad name!" is wrong before sending it
# (Phase 8: Schemathesis sent "" and was surprised by the 422).
def _event_name_schema() -> dict:
    from app.domain.events import EVENT_NAME  # the rule POST /v1/batch applies

    return {"type": "string", "minLength": 1, "maxLength": 100, "pattern": f"^{EVENT_NAME.pattern}$"}


EventNameText = Annotated[str, WithJsonSchema(_event_name_schema())]


# A WHOLE NUMBER from JSON, as JSON Schema means it (Phase 8): 900 and 900.0
# are both the integer 900 (JSON has one number type), but true and "900" are
# not numbers. Pydantic's lax int takes all four; its strict int refuses
# 900.0, which a schema-following client may send (found by Schemathesis
# after the first fix). This takes the first two only.
def _number_not_bool_or_text(value: object) -> object:
    if isinstance(value, (bool, str, bytes)):
        raise ValueError("a number, not text or true/false")
    return value


JsonInt = Annotated[int, BeforeValidator(_number_not_bool_or_text)]
