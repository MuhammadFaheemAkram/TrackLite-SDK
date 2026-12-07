"""
The rules for ONE event: is it acceptable, and when did it REALLY happen?

Pure Python: no database, no HTTP, no clock of its own (the caller passes
"now"). So every rule is tested with plain function calls
(tests/test_event_rules.py), like a Kotlin `object` of pure functions
tested without Robolectric.


WHY NOT A PYDANTIC MODEL PER EVENT?
-----------------------------------
A Pydantic error fails the WHOLE request (422). For a batch, that's wrong:
one bad event among 100 would send all 100 back to the phone, which would
retry them forever (or drop the 99 good ones). Analytics APIs answer PER
EVENT: 99 ACCEPTED and 1 REJECTED with a reason. So the envelope (sentAt,
context, the list) is a Pydantic model, and each event is checked here,
returning either a `ValidEvent` or a `Rejection`.

A REJECTION IS FINAL. The SDK drops a rejected event instead of retrying
it: the same bytes would be rejected again tomorrow. So only problems IN
THE EVENT are rejections. Problems with the request (bad key, too big,
rate limited, server down) are HTTP errors, and the SDK retries those.


CLOCK SKEW (the same method as Segment and RudderStack)
-------------------------------------------------------
Phone clocks are wrong: set by hand, a dead battery, a trip across time
zones done badly. An event's timestamp comes from that clock. So the
batch also carries `sentAt`: the phone's clock at the moment it SENT.

    offset    = received_at (server clock) - sentAt (phone clock)
    corrected = event timestamp (phone clock) + offset

Example: the phone is 2 hours slow. It tracks an event at "10:00" and
sends at "10:05" (both phone time). The server receives at 12:05:
offset = +2 h, corrected = 12:00. The ERROR of the phone clock cancels out,
whatever it is. What's left is the network delay (milliseconds), which we
accept.

Then two sanity rules on the CORRECTED time:
  - older than 31 days: TOO_OLD (the partitions, and every report, end there)
  - more than 1 day in the future: IN_FUTURE (a bug, not a wrong clock:
    the offset already fixed the clock)
"""

import math
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

# --- The rejection codes (the SDK can show them in its debug log) ----------
INVALID_EVENT = "INVALID_EVENT"  # not an object, or a field of the wrong type
INVALID_ID = "INVALID_ID"  # id missing or not a UUID
INVALID_NAME = "INVALID_NAME"
INVALID_TIMESTAMP = "INVALID_TIMESTAMP"  # missing, a number, no offset, not a date
TOO_OLD = "TOO_OLD"
IN_FUTURE = "IN_FUTURE"
MISSING_IDENTITY = "MISSING_IDENTITY"  # neither anonymousId nor userId
INVALID_PROPERTIES = "INVALID_PROPERTIES"
# Phase 6: the project's tracking plan is in BLOCK mode and the event doesn't
# match it (app/domain/tracking_plan.py). Final, like every rejection.
PLAN_VIOLATION = "PLAN_VIOLATION"
# Phase 7: the project's SDK config (app/domain/sdk_config.py). The kill
# switch is off: every event is refused (an SDK that reads the config drops
# its queue anyway). Or this event NAME is blocked.
SDK_DISABLED = "SDK_DISABLED"
EVENT_BLOCKED = "EVENT_BLOCKED"

REJECTION_CODES = (
    INVALID_EVENT,
    INVALID_ID,
    INVALID_NAME,
    INVALID_TIMESTAMP,
    TOO_OLD,
    IN_FUTURE,
    MISSING_IDENTITY,
    INVALID_PROPERTIES,
    PLAN_VIOLATION,
    SDK_DISABLED,
    EVENT_BLOCKED,
)

# --- The limits ----------------------------------------------------------
# A name: letters, digits and _ . : $ - and spaces, 1 to 100 characters, not
# starting with a space or punctuation ("Purchase Completed", "screen:home",
# "$identify" for the SDK's own events later).
# fullmatch(), not match(): with match(), "$" also matches BEFORE a final
# newline, so "app_opened\n" would pass.
EVENT_NAME = re.compile(r"[A-Za-z0-9_$][A-Za-z0-9_ .:$-]{0,99}")
MAX_IDENTITY_LENGTH = 200
MAX_SESSION_ID_LENGTH = 100
MAX_PROPERTIES = 50
MAX_PROPERTY_KEY_LENGTH = 100
MAX_PROPERTY_STRING_LENGTH = 1024
# The biggest integer a JavaScript dashboard (a double) can hold exactly.
MAX_SAFE_INTEGER = 2**53
MAX_TIMESTAMP_TEXT = 40
# How much of an invalid id is echoed back in the result.
MAX_ECHOED_ID = 64


@dataclass(frozen=True)
class ValidEvent:
    """An event that passed every rule, ready to be stored."""

    id: uuid.UUID
    name: str
    client_ts: datetime  # as sent, by the phone's clock
    ts: datetime  # corrected
    event_date: date  # the UTC day of `ts`: which partition it goes to
    anonymous_id: str | None
    user_id: str | None
    session_id: str | None
    properties: dict[str, Any]


@dataclass(frozen=True)
class Rejection:
    code: str
    message: str


def is_clean_text(value: str) -> bool:
    """
    False for text PostgreSQL can't store:
      - a NUL character (\\u0000): text and jsonb both refuse it;
      - a lone half of a UTF-16 pair ("\\ud800", valid in JSON, not in UTF-8).
    Without this check, both would be a 500 at INSERT time.
    """
    if "\x00" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def parse_instant(value: object) -> datetime | None:
    """
    "2026-12-05T09:30:00.123Z" or "...+05:00" -> an aware datetime in UTC.
    None for anything else: a number (epoch ms is the classic SDK bug), a
    date without a time, a time without an offset ("which time zone?").
    """
    if not isinstance(value, str) or len(value) > MAX_TIMESTAMP_TEXT:
        return None
    try:
        parsed = datetime.fromisoformat(value)  # Python 3.11+ reads "Z" too
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def clock_offset(sent_at: datetime, received_at: datetime) -> timedelta:
    """How far the phone's clock is BEHIND the server's (negative if ahead), plus the network delay."""
    return received_at - sent_at


def echo_id(raw: object) -> str | None:
    """The id to put in this event's result: as the SDK sent it, so it can match it."""
    if isinstance(raw, dict):
        value = raw.get("id")
        if isinstance(value, str) and len(value) <= MAX_ECHOED_ID:
            return value
    return None


def _optional_text(raw: dict, field: str, max_length: int) -> tuple[str | None, str | None]:
    """(value, None) or (None, error). Absent and null both mean "not given"."""
    value = raw.get(field)
    if value is None:
        return None, None
    if not isinstance(value, str) or not 1 <= len(value) <= max_length or not is_clean_text(value):
        return None, f"{field} must be text of 1 to {max_length} characters"
    return value, None


def _check_properties(value: object) -> tuple[dict[str, Any] | None, str | None]:
    """Flat key -> string / number / true / false / null. No nesting (yet)."""
    if value is None:
        return {}, None
    if not isinstance(value, dict):
        return None, "properties must be an object"
    if len(value) > MAX_PROPERTIES:
        return None, f"At most {MAX_PROPERTIES} properties per event"
    for key, item in value.items():
        if not 1 <= len(key) <= MAX_PROPERTY_KEY_LENGTH or not is_clean_text(key):
            return None, f"Property names must be 1 to {MAX_PROPERTY_KEY_LENGTH} characters"
        # bool BEFORE int: in Python, True is an int.
        if item is None or isinstance(item, bool):
            continue
        if isinstance(item, int):
            if abs(item) > MAX_SAFE_INTEGER:
                return None, f"Property {key!r}: integers must be between -2^53 and 2^53"
            continue
        if isinstance(item, float):
            if not math.isfinite(item):
                return None, f"Property {key!r}: numbers must be finite"
            continue
        if isinstance(item, str):
            if len(item) > MAX_PROPERTY_STRING_LENGTH or not is_clean_text(item):
                return None, f"Property {key!r}: text must be at most {MAX_PROPERTY_STRING_LENGTH} characters"
            continue
        return None, f"Property {key!r}: use text, a number, true/false or null (no objects or lists)"
    return value, None


def validate_event(
    raw: object,
    offset: timedelta,
    received_at: datetime,
    max_age: timedelta,
    max_future: timedelta,
) -> ValidEvent | Rejection:
    """
    Check one event of a batch. Returns the stored form, or the reason it's refused.

    `offset` is clock_offset(sentAt, received_at), the same for every event
    of the batch. The checks run in a fixed order and stop at the first
    problem, so a result has ONE code.
    """
    if not isinstance(raw, dict):
        return Rejection(INVALID_EVENT, "Each event must be a JSON object")

    # 1. The id: made by the SDK, a UUID. Stored lowercase (uuid.UUID), so
    #    "ABC…" and "abc…" are the same event.
    raw_id = raw.get("id")
    try:
        if not isinstance(raw_id, str):
            raise ValueError
        event_id = uuid.UUID(raw_id)
    except ValueError:
        return Rejection(INVALID_ID, "id must be a UUID made by the SDK")

    # 2. The name.
    name = raw.get("name")
    if not isinstance(name, str) or not EVENT_NAME.fullmatch(name):
        return Rejection(
            INVALID_NAME,
            "name must be 1 to 100 letters, digits, spaces or _ . : $ -, starting with a letter, digit, _ or $",
        )

    # 3. The time, then the clock-skew correction, then the two sanity rules.
    client_ts = parse_instant(raw.get("timestamp"))
    if client_ts is None:
        return Rejection(INVALID_TIMESTAMP, 'timestamp must be ISO-8601 with an offset, e.g. "2026-12-05T09:30:00.123Z"')
    try:
        corrected = client_ts + offset
    except OverflowError:  # year 1 minus a day, year 9999 plus one
        return Rejection(INVALID_TIMESTAMP, "timestamp is out of range")
    if corrected < received_at - max_age:
        return Rejection(TOO_OLD, f"Events older than {max_age.days} days are not accepted")
    if corrected > received_at + max_future:
        return Rejection(IN_FUTURE, "The event is in the future, even after correcting the phone's clock")

    # 4. Who: the install's anonymous id, the app's user id, or both.
    anonymous_id, error = _optional_text(raw, "anonymousId", MAX_IDENTITY_LENGTH)
    if error:
        return Rejection(INVALID_EVENT, error)
    user_id, error = _optional_text(raw, "userId", MAX_IDENTITY_LENGTH)
    if error:
        return Rejection(INVALID_EVENT, error)
    if anonymous_id is None and user_id is None:
        return Rejection(MISSING_IDENTITY, "An event needs an anonymousId, a userId or both")
    session_id, error = _optional_text(raw, "sessionId", MAX_SESSION_ID_LENGTH)
    if error:
        return Rejection(INVALID_EVENT, error)

    # 5. Properties.
    properties, error = _check_properties(raw.get("properties"))
    if error:
        return Rejection(INVALID_PROPERTIES, error)

    # Unknown fields are IGNORED, not refused: a newer SDK may send fields
    # this server doesn't know yet, and its events must still be accepted.
    return ValidEvent(
        id=event_id,
        name=name,
        client_ts=client_ts,
        ts=corrected,
        event_date=corrected.astimezone(UTC).date(),
        anonymous_id=anonymous_id,
        user_id=user_id,
        session_id=session_id,
        properties=properties,
    )
