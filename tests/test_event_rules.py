"""
The rules for one event (app/domain/events.py), as plain function calls:
no database, no HTTP. Like testing a Kotlin object of pure functions
without Robolectric.
"""

import math
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from app.domain.events import (
    IN_FUTURE,
    INVALID_EVENT,
    INVALID_ID,
    INVALID_NAME,
    INVALID_PROPERTIES,
    INVALID_TIMESTAMP,
    MISSING_IDENTITY,
    TOO_OLD,
    Rejection,
    ValidEvent,
    clock_offset,
    echo_id,
    parse_instant,
    validate_event,
)

NOW = datetime(2026, 12, 5, 12, 0, 30, tzinfo=UTC)
MAX_AGE = timedelta(days=31)
MAX_FUTURE = timedelta(hours=24)


def event(**overrides) -> dict:
    base = {
        "id": "0b7c9a52-2f7e-4c55-9d3a-6f1e2a4b8c01",
        "name": "app_opened",
        "timestamp": "2026-12-05T12:00:20.000Z",
        "anonymousId": "install-1",
    }
    base.update(overrides)
    return {key: value for key, value in base.items() if value is not ...}


def check(raw, offset=timedelta(0)):
    return validate_event(raw, offset, NOW, MAX_AGE, MAX_FUTURE)


def code_of(raw, offset=timedelta(0)) -> str | None:
    outcome = check(raw, offset)
    return outcome.code if isinstance(outcome, Rejection) else None


# --- A good event -----------------------------------------------------------


def test_a_good_event_is_accepted_with_its_fields():
    outcome = check(event(userId="u-42", sessionId="s-1", properties={"plan": "pro", "price": 9.99, "trial": False}))
    assert isinstance(outcome, ValidEvent)
    assert outcome.id == uuid.UUID("0b7c9a52-2f7e-4c55-9d3a-6f1e2a4b8c01")
    assert outcome.ts == datetime(2026, 12, 5, 12, 0, 20, tzinfo=UTC)
    assert outcome.event_date.isoformat() == "2026-12-05"
    assert (outcome.anonymous_id, outcome.user_id, outcome.session_id) == ("install-1", "u-42", "s-1")
    assert outcome.properties == {"plan": "pro", "price": 9.99, "trial": False}


def test_an_uppercase_uuid_is_the_same_event_as_a_lowercase_one():
    # Swift's UUID().uuidString is UPPERCASE; Kotlin's UUID.toString() is lowercase.
    upper = check(event(id="0B7C9A52-2F7E-4C55-9D3A-6F1E2A4B8C01"))
    lower = check(event())
    assert upper.id == lower.id


def test_unknown_fields_are_ignored_so_newer_sdks_keep_working():
    assert isinstance(check(event(screenDensity=3.0, consent={"ads": False})), ValidEvent)


def test_a_missing_properties_object_and_null_both_mean_no_properties():
    assert check(event()).properties == {}
    assert check(event(properties=None)).properties == {}


# --- Clock skew -------------------------------------------------------------


def test_the_phone_clock_error_cancels_out():
    # The phone is 2 hours SLOW: it sent at 10:00:30 (its time); we received at 12:00:30.
    sent_at = datetime(2026, 12, 5, 10, 0, 30, tzinfo=UTC)
    offset = clock_offset(sent_at, NOW)
    assert offset == timedelta(hours=2)
    # It says the event happened at 10:00:20, ten seconds before sending.
    outcome = check(event(timestamp="2026-12-05T10:00:20.000Z"), offset)
    assert outcome.client_ts == datetime(2026, 12, 5, 10, 0, 20, tzinfo=UTC)
    assert outcome.ts == datetime(2026, 12, 5, 12, 0, 20, tzinfo=UTC)  # ten seconds before OUR now


def test_a_fast_clock_is_corrected_the_other_way():
    sent_at = NOW + timedelta(days=3)  # the phone thinks it's 3 days later
    outcome = check(event(timestamp="2026-12-08T12:00:00.000Z"), clock_offset(sent_at, NOW))
    assert outcome.ts == datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC)


def test_the_partition_day_comes_from_the_corrected_time_not_the_phone_clock():
    # A phone with its clock in 2015 would otherwise need a 2015 partition.
    sent_at = datetime(2015, 1, 1, 0, 0, 30, tzinfo=UTC)
    outcome = check(event(timestamp="2015-01-01T00:00:20.000Z"), clock_offset(sent_at, NOW))
    assert outcome.client_ts.year == 2015
    assert outcome.event_date.isoformat() == "2026-12-05"


def test_offsets_other_than_utc_are_converted():
    outcome = check(event(timestamp="2026-12-05T17:00:20+05:00"))
    assert outcome.ts == datetime(2026, 12, 5, 12, 0, 20, tzinfo=UTC)


def test_the_day_is_the_utc_day_even_when_the_phone_is_in_another_zone():
    # 01:00 in Karachi on the 6th is 20:00 UTC on the 5th.
    outcome = check(event(timestamp="2026-12-05T20:00:00Z"), timedelta(0))
    assert outcome.event_date.isoformat() == "2026-12-05"


@pytest.mark.parametrize(
    ("timestamp", "expected"),
    [
        ("2026-11-04T12:00:31Z", None),  # 31 days ago, minus a second: kept
        ("2026-11-04T12:00:29Z", TOO_OLD),  # a second too old
        ("2026-12-06T12:00:30Z", None),  # exactly 24 hours ahead: kept
        ("2026-12-06T12:00:31Z", IN_FUTURE),
    ],
)
def test_too_old_and_in_future_are_judged_on_the_corrected_time(timestamp, expected):
    assert code_of(event(timestamp=timestamp)) == expected


def test_an_event_from_years_ago_by_a_wrong_clock_is_fine_after_correction():
    # The SAME timestamp, from a phone whose clock is 40 days slow: corrected to 10 s ago.
    sent_at = NOW - timedelta(days=40)
    assert code_of(event(timestamp="2026-10-26T12:00:20Z"), clock_offset(sent_at, NOW)) is None


@pytest.mark.parametrize(
    "timestamp",
    [
        1764936020000,  # epoch milliseconds: the classic SDK bug
        "1764936020000",
        True,
        None,
        "2026-12-05",  # a date, no time
        "2026-12-05T12:00:20",  # no offset: which time zone?
        "yesterday",
        "2026-12-05T12:00:20Z" + " " * 40,  # absurdly long
    ],
)
def test_a_timestamp_must_be_iso_8601_with_an_offset(timestamp):
    assert code_of(event(timestamp=timestamp)) == INVALID_TIMESTAMP


def test_a_timestamp_at_the_edge_of_the_calendar_is_a_rejection_not_a_crash():
    # year 1 minus a correction would overflow Python's datetime.
    assert code_of(event(timestamp="0001-01-01T00:00:00Z"), timedelta(days=-1)) == INVALID_TIMESTAMP
    assert code_of(event(timestamp="9999-12-31T23:59:59Z"), timedelta(days=1)) == INVALID_TIMESTAMP


def test_parse_instant_returns_utc():
    assert parse_instant("2026-12-05T17:00:00+05:00") == datetime(2026, 12, 5, 12, 0, tzinfo=UTC)
    assert parse_instant(0) is None


# --- Id, name, identity ------------------------------------------------------


@pytest.mark.parametrize("bad_id", [..., None, 42, "", "not-a-uuid", "0b7c9a52"])
def test_the_id_must_be_a_uuid(bad_id):
    assert code_of(event(id=bad_id)) == INVALID_ID


@pytest.mark.parametrize("name", ["app_opened", "Purchase Completed", "screen:home", "$identify", "v2.checkout-step", "a" * 100])
def test_good_names(name):
    assert code_of(event(name=name)) is None


@pytest.mark.parametrize("name", [..., None, "", " leading", "-dash", "a" * 101, "emoji🎉", "new\nline", "trailing\n", "nul\x00", 7])
def test_bad_names(name):
    assert code_of(event(name=name)) == INVALID_NAME


def test_an_event_needs_someone():
    assert code_of(event(anonymousId=...)) == MISSING_IDENTITY
    assert code_of(event(anonymousId=None)) == MISSING_IDENTITY
    assert code_of(event(anonymousId=..., userId="u-42")) is None


@pytest.mark.parametrize("field", ["anonymousId", "userId", "sessionId"])
@pytest.mark.parametrize("value", ["", "x" * 201, 42, "nul\x00", "\ud800"])
def test_identity_fields_must_be_short_clean_text(field, value):
    assert code_of(event(**{field: value})) == INVALID_EVENT


def test_not_an_object_is_invalid_event():
    for raw in ([], "app_opened", 42, None):
        assert code_of(raw) == INVALID_EVENT


# --- Properties --------------------------------------------------------------


def test_property_values_text_numbers_booleans_and_null():
    outcome = check(event(properties={"s": "x", "i": 3, "f": 2.5, "t": True, "n": None, "big": 2**53, "neg": -(2**53)}))
    assert isinstance(outcome, ValidEvent)


@pytest.mark.parametrize(
    "properties",
    [
        "plan=pro",
        ["plan"],
        {"nested": {"a": 1}},
        {"list": [1, 2]},
        {"huge": 2**53 + 1},
        {"nan": math.nan},
        {"inf": math.inf},
        {"long": "x" * 1025},
        {"": "empty key"},
        {"k" * 101: "long key"},
        {"nul": "a\x00b"},
        {"half": "\ud83d"},  # half of an emoji's UTF-16 pair: valid JSON, not UTF-8
        {f"p{i}": i for i in range(51)},
    ],
)
def test_bad_properties(properties):
    assert code_of(event(properties=properties)) == INVALID_PROPERTIES


def test_fifty_properties_are_fine():
    assert code_of(event(properties={f"p{i}": i for i in range(50)})) is None


# --- echo_id -----------------------------------------------------------------


def test_echo_id_gives_back_what_was_sent_if_it_is_short_text():
    assert echo_id({"id": "ABC"}) == "ABC"
    assert echo_id({"id": 42}) is None
    assert echo_id({"id": "x" * 65}) is None
    assert echo_id("not an object") is None
