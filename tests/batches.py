"""
Building POST /v1/batch bodies in tests.

    batch = make_batch([make_event("app_opened"), make_event("purchase", properties={"plan": "pro"})])
    response = await sdk.post(f"{SDK}/batch", json=batch)

Defaults: every event happened 10 seconds before the frozen "now"
(2026-12-05 12:00:30 UTC), and the batch was sent AT the frozen now by a
phone whose clock is right (so the skew correction is 0).
"""

import uuid
from datetime import UTC, datetime, timedelta

FROZEN_NOW = datetime(2026, 12, 5, 12, 0, 30, tzinfo=UTC)

DEFAULT_CONTEXT = {
    "sdkName": "tracklite-android",
    "sdkVersion": "1.0.0",
    "appVersion": "2.3.0",
    "appBuild": "41",
    "os": "Android",
    "osVersion": "15",
    "deviceModel": "Pixel 9",
    "deviceManufacturer": "Google",
    "locale": "en-PK",
    "timeZone": "Asia/Karachi",
}


def iso(moment: datetime) -> str:
    """2026-12-05T12:00:20.000Z, the way the SDKs will write it."""
    utc = moment.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def make_event(
    name: str = "app_opened",
    at: datetime | None = None,
    event_id: str | None = None,
    anonymous_id: str | None = "install-1",
    **fields,
) -> dict:
    event = {
        "id": event_id or str(uuid.uuid4()),
        "name": name,
        "timestamp": iso(at or FROZEN_NOW - timedelta(seconds=10)),
    }
    if anonymous_id is not None:
        event["anonymousId"] = anonymous_id
    event.update(fields)
    return event


def make_batch(events: list, sent_at: datetime | None = None, context: dict | None = None) -> dict:
    return {
        "sentAt": iso(sent_at or FROZEN_NOW),
        "context": context or DEFAULT_CONTEXT,
        "events": events,
    }
