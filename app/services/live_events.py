"""
THE LIVE VIEW (Phase 5): what ingest publishes, and the SSE stream a
dashboard reads (GET /projects/{id}/events/live; the hub between them is
app/core/live_hub.py).

THE STREAM (text/event-stream):

    retry: 3000                              reconnect 3 s after a drop

    event: ready
    data: {"projectId": "…", "maxEventsPerSecond": 50}

    event: events
    data: {"events": [{"id": "…", "name": "purchase", "timestamp": "…", ...}], "skipped": 0}

    : keep-alive                             a comment every 15 s of silence (keeps
                                             proxies from closing the connection)
    event: closed
    data: {"reason": "…"}                    the server ended it; reconnect

SAMPLED WHEN BUSY, AND SAYS SO. Three limits, each counted in `skipped`:
  1. ingest publishes at most 20 events of a batch (and the batch's total);
  2. a viewer's queue holds 100 messages (a slow phone loses the newest);
  3. a stream shows at most 50 events a second.
So a project ingesting 5,000 events a second shows 50 of them each second,
with `"skipped": 4950`. The live view shows what's happening; the
numbers are in the charts.

NOBODY WATCHING, ALMOST NOTHING DONE: PUBLISH answers with how many
subscribers got the message (in every API process). When that's 0, this
process stops publishing for that project for `live_quiet_seconds` (2 s),
so a busy project nobody watches costs one PUBLISH every 2 s per process,
not one per batch. The price: a viewer who just opened the stream may miss
up to 2 s of events.
"""

import asyncio
import json
import logging
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import settings
from app.core.live_hub import CLOSED, LiveHub, Viewer, live_channel
from app.domain.events import ValidEvent

logger = logging.getLogger(__name__)

# project id -> time.monotonic() until which this process doesn't publish
_quiet_until: dict[uuid.UUID, float] = {}


def _iso(event: ValidEvent) -> str:
    ts = event.ts.astimezone(UTC)
    return ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


def live_message(events: list[ValidEvent]) -> dict[str, Any]:
    shown = events[: settings.live_events_per_message]
    return {
        "events": [
            {
                "id": str(event.id),
                "name": event.name,
                "timestamp": _iso(event),
                "anonymousId": event.anonymous_id,
                "userId": event.user_id,
                "properties": event.properties,
            }
            for event in shown
        ],
        "total": len(events),
    }


async def publish_events(redis: Redis, project_id: uuid.UUID, events: list[ValidEvent]) -> None:
    """After the ingest COMMIT: the accepted events, for anyone watching. Best effort, never raises."""
    if not events:
        return
    if _quiet_until.get(project_id, 0.0) > time.monotonic():
        return
    try:
        listeners = await redis.publish(live_channel(project_id), json.dumps(live_message(events)))
    except (RedisError, OSError) as error:
        logger.warning("Could not publish a batch to the live view (%s)", type(error).__name__)
        return
    if listeners == 0:
        _quiet_until[project_id] = time.monotonic() + settings.live_quiet_seconds
    else:
        _quiet_until.pop(project_id, None)


def forget_quiet_projects() -> None:
    """Tests: start every test with publishing on."""
    _quiet_until.clear()


def sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def live_events(
    hub: LiveHub,
    viewer: Viewer,
    is_disconnected: Callable[[], Awaitable[bool]],
    heartbeat_seconds: float | None = None,
    max_per_second: int | None = None,
) -> AsyncIterator[str]:
    """The SSE stream of one viewer (already subscribed). Unsubscribes when it ends, however it ends."""
    if heartbeat_seconds is None:
        heartbeat_seconds = settings.live_heartbeat_seconds
    if max_per_second is None:
        max_per_second = settings.live_max_events_per_second
    second_started = time.monotonic()
    shown_this_second = 0
    try:
        yield "retry: 3000\n\n"
        yield sse("ready", {"projectId": str(viewer.project_id), "maxEventsPerSecond": max_per_second})
        while True:
            if await is_disconnected():
                return
            try:
                async with asyncio.timeout(heartbeat_seconds):
                    message = await viewer.queue.get()  # suspended here, for free, until events arrive
            except TimeoutError:
                yield ": keep-alive\n\n"
                continue
            if message is CLOSED:
                yield sse("closed", {"reason": "The live view was interrupted. Reconnect to continue."})
                return

            now = time.monotonic()
            if now - second_started >= 1.0:
                second_started, shown_this_second = now, 0
            room = max(0, max_per_second - shown_this_second)
            events = message["events"][:room]
            shown_this_second += len(events)
            skipped = message["total"] - len(events) + viewer.take_skipped()
            yield sse("events", {"events": events, "skipped": skipped})
    finally:
        await hub.unsubscribe(viewer)
