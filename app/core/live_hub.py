"""
THE LIVE HUB (Phase 5): events arriving NOW, on the dashboard, as they come in.

    phone ─ POST /v1/batch ─> ingest ─ COMMIT ─> PUBLISH tl:live:<project> {"events": [...], "total": 37}
                                                    │  Redis pub/sub: every API process
                                                    │  subscribed to the channel gets it
                                                    ▼
                         LiveHub (ONE per API process, ONE Redis connection for all its viewers)
                                                    │  hands each message to every viewer
                                                    │  of that project
                                                    ▼
                         each viewer's asyncio.Queue ──> its SSE stream (app/services/live_events.py)

WHY A HUB, NOT A REDIS SUBSCRIPTION PER VIEWER: 500 people watching would
be 500 Redis connections. Here they cost one connection and 500 small
queues. The hub subscribes to a project's channel when its first viewer
arrives and unsubscribes when its last one leaves.

SLOW VIEWERS DON'T SLOW ANYONE DOWN. Each queue holds at most
`live_queue_size` messages. When a phone on a bad network can't keep up,
new messages for IT are dropped and counted (`skipped`), and its stream
says "N more". The hub never waits for a viewer.

WHAT PUB/SUB DOESN'T DO: keep messages. A viewer sees what arrives while
it's connected; nothing is replayed after a reconnect (the live view is a
window on now; the charts are the record). If the hub's Redis connection
breaks, every stream gets `event: closed`, and the phones reconnect
(`retry: 3000`), which subscribes again.

Android analogy: a SharedFlow with a buffer and DROP_OLDEST... except that
here the newest is dropped, and counted.
"""

import asyncio
import json
import logging
import uuid
from typing import Any

from redis.asyncio import Redis
from redis.asyncio.client import PubSub
from redis.exceptions import RedisError

from app.core.config import settings
from app.core.redis_client import get_redis

logger = logging.getLogger(__name__)

CHANNEL_PREFIX = "tl:live:"
CLOSED = None  # put in a viewer's queue: "the hub stopped, end the stream"


def live_channel(project_id: uuid.UUID) -> str:
    return f"{CHANNEL_PREFIX}{project_id}"


class Viewer:
    """One open stream: its queue, and how many events it missed because it was slow."""

    def __init__(self, project_id: uuid.UUID):
        self.project_id = project_id
        self.queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=settings.live_queue_size)
        self.skipped = 0

    def deliver(self, message: dict[str, Any]) -> None:
        try:
            self.queue.put_nowait(message)
        except asyncio.QueueFull:
            self.skipped += message.get("total", len(message.get("events", [])))

    def close(self) -> None:
        """Make room if needed: the CLOSED marker must get through."""
        while self.queue.full():
            self.queue.get_nowait()
        self.queue.put_nowait(CLOSED)

    def take_skipped(self) -> int:
        skipped, self.skipped = self.skipped, 0
        return skipped


class LiveHub:
    def __init__(self, redis: Redis):
        self._redis = redis
        self._pubsub: PubSub | None = None
        self._reader: asyncio.Task | None = None
        self._viewers: dict[str, set[Viewer]] = {}
        # subscribe/unsubscribe AWAIT Redis in the middle; without a lock, two
        # first viewers of one project could both subscribe, and the second
        # would replace the first one's set (losing it).
        self._lock = asyncio.Lock()

    @property
    def viewer_count(self) -> int:
        return sum(len(viewers) for viewers in self._viewers.values())

    async def subscribe(self, project_id: uuid.UUID) -> Viewer:
        """Raises RedisError / OSError if Redis can't be reached."""
        channel = live_channel(project_id)
        viewer = Viewer(project_id)
        async with self._lock:
            if self._pubsub is None:
                self._pubsub = self._redis.pubsub(ignore_subscribe_messages=True)
            if channel not in self._viewers:
                await self._pubsub.subscribe(channel)
                self._viewers[channel] = set()
            self._viewers[channel].add(viewer)
            if self._reader is None or self._reader.done():
                self._reader = asyncio.create_task(self._read(), name="live-hub-reader")
        return viewer

    async def unsubscribe(self, viewer: Viewer) -> None:
        channel = live_channel(viewer.project_id)
        async with self._lock:
            viewers = self._viewers.get(channel)
            if viewers is None:
                return
            viewers.discard(viewer)
            if not viewers:
                del self._viewers[channel]
                if self._pubsub is not None:
                    try:
                        await self._pubsub.unsubscribe(channel)
                    except (RedisError, OSError):
                        pass  # the connection is gone anyway

    async def _read(self) -> None:
        """Runs while the hub has a subscription: Redis -> the viewers' queues."""
        try:
            while True:
                pubsub = self._pubsub
                if pubsub is None:
                    return
                if not pubsub.subscribed:
                    await asyncio.sleep(0.2)  # between the last viewer leaving and a new one arriving
                    continue
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message is None or message.get("type") != "message":
                    continue
                channel = message["channel"]
                if isinstance(channel, bytes):
                    channel = channel.decode()
                payload = json.loads(message["data"])
                for viewer in list(self._viewers.get(channel, ())):
                    viewer.deliver(payload)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            # Redis went away (or a bad message): end every stream; the
            # phones reconnect, and the next subscribe starts over.
            logger.warning("Live hub stopped (%s); closing %d stream(s)", type(error).__name__, self.viewer_count)
            await self._reset()

    async def _reset(self) -> None:
        async with self._lock:
            for viewers in self._viewers.values():
                for viewer in viewers:
                    viewer.close()
            self._viewers.clear()
            pubsub, self._pubsub = self._pubsub, None
        if pubsub is not None:
            try:
                await pubsub.aclose()
            except (RedisError, OSError):
                pass

    async def close(self) -> None:
        if self._reader is not None:
            self._reader.cancel()
            try:
                await self._reader
            except (asyncio.CancelledError, Exception):
                pass
            self._reader = None
        await self._reset()


_hub: LiveHub | None = None


def get_live_hub() -> LiveHub:
    """One hub per process, made on first use (like get_redis())."""
    global _hub
    if _hub is None:
        _hub = LiveHub(get_redis())
    return _hub


async def close_live_hub() -> None:
    global _hub
    if _hub is not None:
        await _hub.close()
        _hub = None
