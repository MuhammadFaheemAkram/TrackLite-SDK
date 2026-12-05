"""
The live view (app/core/live_hub.py, app/services/live_events.py,
GET /projects/{id}/events/live).

Most tests read the SSE generator directly (like Evently's): the
in-memory test client can't read a response that never ends. One test
starts a real uvicorn server on a free port and reads the stream over HTTP.
"""

import asyncio
import json
import uuid

import httpx
import pytest
import uvicorn
from redis.asyncio.client import PubSub
from redis.exceptions import ConnectionError as RedisConnectionError

from app.core.config import settings
from app.core.live_hub import get_live_hub, live_channel
from app.core.redis_client import get_redis
from app.main import app
from app.services.live_events import live_events
from tests.batches import make_event
from tests.conftest import API, create_project, make_client, test_engine
from tests.test_derive import minutes, send


async def never_disconnected() -> bool:
    return False


async def subscribed(project_id: uuid.UUID) -> None:
    """Wait until Redis has the subscription (SUBSCRIBE is sent, not confirmed, by the hub)."""
    async with asyncio.timeout(2):
        while True:
            [(_, count)] = await get_redis().pubsub_numsub(live_channel(project_id))
            if count:
                return
            await asyncio.sleep(0.01)


async def watch(project: dict, **options):
    """A subscribed viewer's stream, past its two opening messages."""
    hub = get_live_hub()
    project_id = uuid.UUID(project["id"])
    viewer = await hub.subscribe(project_id)
    await subscribed(project_id)
    stream = live_events(hub, viewer, never_disconnected, **{"heartbeat_seconds": 5, **options})
    assert await anext(stream) == "retry: 3000\n\n"
    kind, data = parse(await anext(stream))
    assert (kind, data["projectId"]) == ("ready", project["id"])
    return stream, viewer


def parse(chunk: str) -> tuple[str, dict]:
    lines = dict(line.split(": ", 1) for line in chunk.strip().splitlines())
    return lines["event"], json.loads(lines["data"])


async def next_event(stream) -> tuple[str, dict]:
    async with asyncio.timeout(3):
        return parse(await anext(stream))


async def until(condition, seconds: float = 2) -> None:
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.01)


# --- the stream -----------------------------------------------------------------------


async def test_a_batch_reaches_a_live_viewer(user_client, frozen_clock):
    project, key = await create_project(user_client)
    stream, _ = await watch(project)
    await send(frozen_clock, key, [make_event("purchase", at=minutes(0), properties={"plan": "pro"}), make_event(at=minutes(0))], at=minutes(1))

    kind, data = await next_event(stream)
    assert kind == "events"
    assert [(e["name"], e["timestamp"], e["anonymousId"]) for e in data["events"]] == [
        ("purchase", "2026-12-05T10:00:00.000Z", "install-1"),
        ("app_opened", "2026-12-05T10:00:00.000Z", "install-1"),
    ]
    assert (data["events"][0]["properties"], data["skipped"]) == ({"plan": "pro"}, 0)

    await stream.aclose()  # the phone went away
    assert get_live_hub().viewer_count == 0


async def test_duplicates_are_not_shown_again(user_client, frozen_clock):
    project, key = await create_project(user_client)
    stream, _ = await watch(project)
    batch = [make_event(at=minutes(0), event_id=str(uuid.uuid4()))]
    await send(frozen_clock, key, batch, at=minutes(1))
    await send(frozen_clock, key, batch, at=minutes(2))  # the SDK's retry: all DUPLICATE
    await send(frozen_clock, key, [make_event("second", at=minutes(2))], at=minutes(3))
    assert [e["name"] for e in (await next_event(stream))[1]["events"]] == ["app_opened"]
    assert [e["name"] for e in (await next_event(stream))[1]["events"]] == ["second"]
    await stream.aclose()


async def test_only_this_projects_events(user_client, frozen_clock):
    watched, watched_key = await create_project(user_client, name="Watched")
    _, other_key = await create_project(user_client, name="Other")
    stream, _ = await watch(watched)
    await send(frozen_clock, other_key, [make_event("not_mine", at=minutes(0))], at=minutes(1))
    await send(frozen_clock, watched_key, [make_event("mine", at=minutes(0))], at=minutes(1))
    assert [e["name"] for e in (await next_event(stream))[1]["events"]] == ["mine"]
    await stream.aclose()


async def test_a_big_batch_shows_20_and_counts_the_rest(user_client, frozen_clock):
    project, key = await create_project(user_client)
    stream, _ = await watch(project)
    await send(frozen_clock, key, [make_event(at=minutes(0)) for _ in range(30)], at=minutes(1))
    _, data = await next_event(stream)
    assert (len(data["events"]), data["skipped"]) == (20, 10)
    await stream.aclose()


async def test_at_most_n_events_a_second_per_viewer(user_client, frozen_clock):
    project, key = await create_project(user_client)
    stream, _ = await watch(project, max_per_second=5)
    await send(frozen_clock, key, [make_event(at=minutes(0)) for _ in range(4)], at=minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(0)) for _ in range(4)], at=minutes(1))
    first, second = (await next_event(stream))[1], (await next_event(stream))[1]
    assert [(len(m["events"]), m["skipped"]) for m in (first, second)] == [(4, 0), (1, 3)]
    await stream.aclose()


async def test_a_slow_viewer_loses_the_newest_and_is_told(user_client, frozen_clock, monkeypatch):
    monkeypatch.setattr(settings, "live_queue_size", 1)
    project, key = await create_project(user_client)
    stream, viewer = await watch(project)
    for size in (2, 3, 4):  # the viewer reads nothing meanwhile
        await send(frozen_clock, key, [make_event(at=minutes(0)) for _ in range(size)], at=minutes(1))
    await until(lambda: viewer.skipped == 7)  # the 2nd and 3rd batches didn't fit
    _, data = await next_event(stream)
    assert (len(data["events"]), data["skipped"]) == (2, 7)
    await stream.aclose()


async def test_two_first_viewers_at_the_same_moment_both_get_events(user_client, frozen_clock, monkeypatch):
    """
    Without the hub's lock, the first viewer's SUBSCRIBE is still on its way
    when the second viewer checks "is this channel new?": both say yes, and
    the second replaces the first one's set. A SUBSCRIBE on a connection
    that's already open doesn't wait for anything, so the race needs a slow
    network: each SUBSCRIBE here takes 50 ms.
    """
    real_subscribe = PubSub.subscribe

    async def slow_subscribe(self, *channels, **kwargs):
        await asyncio.sleep(0.05)
        return await real_subscribe(self, *channels, **kwargs)

    monkeypatch.setattr(PubSub, "subscribe", slow_subscribe)
    project, key = await create_project(user_client)
    hub = get_live_hub()
    project_id = uuid.UUID(project["id"])
    first, second = await asyncio.gather(hub.subscribe(project_id), hub.subscribe(project_id))
    await subscribed(project_id)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    await until(lambda: not first.queue.empty() and not second.queue.empty())
    assert hub.viewer_count == 2
    await hub.unsubscribe(first)
    await hub.unsubscribe(second)
    assert hub.viewer_count == 0


async def test_keep_alive_while_nothing_happens(user_client):
    project, _ = await create_project(user_client)
    stream, _ = await watch(project, heartbeat_seconds=0.05)
    assert await anext(stream) == ": keep-alive\n\n"
    await stream.aclose()


async def test_a_broken_hub_closes_every_stream(user_client, monkeypatch):
    project, _ = await create_project(user_client)
    hub = get_live_hub()
    stream, _ = await watch(project)

    async def broken(*args, **kwargs):
        raise RedisConnectionError("Redis went away")

    monkeypatch.setattr(hub._pubsub, "get_message", broken)
    kind, data = await next_event(stream)
    assert kind == "closed" and "Reconnect" in data["reason"]
    await until(lambda: hub.viewer_count == 0)
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


async def test_nobody_watching_means_almost_no_publishing(user_client, frozen_clock, monkeypatch):
    project, key = await create_project(user_client)
    redis = get_redis()
    real_publish = redis.publish
    published = []

    async def counting_publish(channel, message):
        published.append(channel)
        return await real_publish(channel, message)

    monkeypatch.setattr(redis, "publish", counting_publish)
    monkeypatch.setattr(settings, "live_quiet_seconds", 0.3)
    for _ in range(3):
        await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    assert len(published) == 1  # nobody heard the first: quiet for 0.3 s
    await asyncio.sleep(0.35)
    await send(frozen_clock, key, [make_event(at=minutes(0))], at=minutes(1))
    assert len(published) == 2


# --- the endpoint ---------------------------------------------------------------------


def live_url(project: dict) -> str:
    return f"{API}/projects/{project['id']}/events/live"


async def test_the_live_view_is_for_members_only(user_client, other_client):
    project, _ = await create_project(user_client)
    assert (await other_client.get(live_url(project))).status_code == 404
    async with make_client() as anonymous:
        assert (await anonymous.get(live_url(project))).status_code == 401


async def test_no_redis_means_503(user_client, redis_down):
    project, _ = await create_project(user_client)
    response = await user_client.get(live_url(project))
    assert (response.status_code, response.json()["code"]) == (503, "LIVE_UNAVAILABLE")


async def test_too_many_viewers_means_503(user_client, monkeypatch):
    monkeypatch.setattr(settings, "live_max_viewers", 0)
    project, _ = await create_project(user_client)
    response = await user_client.get(live_url(project))
    assert (response.status_code, response.json()["code"]) == (503, "LIVE_UNAVAILABLE")


async def test_over_real_http_without_holding_a_database_connection(user_client, frozen_clock):
    """
    A real server on a free port: open the stream, check no database
    connection is held while it's open, send a batch, read it, hang up,
    and check the hub forgot the viewer.
    """
    project, key = await create_project(user_client)
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, lifespan="off", log_level="warning"))
    serving = asyncio.create_task(server.serve())
    try:
        await until(lambda: server.started, seconds=5)
        port = server.servers[0].sockets[0].getsockname()[1]
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", headers=user_client.headers, timeout=5) as http:
            async with http.stream("GET", live_url(project)) as response:
                assert response.status_code == 200
                assert response.headers["content-type"].startswith("text/event-stream")
                lines = response.aiter_lines()
                async with asyncio.timeout(3):
                    while await anext(lines) != "event: ready":
                        pass
                assert test_engine.pool.checkedout() == 0

                await subscribed(uuid.UUID(project["id"]))
                await send(frozen_clock, key, [make_event("purchase", at=minutes(0))], at=minutes(1))
                async with asyncio.timeout(3):
                    while await anext(lines) != "event: events":
                        pass
                    data = json.loads((await anext(lines)).removeprefix("data: "))
                assert [e["name"] for e in data["events"]] == ["purchase"]
        await until(lambda: get_live_hub().viewer_count == 0, seconds=5)
    finally:
        server.should_exit = True
        await serving
