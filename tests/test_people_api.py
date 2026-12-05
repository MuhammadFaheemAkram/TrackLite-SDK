"""
GET /projects/{id}/people, /people/{personId}, /events and /sessions.

The story used by most tests (all on 2026-12-05, UTC):
    10:00  install-1 (anonymous)      app_opened, pricing_viewed
    10:05  install-1 logs in as sara  signed_up
    10:20  tablet, as sara            app_opened
    10:30  install-1 shared with omar purchase   (Omar's, not Sara's)
"""

from datetime import UTC, datetime, timedelta

from app.core.config import settings
from app.services.derive_service import derive_people_and_sessions
from tests.batches import make_batch, make_event
from tests.conftest import API, SDK, TestSessionLocal, add_member, create_project, sdk_client


def minutes(n: float) -> datetime:
    return datetime(2026, 12, 5, 10, 0, tzinfo=UTC) + timedelta(minutes=n)


async def send(frozen_clock, key: str, events: list[dict], at: datetime) -> None:
    frozen_clock.instant = at
    async with sdk_client(key) as sdk:
        response = await sdk.post(f"{SDK}/batch", json=make_batch(events, sent_at=at))
    assert response.status_code == 200, response.text


async def derive_until(moment: datetime) -> None:
    async with TestSessionLocal() as session:
        await derive_people_and_sessions(session, moment + timedelta(seconds=settings.derive_lag_seconds + 1))


async def the_story(user_client, frozen_clock) -> tuple[dict, str]:
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event("app_opened", at=minutes(0)), make_event("pricing_viewed", at=minutes(1))], minutes(2))
    await send(frozen_clock, key, [make_event("signed_up", at=minutes(5), userId="sara")], minutes(6))
    await send(frozen_clock, key, [make_event("app_opened", at=minutes(20), anonymous_id="tablet", userId="sara")], minutes(21))
    await send(frozen_clock, key, [make_event("purchase", at=minutes(30), userId="omar", sessionId="o-1")], minutes(31))
    await derive_until(minutes(31))
    return project, key


async def find(client, project_id: str, **query) -> list[dict]:
    response = await client.get(f"{API}/projects/{project_id}/people", params=query)
    assert response.status_code == 200, response.text
    return response.json()["items"]


# --- the list -----------------------------------------------------------------------------


async def test_people_are_listed_most_recently_seen_first(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    response = await user_client.get(f"{API}/projects/{project['id']}/people")
    body = response.json()
    assert [person["userId"] for person in body["items"]] == ["omar", "sara"]
    assert body["items"][1]["firstSeenAt"] == "2026-12-05T10:00:00.000Z"
    assert body["items"][1]["lastSeenAt"] == "2026-12-05T10:20:00.000Z"
    assert body["nextCursor"] is None
    # The job ran 1 s after 10:31 + the lag: it read everything received up to 10:31:01.
    assert body["processedUntil"] == "2026-12-05T10:31:01.000Z"


async def test_the_list_pages_with_a_cursor(user_client, frozen_clock):
    project, key = await create_project(user_client)
    for n in range(5):
        await send(frozen_clock, key, [make_event(at=minutes(n), anonymous_id=f"i-{n}")], minutes(n) + timedelta(seconds=1))
    await derive_until(minutes(5))

    seen, cursor = [], None
    while True:
        params = {"limit": 2}
        if cursor:
            params["cursor"] = cursor
        body = (await user_client.get(f"{API}/projects/{project['id']}/people", params=params)).json()
        seen += [person["lastSeenAt"] for person in body["items"]]
        cursor = body["nextCursor"]
        if cursor is None:
            break
    assert seen == sorted(seen, reverse=True) and len(seen) == 5


async def test_before_the_worker_ran_there_are_no_people_yet(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0))], minutes(1))
    body = (await user_client.get(f"{API}/projects/{project['id']}/people")).json()
    assert (body["items"], body["processedUntil"]) == ([], None)


async def test_find_a_person_by_user_id_or_install(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [by_user] = await find(user_client, project["id"], userId="sara")
    [by_install] = await find(user_client, project["id"], anonymousId="tablet")
    assert by_user["id"] == by_install["id"]
    assert await find(user_client, project["id"], userId="nobody") == []
    assert await find(user_client, project["id"], anonymousId="nowhere") == []


# --- one person ----------------------------------------------------------------------------


async def test_a_person_has_their_installs_and_merged_ids(user_client, frozen_clock):
    project, key = await create_project(user_client)
    await send(frozen_clock, key, [make_event(at=minutes(0), userId="sara")], minutes(1))
    await send(frozen_clock, key, [make_event(at=minutes(10), anonymous_id="new-phone")], minutes(11))
    await derive_until(minutes(11))
    [anonymous] = await find(user_client, project["id"], anonymousId="new-phone")

    await send(frozen_clock, key, [make_event(at=minutes(20), anonymous_id="new-phone", userId="sara")], minutes(21))
    await derive_until(minutes(21))

    # The old (anonymous) id still works: it answers with Sara.
    response = await user_client.get(f"{API}/projects/{project['id']}/people/{anonymous['id']}")
    assert response.status_code == 200
    sara = response.json()
    assert sara["userId"] == "sara" and sara["id"] != anonymous["id"]
    assert sara["mergedIds"] == [anonymous["id"]]
    assert [install["anonymousId"] for install in sara["installs"]] == ["new-phone", "install-1"]
    # And it is no longer in the list.
    assert [person["id"] for person in await find(user_client, project["id"])] == [sara["id"]]


async def test_an_unknown_person_is_404(user_client):
    project, _ = await create_project(user_client)
    response = await user_client.get(f"{API}/projects/{project['id']}/people/999")
    assert (response.status_code, response.json()["code"]) == (404, "NOT_FOUND")


async def test_a_person_of_another_project_is_404(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [sara] = await find(user_client, project["id"], userId="sara")
    other, _ = await create_project(user_client, "Another app")
    response = await user_client.get(f"{API}/projects/{other['id']}/people/{sara['id']}")
    assert response.status_code == 404


# --- the timeline --------------------------------------------------------------------------


async def test_the_timeline_joins_anonymous_and_logged_in_events_from_every_install(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [sara] = await find(user_client, project["id"], userId="sara")
    body = (await user_client.get(f"{API}/projects/{project['id']}/people/{sara['id']}/events")).json()

    # Newest first; Omar's purchase on Sara's install is NOT hers.
    assert [event["name"] for event in body["items"]] == ["app_opened", "signed_up", "pricing_viewed", "app_opened"]
    assert [event["anonymousId"] for event in body["items"]] == ["tablet", "install-1", "install-1", "install-1"]
    newest = body["items"][0]
    assert newest["timestamp"] == "2026-12-05T10:20:00.000Z"
    assert newest["context"]["sdkName"] == "tracklite-android"
    assert newest["context"]["deviceModel"] == "Pixel 9"


async def test_the_other_user_of_a_shared_install_has_their_own_timeline(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [omar] = await find(user_client, project["id"], userId="omar")
    body = (await user_client.get(f"{API}/projects/{project['id']}/people/{omar['id']}/events")).json()
    assert [event["name"] for event in body["items"]] == ["purchase"]


async def test_the_timeline_pages_without_repeats(user_client, frozen_clock):
    project, key = await create_project(user_client)
    # 7 events, three of them at the same instant (the id breaks the tie).
    times = [minutes(0), minutes(1), minutes(2), minutes(2), minutes(2), minutes(3), minutes(4)]
    await send(frozen_clock, key, [make_event(f"e{i}", at=t, userId="sara") for i, t in enumerate(times)], minutes(5))
    await derive_until(minutes(5))
    [sara] = await find(user_client, project["id"], userId="sara")

    ids, cursor = [], None
    while True:
        params = {"limit": 3}
        if cursor:
            params["cursor"] = cursor
        response = await user_client.get(f"{API}/projects/{project['id']}/people/{sara['id']}/events", params=params)
        body = response.json()
        ids += [event["id"] for event in body["items"]]
        cursor = body["nextCursor"]
        if cursor is None:
            break
    assert len(ids) == len(set(ids)) == 7


async def test_a_new_event_of_a_known_install_is_in_the_timeline_before_the_worker_runs(user_client, frozen_clock):
    project, key = await the_story(user_client, frozen_clock)
    [sara] = await find(user_client, project["id"], userId="sara")
    await send(frozen_clock, key, [make_event("just_now", at=minutes(40), anonymous_id="tablet")], minutes(41))
    body = (await user_client.get(f"{API}/projects/{project['id']}/people/{sara['id']}/events", params={"limit": 1})).json()
    assert body["items"][0]["name"] == "just_now"


async def test_a_bad_cursor_is_422(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [sara] = await find(user_client, project["id"], userId="sara")
    for cursor in ["not-base64!", "aGVsbG8", "MjAyNi0xMi0wNVQxMDowMDowMHxub3QtYS11dWlk"]:
        response = await user_client.get(
            f"{API}/projects/{project['id']}/people/{sara['id']}/events", params={"cursor": cursor}
        )
        assert response.status_code == 422, cursor


# --- sessions -------------------------------------------------------------------------------


async def test_a_persons_sessions_newest_first(user_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [sara] = await find(user_client, project["id"], userId="sara")
    body = (await user_client.get(f"{API}/projects/{project['id']}/people/{sara['id']}/sessions")).json()
    assert [(s["source"], s["anonymousId"], s["eventCount"], s["durationSeconds"]) for s in body["items"]] == [
        ("INFERRED", "tablet", 1, 0.0),
        ("INFERRED", "install-1", 3, 300.0),
    ]
    # The job ran 1 s after 10:31 + the lag: it read everything received up to 10:31:01.
    assert body["processedUntil"] == "2026-12-05T10:31:01.000Z"

    [omar] = await find(user_client, project["id"], userId="omar")
    body = (await user_client.get(f"{API}/projects/{project['id']}/people/{omar['id']}/sessions")).json()
    assert [(s["source"], s["sdkSessionId"]) for s in body["items"]] == [("SDK", "o-1")]


# --- access ---------------------------------------------------------------------------------


async def test_a_viewer_can_read_people(user_client, other_client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    await add_member(user_client, project["id"], "omar@example.com", "VIEWER")
    assert len(await find(other_client, project["id"])) == 2


async def test_strangers_and_anonymous_callers_see_nothing(user_client, other_client, client, frozen_clock):
    project, _ = await the_story(user_client, frozen_clock)
    [sara] = await find(user_client, project["id"], userId="sara")
    for path in ["people", f"people/{sara['id']}", f"people/{sara['id']}/events", f"people/{sara['id']}/sessions"]:
        assert (await other_client.get(f"{API}/projects/{project['id']}/{path}")).status_code == 404, path
        assert (await client.get(f"{API}/projects/{project['id']}/{path}")).status_code == 401, path
