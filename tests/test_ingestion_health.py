"""
Phase 7, ingestion health: GET /ingestion-health, the lateness histogram,
the volume alert and the daily prune.

    health      totals, per SDK version, by rejection code, per hour, freshness,
                the window, roles, Redis down
    lateness    bucket edges, "95 % arrived within", events from an offline phone
    volume      below half of last week's hour -> one alert (exactly half: none),
                silence counts, too small to judge, kill switch, minutes still in
                Redis, run twice, only the last 3 hours
    prune       stats older than 35 days and alerts older than 90 go
"""

import logging
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from app.core.redis_client import get_redis
from app.domain.ingestion_health import (
    LATENESS_LABELS,
    VolumeCheck,
    bucket_reaching,
    drop_percent,
    is_volume_drop,
    lateness_bucket,
)
from app.models import IngestStats, SdkConfigVersion, VolumeAlert
from app.services.ingest_stats import PENDING_KEYS, counter_key, flush_settled_minutes
from app.services.volume_alerts import check_volume, prune_health_data
from tests.batches import FROZEN_NOW, iso, make_batch, make_event
from tests.conftest import API, SDK, TestSessionLocal, add_member, create_project, sdk_client

# The volume job runs at :05:30; these are the 3 hours it checks at 12:05:30.
CHECK_AT = datetime(2026, 12, 5, 12, 5, 30, tzinfo=UTC)
WEEK = timedelta(days=7)


def health_path(project: dict, hours: int | None = None) -> str:
    path = f"{API}/projects/{project['id']}/ingestion-health"
    return path if hours is None else f"{path}?hours={hours}"


async def flush(now: datetime) -> None:
    async with TestSessionLocal() as session:
        await flush_settled_minutes(get_redis(), session, now)


def stats_row(project_id, minute: datetime, accepted: int, sdk: tuple[str, str] = ("tracklite-android", "1.0.0"), **extra):
    return IngestStats(
        project_id=uuid.UUID(str(project_id)),
        minute=minute,
        sdk_name=sdk[0],
        sdk_version=sdk[1],
        accepted=accepted,
        duplicates=extra.get("duplicates", 0),
        rejected=extra.get("rejected", 0),
        rejected_by_code=extra.get("rejected_by_code", {}),
        lateness=extra.get("lateness", {}),
    )


async def add_rows(*rows) -> None:
    async with TestSessionLocal() as session:
        session.add_all(rows)
        await session.commit()


async def alerts() -> list[VolumeAlert]:
    async with TestSessionLocal() as session:
        return list(await session.scalars(select(VolumeAlert).order_by(VolumeAlert.hour)))


def alert_lines(caplog) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.name == "app.services.volume_alerts"]


async def run_check(now: datetime = CHECK_AT):
    async with TestSessionLocal() as session:
        return await check_volume(session, get_redis(), now)


# --- the pure rules ---------------------------------------------------------------------


def test_lateness_buckets_include_their_upper_edge():
    assert lateness_bucket(-30) == "1m"  # a little in the future (a clock not fully corrected)
    assert lateness_bucket(0) == "1m"
    assert lateness_bucket(60) == "1m"
    assert lateness_bucket(60.001) == "5m"
    assert lateness_bucket(15 * 60) == "15m"
    assert lateness_bucket(3600) == "1h"
    assert lateness_bucket(3600 + 1) == "6h"
    assert lateness_bucket(86_400) == "1d"
    assert lateness_bucket(7 * 86_400) == "7d"
    assert lateness_bucket(7 * 86_400 + 1) == "older"
    assert LATENESS_LABELS == ("1m", "5m", "15m", "1h", "6h", "1d", "7d", "older")


def test_bucket_reaching():
    counts = {"1m": 90, "1h": 5, "1d": 5}
    assert bucket_reaching(counts, 0.5) == "1m"
    assert bucket_reaching(counts, 0.9) == "1m"  # exactly 90 %: reached
    assert bucket_reaching(counts, 0.95) == "1h"
    assert bucket_reaching(counts, 0.96) == "1d"
    assert bucket_reaching({}, 0.5) is None
    assert bucket_reaching({"older": 3}, 0.5) == "older"


def test_the_volume_rule():
    assert is_volume_drop(VolumeCheck(expected=1000, actual=499), 0.5, 100)
    assert not is_volume_drop(VolumeCheck(expected=1000, actual=500), 0.5, 100)  # exactly half: not "more than"
    assert is_volume_drop(VolumeCheck(expected=100, actual=0), 0.5, 100)  # at the minimum: judged
    assert not is_volume_drop(VolumeCheck(expected=99, actual=0), 0.5, 100)  # below it: noise
    assert not is_volume_drop(VolumeCheck(expected=1000, actual=5000), 0.5, 100)
    assert drop_percent(VolumeCheck(1000, 400)) == 60.0
    assert drop_percent(VolumeCheck(3, 1)) == 66.7
    assert drop_percent(VolumeCheck(1000, 1200)) == 0.0
    assert drop_percent(VolumeCheck(0, 0)) == 0.0


# --- GET /ingestion-health --------------------------------------------------------------


async def test_health_end_to_end(user_client, frozen_clock):
    project, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        # 12:00 - Android 1.0.0: 3 stored (one of them from a phone that was offline 2 hours), 1 duplicate, 2 rejected.
        events = [make_event(), make_event(), make_event(at=FROZEN_NOW - timedelta(hours=2))]
        await sdk.post(f"{SDK}/batch", json=make_batch(events + [make_event("bad name!"), make_event(anonymous_id=None)]))
        await sdk.post(f"{SDK}/batch", json=make_batch([events[0]]))
        # 13:10 - iOS 1.0.1: 1 stored, 1 rejected.
        frozen_clock.set("2026-12-05T13:10:30Z")
        ios = make_batch([make_event(at=frozen_clock.instant - timedelta(seconds=3)), make_event("bad name!")])
        ios["context"] = {**ios["context"], "sdkName": "tracklite-ios", "sdkVersion": "1.0.1"}
        await sdk.post(f"{SDK}/batch", json=ios)
    frozen_clock.set("2026-12-05T13:20:00Z")
    await flush(frozen_clock.instant)

    response = await user_client.get(health_path(project))
    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["from"], body["to"]) == ("2026-12-04T13:20:00.000Z", "2026-12-05T13:20:00.000Z")
    assert body["totals"] == {
        "accepted": 4,
        "duplicates": 1,
        "rejected": 3,
        "rejectedByCode": {"INVALID_NAME": 2, "MISSING_IDENTITY": 1},
    }
    assert body["bySdk"] == [
        {
            "accepted": 3,
            "duplicates": 1,
            "rejected": 2,
            "rejectedByCode": {"INVALID_NAME": 1, "MISSING_IDENTITY": 1},
            "sdkName": "tracklite-android",
            "sdkVersion": "1.0.0",
            "lastSeenAt": "2026-12-05T12:00:00.000Z",
        },
        {
            "accepted": 1,
            "duplicates": 0,
            "rejected": 1,
            "rejectedByCode": {"INVALID_NAME": 1},
            "sdkName": "tracklite-ios",
            "sdkVersion": "1.0.1",
            "lastSeenAt": "2026-12-05T13:10:00.000Z",
        },
    ]
    assert body["hourly"] == [
        {"hour": "2026-12-05T12:00:00.000Z", "accepted": 3, "duplicates": 1, "rejected": 2},
        {"hour": "2026-12-05T13:00:00.000Z", "accepted": 1, "duplicates": 0, "rejected": 1},
    ]
    freshness = body["freshness"]
    assert [(bucket["upTo"], bucket["events"], bucket["share"]) for bucket in freshness["buckets"] if bucket["events"]] == [
        ("1m", 3, 0.75),
        ("6h", 1, 0.25),
    ]
    assert len(freshness["buckets"]) == 8
    assert (freshness["medianWithin"], freshness["p95Within"]) == ("1m", "6h")
    assert freshness["lastEventReceivedAt"] == "2026-12-05T13:10:30.000Z"
    assert body["volumeAlerts"] == []


async def test_the_window_is_the_last_n_hours(user_client, frozen_clock):
    project, _ = await create_project(user_client)
    now = datetime(2026, 12, 5, 12, 0, 30, tzinfo=UTC)
    await add_rows(
        stats_row(project["id"], now.replace(second=0) - timedelta(hours=2), 5),  # 10:00: inside 2 h
        stats_row(project["id"], now.replace(second=0) - timedelta(hours=2, minutes=1), 7),  # 09:59: outside
        stats_row(project["id"], now.replace(second=0), 11),  # 12:00, the current minute: not yet
    )
    body = (await user_client.get(health_path(project, 2))).json()
    assert body["totals"]["accepted"] == 5
    assert (await user_client.get(health_path(project, 168))).json()["totals"]["accepted"] == 12
    for hours in (0, 169):
        assert (await user_client.get(health_path(project, hours))).status_code == 422


async def test_an_empty_project_has_an_empty_report(user_client):
    project, _ = await create_project(user_client)
    body = (await user_client.get(health_path(project))).json()
    assert body["totals"] == {"accepted": 0, "duplicates": 0, "rejected": 0, "rejectedByCode": {}}
    assert body["bySdk"] == body["hourly"] == body["volumeAlerts"] == []
    assert body["freshness"]["medianWithin"] is None
    assert body["freshness"]["lastEventReceivedAt"] is None
    assert all(bucket["share"] == 0 for bucket in body["freshness"]["buckets"])


async def test_members_read_and_others_get_404(user_client, other_client, third_client):
    project, _ = await create_project(user_client)
    await add_member(user_client, project["id"], "omar@example.com")
    assert (await other_client.get(health_path(project))).status_code == 200
    assert (await third_client.get(health_path(project))).status_code == 404


async def test_only_this_projects_rows_are_counted(user_client):
    project, _ = await create_project(user_client, "One")
    other, _ = await create_project(user_client, "Two")
    minute = FROZEN_NOW.replace(second=0) - timedelta(minutes=5)
    await add_rows(stats_row(project["id"], minute, 3), stats_row(other["id"], minute, 100))
    assert (await user_client.get(health_path(project))).json()["totals"]["accepted"] == 3


async def test_redis_down_leaves_only_the_live_part_unknown(user_client, redis_down):
    project, _ = await create_project(user_client)
    await add_rows(stats_row(project["id"], FROZEN_NOW.replace(second=0) - timedelta(minutes=5), 3, lateness={"1m": 3}))
    body = (await user_client.get(health_path(project))).json()
    assert body["totals"]["accepted"] == 3
    assert body["freshness"]["lastEventReceivedAt"] is None


async def test_alerts_of_the_last_7_days_are_shown(user_client):
    project, _ = await create_project(user_client)
    async with TestSessionLocal() as session:
        for days, expected, actual in ((1, 1000, 400), (8, 500, 10)):
            session.add(
                VolumeAlert(
                    project_id=uuid.UUID(project["id"]),
                    hour=FROZEN_NOW.replace(minute=0, second=0) - timedelta(days=days),
                    expected=expected,
                    actual=actual,
                    created_at=FROZEN_NOW - timedelta(days=days),
                )
            )
        await session.commit()
    body = (await user_client.get(health_path(project))).json()
    assert body["volumeAlerts"] == [
        {
            "hour": "2026-12-04T12:00:00.000Z",
            "expected": 1000,
            "actual": 400,
            "dropPercent": 60.0,
            "createdAt": "2026-12-04T12:00:30.000Z",
        }
    ]


# --- the volume alert ---------------------------------------------------------------------


def hour(h: int) -> datetime:
    return datetime(2026, 12, 5, h, 0, tzinfo=UTC)


async def test_an_hour_below_half_of_last_week_raises_one_alert(user_client, caplog):
    project, _ = await create_project(user_client)
    await add_rows(
        # Last week's 11:00 hour: 1 000 events in two minutes (two SDKs); this week's: 400.
        stats_row(project["id"], hour(11) - WEEK, 600),
        stats_row(project["id"], hour(11) - WEEK + timedelta(minutes=30), 400, sdk=("tracklite-ios", "1.0.0")),
        stats_row(project["id"], hour(11) + timedelta(minutes=59), 400),
        # 10:00: exactly half -> not an alert.
        stats_row(project["id"], hour(10) - WEEK, 1000),
        stats_row(project["id"], hour(10), 500),
    )
    with caplog.at_level(logging.WARNING, logger="app.services.volume_alerts"):
        report = await run_check()
    assert report.hours_checked == [hour(9), hour(10), hour(11)]
    assert report.new_alerts == 1
    [alert] = await alerts()
    assert (alert.hour, alert.expected, alert.actual) == (hour(11), 1000, 400)
    assert alert_lines(caplog) == [
        f"Volume alert: project {project['id']} stored 400 events in 2026-12-05 11:00 UTC, "
        "1000 in the same hour last week (-60.0 %)"
    ]

    # The next run (or a second worker) reports nothing new.
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="app.services.volume_alerts"):
        assert (await run_check()).new_alerts == 0
    assert alert_lines(caplog) == []
    assert len(await alerts()) == 1


async def test_silence_is_the_biggest_drop(user_client):
    """No row at all this week (nothing arrived): actual = 0."""
    project, _ = await create_project(user_client)
    await add_rows(stats_row(project["id"], hour(9) - WEEK, 250))
    await run_check()
    assert [(alert.hour, alert.expected, alert.actual) for alert in await alerts()] == [(hour(9), 250, 0)]


async def test_small_hours_and_rising_hours_raise_nothing(user_client):
    project, _ = await create_project(user_client)
    await add_rows(
        stats_row(project["id"], hour(11) - WEEK, 99),  # too small to judge
        stats_row(project["id"], hour(10) - WEEK, 100),
        stats_row(project["id"], hour(10), 900),  # rose
        stats_row(project["id"], hour(11), 0),
    )
    assert (await run_check()).new_alerts == 0


async def test_only_the_last_3_complete_hours_are_checked(user_client):
    project, _ = await create_project(user_client)
    await add_rows(
        stats_row(project["id"], hour(8) - WEEK, 1000),  # 4 hours back: not checked any more
        stats_row(project["id"], hour(12) - WEEK, 1000),  # the current hour: not complete yet
    )
    assert (await run_check()).new_alerts == 0


async def test_a_switched_off_project_is_expected_to_be_quiet(user_client):
    project, _ = await create_project(user_client)
    other, _ = await create_project(user_client, "Other")
    async with TestSessionLocal() as session:
        session.add(SdkConfigVersion(project_id=uuid.UUID(project["id"]), version=1, settings={"enabled": True}))
        session.add(SdkConfigVersion(project_id=uuid.UUID(project["id"]), version=2, settings={"enabled": False}))
        session.add(SdkConfigVersion(project_id=uuid.UUID(other["id"]), version=1, settings={"enabled": True}))
        session.add_all([stats_row(project["id"], hour(11) - WEEK, 1000), stats_row(other["id"], hour(11) - WEEK, 1000)])
        await session.commit()
    await run_check()
    assert [str(alert.project_id) for alert in await alerts()] == [other["id"]]


async def test_an_hour_still_in_redis_is_skipped_until_it_is_copied(user_client):
    project, _ = await create_project(user_client)
    await add_rows(stats_row(project["id"], hour(11) - WEEK, 1000))
    # 11:58 hasn't been copied to PostgreSQL yet (a worker that was down).
    redis = get_redis()
    late_minute = counter_key(project["id"], hour(11) + timedelta(minutes=58), "tracklite-android", "1.0.0")
    await redis.hset(late_minute, mapping={"sdk_name": "tracklite-android", "sdk_version": "1.0.0", "accepted": "900"})
    await redis.sadd(PENDING_KEYS, late_minute)

    report = await run_check()
    assert (report.hours_checked, report.hours_skipped, report.new_alerts) == ([hour(9), hour(10)], 1, 0)

    await flush(CHECK_AT)  # copied: 900 of 1000 is fine
    report = await run_check()
    assert (report.hours_checked, report.new_alerts) == ([hour(9), hour(10), hour(11)], 0)


async def test_redis_down_skips_the_run(user_client, redis_down):
    project, _ = await create_project(user_client)
    await add_rows(stats_row(project["id"], hour(11) - WEEK, 1000))
    report = await run_check()
    assert report.redis_down
    assert await alerts() == []


async def test_alerts_of_two_projects_and_hours(user_client):
    first, _ = await create_project(user_client, "One")
    second, _ = await create_project(user_client, "Two")
    await add_rows(
        stats_row(first["id"], hour(9) - WEEK, 300),
        stats_row(first["id"], hour(11) - WEEK, 300),
        stats_row(second["id"], hour(10) - WEEK, 300),
        stats_row(second["id"], hour(10), 200),  # 2/3: fine
    )
    assert (await run_check()).new_alerts == 2
    assert [(str(alert.project_id), alert.hour) for alert in await alerts()] == [
        (first["id"], hour(9)),
        (first["id"], hour(11)),
    ]


# --- pruning ------------------------------------------------------------------------------


async def test_prune_keeps_35_days_of_stats_and_90_of_alerts(user_client):
    project, _ = await create_project(user_client)
    now = FROZEN_NOW
    project_id = uuid.UUID(project["id"])
    await add_rows(
        stats_row(project["id"], now - timedelta(days=35, minutes=1), 1),
        stats_row(project["id"], now - timedelta(days=35) + timedelta(minutes=1), 2),
        VolumeAlert(project_id=project_id, hour=now - timedelta(days=91), expected=1, actual=0),
        VolumeAlert(project_id=project_id, hour=now - timedelta(days=89), expected=1, actual=0),
    )
    async with TestSessionLocal() as session:
        report = await prune_health_data(session, now)
    assert (report.stats_rows, report.alerts) == (1, 1)
    async with TestSessionLocal() as session:
        assert await session.scalar(select(func.sum(IngestStats.accepted))) == 2
        assert await session.scalar(select(func.count()).select_from(VolumeAlert)) == 1


async def test_lateness_uses_the_corrected_time_not_the_phones_clock(user_client, frozen_clock):
    """A phone 2 hours SLOW sends an event it tracked 10 s ago: 10 s late, not 2 hours."""
    project, key = await create_project(user_client)
    slow = timedelta(hours=2)
    batch = make_batch([make_event(at=FROZEN_NOW - slow - timedelta(seconds=10))])
    batch["sentAt"] = iso(FROZEN_NOW - slow)
    async with sdk_client(key) as sdk:
        assert (await sdk.post(f"{SDK}/batch", json=batch)).json()["accepted"] == 1
    counters = await get_redis().hgetall(counter_key(project["id"], FROZEN_NOW.replace(second=0), "tracklite-android", "1.0.0"))
    assert counters["late:1m"] == "1"
    assert "late:6h" not in counters


async def test_a_batch_that_stores_nothing_is_not_a_last_event(user_client, frozen_clock):
    project, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=make_batch([make_event("bad name!")]))
    frozen_clock.set("2026-12-05T12:05:00Z")  # 12:00 is now a finished minute of the window
    await flush(frozen_clock.instant)
    body = (await user_client.get(health_path(project))).json()
    assert body["totals"]["rejected"] == 1
    assert body["freshness"]["lastEventReceivedAt"] is None


async def test_copying_a_minute_again_replaces_its_lateness_too(user_client):
    """The overwrite on conflict covers every column, the histogram included."""
    project, key = await create_project(user_client)
    async with sdk_client(key) as sdk:
        await sdk.post(f"{SDK}/batch", json=make_batch([make_event()]))
    redis = get_redis()
    key_name = counter_key(project["id"], FROZEN_NOW.replace(second=0), "tracklite-android", "1.0.0")
    saved = await redis.hgetall(key_name)
    later = FROZEN_NOW + timedelta(minutes=5)
    await flush(later)
    # The same minute comes back with more in it (a key re-filled after the copy).
    await redis.hset(key_name, mapping={**saved, "accepted": "3", "late:1h": "2"})
    await redis.sadd(PENDING_KEYS, key_name)
    await flush(later)
    async with TestSessionLocal() as session:
        row = (await session.scalars(select(IngestStats))).one()
    assert (row.accepted, row.lateness) == (3, {"1m": 1, "1h": 2})
