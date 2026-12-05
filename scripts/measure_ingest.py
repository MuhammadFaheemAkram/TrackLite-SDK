"""
How fast is POST /v1/batch? (Phase 2's first measurement.)

    python -m scripts.measure_ingest                       (the API must be running on :8012)
    python -m scripts.measure_ingest --concurrency 16 --requests 400

For batch sizes 1, 20 and 100 it sends gzipped batches of fresh events from
`concurrency` clients at once (like that many phones), and prints:

    events/s     the throughput: what the server stored per second
    p50 / p95    the latency of one request, as a phone sees it

SETUP, AND CLEANUP
It logs in as demo@tracklite.app (DEMO_USER_PASSWORD), uses (or creates) a
project called "Benchmark", makes a NEW write key for the run and revokes
it at the end. The demo project's data is never touched. The events stay
in the Benchmark project (Phase 6 will add deleting a project).

THE RATE LIMIT is 2,000 events/s per key by default, so with it on, the
numbers measure the limiter. Start the API with INGEST_RATE_LIMIT_ENABLED=false
to measure the ingest path itself; the script reports the 429s it got either way.

The plain key is never printed.
"""

import argparse
import asyncio
import gzip
import json
import statistics
import time
import uuid
from datetime import UTC, datetime, timedelta

import httpx

from app.core.config import settings

BENCHMARK_PROJECT = "Benchmark"
CONTEXT = {"sdkName": "tracklite-bench", "sdkVersion": "0.0.1", "os": "Android", "osVersion": "15", "deviceModel": "Bench"}
INSTALLS = 50
# One session per fake install for the whole run (as a real SDK would send):
# Phase 3's worker turns these into 50 SDK sessions, not one giant one.
RUN_SESSIONS = [str(uuid.uuid4()) for _ in range(INSTALLS)]


def iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def make_body(size: int) -> bytes:
    """A gzipped batch of `size` NEW events (fresh ids: nothing is a duplicate)."""
    now = datetime.now(UTC)
    events = [
        {
            "id": str(uuid.uuid4()),
            "name": "screen_viewed" if index % 2 else "button_tapped",
            "timestamp": iso(now - timedelta(seconds=index)),
            "anonymousId": f"bench-install-{index % INSTALLS}",
            "sessionId": RUN_SESSIONS[index % INSTALLS],
            "properties": {"screen": "Home", "position": index, "experiment": "b"},
        }
        for index in range(size)
    ]
    return gzip.compress(json.dumps({"sentAt": iso(now), "context": CONTEXT, "events": events}).encode())


async def prepare(client: httpx.AsyncClient) -> tuple[str, str, str]:
    """Log in, find or create the Benchmark project, create a key. Returns (token, project id, key)."""
    login = await client.post(
        "/api/v1/auth/login", data={"username": "demo@tracklite.app", "password": settings.demo_user_password}
    )
    login.raise_for_status()
    token = login.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}

    projects = (await client.get("/api/v1/projects", headers=headers)).json()
    project = next((p for p in projects if p["name"] == BENCHMARK_PROJECT), None)
    if project is None:
        created = await client.post("/api/v1/projects", headers=headers, json={"name": BENCHMARK_PROJECT, "timeZone": "UTC"})
        created.raise_for_status()
        project = created.json()["project"]
        # The project came with a key of its own; revoke it, we make one per run.
        await client.post(f"/api/v1/projects/{project['id']}/keys/{created.json()['writeKey']['id']}/revoke", headers=headers)

    made = await client.post(f"/api/v1/projects/{project['id']}/keys", headers=headers, json={"name": "measure_ingest run"})
    made.raise_for_status()
    return token, project["id"], made.json()


async def run_size(client: httpx.AsyncClient, key: str, size: int, requests: int, concurrency: int) -> dict:
    # Build every body BEFORE the clock starts: we measure the server, not json + gzip here.
    bodies = [make_body(size) for _ in range(requests)]
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json", "Content-Encoding": "gzip"}
    latencies: list[float] = []
    statuses: dict[int, int] = {}
    accepted = 0
    queue = list(bodies)

    async def phone() -> None:
        nonlocal accepted
        while queue:
            body = queue.pop()
            started = time.perf_counter()
            response = await client.post("/v1/batch", content=body, headers=headers)
            latencies.append((time.perf_counter() - started) * 1000)
            statuses[response.status_code] = statuses.get(response.status_code, 0) + 1
            if response.status_code == 200:
                accepted += response.json()["accepted"]

    started = time.perf_counter()
    await asyncio.gather(*(phone() for _ in range(concurrency)))
    elapsed = time.perf_counter() - started

    latencies.sort()
    return {
        "size": size,
        "requests": requests,
        "seconds": elapsed,
        "events_per_second": accepted / elapsed,
        "requests_per_second": requests / elapsed,
        "p50": statistics.median(latencies),
        "p95": latencies[int(len(latencies) * 0.95) - 1],
        "statuses": statuses,
        "gzip_bytes": len(bodies[0]),
    }


async def main(base_url: str, requests: int, concurrency: int) -> None:
    if settings.demo_user_password is None:
        raise SystemExit("Set DEMO_USER_PASSWORD in .env (and run scripts/seed_demo_data.py) first.")
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(base_url=base_url, timeout=30, limits=limits) as client:
        token, project_id, key = await prepare(client)
        try:
            # A short warm-up: open the connections, fill the key cache.
            await run_size(client, key["key"], 1, concurrency * 2, concurrency)
            print(f"{concurrency} concurrent clients, gzip, fresh event ids\n")
            print(f"{'batch':>5} {'requests':>8} {'req/s':>8} {'events/s':>9} {'p50 ms':>7} {'p95 ms':>7} {'gzip B':>7}  statuses")
            for size in (1, 20, 100):
                result = await run_size(client, key["key"], size, requests, concurrency)
                print(
                    f"{result['size']:>5} {result['requests']:>8} {result['requests_per_second']:>8.0f} "
                    f"{result['events_per_second']:>9.0f} {result['p50']:>7.1f} {result['p95']:>7.1f} "
                    f"{result['gzip_bytes']:>7}  {result['statuses']}"
                )
        finally:
            await client.post(
                f"/api/v1/projects/{project_id}/keys/{key['id']}/revoke", headers={"Authorization": f"Bearer {token}"}
            )
            print("\nThe run's write key was revoked.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--base-url", default="http://127.0.0.1:8012")
    parser.add_argument("--requests", type=int, default=300, help="requests per batch size")
    parser.add_argument("--concurrency", type=int, default=8)
    arguments = parser.parse_args()
    asyncio.run(main(arguments.base_url, arguments.requests, arguments.concurrency))
