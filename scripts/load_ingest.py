"""
THE INGESTION LOAD TEST (Phase 8): thousands of simulated SDKs send events
to the Docker Compose stack (through nginx, to both API replicas), retrying
the way the real SDKs do. At the end, every event id ever created is looked
up in PostgreSQL: each must be stored EXACTLY ONCE.

    docker compose up -d
    .venv/bin/python -m scripts.load_ingest                          # 2,000 SDKs, 60 s
    .venv/bin/python -m scripts.load_ingest --rolling-restart        # restart api-1, then api-2, mid-run
    .venv/bin/python -m scripts.load_ingest --lose-responses 0.02    # 2 % of answers "lost" on the way back
    .venv/bin/python -m scripts.load_ingest --mode flood --installs 200 --batch-size 100 --duration 30
                                                                     # as fast as it goes: the capacity
    .venv/bin/python -m scripts.load_ingest --projects 1             # one write key: 429s and Retry-After

WHAT ONE SIMULATED SDK DOES (what the Android and iOS SDKs do, minus the disk)
  - tracks events at random moments (each with a new UUID, its anonymousId,
    sessionId, sometimes a userId and properties), into its own QUEUE;
  - sends a batch when the queue holds `batch-size` events or every
    `flush-seconds` (mode "fleet"), or back to back (mode "flood");
  - 200: drops ACCEPTED and DUPLICATE events from the queue (both mean
    "stored"); REJECTED is final (counted: there should be none);
  - 429 / 503: waits Retry-After, then sends THE SAME batch again;
  - a network error, a timeout or a 5xx: backs off (1, 2, 4 ... 30 s, with
    jitter) and sends THE SAME batch again;
  - --lose-responses p: with probability p, a 200 is thrown away as if the
    phone lost its connection after the server committed: the SDK must
    send the batch again, and the server must answer DUPLICATE.
At the end, every SDK keeps flushing until its queue is empty.

EXACTLY ONCE, CHECKED
The script remembers the id of every event it created. Afterwards, in the
Compose database (127.0.0.1:5452):
    missing     created but not stored             must be 0 (no loss)
    extra       stored more than once              must be 0 (no double count)
    unknown     stored but never created           must be 0
"At least once" delivery (the SDK retries until it hears "stored") +
de-duplication by event id (the server) = an EXACTLY-ONCE EFFECT.

THE ROLLING RESTART (--rolling-restart)
After a quarter of the run: `docker restart` api-1 (SIGTERM, Uvicorn finishes
what's in flight within 10 s, stops; Docker starts it again), wait until
it's healthy and nginx uses it again, then the same for api-2. A deploy
does exactly this. What must hold: no event lost or doubled. What it may
cost: some retries (counted by cause).

ONE MACHINE PLAYS THE WHOLE FLEET: thousands of SDKs share a pool of
`--connections` keep-alive connections (real phones would each open their
own). The numbers are about the server, not about this script: watch
`docker stats` to see which side is busy.

Android analogy: an instrumented test that runs 2,000 copies of the SDK's
WorkManager upload loop against a staging server, then checks the server's
database row by row.
"""

import argparse
import asyncio
import os
import random
import re
import subprocess
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime

import asyncpg
import httpx

from app.core.config import PROJECT_ROOT, settings

BASE = "http://localhost:8092"
DB_URL_TEMPLATE = "postgresql://tracklite_api_user:{password}@127.0.0.1:5452/tracklite_db"
OWNER_PASSWORD = "load-test-password-123"  # a throwaway account in the COMPOSE database only
EVENT_NAMES = ["app_opened", "screen_viewed", "button_tapped", "item_viewed", "add_to_cart", "purchase", "search"]
UPSTREAMS = re.compile(r"upstream=(.*?) upstream_status=")
SDKS = [("tracklite-android", "1.1.0"), ("tracklite-android", "1.0.3"), ("tracklite-ios", "1.1.0")]


def iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


@dataclass
class Totals:
    """Everything the fleet saw, added up (one event loop: no locks needed)."""

    created: set[str] = field(default_factory=set)
    batches_sent: int = 0
    events_sent: int = 0  # including re-sent ones
    accepted: int = 0
    duplicates: int = 0
    rejected: Counter = field(default_factory=Counter)
    retries: Counter = field(default_factory=Counter)  # cause -> count
    latencies: list[float] = field(default_factory=list)  # seconds, answered requests only
    timeline: list[tuple[float, float]] = field(default_factory=list)  # (sent at, seconds from start; took)
    started: float = 0.0
    restart_log: list[str] = field(default_factory=list)


class SimulatedSdk:
    def __init__(self, number: int, write_key: str, client: httpx.AsyncClient, totals: Totals, args, rng: random.Random):
        self.number = number
        self.client = client
        self.totals = totals
        self.args = args
        self.rng = rng
        self.headers = {"Authorization": f"Bearer {write_key}"}
        self.anonymous_id = f"load-{uuid.uuid4()}"
        self.session_id = str(uuid.uuid4())
        self.user_id = f"user-{number}@example.com" if rng.random() < 0.3 else None
        self.sdk_name, self.sdk_version = rng.choice(SDKS)
        self.queue: list[dict] = []

    def track(self) -> None:
        name = self.rng.choice(EVENT_NAMES)
        event = {
            "id": str(uuid.uuid4()),
            "name": name,
            "timestamp": iso(datetime.now(UTC)),
            "anonymousId": self.anonymous_id,
            "sessionId": self.session_id,
            "properties": {"screen": f"screen-{self.rng.randint(1, 20)}"},
        }
        if self.user_id is not None:
            event["userId"] = self.user_id
        if name == "purchase":
            event["properties"]["amount"] = str(self.rng.randint(1, 500))
        self.queue.append(event)
        self.totals.created.add(event["id"])

    async def send(self, events: list[dict]) -> None:
        """Send one batch until the server has it (the SDK's retry loop)."""
        backoff = 1.0
        while True:
            body = {
                "sentAt": iso(datetime.now(UTC)),  # new on every try: the clock-skew correction needs it
                "context": {"sdkName": self.sdk_name, "sdkVersion": self.sdk_version, "os": "Android", "appVersion": "2.0.0"},
                "events": events,
            }
            self.totals.batches_sent += 1
            self.totals.events_sent += len(events)
            started = time.perf_counter()
            try:
                response = await self.client.post("/v1/batch", json=body, headers=self.headers)
            except httpx.TransportError as error:
                cause = f"network: {type(error).__name__}"
            else:
                self.totals.latencies.append(time.perf_counter() - started)
                self.totals.timeline.append((started - self.totals.started, time.perf_counter() - started))
                if response.status_code == 200:
                    if self.rng.random() < self.args.lose_responses:
                        # The server COMMITTED; the phone never heard. Same batch again.
                        self.totals.retries["response lost (simulated)"] += 1
                        await asyncio.sleep(self.rng.uniform(0.1, 1.0))
                        continue
                    answer = response.json()
                    self.totals.accepted += answer["accepted"]
                    self.totals.duplicates += answer["duplicates"]
                    for result in answer["results"]:
                        if result["status"] == "REJECTED":
                            self.totals.rejected[result["code"]] += 1
                    return
                if response.status_code in (429, 503):
                    self.totals.retries[f"{response.status_code} (Retry-After)"] += 1
                    await asyncio.sleep(float(response.headers.get("Retry-After", "1")) + self.rng.uniform(0, 0.5))
                    continue
                if response.status_code >= 500:
                    cause = f"HTTP {response.status_code}"
                else:
                    # 401, 413, 422: an SDK bug or a bad key. Never retried by a real SDK.
                    self.totals.rejected[f"HTTP {response.status_code}"] += len(events)
                    return
            self.totals.retries[cause] += 1
            await asyncio.sleep(backoff * self.rng.uniform(0.5, 1.0))  # jitter: not every phone at the same instant
            backoff = min(backoff * 2, 30.0)

    async def run(self, stop_at: float) -> None:
        # Phones don't start in step: spread the first flushes over one interval.
        next_flush = time.monotonic() + self.rng.uniform(0, self.args.flush_seconds)
        while time.monotonic() < stop_at:
            if self.args.mode == "flood":
                for _ in range(self.args.batch_size):
                    self.track()
            else:
                # The next event, but not past the end of the run (the app "closes").
                await asyncio.sleep(min(self.rng.expovariate(self.args.events_per_second), max(0.0, stop_at - time.monotonic())))
                self.track()
            if self.args.mode == "flood" or len(self.queue) >= self.args.batch_size or time.monotonic() >= next_flush:
                await self.flush()
                next_flush = time.monotonic() + self.args.flush_seconds
        await self.flush()  # the app goes to the background: send what's left

    async def flush(self) -> None:
        while self.queue:
            batch, self.queue = self.queue[: self.args.batch_size], self.queue[self.args.batch_size :]
            await self.send(batch)


def make_projects(count: int) -> list[str]:
    """A throwaway owner and `count` projects, through the API; returns their write keys."""
    email = f"load-{uuid.uuid4().hex[:8]}@example.com"
    with httpx.Client(base_url=BASE, trust_env=False, timeout=30) as client:
        client.post("/api/v1/auth/register", json={"email": email, "name": "Load Test", "password": OWNER_PASSWORD}).raise_for_status()
        token = client.post("/api/v1/auth/login", data={"username": email, "password": OWNER_PASSWORD}).json()["access_token"]
        keys = []
        for number in range(count):
            response = client.post(
                "/api/v1/projects",
                json={"name": f"Load {number + 1}", "timeZone": "UTC"},
                headers={"Authorization": f"Bearer {token}"},
            )
            response.raise_for_status()
            keys.append(response.json()["writeKey"]["key"])
    return keys


def container_health(name: str) -> str:
    result = subprocess.run(["docker", "inspect", "-f", "{{.State.Health.Status}}", name], capture_output=True, text=True)
    return result.stdout.strip()


def rolling_restart(totals: Totals, started: float, crash: bool) -> None:
    """
    api-1, then api-2: stop, start, wait until healthy AND back in nginx's rotation.
    A deploy stops with SIGTERM (Uvicorn finishes what's in flight). --crash
    uses SIGKILL instead: the process dies mid-request, as in a crash or an
    out-of-memory kill, and nginx sees connections cut AFTER it sent the batch.
    """
    for name in ("tracklite-api-api-1", "tracklite-api-api-2"):
        totals.restart_log.append(f"{time.monotonic() - started:5.1f} s  {'kill -9' if crash else 'restart'} {name}")
        if crash:
            subprocess.run(["docker", "kill", "--signal", "KILL", name], check=True, capture_output=True)
            subprocess.run(["docker", "start", name], check=True, capture_output=True)
        else:
            subprocess.run(["docker", "restart", "--time", "20", name], check=True, capture_output=True)
        while container_health(name) != "healthy":
            time.sleep(0.5)
        totals.restart_log.append(f"{time.monotonic() - started:5.1f} s  {name} healthy")
        # nginx skips a replica for fail_timeout (3 s) after a failed connection:
        # give it that long to try this one again before taking the other away.
        time.sleep(4)


async def count_stored(keys_projects: list[str], created: set[str]) -> dict:
    """Look up every created id in the Compose database."""
    connection = await asyncpg.connect(DB_URL_TEMPLATE.format(password=settings.postgres_password))
    try:
        rows = await connection.fetch(
            "SELECT id::text AS id, count(*) AS copies FROM events WHERE project_id = ANY($1::uuid[]) GROUP BY id",
            keys_projects,
        )
    finally:
        await connection.close()
    stored = {row["id"]: row["copies"] for row in rows}
    return {
        "stored": sum(stored.values()),
        "missing": len(created - stored.keys()),
        "extra": sum(copies - 1 for copies in stored.values()),
        "unknown": len(stored.keys() - created),
    }


async def project_ids_of(keys: list[str]) -> list[str]:
    connection = await asyncpg.connect(DB_URL_TEMPLATE.format(password=settings.postgres_password))
    try:
        from app.core.write_keys import hash_write_key

        rows = await connection.fetch(
            "SELECT project_id::text FROM write_keys WHERE key_hash = ANY($1::text[])", [hash_write_key(key) for key in keys]
        )
    finally:
        await connection.close()
    return [row["project_id"] for row in rows]


def nginx_retries(since: str) -> int:
    """
    Batches nginx sent to BOTH replicas: its log line then has two addresses,
    "upstream=172.20.0.6:8012, 172.20.0.7:8012 upstream_status=502, 200".
    """
    logs = subprocess.run(
        ["docker", "compose", "logs", "--no-log-prefix", "--since", since, "proxy"], capture_output=True, text=True, cwd=PROJECT_ROOT
    ).stdout
    retried = 0
    for line in logs.splitlines():
        match = UPSTREAMS.search(line)
        if "/v1/batch" in line and match and "," in match.group(1):
            retried += 1
    return retried


async def main_async(args) -> int:
    if settings.postgres_password is None:
        raise SystemExit("POSTGRES_PASSWORD (the Compose database's) must be in .env.")
    keys = make_projects(args.projects)
    projects = await project_ids_of(keys)
    totals = Totals()
    rng = random.Random(args.seed)
    limits = httpx.Limits(max_connections=args.connections, max_keepalive_connections=args.connections)
    since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    async with httpx.AsyncClient(base_url=BASE, trust_env=False, limits=limits, timeout=args.timeout) as client:
        fleet = [SimulatedSdk(n, keys[n % len(keys)], client, totals, args, random.Random(rng.random())) for n in range(args.installs)]
        started = time.monotonic()
        totals.started = time.perf_counter()
        stop_at = started + args.duration
        restart = None
        if args.rolling_restart or args.crash:
            async def restart_later():
                await asyncio.sleep(args.duration / 4)
                await asyncio.to_thread(rolling_restart, totals, started, args.crash)

            restart = asyncio.create_task(restart_later())
        print(f"{args.installs} SDKs over {len(keys)} project(s), {args.duration} s, mode {args.mode} ...", flush=True)
        await asyncio.gather(*(sdk.run(stop_at) for sdk in fleet))
        elapsed = time.monotonic() - started
        if restart is not None:
            await restart

    counts = await count_stored(projects, totals.created)
    # Latency of the RUN, not of the final flush: when the run ends, all the
    # SDKs flush at the same instant (a burst no real fleet makes: phones don't
    # all close the app together), and those requests wait in THIS script's
    # connection pool, not in the server (nginx's request times say so).
    latencies = sorted(took for sent, took in totals.timeline if sent < args.duration)
    final = [took for sent, took in totals.timeline if sent >= args.duration]

    def percentile(share: float) -> float:
        return latencies[min(len(latencies) - 1, int(share * len(latencies)))] * 1000

    print()
    for line in totals.restart_log:
        print("  " + line)
    print(f"elapsed                {elapsed:8.1f} s (the last {max(0.0, elapsed - args.duration):.1f} s: draining the queues)")
    print(f"events created         {len(totals.created):8d}   ({len(totals.created) / elapsed:,.0f} per second)")
    print(f"batches sent           {totals.batches_sent:8d}   ({totals.events_sent} events, re-sends included)")
    print(f"answers                accepted {totals.accepted}, duplicate {totals.duplicates}, rejected {sum(totals.rejected.values())} {dict(totals.rejected) or ''}")
    print(f"final flush            {len(final)} batches at once, the slowest answered after {max(final, default=0):.1f} s (client-side queueing)")
    print(f"batch latency (ms)     p50 {percentile(0.50):.1f}   p95 {percentile(0.95):.1f}   p99 {percentile(0.99):.1f}   max {latencies[-1] * 1000:.1f}"
          if latencies else "no answers")
    if args.timeline:
        print("latency over time (by when the batch was SENT):")
        buckets: dict[int, list[float]] = {}
        for sent, took in totals.timeline:
            buckets.setdefault(int(sent // 5) * 5, []).append(took)
        for start in sorted(buckets):
            values = sorted(buckets[start])
            print(f"  {start:3d}-{start + 5:3d} s  {len(values):6d} batches   p50 {values[len(values) // 2] * 1000:8.1f} ms   max {values[-1] * 1000:8.1f} ms")
    print(f"retries by cause       {dict(totals.retries) or 'none'}")
    print(f"nginx retried          {nginx_retries(since)} batch(es) on the other replica")
    print(f"stored                 {counts['stored']:8d}")
    print(f"  missing              {counts['missing']:8d}   (created, not stored: must be 0)")
    print(f"  extra copies         {counts['extra']:8d}   (stored twice: must be 0)")
    print(f"  unknown              {counts['unknown']:8d}   (stored, never created: must be 0)")
    exactly_once = counts["missing"] == 0 and counts["extra"] == 0 and counts["unknown"] == 0 and not totals.rejected
    print("EXACTLY ONCE: yes" if exactly_once else "EXACTLY ONCE: NO")
    return 0 if exactly_once else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--installs", type=int, default=2000, help="simulated SDKs (phones)")
    parser.add_argument("--projects", type=int, default=20, help="projects (write keys) they are spread over")
    parser.add_argument("--duration", type=float, default=60, help="seconds of tracking (then the queues drain)")
    parser.add_argument("--mode", choices=["fleet", "flood"], default="fleet")
    parser.add_argument("--events-per-second", type=float, default=0.5, help="per SDK, mode fleet")
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--flush-seconds", type=float, default=10, help="mode fleet (the real SDKs: 15 minutes)")
    parser.add_argument("--lose-responses", type=float, default=0.0, help="share of 200s thrown away (forces re-sends)")
    parser.add_argument("--rolling-restart", action="store_true", help="restart api-1 then api-2 (SIGTERM) mid-run")
    parser.add_argument("--crash", action="store_true", help="the same with SIGKILL: each replica dies mid-request")
    parser.add_argument("--connections", type=int, default=200, help="keep-alive connections shared by the fleet")
    parser.add_argument("--timeout", type=float, default=10, help="seconds per request, as an SDK would set it")
    parser.add_argument("--seed", type=int, default=8012)
    parser.add_argument("--timeline", action="store_true", help="latency per 5 seconds of the run")
    args = parser.parse_args()
    os.chdir(PROJECT_ROOT)
    return asyncio.run(main_async(args))


if __name__ == "__main__":
    raise SystemExit(main())
