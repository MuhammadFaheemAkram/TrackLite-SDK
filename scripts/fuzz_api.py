"""
FUZZ EVERY ENDPOINT FROM THE OPENAPI SCHEMA, WITH SCHEMATHESIS (Phase 8,
from RoamReady's, via DevJourney).

    .venv/bin/python -m scripts.fuzz_api                  # every operation, 30 examples each
    .venv/bin/python -m scripts.fuzz_api --examples 200   # longer
    .venv/bin/python -m scripts.fuzz_api --seed 8012      # repeat a run

WHAT FUZZING ADDS TO THE TESTS
The tests check what we THOUGHT of. Schemathesis reads /openapi.json (the
schema FastAPI writes from the code) and generates hundreds of requests per
endpoint: valid ones, edge cases (empty strings, huge numbers, \\u0000, odd
Unicode, dates in the year 9999, wrong types, missing fields), then checks
every answer:

    not_a_server_error            never a 500
    status_code_conformance       only status codes the schema lists
    response_schema_conformance   the body matches the documented model
    content_type_conformance      the documented Content-Type
    negative_data_rejection       invalid input -> 4xx, never 2xx
    positive_data_acceptance      valid input is not rejected as malformed
    ignored_auth                  an endpoint that needs a token refuses requests without one
    ... (`st run --help` lists them all)

For an analytics backend the most valuable target is POST /v1/batch: phones
in the wild send whatever an old, buggy or modified SDK builds. Every event
in a batch is free-form (`events: list[Any]`, checked by our own rules in
app/domain/events.py), so the fuzzer's odd values reach our code, not
Pydantic's.

Android analogy: a monkey test (adb shell monkey), but aimed: it knows the
shape of every request from the schema.

TWO API SURFACES, TWO CREDENTIALS, TWO PASSES
  1. the SDK API (/v1/...) with a project WRITE KEY
  2. the dashboard API (/api/v1/..., /health, /ready) with the OWNER's JWT
The SDK pass runs first: the dashboard pass may switch the project's SDK
off, block events or turn on a BLOCK tracking plan (all valid requests),
which would make the batches of a later SDK pass answer differently.

Every {project_id} in a path is the fuzz project's (a `schemathesis.toml`
written for the run): random project ids only ever reach the 404, and the
interesting code is behind it.

HOW IT RUNS (nothing touches your dev data)
  1. fresh tables in the TEST database (+ today's partitions)
  2. the API on 127.0.0.1:8013 against them (uvicorn, a subprocess), with
     rate limits OFF (thousands of requests a minute: a 429 isn't what we're
     looking for), Redis db 10 (no worker reads it), files in var/fuzz/
  3. an owner account, its project and write key (through the API)
  4. the two `st run` passes; the reports land in var/fuzz/
  5. the API is stopped; the exit code is 0 only if both passes found nothing new

THE BASELINE (scripts/fuzz_baseline.json): failures we READ and accepted.
Schemathesis only knows the schema, not the business rules, so some
"schema-valid request rejected" findings are the API being right.
docs/PHASE_8_SUMMARY.md lists each one and why. Listed there, they don't
fail the run; ANYTHING new still does. Add to it with --update-baseline,
and only after reading every new failure.

Not fuzzed: the live stream (GET .../events/live never ends by itself: each
generated request would wait for the timeout). tests/test_live.py covers it.
"""

import argparse
import asyncio
import os
import subprocess
import sys
import time
import urllib.request

import httpx

from app.core.config import PROJECT_ROOT, settings

PORT = 8013
BASE = f"http://127.0.0.1:{PORT}"
OWNER_EMAIL = "fuzz-owner@example.com"
OWNER_PASSWORD = "fuzz-password-123"  # a throwaway account in the TEST database only
BASELINE = PROJECT_ROOT / "scripts" / "fuzz_baseline.json"
REPORT_DIR = PROJECT_ROOT / "var" / "fuzz"


async def prepare_database() -> None:
    """Fresh tables + the partitions around today, like the test suite (create_all from the models)."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.core import clock
    from app.core.database import create_db_engine
    from app.models import Base
    from app.services.partitions import ensure_partitions

    engine = create_db_engine(settings.test_database_url)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
        await connection.run_sync(Base.metadata.create_all)
    async with async_sessionmaker(bind=engine, expire_on_commit=False)() as db:
        await ensure_partitions(db, clock.utc_now().date())
        await db.commit()
    await engine.dispose()


def make_owner_project() -> tuple[str, str, str]:
    """(the owner's access token, the project id, its write key), all made through the API."""
    with httpx.Client(base_url=BASE, trust_env=False) as client:
        client.post(
            "/api/v1/auth/register", json={"email": OWNER_EMAIL, "name": "Fuzz Owner", "password": OWNER_PASSWORD}
        ).raise_for_status()
        response = client.post("/api/v1/auth/login", data={"username": OWNER_EMAIL, "password": OWNER_PASSWORD})
        response.raise_for_status()
        token = response.json()["access_token"]
        response = client.post(
            "/api/v1/projects", json={"name": "Fuzz", "timeZone": "Asia/Karachi"}, headers={"Authorization": f"Bearer {token}"}
        )
        response.raise_for_status()
        body = response.json()
        return token, body["project"]["id"], body["writeKey"]["key"]


def wait_until_ready(server: subprocess.Popen) -> None:
    for _ in range(100):
        if server.poll() is not None:
            raise SystemExit("The API didn't start; see its output above.")
        try:
            urllib.request.urlopen(f"{BASE}/ready", timeout=1)
            return
        except OSError:
            time.sleep(0.2)
    raise SystemExit("The API didn't become ready in 20 s.")


def run_pass(name: str, credential: str, include_regex: str, args, config_file) -> int:
    print(f"\n=== {name} ===", flush=True)
    command = [
        str(PROJECT_ROOT / ".venv" / "bin" / "st"), "--config-file", str(config_file), "run", f"{BASE}/openapi.json",
        "--header", f"Authorization: Bearer {credential}",
        "--include-path-regex", include_regex,
        "--exclude-path-regex", "/events/live$",
        "--checks", "all",
        "--max-examples", str(args.examples),
        "--workers", str(args.workers),
        "--report", "junit,har",
        "--report-dir", str(REPORT_DIR / name),
        "--output-truncate", "true",
        "--no-color",
    ]
    if args.seed is not None:
        command.extend(["--seed", str(args.seed)])
    if BASELINE.exists() or args.update_baseline:
        command.extend(["--baseline", str(BASELINE)])
    if args.update_baseline:
        command.append("--baseline-update")
    # The token and the write key are printed nowhere: Schemathesis masks
    # Authorization by default (and the HAR report too).
    return subprocess.call(command, cwd=PROJECT_ROOT)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--examples", type=int, default=30, help="examples per operation (fuzzing phase)")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument(
        "--update-baseline",
        action="store_true",
        help=f"add this run's failures to {BASELINE.name} (only after reading each one: see the docstring)",
    )
    args = parser.parse_args()

    if settings.test_database_url is None or settings.test_database_url == settings.database_url:
        raise SystemExit("Set TEST_DATABASE_URL (a separate database): this script empties it.")
    asyncio.run(prepare_database())
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    environment = dict(os.environ)
    environment.update(
        {
            "DATABASE_URL": settings.test_database_url,
            "REDIS_URL": "redis://localhost:6379/10",
            "RATE_LIMIT_ENABLED": "false",
            "INGEST_RATE_LIMIT_ENABLED": "false",
            "ARCHIVE_DIR": str(REPORT_DIR / "archives"),
            "EXPORT_DIR": str(REPORT_DIR / "exports"),
            "OTEL_ENABLED": "false",
            "LOG_LEVEL": "WARNING",  # only problems; Schemathesis prints the rest
        }
    )
    server = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=PROJECT_ROOT,
        env=environment,
    )
    try:
        wait_until_ready(server)
        token, project_id, write_key = make_owner_project()
        # Every {project_id} is the fuzz project (an id, not a secret).
        config_file = REPORT_DIR / "schemathesis.toml"
        config_file.write_text(f'[parameters]\n"path.project_id" = "{project_id}"\n')
        sdk = run_pass("sdk", write_key, r"^/v1/", args, config_file)
        dashboard = run_pass("dashboard", token, r"^/(api/v1/|health$|ready$)", args, config_file)
        print(f"\nSDK pass: exit {sdk}; dashboard pass: exit {dashboard}")
        return sdk or dashboard
    finally:
        server.terminate()
        server.wait(timeout=15)


if __name__ == "__main__":
    sys.exit(main())
