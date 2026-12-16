# TrackLite API

The backend for the **TrackLite analytics SDK** (Android: `~/AndroidStudioProjects/TrackLite`, iOS: `~/BitFuse/iOS/TrackLite`). It is the 8th backend in this learning series, and the first one whose main callers are **apps, not people**: every app with the SDK inside sends its events here.

- **Stack:** async FastAPI, SQLAlchemy 2 (`AsyncSession`, asyncpg), Alembic, PostgreSQL 18, Redis + arq (from Phase 2), pytest. It is the same stack as Evently, Momentum, ConnectHub, DevJourney and RoamReady.
- **Port:** 8012.
- **Plan:** [docs/ROADMAP.md](docs/ROADMAP.md) has 8 backend phases, then the Android and iOS integrations (7A/7B).

**Phase 8 (this version): production.**
- **Docker Compose**: PostgreSQL 18, Redis 8, **two API replicas** behind **nginx** (`:8092`), the worker, a one-shot `migrate`, a `seed` on demand and Jaeger; one image, a non-root user, healthchecks, a connection budget;
- **nginx retries `POST /v1/batch` on the other replica even after sending it** (`non_idempotent`): safe only because every event carries its id and the server answers DUPLICATE;
- **OpenTelemetry tracing** (off by default; on in Compose, 1 trace in 10): a batch's SQL and Redis calls, each cron job, the batch's counts on its span, `X-Trace-Id` and `trace_id` in the logs for sampled traces; never the write key, the events, SQL values or the query string;
- **Schemathesis** over every operation (two passes: the write key for `/v1`, the owner's token for `/api/v1`): it found 3 server errors and 5 contract gaps, all fixed with tests; 16 accepted business rules in a baseline;
- **the ingestion load test**: 2,000 simulated SDKs that retry like the real ones, 2 % of answers thrown away on purpose, a rolling restart and a crash (`kill -9`) of each API replica mid-run, then every event id counted in PostgreSQL: **exactly once**, 62,114 of 62,114, nothing lost or doubled;
- **INSERT vs COPY vs a Redis Stream buffer**, and what a Redis crash loses with and without persistence;
- **partition pruning and the jobs at 400 days of partitions**, on 10M events;
- measured: ~10,100 events/s at the ceiling (two replicas at 99 % CPU, PostgreSQL at 31 %), tracing -2 % at 1 in 10, the rolling restart's slowest batch 112 ms.

**Phase 7: the SDK control plane and ingestion health.**
- a **remote SDK config** per project: the kill switch, batch size, flush interval, sampling rate, blocked events, session timeout. Every saved change is a new **version** (with who and when); the SDK reads it from `GET /v1/config` with an ETag; the server also **enforces** the kill switch (`SDK_DISABLED`) and blocked events (`EVENT_BLOCKED`) within 30 s, for old app versions too;
- **sampling per install**: one shared rule (SHA-256 of the lower-cased `anonymousId` against `rate × 2^32`), so a person is in or out with all their events, raising the rate keeps everyone who was in, and Kotlin, Swift and Python agree, checked against shared test vectors;
- **ingestion health**: accepted / duplicates / rejected by reason, **per SDK version** and per hour, and **data freshness** (how late events arrive, as a histogram: "95 % within 1 h"), from per-minute counters, plus the live "last event received";
- **key rotation in one call**: a new key, and the old one keeps working until its `expiresAt` (7 days by default), then answers **401** with a message saying it expired; `lastRefusedAt` shows that old app versions still send it; refused keys are cached so they cost one lookup a minute;
- a **volume alert**: every hour the worker compares the last hours with the same hours a week earlier and records an alert (and a log line) when one fell by more than half, never on minutes still waiting in Redis, never for a switched-off project;
- a test that an SDK knowing only Phase 1's fields reads today's config, and a contract file with made-up future fields for the SDKs' tests;
- measured on 11.8M ingest stats rows: the week-long health screen went from ~670 ms to 84 ms once the planner was told the disk is an SSD; the volume alert checks 1,001 projects in 167 ms.

**Phase 6: data lifecycle and governance.**
- a **tracking plan** per project (events, property types, required properties) in mode OFF, FLAG (stored and counted) or BLOCK (rejected with `PLAN_VIOLATION`; unplanned properties removed); violations counted in Redis and copied every minute, with a report per event, kind and property;
- **PII rules** applied before anything is stored or published: keys matching `*email*`, `*phone*` are HASHED (an HMAC with the project's own secret, so values still match and count), `*password*`, `*token*`, `*secret*` are DROPPED; the owner edits the list;
- **retention**: raw events kept 35–400 days per project (default 90). Every closed day is written to a gzipped NDJSON **archive** first (sha256, downloadable by the owner); days past every project's retention are **dropped** as whole partitions (`DETACH … CONCURRENTLY`), days past one project's are DELETEd; the rollups stay, so the charts keep their history;
- **data requests** (GDPR export / erasure): an EXPORT file of one whole person (people, installs, sessions, events, archived events included) or a DELETE of them everywhere, archives included, run by the worker with retries; afterwards only a keyed hash of the subject remains;
- measured on 10 million events.

**Phase 5: funnels, retention and the live view.**
- **funnels**: 2–6 ordered steps (each with optional property filters) within a conversion window, every start tried and each person counted at their furthest attempt; conversion per step, the median time between steps, a breakdown by the first step's app version, OS or any property. One SQL statement, one window function per step;
- **retention**: day or week cohorts (first seen, or first time doing an event), the share who came back (any event, or a chosen one) in each period after, periods counted from each person's own start, with `complete` for periods still running. Read from the rollups only;
- the **live view**: `GET /projects/{id}/events/live`, a Server-Sent Events stream of the events arriving now, through Redis pub/sub: one subscription per API process, a small queue per viewer, sampled when busy (at most 50 events a second, the rest counted in `skipped`), no database connection held while streaming;
- **Hypothesis** tests: the funnel SQL against a plain Python version on random event streams; retention against counting in Python;
- measured on 10 million events.

**Phase 4: rollups and insights.**
- **rollup tables** built by the worker from a watermark that follows the people job's: events per local hour per event name, people per local day, people per event per day; a late event just adds to its old bucket;
- the project's **local calendar**: hours and days cut in its time zone (Karachi's day starts at 19:00 UTC); changing the zone re-counts the project;
- the **insights API**: events and unique people over time (hour / day / week / month, zero-filled), a **breakdown** by app version, OS or any property (top 10 + "$other"), **DAU / WAU / MAU** with a one-pass sweep, an overview of today against yesterday, the event names;
- **HyperLogLog** in Redis for live approximate uniques, fed at ingest, ~0.8 % error in 12 KB a day;
- measured on 10 million events: raw scans against rollups, the build speed, HyperLogLog's real error.

**Phase 3: identity and sessions.**
- the **identity graph**: an install's anonymous events and the same person's logged-in events, on every device, become ONE person (`people`, `identities`); two different users are never merged, even on a shared tablet;
- **sessions**: grouped by the SDK's `sessionId`, or cut at 30-minute gaps ("gaps and islands" with window functions) for events without one; a late event can extend or join sessions;
- built by a worker job **incrementally from a watermark**: safe to crash, safe to run twice, and it can't skip a batch that commits late (an ingest transaction is limited to 20 s by PostgreSQL itself);
- the dashboard API: people, a person's **timeline** across installs, their sessions;
- measured: the new event indexes cost ingestion 2–8 %; the job handles ~20,000 events/s on a hard mix, after finding and fixing a prepared-statement plan trap (650 ms → 4 ms per statement).

**Phase 2: ingestion.**
- `POST /v1/batch`: up to 100 events per request, gzip, a 512 KB limit (zip bombs included), and **one result per event**: `ACCEPTED`, `DUPLICATE` or `REJECTED` with a code;
- **clock-skew correction** with the batch's `sentAt` (a phone 2 hours slow still gets its events at the right time), then the 31-days-old / 1-day-ahead rules;
- the `events` table **partitioned by day**, partitions kept ready by the API, the worker and the ingest service itself;
- **de-duplication by event id**: a retried batch never counts twice, even across midnight, even when two copies race;
- `event_contexts`: the SDK / app / OS / device stored once, not on every event;
- a **token bucket per write key** in Redis (2,000 events/s, bursts of 10,000), failing open;
- per-minute **ingest counters** in Redis, copied to `ingest_stats` by the arq worker;
- the SDK contract ([docs/SDK_CONTRACT.md](docs/SDK_CONTRACT.md)), with fixture files the Android and iOS tests will share;
- a first measurement: ~850 events/s at 1 event per request, ~8,500 at 100 (one process).

**Phase 1:**
- dashboard accounts (register, login, refresh, logout) for the people who READ analytics;
- projects (one per app), each with a reporting time zone, and members with roles OWNER / VIEWER;
- **write keys**: the credential the SDK sends. Stored as SHA-256 hashes, shown in full once, two active at a time so a key can be rotated, revocable;
- the SDK API's first endpoint, `GET /v1/config`, authenticated by write key, with a per-process key cache, an ETag and 304s;
- a seeded demo project, "TrackLite Sample", whose write key comes from `.env` (the sample apps will use the same one).

---

## What an Analytics Backend Is

### 1. Two kinds of users

| Who | How they authenticate | What they do | Where |
| --- | --- | --- | --- |
| **Apps** with the SDK (thousands of phones) | a project **write key**, `Authorization: Bearer tl_live_…` | send events, read the SDK config | the **SDK API**, `/v1/...` |
| **People** on the dashboard (developers, product managers) | email + password → JWT, as in every earlier project | manage projects, keys and members; from Phase 4, ask questions about the data | the **dashboard API**, `/api/v1/...` |

The person USING an app (the one tapping "Buy") never logs in to TrackLite. The SDK only knows them by ids the app gives it (Phase 2: `anonymousId`, `userId`).

### 2. What the SDKs had before

Both SDKs already save every event to a local database first, upload in batches, retry with backoff, and survive a crash. Only the network was fake (`FakeAnalyticsApi` / `FakeAnalyticsService`: 10 % random failures, then nothing). The sample apps pass `apiKey = "demo_key"`, which this server answers with `401 INVALID_WRITE_KEY`: the apps change to a real key in their 7A phase.

### 3. Why a write key is not a password

A write key ships inside every copy of the app, and anyone can extract it from an APK or IPA. So it is designed to be **harmless when it leaks**: it can only send events into ONE project and read the SDK config. It can't read data or change anything. Segment, Mixpanel, Amplitude and Firebase all work this way. Reading needs a dashboard login.

Even so, the server stores only `SHA-256(key)` (like refresh tokens), so a stolen database backup can't be used to write into every project.

### 4. Rotating a key

```text
1. POST /api/v1/projects/{id}/keys           -> key B (A still works; at most 2 active)
2. ship B in the next app release
3. watch A's lastUsedAt in GET .../keys      -> still moving = old app versions still send with A
4. POST /api/v1/projects/{id}/keys/{A}/revoke -> old versions get 401 and stop
```

Phase 7 does steps 1 and 4 in one call, so step 4 can't be forgotten:

```text
POST /api/v1/projects/{id}/keys/{A}/rotate  {"name": "Android 2.4", "expiresInHours": 168}
    -> newKey (B, shown once) + oldKey (A, expiresAt = in 7 days)
until expiresAt   A and B both work
after it          A gets 401 INVALID_WRITE_KEY: "This write key expired after a key rotation. ..."
                  A's lastRefusedAt: old app versions are still out there
expiresInHours 0  A is revoked at once (a leaked key)
```

---

## Quick Start

### Setup (once)

```bash
cd ~/BitFuse/Python/tracklite-api
python3.15 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
```

**Databases** (no extensions needed this time):

```bash
psql -h localhost -d postgres -c "CREATE ROLE tracklite_api_user LOGIN PASSWORD '<a password>'"
```

```bash
psql -h localhost -d postgres -c "CREATE DATABASE tracklite_db OWNER tracklite_api_user" -c "CREATE DATABASE tracklite_test_db OWNER tracklite_api_user"
```

**Redis** (Phase 2) must be running on `localhost:6379`:

```bash
brew services run redis
```

TrackLite uses database **8** (`REDIS_URL`); the tests use **11** and empty it before every test.

**`.env`** (git-ignored, `chmod 600`) holds:
- `DATABASE_URL`, `TEST_DATABASE_URL`;
- `JWT_SECRET_KEY` (32+ characters);
- `DEMO_USER_PASSWORD` (the seeded dashboard accounts);
- `DEMO_WRITE_KEY`: the demo project's write key, `tl_live_` + 20–64 URL-safe characters. Make one with:

```bash
python3 -c "import secrets; print('tl_live_' + secrets.token_urlsafe(24))"
```

### Run

```bash
.venv/bin/alembic upgrade head
```

```bash
.venv/bin/python -m scripts.seed_demo_data
```

```bash
.venv/bin/uvicorn app.main:app --port 8012
```

The worker (a second terminal): partition maintenance, the ingest counters, people and sessions (Phase 3), the rollups (Phase 4), (Phase 6) the violation counts, data requests and the hourly retention job, and (Phase 7) the hourly volume alert and the daily prune of old ingest stats.

```bash
.venv/bin/arq app.jobs.worker.WorkerSettings
```

The API works without it (it prepares partitions at startup and creates a missing one itself); the per-minute counters, people and sessions wait for it. People and sessions lag 2–3 minutes behind the events by design (`processedUntil` in the answers).

Open http://127.0.0.1:8012/docs. Swagger's **Authorize** dialog has two boxes:
- **OAuth2PasswordBearer**: log in as `demo@tracklite.app` (OWNER of "TrackLite Sample") or `viewer@tracklite.app` (VIEWER), password `DEMO_USER_PASSWORD`;
- **WriteKey**: paste `DEMO_WRITE_KEY` to try `GET /v1/config` and `POST /v1/batch`.

The demo project's id is fixed: `7e1a1c4e-5b0d-4c1e-9a3f-2d6b8c0e4f17`.

### Tests

```bash
.venv/bin/pytest -q
```

```bash
.venv/bin/pyflakes app tests scripts
```

```bash
.venv/bin/alembic check
```

536 tests, against a real PostgreSQL test database (`TEST_DATABASE_URL`) and Redis database 11.

**Measure ingestion** (the API running; see the script's docstring for the rate limit):

```bash
.venv/bin/python -m scripts.measure_ingest
```

**Measure the people-and-sessions job** (uses the TEST database, which it drops and re-creates; not while the tests run):

```bash
.venv/bin/python -m scripts.measure_derive
```

**Measure rollups against raw events on 10M events** (the TEST database and Redis db 10; ~6 GB of disk, ~10 minutes):

```bash
.venv/bin/python -m scripts.measure_rollups
```

**Measure Phase 6 on 10M events**: the ingest policy, archiving, DELETE against DROP, data requests (the TEST database; ~7 GB of disk, ~15 minutes):

```bash
.venv/bin/python -m scripts.measure_retention
```

**Measure Phase 7**: sampling, refused keys, `GET /v1/config` with and without the policy cache, the health screen and the volume alert on ~12M ingest_stats rows (the TEST database and Redis db 10; ~2 GB, a few minutes):

```bash
.venv/bin/python -m scripts.measure_health
```

**Phase 8: everything in Docker** (Colima on this Mac; ports differ from development, so both can run):

```bash
colima start --cpu 4 --memory 6
```

```bash
docker compose up --build -d
```

```bash
docker compose --profile demo run --rm seed
```

nginx: http://localhost:8092 (the API and Swagger behind it) · Jaeger: http://localhost:16692 · PostgreSQL: `127.0.0.1:5452` (`POSTGRES_PASSWORD` in `.env`). `docker compose down` stops it; the data stays in the volumes.

**Fuzz every operation** (the TEST database, an API on :8013, Redis db 10; ~1 minute):

```bash
.venv/bin/python -m scripts.fuzz_api
```

**The ingestion load test** (the Compose stack must be up; see the script's docstring for every option):

```bash
.venv/bin/python -m scripts.load_ingest --rolling-restart --lose-responses 0.02 --timeline
```

**INSERT vs COPY vs a Redis Stream** (the TEST database, or `--docker` for a database of its own in the Compose PostgreSQL; `--loss` starts a throwaway Redis container and kills it):

```bash
.venv/bin/python -m scripts.measure_ingest_paths --docker --loss
```

**Partitions at 400 days of retention** (after `measure_rollups --keep`):

```bash
.venv/bin/python -m scripts.measure_partitions
```

**Measure funnels and retention on 10M events** (after `measure_rollups --keep`, which leaves its data in the test database):

```bash
.venv/bin/python -m scripts.measure_rollups --keep
```

```bash
.venv/bin/python -m scripts.measure_funnels
```

---

## Deployment (AWS EC2)

Runs on the same EC2 instance as SpendWise and the other APIs: one Nginx site with HTTPS, one path per API. This API lives at **`https://<domain>/tracklite/`**, as the `tracklite-api` systemd service on `127.0.0.1:8012`, with the arq worker as `tracklite-worker`, the server's own Redis and a Neon database on **PostgreSQL 17 or newer** (`transaction_timeout`). One-time setup is `deploy/ec2/setup_server.sh`; after that every deploy (migrations included) is one command from your Mac:

```bash
ssh spendwise-ec2 'sudo bash /opt/tracklite/tracklite-api/deploy/ec2/deploy.sh'
```

The SDKs' base URL is then `https://<domain>/tracklite/`. Steps, the Neon URL change for asyncpg, your first project and write key, and the live view behind Nginx: **[docs/DEPLOY_EC2.md](docs/DEPLOY_EC2.md)**.

---

## API (Phases 1–8)

**Operations** (no auth): `GET /health` · `GET /ready`

**Dashboard** (`/api/v1`, JWT):

| Method + path | Who | What |
| --- | --- | --- |
| `POST /auth/register` | anyone | create an account (10 / min / IP) |
| `POST /auth/login` | anyone | form data `username` + `password` → tokens (20 / min / IP, 5 / min / email) |
| `POST /auth/refresh` · `POST /auth/logout` | anyone | rotate / end a session |
| `GET /me` · `PATCH /me` | you | your account; rename |
| `GET /projects` | you | your projects, with your role in each |
| `POST /projects` | you | create one: you're OWNER; the answer holds its first write key **once** |
| `GET /projects/{id}` | member | one project |
| `PATCH /projects/{id}` | OWNER | name, time zone, `retentionDays` (35–400, Phase 6) |
| `GET /projects/{id}/keys` | OWNER | keys without secrets (prefix, last used, revoked; Phase 7: `expiresAt`, `lastRefusedAt`) |
| `POST /projects/{id}/keys` | OWNER | a new key, shown once (**409 KEY_LIMIT** with 2 active) |
| `POST /projects/{id}/keys/{keyId}/revoke` | OWNER | stop a key (idempotent) |
| `POST /projects/{id}/keys/{keyId}/rotate` | OWNER | Phase 7: `{"name", "expiresInHours": 168}` → **201** `newKey` (shown once) + `oldKey` with `expiresAt` (0 = revoke now). **409 KEY_LIMIT** / **KEY_NOT_ACTIVE** |
| `GET /projects/{id}/members` | member | who's in it |
| `POST /projects/{id}/members` | OWNER | add an account by email (**422 USER_NOT_FOUND**, **409 ALREADY_MEMBER**) |
| `PATCH /projects/{id}/members/{userId}` | OWNER | change a role (**422 LAST_OWNER**) |
| `DELETE /projects/{id}/members/{userId}` | OWNER, or yourself | remove someone / leave (**422 LAST_OWNER**) |

| `GET /projects/{id}/people` | member | Phase 3: people, most recently seen first (keyset pages); `?userId=` / `?anonymousId=` find one; `processedUntil` |
| `GET /projects/{id}/people/{personId}` | member | user id, installs, `mergedIds` (a merged-away id answers with the person it went into) |
| `GET /projects/{id}/people/{personId}/events` | member | the person's timeline from every install, newest first, with each event's context |
| `GET /projects/{id}/people/{personId}/sessions` | member | their sessions, newest first: `source` SDK / INFERRED, `durationSeconds`, `eventCount` |
| `GET /projects/{id}/insights/events` | member | Phase 4: `?event=&from=&to=&interval=hour\|day\|week\|month&breakdown=`: zero-filled buckets (`label` local, `start` UTC) with events and unique people, totals, `segments` (top 10 + `$other`), `rolledUpTo` |
| `GET /projects/{id}/insights/active-users` | member | DAU / WAU / MAU per day; `?mode=exact` (people, rollups, ≤ 92 days) or `approx` (distinct ids, live, last 32 days; **503 LIVE_COUNTS_UNAVAILABLE** without Redis) |
| `GET /projects/{id}/insights/overview` | member | today against yesterday (events, people), live people today, the top 5 events today |
| `GET /projects/{id}/insights/event-names` | member | the last 30 days' event names, most frequent first |
| `POST /projects/{id}/insights/funnel` | member | Phase 5: `{"steps": [{"event": "app_opened"}, {"event": "purchase", "where": {"plan": "pro"}}], "from", "to", "windowMinutes": 1440, "breakdown"}`: people, conversion and median seconds per step, `segments`, `processedUntil`. ≤ 31 days to enter, window ≤ 30 days |
| `POST /projects/{id}/insights/retention` | member | `{"unit": "day"\|"week", "from", "to", "periods": 7, "startEvent", "returnEvent"}`: cohorts with `size` and one cell per started period (`people`, `rate`, `complete`), `rolledUpTo` |
| `GET /projects/{id}/events/live` | member | an SSE stream (`text/event-stream`): `ready`, `events` (`events` + `skipped`), `: keep-alive` every 15 s, `closed`. **503 LIVE_UNAVAILABLE** without Redis or with too many viewers |
| `GET /projects/{id}/tracking-plan` · `PUT` | member · OWNER | Phase 6: `{"mode": "OFF"\|"FLAG"\|"BLOCK", "events": [{"name", "description", "properties": {"plan": {"type": "string", "required": true}}}]}`, replaced whole |
| `GET /projects/{id}/tracking-plan/violations` | member | `?from=&to=` (UTC days, ≤ 92): per event, kind (`UNPLANNED_EVENT`, `UNPLANNED_PROPERTY`, `WRONG_TYPE`, `MISSING_PROPERTY`) and property: `count`, `blocked` |
| `GET /projects/{id}/pii-rules` · `PUT` | member · OWNER | `{"rules": [{"pattern": "*email*", "action": "HASH"\|"DROP"}]}`, the first match wins |
| `GET /projects/{id}/archives` | member | `retentionDays`, `eventsKeptFrom`, the day archives (`events`, `bytes`, `sha256`, `deletedAt`, `rewrittenAt`) |
| `GET /projects/{id}/archives/{day}` | OWNER | one UTC day's events, `.ndjson.gz` (`X-Archive-SHA256`) |
| `POST /projects/{id}/data-requests` | OWNER | `{"kind": "EXPORT"\|"DELETE", "userId"\|"anonymousId"}` → **202** PENDING (**409 TOO_MANY_OPEN_REQUESTS** at 20) |
| `GET /projects/{id}/data-requests` · `/{rid}` | OWNER | status PENDING → RUNNING → DONE / FAILED, `people`, `events`, `archivedEvents`, `subjectHash` |
| `GET /projects/{id}/data-requests/{rid}/file` | OWNER | an EXPORT's `.ndjson.gz` for 7 days (**409 NOT_READY**, **410 GONE**) |
| `GET /projects/{id}/sdk-config` · `PUT` | member · OWNER | Phase 7: the remote SDK config (every field required in a PUT) with `version`, `updatedAt`, `updatedBy`; the same settings again = no new version |
| `GET /projects/{id}/sdk-config/history` | member | the last 50 versions, newest first |
| `GET /projects/{id}/ingestion-health` | member | `?hours=24` (1–168): `totals`, `bySdk` (per SDK version, with `rejectedByCode`, `lastSeenAt`), `hourly`, `freshness` (lateness buckets, `medianWithin`, `p95Within`, `lastEventReceivedAt`), `volumeAlerts` (7 days) |

A stranger gets **404** for every project route (the project might as well not exist); a viewer gets **403** for an owner's action. Pages: pass `nextCursor` back as `?cursor=`; a cursor that isn't ours is a **422**. Insights ranges are whole local days (`?from=2026-11-06&to=2026-12-05`, both included); a backwards or too long range is **422 INVALID_RANGE**.

**SDK** (`/v1`, write key):

| Method + path | What |
| --- | --- |
| `GET /v1/config` | the project's SDK config (Phase 7: editable, `version`). `ETag` + `Cache-Control: private, max-age=300`; `If-None-Match` → **304**. **401 INVALID_WRITE_KEY** for a missing, unknown, revoked or expired key |
| `POST /v1/batch` | up to 100 events (gzip welcome). **200** with one result per event (`ACCEPTED` / `DUPLICATE` / `REJECTED` + code; Phase 6: `PLAN_VIOLATION` in BLOCK mode; Phase 7: `SDK_DISABLED`, `EVENT_BLOCKED`). PII rules apply before storing. **413** too big / too many, **415** encoding, **422** envelope, **429** rate limited (`Retry-After`). The full contract: [docs/SDK_CONTRACT.md](docs/SDK_CONTRACT.md) |

```json
{"enabled": true, "batchSize": 20, "flushIntervalSeconds": 900, "samplingRate": 1.0,
 "blockedEvents": [], "sessionTimeoutSeconds": 1800, "version": 0}
```

**Every error** has one shape: `{"detail": "...", "code": "NOT_FOUND", "requestId": "..."}` (+ `errors` for validation).

---

## Project Structure

```text
app/
  main.py                    the app: middleware, error handlers, the two routers
  api/
    router.py                dashboard_router (/api/v1) and sdk_router (/v1)
    deps.py                  get_current_user (JWT) and get_write_key (write key), the services
    openapi_errors.py        documents each route's error responses
    routes/
      auth.py  me.py         dashboard accounts
      projects.py            projects, write keys, members
      people.py              people, their timelines and sessions
      insights.py            charts (Phase 4), funnel and retention (Phase 5)
      live.py                GET events/live, the SSE stream (closes its DB session first)
      governance.py          tracking plan, violations, PII rules, archives
      data_requests.py       EXPORT / DELETE requests and the export file
      sdk_control.py         NEW: the SDK config (versions, history), ingestion health
      sdk.py                 GET /v1/config, POST /v1/batch
      health.py              /health, /ready
  core/
    config.py                settings from .env
    database.py              the async engine and sessions
    write_keys.py            make, hash and check write keys; the per-process cache
    request_body.py          the size limit and gzip for POST /v1/batch (a custom route class)
    token_bucket.py          the per-key token bucket (a Lua script in Redis), fail open
    redis_client.py          one Redis client per process, short timeouts
    live_hub.py              one pub/sub connection per process, a bounded queue per viewer
    ingest_policy.py         each project's plan + PII rules + (Phase 7) SDK config, cached 30 s per process
    http_cache.py            ETag from content, If-None-Match, 304
    tracing.py               NEW: OpenTelemetry (off by default): spans, sampling, traced cron jobs
    cursors.py               opaque keyset-pagination cursors
    security.py              Argon2 (in a thread), JWTs, refresh-token hashes
    rate_limit.py            login / register limits (a table, fixed windows)
    exceptions.py            the error types and the one error shape
    logging.py middleware.py request ids, one log line per request
    clock.py db_errors.py    the injectable clock; which constraint failed
  domain/
    sdk_config.py            the SDK settings, defaults + stored, the sampling rule (pure)
    ingestion_health.py      NEW: lateness buckets, percentiles, the volume rule (pure)
    events.py                the rules for one event + clock-skew correction (pure)
    identity.py              the identity rules: who is the same person (pure)
    sessions.py              the 30-minute gap rule, the tests' reference (pure)
    funnels.py               the funnel rule, every start tried (pure; the tests' reference)
    tracking_plan.py         checking one event against the plan (pure)
    pii.py                   the PII rules: match keys, HMAC values (pure)
  jobs/                      the arq worker and its nine cron jobs
  models/                    users, refresh_tokens, rate_limit_counters,
                             projects, project_members, write_keys,
                             events (partitioned by day), event_contexts, ingest_stats,
                             people, identities, sessions, worker_watermarks (Phase 3),
                             rollup_hourly, rollup_daily_people, rollup_daily_event_people,
                             rollup_rebuilds (Phase 4),
                             tracking_plan_events, schema_violations,
                             event_archives, data_requests (Phase 6),
                             sdk_config_versions, volume_alerts (Phase 7)
  schemas/                   request / response shapes (camelCase JSON)
  services/
    project_access.py        THE access check: 404 strangers, 403 low role, lock option
    project_service.py       projects (+ the first key, in one transaction)
    write_key_service.py     keys: the limit under a lock, revoke, rotation
    member_service.py        members: the last-owner rule under a lock
    auth_service.py me_service.py
    ingest_service.py        a batch from JSON to rows: dedupe, contexts, the missing-partition retry
    partitions.py            daily partitions, CREATE + ATTACH under an advisory lock
    ingest_stats.py          per-minute counters per SDK version + lateness, Redis -> PostgreSQL
    derive_service.py        the worker job: events -> people, installs, sessions (watermark, chunks)
    people_service.py        reading people, timelines and sessions
    rollup_service.py        the worker job: events -> rollups (one SQL statement per window)
    insights_service.py      the charts' queries (rollups; raw events only for breakdowns)
    live_uniques.py          HyperLogLog in Redis: PFADD at ingest, PFCOUNT for live uniques
    funnel_service.py        the funnel in one SQL statement (one window function per step)
    retention_service.py     cohorts and returns, from the rollups
    live_events.py           PUBLISH after ingest (quiet when nobody listens), the SSE generator
    plan_violations.py       violation counts, Redis -> schema_violations (like the ingest stats)
    governance_service.py    the plan, the rules, the retention status
    archive_service.py       the hourly job: archive closed days, DROP / DELETE past retention
    data_request_service.py  EXPORT / DELETE of one person; the worker side (SKIP LOCKED, retries)
    sdk_config_service.py    NEW: the SDK config's versions (the next number under a lock)
    ingestion_health_service.py NEW: the health screen, four grouped queries on ingest_stats
    volume_alerts.py         NEW: the hourly volume alert, the daily prune
alembic/versions/            six migrations
scripts/seed_demo_data.py    the demo accounts, project, key (and partitions)
scripts/measure_ingest.py    events per second for 1, 20 and 100 events per request
scripts/measure_derive.py    the people-and-sessions job on a hard mix (test database)
scripts/measure_rollups.py   raw events vs rollups on 10M events, HyperLogLog's error
scripts/measure_funnels.py   funnels and retention on the same 10M events
scripts/measure_retention.py the policy's cost, archiving, DELETE vs DROP, data requests (10M)
scripts/measure_health.py    sampling, refused keys, /v1/config, health + alert on ~12M stats rows
scripts/fuzz_api.py          NEW: Schemathesis over every operation, two passes (write key, owner token)
scripts/fuzz_baseline.json   NEW: the accepted findings (business rules a schema can't express)
scripts/load_ingest.py       NEW: thousands of simulated SDKs + a rolling restart / crash, exactly-once count
scripts/measure_ingest_paths.py  NEW: INSERT vs COPY vs a Redis Stream, and what a Redis crash loses
scripts/measure_partitions.py    NEW: pruning and the jobs with 400 days of partitions
Dockerfile, .dockerignore    NEW: one image (API by default; migrate, seed, worker by command)
docker-compose.yml           NEW: db, redis, jaeger, migrate, seed, api x2, worker, proxy
deploy/nginx/nginx.conf      NEW: the one door: load balancing, batch retries, the SSE location
deploy/ec2/                   AWS EC2: setup_server.sh, deploy.sh, run.sh, systemd units (API + worker),
                             Nginx files, secrets template
tests/                       536 tests (conftest.py explains the fixtures)
tests/fixtures/contract/     the exact batches the Android and iOS SDKs will send; (Phase 7) a config
                             answer with future fields, the sampling test vectors
```

---

## One Request, Start to Finish: `GET /v1/config`

```text
SDK:  GET /v1/config
      Authorization: Bearer tl_live_9fQx…
      If-None-Match: "cfg-ae550d51badefa14"

1. middleware.py         picks a request id, starts the timer
2. deps.get_write_key    HTTPBearer reads the header ("WriteKey" in Swagger)
3. write_keys.authenticate_write_key
     a. shape check: "tl_live_" + 20-64 URL-safe characters    (garbage never reaches the database)
     b. SHA-256 of the key
     c. in the cache and not expired?  -> done, NO query        (most requests)
     d. else SELECT id, project_id, last_used_at, revoked_at, expires_at, … FROM write_keys
             WHERE key_hash = $1                                  (one index lookup)
        none -> 401 INVALID_WRITE_KEY
        revoked / expired (Phase 7) -> remember the REFUSAL for 60 s, touch last_refused_at,
             401 INVALID_WRITE_KEY "This write key was revoked / expired after a key rotation…"
     e. last_used_at older than an hour? -> UPDATE it, COMMIT
     f. remember it for 60 seconds (a rotated key: only until its expiresAt)
4. routes/sdk.py         the project's config from the policy cache (Phase 7: 30 s per process;
                         a miss is ONE query: the project + its newest config version),
                         hashes the JSON into the ETag
     matches If-None-Match? -> 304, no body
     else                   -> 200 + ETag + Cache-Control: private, max-age=300
5. middleware.py         adds X-Request-ID, logs "GET /v1/config 304 0.3ms"
                         (the path only: never the header, never the query string)
```

Measured on the dev server: the first request 6.4 ms (the SELECT and the `last_used_at` UPDATE), the next ones 0.3–0.4 ms (the cache).

---

## One Request, Start to Finish: `POST /v1/batch`

```text
SDK:  POST /v1/batch          Content-Encoding: gzip     Authorization: Bearer tl_live_…
      {"sentAt": …, "context": {…}, "events": [ 20 events ]}

1. request_body.LimitedBodyRoute     Content-Length > 512 KB? 413 at once
                                     read the stream, counting; gunzip with max_length (no zip bombs)
2. deps.get_write_key                the key -> project (cache, as for /v1/config)
3. FastAPI + BatchRequest            the ENVELOPE: sentAt (ISO, never a number), context, a list
                                     (wrong -> 422 for the whole batch: an SDK bug)
4. routes/sdk.py                     more than 100 events -> 413 TOO_MANY_EVENTS ("split it")
                                     token bucket: 20 tokens from this key's bucket, or 429 + Retry-After
5. ingest_service.ingest
     a. offset = received_at - sentAt                                     (the phone's clock error)
     b. each event: domain/events.validate_event -> ValidEvent or Rejection(code)
        corrected ts = timestamp + offset; TOO_OLD / IN_FUTURE judged on it
        the same id twice in this batch -> DUPLICATE
     c. event_contexts: SELECT by (project, sha256 of the context); INSERT only if new
     d. SELECT id FROM events WHERE project_id = $1
            AND event_date IN (each day ± 1)  AND id IN (…)               (partition pruning)
     e. INSERT INTO events VALUES (…), (…), …  ON CONFLICT DO NOTHING RETURNING id
        (no partition for a day? roll back, create it, run d + e once more)
     f. COMMIT                                                            (now a 200 is true)
     g. Redis: HINCRBY tl:ingest:<project>:<minute> accepted 18 …         (best effort)
     h. Redis: PFADD tl:hll:<project>:<local day> "a:install-1" "u:42" …   (Phase 4: live uniques,
        the ACCEPTED events only, best effort)
     i. Redis: PUBLISH tl:live:<project> {"events": [≤ 20], "total": 18}    (Phase 5: the live view;
        nobody listening -> this process stays quiet for that project for 2 s)
6. 200 {"accepted": 18, "duplicates": 1, "rejected": 1, "results": [ one per event, in order ]}
```

Measured on the dev server (one uvicorn process, 8 concurrent clients, gzip, rate limit off):

| Events per request | Requests/s | Events/s | p50 | p95 |
| --- | --- | --- | --- | --- |
| 1 | 849 | 849 | 9.0 ms | 12.0 ms |
| 20 | 315 | 6,295 | 24.4 ms | 35.0 ms |
| 100 | 85 | 8,498 | 92.7 ms | 118.6 ms |

Batching is the whole game: 100 events per request store 10× more per second than 1 per request. With 16 clients instead of 8, the events per second stayed the same and the latency doubled: one process is CPU-bound (Python checking each event, building one big INSERT). More processes, `COPY` and a Redis buffer are Phase 8's comparison.

---

## One Run of the Worker: People and Sessions

Every minute at :40 (`derive_people_and_sessions`), chunk by chunk until caught up:

```text
1. BEGIN; pg_try_advisory_xact_lock(7302)      another worker has it? skip this run
2. SET LOCAL plan_cache_mode = force_custom_plan
3. SELECT … FROM events                        up to 5,000 events received after the watermark,
   WHERE received_at > watermark                within 10 minutes, never newer than now - 2 min
     AND received_at <= window end              (a full chunk leaves its last received_at for next time)
4. people, per project                         load only the ids this chunk mentions;
                                                IdentityGraph decides; one INSERT of new people,
                                                one UPDATE for logins, the merges, one upsert of installs
5. sessions                                    SDK: upsert (earliest, latest, count + n)
                                                inferred: DELETE the install's sessions near the new
                                                events, re-compute that range with lag() + sum()
6. watermark = the last received_at read; COMMIT
```

A crash anywhere before 6 rolls back everything, including the watermark: the next run reads the same events again.

Measured (`scripts/measure_derive.py`): ~21,000 events/s on 100,000 events from 10,000 installs (logins, merges, half without session ids); ~117,000 events/s on the Benchmark project's 50 installs. Before the plan fix in step 2 it was 8,500: see "Design Decisions (Phase 3)".

---

## One Run of the Worker: Rollups

Every minute at :50 (`build_rollups`), ten seconds after the people job, window by window until caught up:

```text
1. BEGIN; pg_try_advisory_xact_lock(7303)      another worker has it? skip this run
2. SET LOCAL plan_cache_mode = force_custom_plan
3. rollup_rebuilds                             a project whose time zone changed: delete its
                                                rollups, count it again up to the watermark
4. ONE statement for the window                 events received after the watermark, up to
   WITH new AS (events + person + local time)   60 minutes later, NEVER past the people job's
        hourly AS (INSERT … ON CONFLICT + n)    watermark; an empty window jumps to the next event
        daily_people AS (INSERT … + n)
        event_people AS (INSERT … DO NOTHING)
5. watermark = the window's end; COMMIT
```

Measured on 10M events (`scripts/measure_rollups.py`; details in [docs/PHASE_4_SUMMARY.md](docs/PHASE_4_SUMMARY.md)):

| 30-day question | Raw events | Rollups |
| --- | --- | --- |
| Events per day | 3,085 ms | 1.9 ms |
| One event per day | 287 ms | 0.2 ms |
| Unique people per day + total | 5,689 ms | 783 ms |
| DAU / WAU / MAU (vs COUNT(DISTINCT) per window) | 16 s | 1.5 s |

Built from scratch at ~23,000 events/s. HyperLogLog's daily error averaged 0.6 % (worst 0.9 %) in 14 KB a day.

---

## One Funnel, Start to Finish

`POST /insights/funnel` with `app_opened → viewed_pricing → purchase`, window 1 day, entering Nov 6 – Dec 5, in a project on UTC:

```text
1. ProjectAccess (VIEWER); local days -> UTC instants; the people job's watermark
2. ONE statement:
   candidates   events of the 3 names, partitions Nov 6 .. Dec 6 (the window after the last day),
                received_at <= watermark, each with its step (unnest of names + filters)
                and its person (the user's person, else the install's)
   level1       a step-1 event in the range        -> path [09:00]
   level2       max(path at step 1) over this person's STRICTLY EARLIER events,
                + this event if within the window   -> path [09:00, 09:05]
   level3       the same for step 3                 -> path [09:00, 09:05, 09:30]
   chosen       each person's furthest path (DISTINCT ON person)
   SELECT       count per step (FILTER), median seconds between steps (percentile_cont)
3. conversion from the previous step and from the first, in Python
```

Measured on 10M events (`scripts/measure_funnels.py`; details in [docs/PHASE_5_SUMMARY.md](docs/PHASE_5_SUMMARY.md)):

| Funnel | First version | Now |
| --- | --- | --- |
| 3 steps over the most common event, 30 days (4.1M candidate events) | 105 s | 6.3 s |
| the same, 7 days | 6.1 s | 1.1 s |
| 6 steps over rarer events, 30 days | 47 s | 3.6 s |
| Retention, 14 daily cohorts of 50,000 people (rollups) | | 0.7 s |

Two changes, both found with `EXPLAIN ANALYZE`: a window frame without `EXCLUDE GROUP` (which made `max()` quadratic), and a property filter written so the planner's row estimate leads it to hash joins.

---

## One Hour of Retention, Start to Finish

```text
worker, every hour at :20                                   app/services/archive_service.py
  1. pg_try_advisory_lock(7304) on ONE autocommit connection   (busy? skip this run)
  2. archive: every attached partition older than today - 32 days, not archived yet
       per project of that day: stream its rows (5,000 at a time) -> <project>/2026/09/20260920.ndjson.gz.tmp
                                fsync, rename, INSERT event_archives (events, bytes, sha256)
       the watermark "archives" moves past the day; then to the last closed day
  3. mark: projects.events_kept_from = today - retention_days       (forward only, under the rollups' lock)
  4. drop: a partition older than EVERY project's events_kept_from
       count rows per project == the archives?  (else stop: ArchiveMismatchError)
       ALTER TABLE events DETACH PARTITION events_20260820 CONCURRENTLY;  DROP TABLE events_20260820
  5. delete: an archived day older than ONE project's events_kept_from
       DELETE FROM events_20260920 WHERE project_id = P   -> rowcount == archive.events, or ROLLBACK
  6. pg_advisory_unlock(7304)
```

## One DELETE Request, Start to Finish

```text
POST /projects/{id}/data-requests {"kind": "DELETE", "userId": "sara"}   OWNER, 202, PENDING, subjectHash = HMAC(salt, "user:sara")
worker, every minute at :25                                  app/services/data_request_service.py
  SELECT ... FOR UPDATE SKIP LOCKED      -> RUNNING, attempts + 1
  one transaction:
    pg_advisory_xact_lock(7302), (7303), pg_try_advisory_xact_lock(7304)   (retention running? back to PENDING, next minute)
    the person: sara's person + everyone merged into her (recursive CTE), their installs
    DELETE events (user_id = 'sara' OR (user_id IS NULL AND anonymous_id IN installs)), sessions,
           rollup_daily_people / rollup_daily_event_people rows, people (identities go with them)
    the archives of her active days (+-1): rewritten without her lines (a byte pre-filter), counts + sha256 updated
    DONE, userId / anonymousId cleared
  COMMIT
```

## One Key Rotation, Start to Finish

```text
day 0   POST /keys/{A}/rotate {"expiresInHours": 168}
          lock the project row -> A active? -> fewer than 2 active? -> A.expires_at = day 7, key B created
          COMMIT -> forget A in this process's cache (re-read at its next request, cached only until day 7)
day 0-7 apps with A and apps with B both send; A's lastUsedAt keeps moving while old versions are out there
day 7   A's cache entry ends exactly at expires_at -> SELECT -> expired
          -> 401 INVALID_WRITE_KEY "This write key expired after a key rotation. Ship the app with the project's current write key."
          -> last_refused_at = now (at most hourly), the refusal cached 60 s
          (100,000 old installs still trying: ONE lookup per minute per API process)
later   GET /keys: A active false, lastRefusedAt still moving = old versions still out there
```

---

## One Hour of the Volume Alert

```text
12:05:30  the worker: check 09:00, 10:00, 11:00 (the last 3 complete hours)
          any of their minutes still pending in Redis?  -> skip that hour this run
          ONE query: accepted per (project, hour) for those hours AND the same hours 7 days earlier
            (the index on ingest_stats.minute; every project at once)
          per project and hour: last week >= 100 and this week < 50 % of it?  (no row this week = 0)
          kill switch off for that project?  -> expected, skip
          INSERT INTO volume_alerts ... ON CONFLICT (project, hour) DO NOTHING RETURNING id
            new row  -> WARNING "Volume alert: project … stored 180 events in 2026-12-07 11:00 UTC, 2400 … (-92.5 %)"
            old row  -> nothing (checked again, never reported twice)
```

---

## Design Decisions (Phase 8)

- **Two replicas of one process each, not one container with `--workers 2`.** A deploy restarts them one at a time; nginx balances them.
- **nginx is the only door.** No published API port; nginx overwrites `X-Forwarded-For`, so Uvicorn may trust it and the login limits see real addresses.
- **The batch endpoint may be retried by the proxy, even after it was sent** (`non_idempotent`), because ingestion is idempotent by event id. Every other POST keeps nginx's safe default.
- **A 200 still means "in PostgreSQL".** The Redis Stream buffer acknowledges faster, but the API's CPU is the limit (~10,100 events/s) while PostgreSQL has ~9× headroom; buffering would make a 200 weaker and nothing faster for the phones.
- **Plain INSERT, not COPY,** for 100-event batches: COPY needs a staging table to skip duplicates, and that cost more than it saved. COPY straight into the table can't take a retried event.
- **Tracing on in Compose, 1 in 10.** -2 % at the ceiling, against -7 % for every trace. `X-Trace-Id` only when the trace was kept.
- **Strict where a lax read is dangerous.** The SDK config takes JSON numbers in either spelling (`900` and `900.0`), never a bool or a string; days are `YYYY-MM-DD`, never a number of seconds.
- **The fuzz baseline is reviewed, not generated.** Each entry is a business rule, listed in `docs/PHASE_8_SUMMARY.md`; anything new fails the run.
- **The jobs' reads carry an `event_date` bound taken from ingest's own rules** (31 days back, 24 h ahead, one spare day each side), sent as date parameters so the planner prunes. Without it, 400 days of partitions cost ~55 ms of planning per query and made the jobs ~33 % slower. The person timeline keeps no lower bound (~55 ms at maximum retention, on one screen).

## Design Decisions (Phase 7)

- **Versions are rows, not updates.** Each saved config is version N + 1 (taken under the project's lock); the history is free, and "no change" makes no version, so no ETag changes and no phone downloads anything.
- **Defaults + stored.** A version row keeps the settings it was saved with; reading lays them over today's defaults, so a setting added later needs no data migration.
- **Every field in a PUT.** It replaces the config. A forgotten field must not quietly reset the batch size.
- **The server enforces the kill switch and blocked events.** SDKs that read the config apply them themselves; apps built before that never will. Ingestion answers `SDK_DISABLED` / `EVENT_BLOCKED` within 30 s, as normal REJECTED results, so nothing retries. Sampling stays on the phone.
- **Sampling per install, by hash.** Per event would cut journeys in half. `bucket < rate × 2^32` on a lower-cased id is the same on Kotlin, Swift and Python, keeps installs in when the rate rises, and the SDKs test against shared vectors.
- **The config shares the policy cache.** One query (with `LEFT JOIN LATERAL` to the newest version) every 30 s per project per process, for both `GET /v1/config` and ingestion.
- **Per SDK version, per minute.** `ingest_stats` gained the SDK in its key: "is the new release sending?" and "which version sends broken events?" become one GROUP BY. Old rows and in-flight old Redis keys read as SDK `''`.
- **Lateness as a histogram.** 8 counters per minute add up over any window; a p95 per minute couldn't be combined into a p95 per week. Measured from the CORRECTED time, so a phone with a wrong clock isn't "late".
- **One 401 code, a better message for real keys.** Revoked and expired keys say so (only their holder can see it); made-up keys get the general message. SDKs still stop on the code.
- **Refusals cached, but only for keys that exist.** Old installs hammer a revoked key for weeks; random keys can't fill the cache.
- **The rotation limit counts expiring keys.** "At most 2 active" stays true at every moment; a key can't be kept alive by rotating around the limit.
- **Week over week, with a floor.** Daily and weekly rhythms make "yesterday" a bad baseline; small hours are noise. Exactly half is not an alert, and minutes still in Redis are never judged.
- **An alert is a row and a log line.** Idempotent per (project, hour); the email or chat message is a later layer on top of it.

## Design Decisions (Phase 6)

- **PII first, then the plan.** A hashed email is what gets stored, so it's what the plan checks; a dropped key was never "sent". Both run before the INSERT and before the live view's PUBLISH: nothing unscrubbed reaches PostgreSQL, Redis or a dashboard.
- **HMAC with a per-project secret, not a plain hash.** `sha256("sara@example.com")` can be found again by hashing a list of emails. The project's own random `pii_salt` makes the hash useless outside it, and the same value still gives the same `h:…`, so counting and funnels keep working.
- **FLAG before BLOCK.** FLAG stores everything and counts what's wrong; BLOCK rejects. An unplanned PROPERTY is removed rather than rejecting the whole event: the event is right, it just carries something nobody agreed to keep.
- **Violations counted like the ingest stats.** HINCRBY in Redis, copied every minute as running totals (overwrite, never add). A buggy release can't make one PostgreSQL row the lock every batch waits for.
- **Archive every closed day, delete only past retention.** A day can't change after 32 days, so its archive is final. Each run then has one new day per project to write, and deleting a day is "is there an archive row?".
- **DROP when every project is done with a day, DELETE otherwise.** One partition holds every project's day. Dropping it is instant and leaves nothing for VACUUM; it's possible once the day is past every project's retention. Projects with a shorter retention get a row-by-row DELETE of their own rows.
- **Count before deleting.** The DELETE must remove exactly the archived number of events and a DROP's partition must hold exactly that; otherwise the job stops. Deleting unarchived data is the one mistake it must never make.
- **The rollups are kept.** Charts keep their history after the raw events go. A time-zone change re-counts only the days that are still raw (`events_kept_from`), and the older days stay in the old zone.
- **A data request is about the whole person.** A userId or an install leads to the person, every install and every anonymous history merged into them. An event of ANOTHER user on one of their installs stays: the shared-tablet rule, read backwards.
- **Hourly counts and HyperLogLog sketches stay after a DELETE.** They hold no person. Removing someone from "41 purchases at 14:00" isn't possible and isn't needed; the person's own rows (people, daily-people rollups, events, sessions, archive lines) are what go.
- **One transaction, three locks.** The people and rollups jobs can't be halfway through (they'd re-create her rows); retention can't be counting the archive being rewritten. Retention can take a while, so the DELETE TRIES that lock and waits for the next minute instead of blocking.
- **Retried, never doubled.** SKIP LOCKED gives each worker a different request; a crashed worker's request is taken again after 15 minutes; an error is retried at the next run, up to 3 times. Deleting twice deletes nothing more; exporting twice writes the same file.

## Design Decisions (Phase 5)

- **Funnels from raw events, retention from the rollups.** A funnel needs each event's exact time and order, so it reads raw events: only the step names, only the partitions the range touches, at most 31 days to enter. Retention only needs "was this person active on that day", which the rollups already keep for all of history.
- **Every start tried; each person counted once, at their furthest attempt.** Someone who gave up on Monday and bought on Tuesday converted. One pass is enough because the latest start at each step can reach whatever an earlier one could (`max()` of arrays).
- **Strictly later, window end included.** Two events at the same moment are never two steps (the SDK can stamp a batch with one time); a purchase exactly 24 h after opening is inside a 1-day window.
- **The breakdown is the first step's value.** "Funnel by app version" means the version the attempt started on, the reported attempt's own step-1 event.
- **Only processed events.** A funnel needs every event's person (merges included), so it reads up to the people job's watermark (`processedUntil`), like the timeline.
- **Retention periods from each person's own first day.** Cohorts are calendar days or Monday weeks; "day 1" or "week 1" is counted from the person's start. Periods not started for anyone are left out; running ones say `complete: false`.
- **Pub/sub for the live view, not a Redis Stream.** Nothing needs replaying: the events are in PostgreSQL. PUBLISH after the COMMIT, so a rolled-back batch is never shown. One pub/sub connection and a bounded queue per viewer per process; a slow viewer loses the newest and is told.
- **Sampled and labelled.** At most 20 events per published message and 50 a second per viewer; `skipped` says how many weren't shown.
- **Nobody watching, nothing published.** PUBLISH returns how many heard it; 0 means quiet for 2 s for that project in that process. Accepted: a new viewer can miss its first 2 s.
- **The stream holds no database connection.** Access is checked, then the session is closed before the first byte.

## Design Decisions (Phase 4)

- **Rollups, not a column store.** Three small PostgreSQL tables answer the dashboard's questions. ClickHouse or TimescaleDB would do it for us; doing it by hand is the lesson, and the measurements say when it stops being enough.
- **Additive only.** Every rollup is a `+ n` or an "insert if missing", so late events add to their old buckets and nothing is recomputed. Unique people per hour was left out on purpose: it would be nearly as big as the events.
- **Local time in the rollups.** Buckets are the project's wall-clock hours and days. Correct for every time zone (Kolkata's half hour included), at the price of a rebuild when the zone changes.
- **Follow the people job.** The rollup watermark never passes Phase 3's, so every rolled-up event has its person. Merges after the fact are resolved when reading (`COALESCE(merged_into_id, person_id)`), one join because merges are one step deep.
- **Breakdowns from raw events, limited to what's rolled up.** Values can't be pre-counted; reading one event name over the range is fast enough with the `(project_id, name, ts)` index and partition pruning, and the `received_at` limit makes the segments add up to the chart.
- **Exact and approximate, both labelled.** Reports use exact people from the rollups (`rolledUpTo` says how fresh). The live tile uses HyperLogLog distinct ids from ingest. Approximate counts never pretend to be people.
- **Redis is optional for the approximate counts only.** Ingest never fails because of it (the PFADD is after the commit, errors logged); `mode=approx` answers 503 with a clear code, and the overview shows `null`.

---

## Design Decisions (Phase 3)

- **The user id wins.** An event's person is the person of its `userId` if it has one, otherwise the person its install belongs to. One rule, used by the timeline and by every later query.
- **Never merge two users.** An install that already belongs to Sara stays Sara's when Omar logs in on it; Omar's events (with his user id) are his. Merging would fuse two real people forever. Only anonymous people are merged into a user's person, and a pointer (`merged_into_id`) keeps old links working.
- **Resolve at query time, not on the events.** Events never change after ingestion; a merge only moves rows in `identities`. Copying person ids onto events is the scale-up option (documented in the summary's future improvements).
- **A worker, not the ingest request.** Ingestion stays fast and never fails because of derived data; the price is 2–3 minutes of freshness, stated in every answer (`processedUntil`). The timeline reads raw events, so it's current for installs a person already has.
- **A watermark you can trust.** It moves in the same transaction as the rows. It stays 2 minutes behind arrival time. And PostgreSQL ends any ingest transaction after 20 s (`transaction_timeout`), so nothing can still commit behind it. The settings refuse a lag shorter than two such transactions + 30 s.
- **Sessions per install, not per person.** Sara on two devices at once has two sessions (as in Amplitude). Server-side events without an install are in no session.
- **Upsert SDK sessions, re-compute inferred ones.** A count can be incremented; an island can't (a late event can join two sessions). The SQL is tested against plain Python (`sessionize`) on random streams in random arrival orders.
- **Plan batch statements with real values.** asyncpg's prepared statements let PostgreSQL switch to a generic plan after 5 runs. For the session DELETE that plan was built while the table was small, and its cost grew with the table (2 ms → 650 ms). `force_custom_plan` in the worker's transactions only; the ingest path keeps the default.
- **Two more indexes on `events`, measured.** By install and by user, for the timeline and the session re-computation. They cost ingestion about 2–8 %.

---

## Design Decisions (Phase 2)

- **One result per event, not one status per request.** A Pydantic model per event would fail all 100 for one bad one. The envelope is Pydantic (wrong = an SDK bug = 422); each event is checked by plain Python and gets `ACCEPTED`, `DUPLICATE` or `REJECTED` + a code. `REJECTED` is final, so the SDK drops it instead of retrying it forever.
- **A 200 means "committed".** The answer waits for PostgreSQL's COMMIT. Faster ("acknowledge after Redis") is possible, and Phase 8 measures what it risks.
- **Correct the clock with `sentAt`.** `ts = timestamp + (received_at − sentAt)`. The phone's clock error cancels out; only the network delay remains. Both times are kept (`client_ts`, `ts`).
- **The partition day is the corrected day (a change from the plan).** The plan said the client timestamp's day, because it's the same on every retry. But a phone set to 2015 would need a 2015 partition, and wrong clocks are exactly what we correct. So: the corrected day, plus a lookup of the id in the day before and after, which catches a retry that a different skew moved across midnight. A retry moved by more than a day would be stored twice: documented, accepted.
- **Two dedupe checks.** The neighbour-day SELECT (the midnight case) and `ON CONFLICT DO NOTHING RETURNING id` (two copies racing). The race test holds both requests between the two steps with a barrier; without `ON CONFLICT` it fails every time.
- **Partitions created ahead, and on demand.** 31 days back to 7 ahead, at API startup, by the worker daily, by the seed. If a day is still missing, the ingest service creates it and retries the batch once. No DEFAULT partition (rows in it would block creating the real one). `CREATE TABLE … (LIKE events)` + `ATTACH PARTITION` takes a lighter lock than `PARTITION OF`.
- **No foreign keys on `events`.** One parent lookup per row, 100 per batch, for a check the ingest service already did. A deliberate trade for an append-only log.
- **Contexts stored once.** A batch's SDK/app/OS/device goes into `event_contexts` (unique by a SHA-256 of its JSON); each event stores a BIGINT. SELECT first, INSERT only if new (no burnt sequence values), SELECT again after a lost race.
- **The body is read by our route class, before FastAPI.** A size limit before reading, while reading and while gunzipping (`max_length`). Done before FastAPI's own handler, because FastAPI turns any error from `Request.body()` into a plain 400.
- **More than 100 events is a 413, not a 422.** 413 tells the SDK "split it"; 422 would say "this batch is broken".
- **A token bucket per write key, in Redis, failing open.** Events cost tokens (not requests), bursts are allowed, refills are smooth; one Lua script keeps it atomic across processes. If Redis is down, ingestion continues without a limit: Redis must never be the reason phones get errors.
- **Counters in Redis, copied every minute.** `UPDATE ingest_stats SET accepted = accepted + n` would make one hot row per project and minute. `HINCRBY` holds no lock; the worker writes the minute's totals (overwrite, so a second copy changes nothing).

---

## Design Decisions (Phase 1)

- **Two APIs, two prefixes, two credentials.** `/api/v1` for people (JWT), `/v1` for SDKs (write keys). They share the `Authorization: Bearer` header because every HTTP client makes it easy, but a credential sent to the other API is simply invalid there (tested both ways). The short `/v1` paths could later move to their own host (`ingest.…`) and scale on their own.
- **Write keys are hashed and shown once.** The plain key exists only in the answer that creates it. The prefix (`tl_live_9fQx`) tells keys apart in a list. `tl_live_` makes keys recognizable to secret scanners.
- **One 401 for missing, malformed, unknown and revoked keys.** Telling them apart would help someone guessing keys. The SDKs (7A) will treat `INVALID_WRITE_KEY` as terminal: stop and tell the developer, never retry.
- **A per-process key cache, 60 seconds.** Most SDK requests then cost no query. The price is written down and tested: a key revoked through ANOTHER process keeps working there for up to 60 s. The process that revokes forgets the key at once.
- **`last_used_at` at most once an hour.** It answers "is anything still sending with this key?" without turning every read into a write.
- **At most 2 active keys.** Enough for rotation, few enough that nobody hoards keys. Checked under a lock on the project row.
- **Roles per project, not per account.** You can own one project and only view another. The OWNER is a member row too, so "who may see it?" is one query.
- **One access check (`ProjectAccess`).** 404 for strangers, 403 for a role that's too low, and a `lock=True` option for changes.
- **Lock the project, then read.** Member and key changes lock the project row before counting owners or keys, so two owners demoting each other can't leave a project with none, and two "create key" clicks can't make 3 keys. The race tests use an `asyncio.Barrier` and were checked to FAIL with the lock removed.
- **Adding members needs an existing account.** No email invitations in this project (no mail server); RoamReady already did invite links.
- **The SDK config's ETag is a hash of its JSON**, not a version number: the body is tiny and built from constants, so hashing it is the simplest correct choice (RoamReady's catalog used versions because building its answers cost queries).
- **The demo write key lives in `.env`.** The seed stores its hash, so resetting the database keeps the sample apps' config valid.

---

## Exercises

1. Add a third active key with `POST /projects/{id}/keys` and read the 409. Then revoke one key and try again.
2. In Swagger, use the demo write key on `GET /v1/config`, copy the `ETag`, and send it back as `If-None-Match`. What does the server log say for each request?
3. Set `WRITE_KEY_CACHE_SECONDS=0` in `.env`, restart, and call `/v1/config` twice. Turn on `SQL_ECHO=true`: how many queries does each request send now?
4. Remove `lock=True` from `MemberService.change_role` and run `tests/test_members.py`. Which test fails, and what does the database end up with?
5. Log in as `viewer@tracklite.app` and try `GET /projects/{id}/keys`. Why is that a 403 and not a 404?

**Phase 2:**

6. Send `tests/fixtures/contract/batch_android.json` with the demo key (Swagger or curl) twice. Compare the two answers and count the rows in `events`.
7. Change the batch's `sentAt` to 3 hours earlier and send it with NEW event ids. Compare `client_ts` and `ts` in the database. Which one would a chart use?
8. `EXPLAIN SELECT count(*) FROM events WHERE event_date = CURRENT_DATE` and the same without the `WHERE`. How many partitions does each plan read?
9. Stop Redis (`brew services stop redis`) and send a batch. What happens to the rate limit and to the counters? What does the log say?
10. In `ingest_service.py`, change `(-1, 0, 1)` to `(0,)` and run `tests/test_batch.py`. Which test fails, and what would it mean for a real app?

**Phase 3:**

11. Send a batch with the demo key as an anonymous install, wait for the worker, and find the person with `?anonymousId=`. Send one more event from the same install with a `userId`. After the next run, what changed on the person, and what didn't (its id)?
12. On paper: install A has events at 10:00, 10:20, 11:10 and 11:15. How many inferred sessions? Then an event at 10:45 arrives late. Which rows does the job delete, and what does it insert?
13. Set `DERIVE_LAG_SECONDS=30` in `.env` and start the API. Why does it refuse, and what could go wrong if it didn't?
14. Remove the `SET LOCAL plan_cache_mode` line from `derive_service.py` and run `python -m scripts.measure_derive`. Compare the events per second. Then put it back.
15. In `test_derive.py`, the random-stream test runs 12 seeds. Change the DELETE's `- CAST(:gap AS interval)` to nothing, run it, and read one failure: which session went wrong, and why?

**Phase 4:**

16. In Swagger, change the demo project's time zone to `Asia/Kolkata`, wait a minute for the worker, and call `insights/events?interval=hour` for today. Which hour labels changed, and why are they now on :00 again?
17. Call `insights/active-users?mode=exact` and `?mode=approx` for the same days. Where do they differ, and which one counts a person who logged in today twice?
18. In `rollup_service.py`, change `rollup_hourly.events + excluded.events` to `excluded.events` and run `tests/test_rollups.py`. Which tests fail, and what would a real dashboard have shown?
19. On paper: a person active on Dec 1, Dec 3 and Dec 20. Write the +1 / −1 rows of the sweep for WAU, then the running sum from Dec 1 to Dec 28.
20. `EXPLAIN ANALYZE` the breakdown query for 7 days and for 30 days (`scripts/measure_rollups.py` prints both). How many partitions does each read?

**Phase 5:**

21. On paper: a person with `app_opened` at 09:00, `pricing` at 09:05, `app_opened` the next day at 10:00, `pricing` at 10:01, `purchase` at 10:30. With a 1-day window, which attempt is reported, and what are its times between steps? Check with `steps_reached` in `app/domain/funnels.py`.
22. In `funnel_service.py`, change `INTERVAL '1 microsecond' PRECEDING` to `CURRENT ROW` and run `tests/test_funnels.py`. Read one failure: what did two events at the same moment do?
23. Open the live stream with curl (the command is at the top of `app/api/routes/live.py`), then send a batch with the demo key. Send the same batch again: why does nothing new appear?
24. In Swagger, `POST insights/retention` with `{"unit": "week", "periods": 3}`. Which cells say `complete: false`, and why is week 0 one of them?
25. Set `LIVE_MAX_EVENTS_PER_SECOND=2` in `.env`, restart, open the stream and send a batch of 5 events. What does `skipped` say, and where did the other events go?

**Phase 6:**

26. In Swagger, send a batch with a property `"userEmail": "Sara@Example.com "` and another with `"sara@example.com"`. Look at both rows in `events`: why are the values equal, and why can't you reverse them without the database?
27. PUT a tracking plan in FLAG mode with only `app_opened`, send a `purchase`, wait a minute, and read `tracking-plan/violations`. Switch to BLOCK and send it again: what does the batch answer say, and what will the SDK do with that event?
28. In `archive_service.py`, find why a day is "closed" only after 32 days. What could go wrong with an archive written on day 30?
29. Run `python -m scripts.measure_retention --events 1000000` and compare DELETE and DROP for one day: time, WAL written, disk before and after. Why doesn't the table get smaller after the DELETE?
30. On paper: Sara used her phone anonymously, logged in, then used a tablet anonymously and logged in there; Omar once logged in on her tablet. A DELETE for `{"anonymousId": "<her tablet>"}`: which events go, and which stay? Check with `tests/test_data_requests.py`.

**Phase 7:**

31. In Swagger, PUT the demo project's SDK config with `"blockedEvents": ["debug_tap"]`, then call `GET /v1/config` twice: the second time with the first answer's `ETag` in `If-None-Match`. Send a batch with a `debug_tap` event: which code comes back, and what would happen with an SDK built before Phase 7?
32. With `python -c "from app.domain.sdk_config import install_is_sampled as s; print(s('E3A1C6F0-9D2B-4F57-A8C4-61B0D7E2F913', 0.25))"`, check one line of `tests/fixtures/contract/sampling_vectors.json`. Why must the rule lower-case the id?
33. Rotate a key of a test project with `"expiresInHours": 1`. Which answers does `GET /keys` show for both keys now, and after an hour? Where does the server make sure the old key stops at the expiry and not up to a minute later?
34. In `ingest_service.py`, why is lateness measured from `event.ts` and not `event.client_ts`? Which test fails if you change it?
35. Read `volume_alerts.py`: what would happen without the "still pending in Redis" check if the worker was down from 11:50 to 12:04?

**Phase 8:**

36. Start the Compose stack, send a few batches through `localhost:8092`, and find one in Jaeger with its `X-Trace-Id`. Which span is the longest? Now send 20 more: why do only about 2 of them get an `X-Trace-Id`?
37. Remove `non_idempotent` from `deploy/nginx/nginx.conf`, reload nginx (`docker compose exec proxy nginx -s reload`) and run `load_ingest --mode flood --installs 300 --batch-size 50 --duration 40 --crash`. What does the SDK see now when a replica dies mid-request, and is the count still exactly once? Why?
38. Run `load_ingest --duration 30` without `--timeline`, then with it. Where would you look first if p99 jumped to 10 s: the script, nginx's `rt=` or the API's log?
39. In `measure_ingest_paths.py`, change the batch size to 1,000 (`--batch-size 1000`). Does COPY overtake INSERT now? Why does the answer depend on the batch size?
40. Send `PUT /sdk-config` with `"samplingRate": false` to a Phase 7 build and to this one. What would every phone have done with the Phase 7 answer?
