# TrackLite API

The backend for the **TrackLite analytics SDK** (Android: `~/AndroidStudioProjects/TrackLite`, iOS: `~/BitFuse/iOS/TrackLite`). It is the 8th backend in this learning series, and the first one whose main callers are **apps, not people**: every app with the SDK inside sends its events here.

- **Stack:** async FastAPI, SQLAlchemy 2 (`AsyncSession`, asyncpg), Alembic, PostgreSQL 18, Redis + arq (from Phase 2), pytest. It is the same stack as Evently, Momentum, ConnectHub, DevJourney and RoamReady.
- **Port:** 8012.
- **Plan:** [docs/ROADMAP.md](docs/ROADMAP.md) has 8 backend phases, then the Android and iOS integrations (7A/7B).

**Phase 3 (this version): identity and sessions.**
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

The worker (a second terminal): partition maintenance, the ingest counters, and (Phase 3) people and sessions.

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

262 tests, against a real PostgreSQL test database (`TEST_DATABASE_URL`) and Redis database 11.

**Measure ingestion** (the API running; see the script's docstring for the rate limit):

```bash
.venv/bin/python -m scripts.measure_ingest
```

**Measure the people-and-sessions job** (uses the TEST database, which it drops and re-creates; not while the tests run):

```bash
.venv/bin/python -m scripts.measure_derive
```

---

## API (Phases 1–3)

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
| `PATCH /projects/{id}` | OWNER | name, time zone |
| `GET /projects/{id}/keys` | OWNER | keys without secrets (prefix, last used, revoked) |
| `POST /projects/{id}/keys` | OWNER | a new key, shown once (**409 KEY_LIMIT** with 2 active) |
| `POST /projects/{id}/keys/{keyId}/revoke` | OWNER | stop a key (idempotent) |
| `GET /projects/{id}/members` | member | who's in it |
| `POST /projects/{id}/members` | OWNER | add an account by email (**422 USER_NOT_FOUND**, **409 ALREADY_MEMBER**) |
| `PATCH /projects/{id}/members/{userId}` | OWNER | change a role (**422 LAST_OWNER**) |
| `DELETE /projects/{id}/members/{userId}` | OWNER, or yourself | remove someone / leave (**422 LAST_OWNER**) |

| `GET /projects/{id}/people` | member | Phase 3: people, most recently seen first (keyset pages); `?userId=` / `?anonymousId=` find one; `processedUntil` |
| `GET /projects/{id}/people/{personId}` | member | user id, installs, `mergedIds` (a merged-away id answers with the person it went into) |
| `GET /projects/{id}/people/{personId}/events` | member | the person's timeline from every install, newest first, with each event's context |
| `GET /projects/{id}/people/{personId}/sessions` | member | their sessions, newest first: `source` SDK / INFERRED, `durationSeconds`, `eventCount` |

A stranger gets **404** for every project route (the project might as well not exist); a viewer gets **403** for an owner's action. Pages: pass `nextCursor` back as `?cursor=`; a cursor that isn't ours is a **422**.

**SDK** (`/v1`, write key):

| Method + path | What |
| --- | --- |
| `GET /v1/config` | the SDK's server-side settings. `ETag` + `Cache-Control: private, max-age=300`; `If-None-Match` → **304**. **401 INVALID_WRITE_KEY** for a missing, unknown or revoked key |
| `POST /v1/batch` | up to 100 events (gzip welcome). **200** with one result per event (`ACCEPTED` / `DUPLICATE` / `REJECTED` + code). **413** too big / too many, **415** encoding, **422** envelope, **429** rate limited (`Retry-After`). The full contract: [docs/SDK_CONTRACT.md](docs/SDK_CONTRACT.md) |

```json
{"enabled": true, "batchSize": 20, "flushIntervalSeconds": 900, "samplingRate": 1.0,
 "blockedEvents": [], "sessionTimeoutSeconds": 1800}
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
      people.py              NEW: people, their timelines and sessions
      sdk.py                 GET /v1/config, POST /v1/batch
      health.py              /health, /ready
  core/
    config.py                settings from .env
    database.py              the async engine and sessions
    write_keys.py            make, hash and check write keys; the per-process cache
    request_body.py          the size limit and gzip for POST /v1/batch (a custom route class)
    token_bucket.py          the per-key token bucket (a Lua script in Redis), fail open
    redis_client.py          one Redis client per process, short timeouts
    http_cache.py            ETag from content, If-None-Match, 304
    cursors.py               NEW: opaque keyset-pagination cursors
    security.py              Argon2 (in a thread), JWTs, refresh-token hashes
    rate_limit.py            login / register limits (a table, fixed windows)
    exceptions.py            the error types and the one error shape
    logging.py middleware.py request ids, one log line per request
    clock.py db_errors.py    the injectable clock; which constraint failed
  domain/
    sdk_config.py            the default SDK settings (pure, no database)
    events.py                the rules for one event + clock-skew correction (pure)
    identity.py              NEW: the identity rules: who is the same person (pure)
    sessions.py              NEW: the 30-minute gap rule, the tests' reference (pure)
  jobs/                      the arq worker and its three cron jobs
  models/                    users, refresh_tokens, rate_limit_counters,
                             projects, project_members, write_keys,
                             events (partitioned by day), event_contexts, ingest_stats,
                             people, identities, sessions, worker_watermarks (Phase 3)
  schemas/                   request / response shapes (camelCase JSON)
  services/
    project_access.py        THE access check: 404 strangers, 403 low role, lock option
    project_service.py       projects (+ the first key, in one transaction)
    write_key_service.py     keys: the limit under a lock, revoke, rotation
    member_service.py        members: the last-owner rule under a lock
    auth_service.py me_service.py
    ingest_service.py        a batch from JSON to rows: dedupe, contexts, the missing-partition retry
    partitions.py            daily partitions, CREATE + ATTACH under an advisory lock
    ingest_stats.py          per-minute counters, Redis -> PostgreSQL
    derive_service.py        NEW: the worker job: events -> people, installs, sessions (watermark, chunks)
    people_service.py        NEW: reading people, timelines and sessions
alembic/versions/            three migrations
scripts/seed_demo_data.py    the demo accounts, project, key (and partitions)
scripts/measure_ingest.py    events per second for 1, 20 and 100 events per request
scripts/measure_derive.py    NEW: the people-and-sessions job on a hard mix (test database)
tests/                       262 tests (conftest.py explains the fixtures)
tests/fixtures/contract/     the exact batches the Android and iOS SDKs will send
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
     d. else SELECT id, project_id, last_used_at FROM write_keys
             WHERE key_hash = $1 AND revoked_at IS NULL           (one index lookup)
        none -> 401 INVALID_WRITE_KEY
     e. last_used_at older than an hour? -> UPDATE it, COMMIT
     f. remember it for 60 seconds
4. routes/sdk.py         builds the config, hashes the JSON into the ETag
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
