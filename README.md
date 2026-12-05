# TrackLite API

The backend for the **TrackLite analytics SDK** (Android: `~/AndroidStudioProjects/TrackLite`, iOS: `~/BitFuse/iOS/TrackLite`). It is the 8th backend in this learning series, and the first one whose main callers are **apps, not people**: every app with the SDK inside sends its events here.

- **Stack:** async FastAPI, SQLAlchemy 2 (`AsyncSession`, asyncpg), Alembic, PostgreSQL 18, pytest. Redis + arq arrive in Phase 2. It is the same stack as Evently, Momentum, ConnectHub, DevJourney and RoamReady.
- **Port:** 8012.
- **Plan:** [docs/ROADMAP.md](docs/ROADMAP.md) has 8 backend phases, then the Android and iOS integrations (7A/7B).

**Phase 1 (this version):**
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

Open http://127.0.0.1:8012/docs. Swagger's **Authorize** dialog has two boxes:
- **OAuth2PasswordBearer**: log in as `demo@tracklite.app` (OWNER of "TrackLite Sample") or `viewer@tracklite.app` (VIEWER), password `DEMO_USER_PASSWORD`;
- **WriteKey**: paste `DEMO_WRITE_KEY` to try `GET /v1/config`.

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

55 tests, against a real PostgreSQL test database (`TEST_DATABASE_URL`).

---

## API (Phase 1)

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

A stranger gets **404** for every project route (the project might as well not exist); a viewer gets **403** for an owner's action.

**SDK** (`/v1`, write key):

| Method + path | What |
| --- | --- |
| `GET /v1/config` | the SDK's server-side settings. `ETag` + `Cache-Control: private, max-age=300`; `If-None-Match` → **304**. **401 INVALID_WRITE_KEY** for a missing, unknown or revoked key |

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
      sdk.py                 GET /v1/config
      health.py              /health, /ready
  core/
    config.py                settings from .env
    database.py              the async engine and sessions
    write_keys.py            NEW: make, hash and check write keys; the per-process cache
    http_cache.py            ETag from content, If-None-Match, 304
    security.py              Argon2 (in a thread), JWTs, refresh-token hashes
    rate_limit.py            login / register limits (a table, fixed windows)
    exceptions.py            the error types and the one error shape
    logging.py middleware.py request ids, one log line per request
    clock.py db_errors.py    the injectable clock; which constraint failed
  domain/
    sdk_config.py            the default SDK settings (pure, no database)
  models/                    users, refresh_tokens, rate_limit_counters,
                             projects, project_members, write_keys
  schemas/                   request / response shapes (camelCase JSON)
  services/
    project_access.py        THE access check: 404 strangers, 403 low role, lock option
    project_service.py       projects (+ the first key, in one transaction)
    write_key_service.py     keys: the limit under a lock, revoke, rotation
    member_service.py        members: the last-owner rule under a lock
    auth_service.py me_service.py
alembic/versions/            one migration so far
scripts/seed_demo_data.py    the demo accounts, project and key
tests/                       55 tests (conftest.py explains the fixtures)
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
