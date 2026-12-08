# TrackLite API Roadmap

**Project:** the analytics backend for the TrackLite SDK (an analytics library, like a small Segment / Mixpanel / Amplitude).
- Android SDK + sample app: `~/AndroidStudioProjects/TrackLite` (modules `:tracklite` and `:sample-app`)
- iOS SDK + sample app: `~/BitFuse/iOS/TrackLite` (Swift package `Packages/TrackLite` and `SampleApp`)

**Stack:** async FastAPI, SQLAlchemy 2 with `AsyncSession` and asyncpg, Alembic, PostgreSQL 18 (plain Postgres.app, no PostGIS this time), Redis + arq (from Phase 2), pytest. The same stack as Evently, Momentum, ConnectHub, DevJourney and RoamReady.

**Ports (so nothing clashes with the other backends):**
- API: **8012**
- Redis: db **8** (tests use db **11**, the Phase 8 fuzz run uses db **10**)
- Docker (Phase 8): PostgreSQL on **5452**, nginx on **8092**

**Status:**
- Plan **approved on 2026-12-05** with every recommended decision (the list at the end of this file).
- **Phase 1 committed** (`c12326d`, 2026-12-05):
  - dashboard accounts; projects with a reporting time zone; members OWNER / VIEWER with the last-owner rule;
  - write keys: SHA-256 hashes, shown once, two active for rotation, revoke; a 60 s per-process cache and an hourly `last_used_at`;
  - one access check (404 strangers, 403 low role, a lock for changes); race tests with a barrier that fail without the lock;
  - `GET /v1/config` with write-key auth, a content ETag and 304s; the demo project with the key from `.env`.

  55 tests. See [PHASE_1_SUMMARY.md](PHASE_1_SUMMARY.md).
- **Phase 2 committed** (`398a551`, 2026-12-05):
  - `POST /v1/batch`: gzip, a 512 KB limit (zip bombs included), up to 100 events, one result per event (`ACCEPTED` / `DUPLICATE` / `REJECTED` + code);
  - clock-skew correction with `sentAt`; the 31-days / 1-day rules on the corrected time;
  - `events` partitioned by day (the CORRECTED day, see the change below), partitions kept ready by the API, the worker and the ingest service; dedupe by id across neighbour days and racing copies;
  - `event_contexts`; a Redis token bucket per write key (fail open); per-minute counters copied to `ingest_stats` by the arq worker;
  - contract fixtures + [SDK_CONTRACT.md](SDK_CONTRACT.md); first numbers: ~850 events/s at 1 per request, ~8,500 at 100 (one process).

  188 tests. See [PHASE_2_SUMMARY.md](PHASE_2_SUMMARY.md).
- **Phase 3 committed** (`16a053c`, 2026-12-05):
  - the identity graph (`people`, `identities`): anonymous → user, merges, never two users merged (shared devices);
  - sessions: SDK `sessionId` (upserted) or 30-minute gaps (gaps and islands, re-computed around late events);
  - a worker job from a watermark, made safe by a 2-minute lag plus a 20 s `transaction_timeout` on ingest; a try-lock; a crash rolls back the watermark too;
  - people, timeline and sessions endpoints with keyset pages;
  - measured: the two new event indexes cost ingest 2–8 %; the job runs ~21,000 events/s on a hard mix after fixing a generic-plan trap (650 ms → 4 ms per DELETE).

  262 tests. See [PHASE_3_SUMMARY.md](PHASE_3_SUMMARY.md).
- **Phase 4 committed** (`f76f333`, 2026-12-05):
  - rollups in the project's local time (`rollup_hourly`, `rollup_daily_people`, `rollup_daily_event_people`), additive, built by a worker job that follows the people job's watermark; a rebuild when the time zone changes;
  - the insights API: events and people over time, breakdowns (top 10 + `$other`), DAU / WAU / MAU, an overview, event names;
  - HyperLogLog live uniques in Redis, fed at ingest;
  - measured on 10M events: counts ×1,600 faster from rollups, unique people ×4–7, DAU/WAU/MAU 16 s → 1.5 s with a sweep, HyperLogLog 0.6 % error.

  320 tests. See [PHASE_4_SUMMARY.md](PHASE_4_SUMMARY.md).
- **Phase 5 committed** (`fac8c5c`, 2026-12-05):
  - funnels (2–6 steps, property filters, a window, every start tried, the furthest attempt per person, medians, a breakdown) in one SQL statement with one window function per step;
  - retention by day / week cohorts from the rollups, periods counted from each person's own start, `complete` per cell;
  - the live view: an SSE stream fed by Redis pub/sub, one subscription per API process, bounded queues, sampled and labelled, no database connection held;
  - Hypothesis tests of the funnel SQL against a plain Python rule; retention against counting in Python;
  - measured on 10M events: the worst funnel 105 s → 6.3 s (a frame exclusion made `max()` quadratic; a bad row estimate chose 8M index lookups), retention 0.2–1.4 s.

  377 tests. See [PHASE_5_SUMMARY.md](PHASE_5_SUMMARY.md).
- **Phase 6 committed** (`2b2de29`, 2026-12-07):
  - a tracking plan per project (OFF / FLAG / BLOCK, `PLAN_VIOLATION`, unplanned properties removed in BLOCK), violations counted in Redis and copied every minute;
  - PII rules applied before storing and publishing: HASH (HMAC with a per-project secret) or DROP, defaults for email / phone / password / token / secret;
  - retention 35–400 days per project: closed days archived to gzipped NDJSON (sha256, owner download), whole partitions DROPPED when no project needs them, one project's rows DELETEd otherwise, counts checked before either; rollups kept, a time-zone rebuild recounts only raw days;
  - data requests: EXPORT / DELETE of one whole person (identity graph, archives included), run by the worker with SKIP LOCKED, retries and stale-request pickup; a keyed hash of the subject stays;
  - measured on 10M events: the policy ~4.8 µs per event (~4 % of a batch); archiving 69,000 events/s, 7.9× smaller than in PostgreSQL; one day's DELETE 575 ms and 56 MB of WAL against DROP 17 ms and 0.3 MB; a DELETE request ~42 s, almost all of it rewriting archive files.

  454 tests. See [PHASE_6_SUMMARY.md](PHASE_6_SUMMARY.md).
- **Phase 7 committed** (`8e283a2`, 2026-12-07):
  - a remote SDK config per project (kill switch, batch size, flush interval, sampling, blocked events, session timeout), append-only versions with history, `version` added to `GET /v1/config`, served from the 30 s policy cache; the kill switch (`SDK_DISABLED`) and blocked events (`EVENT_BLOCKED`) also enforced at ingest;
  - sampling per install (SHA-256 of the lower-cased anonymousId against rate × 2^32), shared test vectors; a test that a Phase 1 SDK reads today's config, a contract file with future fields;
  - ingestion health per SDK version, by rejection code and per hour, with a lateness histogram and the live last-event time;
  - key rotation in one call (`expiresAt`), refused keys cached, `lastRefusedAt`, a 401 that says the key was revoked or expired;
  - an hourly week-over-week volume alert (rows + a log line) and a daily prune of old stats;
  - measured on 11.8M ingest_stats rows (1,001 projects): the week-long health screen ~670 ms → 84 ms once the planner was told the disk is an SSD (`random_page_cost` 1.1: an index scan instead of a full scan); the volume alert 167 ms for 1,001 projects; `GET /v1/config` 1,555 requests/s with the policy cache, 629 without; a refused key 1.4 µs from the cache.

  505 tests. See [PHASE_7_SUMMARY.md](PHASE_7_SUMMARY.md).
- **Phase 8 built** (2026-12-08), waiting for review:
  - Docker Compose: PostgreSQL 18 (`random_page_cost` 1.1, `pg_stat_statements`), Redis 8 (append-only file), two API replicas behind nginx (`:8092`), the worker, `migrate`, `seed` (profile demo), Jaeger; one non-root image; a connection budget of ~55;
  - nginx retries `POST /v1/batch` on the other replica even after sending it (`non_idempotent`: safe because ingestion is idempotent by event id); the SSE location unbuffered;
  - OpenTelemetry tracing, off by default, 1 in 10 in Compose; the batch's counts on its span; `X-Trace-Id` / `trace_id` only for sampled traces; nothing secret or personal in a span (tested);
  - Schemathesis over every operation in two passes; 3 server errors and 5 contract gaps found and fixed (with tests), 16 business rules in a reviewed baseline;
  - the ingestion load test: 2,000 simulated SDKs with retries and lost answers, a rolling restart and a `kill -9` of each replica mid-run: every event stored exactly once;
  - INSERT vs COPY vs a Redis Stream buffer, and what a Redis crash loses; partitions and the jobs at 400 days of retention;
  - measured: every event stored exactly once through a rolling restart (62,114 events from 2,000 SDKs, 2 % of answers lost on purpose) and a `kill -9` of each replica (144,100); the ceiling ~10,100 events/s with the API's CPU at 99 % and PostgreSQL at 31 %; tracing at 1 in 10 costs 2 %; PostgreSQL alone ingests ~91,000 events/s in 100-event INSERTs (COPY via staging 78,500; a Redis Stream acks 146,700 but holds them only in Redis, all of them lost on a crash without AOF); at 408 partitions the jobs ran ~33 % slower until their reads got an `event_date` bound (planning 64 ms → 1.5 ms); 20 of 20 mutations caught;

  536 tests. See [PHASE_8_SUMMARY.md](PHASE_8_SUMMARY.md).

---

## Why TrackLite, and What It Teaches

This is the 8th backend. The focus is still **backend expertise**.

| Project | What it taught |
| --- | --- |
| SpendWise (sync) | Auth and refresh tokens; data owned by one user; money; SQL aggregation; a scheduler; production basics |
| Evently (async) | The event loop; races on shared rows; idempotency keys; outbox + worker; rate limits; SSE + LISTEN/NOTIFY |
| Momentum (async) | Offline two-way sync; calendars; analytics at scale; Redis, arq; ETag/If-Match; Docker; Prometheus |
| ConnectHub (async) | Per-viewer data; feeds (fan-out); hot counters; FCM push; Socket.IO chat; media uploads; moderation |
| DevJourney (async) | A CMS with versioned releases; catalog deltas; a learning graph (recursive CTEs); search ranking; tracing; partitioning |
| RoamReady (async) | PostGIS; shared trips with roles; fractional ordering; route algorithms; offline packs behind a CDN; a resilient third-party client |
| **TrackLite** (async) | **A write-heavy ingestion API that thousands of phones call, and the analytics questions people ask of that data** |

Every earlier backend was **read-heavy**: a user opens a screen and we answer. An analytics backend is the opposite. Phones send events all day, nobody looks at a single event, and people ask questions about millions of them at once ("how many people bought something this week?"). What is new:

1. **A machine-to-machine API.** The callers are SDKs, not people. They authenticate with a **project write key** (not a user login), they retry on their own schedule, and old SDK versions stay in the wild for years. So the contract must be strict, versioned and forgiving at the same time.
2. **Ingestion at volume.** One request carries up to 100 events (gzip-compressed). We validate each event, answer **per event** (accepted / duplicate / rejected with a reason), and write them with **one multi-row INSERT**. We measure events per second, then compare plain INSERT, `COPY` and a Redis buffer.
3. **Exactly-once effect from at-least-once delivery.** The SDKs already retry until the server confirms (Android and iOS both say "duplicates are better than loss"). The server **de-duplicates by event id**, so a retried batch never counts twice. This is the classic answer of every analytics product.
4. **Time-series storage.** Events go into a table **partitioned by day**. Old days are removed by dropping a partition (instant), not by `DELETE` (hours of vacuum). We meet partition pruning, BRIN indexes and the rule that a unique key must include the partition key.
5. **Time is a lie.** Phone clocks are wrong. We correct clock skew with the SDK's `sentAt` (the same method Segment uses), reject events from the far past or future, and handle **late events** (a phone offline for 3 days sends Monday's events on Thursday).
6. **Pre-aggregation (rollups).** Dashboards must not scan raw events. A worker builds hourly and daily rollup tables incrementally (with a watermark) and re-does the buckets that late events touched. We compare a raw query with a rollup query on 10M events.
7. **Exact vs approximate counting.** Daily active users exactly (from rollups) and approximately with **HyperLogLog** in Redis (`PFADD` / `PFCOUNT`, 12 KB per counter, about 0.8 % error). We measure both.
8. **Product analytics SQL.** Funnels (step 1 → step 2 → step 3 within 1 day), retention cohorts ("of the people who first came in week 1, how many came back in week 2, 3, 4?"), sessions (gaps-and-islands with window functions) and breakdowns by property. Each query is checked against a simple Python version with Hypothesis.
9. **Identity.** Events start anonymous (an install id) and become a known user after login. We stitch the two (`identify`), so a funnel that starts before sign-up still works.
10. **Data governance.** Retention per project, a tracking plan (which events and properties are allowed), PII scrubbing, and per-user export and deletion (GDPR-style) across every partition.
11. **Remote control of SDKs.** The server can change batch size, flush interval, sampling, blocked events or turn the SDK off (a kill switch) without an app release, through a cached config endpoint.

---

## What the SDKs Have Today (from their code, 2026-12-05)

Both SDKs already have a good **durable pipeline**: events are saved to a local database first, uploaded in batches, retried with exponential backoff, and recovered after a crash. Only the network is fake. **That means the integration is mostly "replace the fake service with a real one", plus the features a real backend makes possible.**

| | Android (`:tracklite`) | iOS (`Packages/TrackLite`) |
| --- | --- | --- |
| Public API | `TrackLite.initialize(context, config)`, `track(name, properties)`, `flush()`, `setUserId()`, `clearUser()`, `shutdown()`, `debugState: StateFlow` | `TrackLite.initialize(config:)`, `track(name:properties:)`, `flush()`, `setUserId()`, `clearUser()`, `statistics()` (a snapshot you poll), `registerBackgroundUploads()` |
| Config | `apiKey` (`"demo_key"`), `batchSize` 20, `flushIntervalMinutes` 15, `maxRetryCount` **4**, `debugMode` | the same, but `maxRetryCount` **5** and `flushInterval: Duration` |
| Event | id (UUID string), name, timestamp (epoch ms), userId?, `Map<String, String>` properties | id (UUID), name, timestamp (`Date`), userId?, `[String: String]` properties |
| Local queue | Room v1: `events` (status PENDING/SENDING/SENT/FAILED, retryCount, JSON payload) | SwiftData `EventEntity` (the same fields + `lastAttemptAt`) |
| Upload | WorkManager (periodic 15 min, immediate on flush and on reconnect, network constraint), `EventUploadManager` | `UploadManager` actor (coalesces overlapping runs) + `BGTaskScheduler` + flush on reconnect |
| Retry | WorkManager exponential backoff, 1 min base; `retryCount` per event | per-event backoff from `lastAttemptAt` (1, 2, 4, 8 … min) |
| Network | `AnalyticsApi` interface + `FakeAnalyticsApi` (10 % random failure, 500 ms) | `AnalyticsService` protocol + `FakeAnalyticsService` (failure rate tunable from the dashboard) |
| Wire DTO | `{id, name, timestamp, userId, properties}` | the same (`Date` encoded by `JSONEncoder` defaults: **seconds since 2001**, not ISO-8601) |
| Server answer | a list of accepted ids; the batch is SENT only if every id came back | a count; any thrown error fails the whole batch |
| Sample app | one Compose screen: counters, "Track click", "Track purchase", set/clear user, flush | one SwiftUI dashboard: counters, the same buttons, a failure-rate slider, an online/offline override |
| Tests | 57 (37 JVM + device tests) | 66 (Swift Testing, run with `swift test`) |
| Their own roadmaps | "Next: real transport" (HTTP client, auth without logging secrets, retryable vs terminal errors, `Retry-After`, idempotency by event id, compression and size limits) and "Next: storage lifecycle" (retention, max queue size, next-eligible-at) | the same direction |

Fake-era shortcuts the backend must replace:
- **No server, no answers.** Events are marked SENT and then nothing can read them. The sample apps only show the phone's own queue.
- **All-or-nothing batches.** One bad event (say a 300-character name) fails the whole batch forever, and its 19 good neighbours with it, until the retry cap. A real backend answers per event.
- **No error classes.** A wrong API key, a full server (429) and a timeout are all "failed, retry later". The first should stop and tell the developer; the second should wait for `Retry-After`; the third should back off.
- **No anonymous id, no sessions, no app/device context.** Without an install id, events before `setUserId` can't be joined to anyone, and "daily active users" can't count people who never logged in.
- **Sent rows are kept forever** and the queue has no size cap.
- **The two SDKs differ** (retry cap 4 vs 5; epoch ms vs `Date` seconds-since-2001 on the wire). The server contract fixes one format: **ISO-8601 UTC with milliseconds**, the same as every earlier project.

**Git state:** both repos are clean on `main` and in sync with `origin`. `feature/api-binding` can be created directly.

---

## Technical Decisions

- **Two kinds of credentials, on purpose.**
  - **Write keys** (`tl_live_…`) live inside apps, so they are effectively public. They can ONLY send events and read the SDK config. We store a SHA-256 hash and show a short prefix. A project can have two active keys at once, so a key can be rotated without breaking apps that still ship the old one.
  - **Dashboard users** (email + password, JWT + refresh tokens, as in every earlier project) own projects and run queries. A project has members with roles OWNER / VIEWER.
- **The ingestion contract (`POST /v1/batch`)** is versioned in the path and lenient in the right places:
  - up to **100 events** and **512 KB** after decompression; `Content-Encoding: gzip` accepted (with a cap on the decompressed size, so a "zip bomb" can't eat memory);
  - per event: `id` (UUID), `name` (1–100 chars, `[A-Za-z0-9_ .:$-]`), `timestamp` (ISO-8601), `anonymousId`, `userId?`, `sessionId?`, `properties` (≤ 50 keys, values are strings / numbers / booleans / null, ≤ 1 KB each), and a `context` per batch (SDK name + version, OS, OS version, app version, device model, locale, time zone);
  - the answer is **200 with one result per event**: `ACCEPTED`, `DUPLICATE` (treat as sent) or `REJECTED` + a code (`INVALID_NAME`, `TOO_OLD`, …). `REJECTED` is final: the SDK drops it instead of retrying it forever;
  - whole-request errors: 422 (not JSON, or a wrong envelope: an SDK bug), 401 (bad key: the SDK stops and logs a clear message), 413 (too big: the SDK splits the batch), 429 / 503 with `Retry-After` (the SDK waits at least that long).
- **De-duplication** by `(project, event id)`. The events table is partitioned by day, and Postgres needs the partition key inside a unique key.
  - *Planned:* the day of the event's original client timestamp (identical on every retry).
  - **Changed in Phase 2:** the day of the CORRECTED time. A phone whose clock says 2015 would otherwise need a 2015 partition, and wrong clocks are exactly what the correction exists for. A retry can then land on a neighbouring day (a different skew near midnight), so ingestion also looks for the id on the day before and after. Only a retry whose correction moved by more than a day would be stored twice (documented in `app/services/ingest_service.py`).
- **Identity (decided in Phase 3):**
  - An event's person is the person of its `userId` if it has one, otherwise the person its `anonymousId` belongs to. It is resolved at query time through `identities`; nothing is written onto events.
  - Two different user ids are never merged. Only anonymous people are merged into a user's person, leaving a `merged_into_id` pointer.
  - Sessions belong to an install, not a person. Events with no install are in no session.
  - The roadmap's sketch had `identities(project_id, anonymous_id, user_id, first_seen)`. The built version keeps the user id on `people` (one per person) and `identities` maps installs to people. Same information, and "at most one user id per person" becomes a unique index.
- **Clock skew:** `corrected = receivedAt − (sentAt − timestamp)`. Events older than **31 days** or more than **1 day in the future** (after correction) are rejected (`TOO_OLD` / `IN_FUTURE`).
- **The API answers only after Postgres has the events.** A 200 means "safe on the server". (Phase 8 measures the alternative: answer after a Redis Stream write, then a worker inserts. Faster, but a Redis crash could lose acknowledged events.)
- **No IP addresses are stored.** We keep only what the SDK sends. Country/city from IP is out of scope.
- **Property types:** the SDKs' public API stays `Map<String, String>` (changing it would break every app that uses the SDK). The server accepts typed values anyway, so a future SDK version can send numbers.
- **SDKs stay dependency-light.** A library should not drag OkHttp or Retrofit into every app that uses it. Android uses `HttpURLConnection` + `org.json` (already a dependency); iOS uses `URLSession`. The sample apps may use whatever they like.
- **Times:** ISO-8601 UTC on the wire. Each project has a reporting **time zone**, so "Monday" in a chart means Monday in that time zone.

---

## Data Model (first sketch)

**Accounts and projects:**
- `users` (dashboard users), `refresh_tokens`
- `projects` (id, name, time_zone, retention_days, status), `project_members` (project_id, user_id, role OWNER/VIEWER)
- `api_keys` (id, project_id, kind WRITE, prefix, sha256, created_at, last_used_at, revoked_at)
- `sdk_configs` (project_id, version, settings JSONB: batchSize, flushIntervalSeconds, samplingRate, disabled, blockedEvents)

**Raw data (partitioned by day):**
- `events` PARTITION BY RANGE (event_date): project_id, id UUID, event_date, name, ts (corrected), client_ts, received_at, anonymous_id, user_id, session_id, properties JSONB, context_id
  - PRIMARY KEY (project_id, event_date, id); BRIN on `received_at`; B-tree on (project_id, name, ts)
- `event_contexts` (de-duplicated SDK/OS/app/device combinations; events point at one instead of repeating it 100 times)
- `ingest_stats` (project, minute, accepted, duplicate, rejected by code: the "ingestion health" numbers; Phase 7: + SDK name and version in the key, + a lateness histogram)
- `sdk_config_versions`, `volume_alerts` (Phase 7)

**Derived (built by the worker):**
- `identities` (project_id, anonymous_id, user_id, first_seen): the identity graph
- `sessions` (project_id, session_id, person_id, started_at, ended_at, event_count)
- `rollup_hourly` (project_id, hour, name, events, uniques), `rollup_daily_people` (project_id, day, person_id), `aggregation_watermarks`
  (built in Phase 4 as `rollup_hourly` (counts only), `rollup_daily_people`, `rollup_daily_event_people`, `rollup_rebuilds`, and the shared `worker_watermarks`; see the change below)
- `tracking_plan_events` / `tracking_plan_properties`, `schema_violations`
- `data_requests` (export / deletion per person, status, file)

---

## API (first sketch)

**SDK (write key in `Authorization: Bearer tl_live_…`):** `POST /v1/batch` · `GET /v1/config` (ETag / 304)

**Dashboard auth:** `POST /auth/register|login|refresh|logout` · `GET /me`

**Projects:** `GET|POST /projects` · `GET|PATCH /projects/{id}` · `GET|POST /projects/{id}/keys` · `POST /projects/{id}/keys/{keyId}/revoke` · `GET|POST|DELETE /projects/{id}/members`

**Insights (Phases 4–5):**
- `GET /projects/{id}/insights/overview` (events, people, sessions, today vs yesterday)
- `GET /projects/{id}/insights/events?event=&from=&to=&interval=hour|day&breakdown=property`
- `GET /projects/{id}/insights/active-users?interval=day|week|month&mode=exact|approx`
- `POST /projects/{id}/insights/funnel` · `POST /projects/{id}/insights/retention`
- `GET /projects/{id}/events/live` (SSE: events as they arrive) · `GET /projects/{id}/people/{personId}/events`

**Governance (Phase 6):** `GET|PUT /projects/{id}/tracking-plan` · `GET /projects/{id}/schema-violations` · `POST /projects/{id}/data-requests` (export / delete a person) · `GET /projects/{id}/data-requests/{id}`

**SDK control (Phase 7):** `GET|PUT /projects/{id}/sdk-config` · `GET /projects/{id}/ingestion-health` (built: also `GET /projects/{id}/sdk-config/history` and `POST /projects/{id}/keys/{keyId}/rotate`)

---

## Phases

Each phase ends with tests, `docs/PHASE_N_SUMMARY.md`, README / LEARNING_NOTES / ROADMAP updates, and a **review stop**. Nothing is committed before your review.

### Backend

1. **Foundation, dashboard accounts, projects and keys.**
   - Project setup, config, structured logging, the error format (copied from RoamReady, minus PostGIS, packs and push).
   - Dashboard auth (register, login, refresh rotation, logout, rate limits); `/me`.
   - Projects with a reporting time zone, members (OWNER / VIEWER), write keys (hashed, prefix shown once, two active at a time, revoke).
   - The write-key dependency (`Authorization: Bearer tl_live_…`) with a short in-memory cache, and `GET /v1/config` (defaults for now, ETag / 304) as its first user.
   - Seed: a demo dashboard user and a "TrackLite Sample" project whose write key goes into the sample apps' local config (never into git).
2. **Ingestion.**
   - `POST /v1/batch`: gzip, size limits, per-event validation and results, the batch `context`, clock-skew correction, too-old / in-future rules.
   - The `events` table partitioned by day (created 7 days ahead by an arq cron, a test that a missing partition can't lose events), de-dup by id with `INSERT … ON CONFLICT DO NOTHING RETURNING`.
   - Rate limits per write key (a Redis token bucket) with `Retry-After`; `ingest_stats` per minute.
   - Contract tests with the exact JSON the Android and iOS SDKs will send (recorded into both repos later).
   - A first measurement: events per second for 1, 20 and 100 events per request.
3. **Identity and sessions.**
   - `identify`: the identity graph (anonymous id ↔ user id), so earlier anonymous events belong to the person.
   - Sessions: the SDK's `sessionId` when it is there, otherwise gaps-and-islands (a 30-minute gap starts a new session) with window functions.
   - A worker that builds `identities` and `sessions` incrementally from a watermark, safe to run twice and safe to crash.
   - Per-person event timeline (`/people/{id}/events`).
4. **Rollups and the insights API.**
   - Hourly rollups (events and unique people per event name) and daily active people, built incrementally; late events re-open only the buckets they touch.
   - **Changed when built:** unique people are kept per DAY (per event name, and overall), not per hour. Per-hour uniques would be almost as many rows as the events, and no chart needs uniques finer than a day. Every rollup is additive, so late events ADD to their buckets instead of re-opening them.
   - Event counts over time with a property breakdown (top 10 values + "other"), in the project's time zone; DAU / WAU / MAU.
   - HyperLogLog in Redis for live approximate uniques, compared with the exact numbers.
   - Measured on 10M generated events: raw scan vs rollup (`EXPLAIN ANALYZE`), partition pruning.
5. **Funnels, retention and live view.**
   - Funnels: ordered steps within a conversion window, per step conversion and median time between steps; optional breakdown.
   - Retention: first-seen cohorts by day / week, N-day / N-week return rates.
   - Live view: an SSE stream of incoming events (Redis pub/sub, sampled when busy).
   - Hypothesis tests: each SQL query vs a slow, obvious Python version on random event streams.
   - **Decided when built:**
     - funnels read raw events (exact times and order), at most 31 days to ENTER, the window (≤ 30 days) after that; retention reads only the rollups, so it covers all of history;
     - funnel rule: every step-1 event starts an attempt, steps strictly later, the window counted from step 1 with its end included, each person counted once at their furthest attempt; up to 6 steps with property filters; the breakdown is the reported attempt's step-1 value;
     - retention periods are counted from each person's own first day (cohorts still named by calendar day / Monday week); running periods say `complete: false`, unstarted ones are left out;
     - the live view is an authenticated SSE endpoint fed by Redis pub/sub after the ingest COMMIT: one subscription per API process, a bounded queue per viewer (drop newest, counted), ≤ 20 events per message and ≤ 50 a second per viewer, `skipped` always sent; publishing pauses 2 s for a project nobody is watching; the route closes its database session before streaming.
6. **Data lifecycle and governance.**
   - Retention: drop partitions older than the project's retention, after writing a compressed NDJSON archive of each day.
   - Tracking plan: allowed events and property types; unknown events are kept but flagged (`schema_violations`), or blocked if the project says so.
   - PII scrubbing rules (drop or hash keys like `email`, `phone`).
   - Data requests: export everything about one person (an NDJSON file) and delete it from every partition, the identities and the rollups, as a job with a status.
   - **Decided when built:**
     - retention is per project (35–400 days, default 90): at least 35, so a deleted day can never receive an event again (ingest accepts 31 days);
     - every CLOSED day (older than 31 + 1 days) is archived, one gzipped NDJSON file per project and day with an `event_archives` row (events, bytes, sha256); files are written to `.tmp`, fsynced and renamed; the job is hourly, under a session-level advisory lock (7304);
     - a partition is DROPPED (DETACH CONCURRENTLY, FINALIZE when pending) once it is past every project's retention; one project's older days are DELETEd row by row; before either, the rows must match the archives exactly, or the job stops;
     - `projects.events_kept_from` only moves forward and is set before anything is deleted; a time-zone rebuild of the rollups recounts only from the day after it; the rollups themselves are never deleted;
     - the tracking plan is replaced whole; modes OFF / FLAG / BLOCK; BLOCK rejects unplanned events, wrong types and missing required properties (`PLAN_VIOLATION`) and REMOVES unplanned properties; numbers and booleans may arrive as text; violations of stored or blocked events are counted (duplicates never), in Redis, copied every minute as running totals;
     - PII rules are fnmatch patterns on the lower-cased key, the first match wins; HASH = `h:` + 32 hex of HMAC-SHA256 with the project's `pii_salt`, values stripped and lower-cased; applied before the plan; each API process caches a project's plan and rules for 30 s (forgotten at once on a PUT through it);
     - a data request names a userId or an anonymousId and covers the whole person (merged people followed down the chain, all their installs); an event of another user on their install stays; DELETE is one transaction under the people, rollups and archive locks (the last one tried, not waited for), and rewrites the archives of the person's active days (±1 for the time zone) with a byte pre-filter; hourly counts and HyperLogLog sketches stay; the identifiers are cleared, an HMAC of the subject stays;
     - requests are claimed with `FOR UPDATE SKIP LOCKED`, tried once per run, at most 3 times; RUNNING for 15 minutes counts as abandoned; at most 20 waiting per project; exports expire after 7 days (the file is deleted, the row stays).
7. **SDK control plane and ingestion health.**
   - Remote SDK config: batch size, flush interval, sampling rate (decided per install, so a person is in or out consistently), blocked events, a kill switch. Versioned, cached with ETag, and a test that old SDKs ignore unknown fields.
   - Ingestion health: accepted / duplicate / rejected by reason and by SDK version, data freshness (how late events arrive).
   - Key rotation done end to end (new key, both work, old key revoked, the SDK reports 401 clearly).
   - A volume alert: a cron compares the last hour with the same hour last week and records an alert when it drops by more than 50 % (logged; no email).
   - **Decided when built:**
     - the config is stored as append-only versions (the next number under the project's lock; the same settings again = no new version), each read as the defaults + what it stored; a PUT needs every field; `GET /v1/config` gains `version` (0 = defaults) and reads it through the 30 s policy cache;
     - the server ENFORCES the kill switch (every event `SDK_DISABLED`, nothing stored) and blocked names (`EVENT_BLOCKED`, after the basic rules), so old app versions follow them too; sampling is only decided on the phone: `first 4 bytes of SHA-256(lower(trim(anonymousId))) < rate × 2^32`;
     - health comes from `ingest_stats`, now keyed per minute AND SDK name + version, with a lateness histogram (1m, 5m, 15m, 1h, 6h, 1d, 7d, older; from the corrected time), up to 168 hours; the last event time is live from Redis;
     - rotation is one call: a new key and `expiresAt` on the old one (default 7 days, 0 = revoke now); the 2-key limit counts expiring keys; a refused key is cached 60 s and touches `last_refused_at` hourly; the 401 keeps its code but says "revoked" / "expired";
     - the alert checks the last 3 complete hours at :05:30, needs ≥ 100 events last week and < 50 % now, skips hours still in Redis and switched-off projects, and is UNIQUE per (project, hour); stats are pruned after 35 days, alerts after 90.
8. **Production.**
   - Docker Compose (Postgres, Redis, API ×2, worker, nginx, Jaeger), OpenTelemetry off by default, Schemathesis over every operation.
   - The ingestion load test: thousands of simulated SDKs with retries; we count that every event sent was stored exactly once, including through a rolling restart.
   - Plain INSERT vs `COPY` vs a Redis Stream buffer: throughput, latency, and what can be lost.
   - Partition pruning and rollup speed at 10M+ events.
   - **Decided when built:**
     - one image for every role; two single-process API replicas behind nginx, no published API port, `X-Forwarded-For` overwritten; pools 20 / 0 per replica and 10 / 0 for the worker;
     - `POST /v1/batch` may be retried by nginx after it was sent (`non_idempotent`), every other POST keeps the default; `fail_timeout 3s`;
     - tracing on in Compose at 1 trace in 10 (-2 % at the ceiling, -7 % for every trace); the trace id is returned and logged only for sampled traces; the live stream and health checks are not traced; cron jobs are each their own trace (no job is queued by a request);
     - the fuzz runs two passes (write key / owner token) with every `{project_id}` pinned to the fuzz project; Pydantic's lax reads are closed where they were dangerous: days only as `YYYY-MM-DD`, the SDK config's numbers never as bools or strings (but `900.0` is a valid integer), a planned property's `required` only a real boolean;
     - a 200 keeps meaning "in PostgreSQL": the API's CPU is the ceiling (~10,100 events/s), PostgreSQL has ~9× headroom, a Redis Stream buffer would weaken the guarantee for no gain; plain INSERT stays (COPY through a staging table was slower for 100-event batches);
     - the people and rollup jobs' reads by `received_at` carry `event_date BETWEEN after − 32 days AND until + 24 h + 1 day` (ingest's TOO_OLD / IN_FUTURE rules), with the days sent as date parameters (a timestamptz → date cast in SQL only prunes at run time); the person timeline keeps no lower date bound (~55 ms of planning at 400 days).

### Android integration (TrackLite Android, branch `feature/api-binding`)

The repo's roadmap ends at Phase 6, so the integration is **7A / 7B**.

- **7A: real transport.**
  - `HttpAnalyticsApi` (`HttpURLConnection`, gzip, timeouts; the key never logged), base URL + write key from `local.properties` in the sample app.
  - Per-event results: `ACCEPTED` / `DUPLICATE` → SENT, `REJECTED` → a new terminal `DROPPED` status (shown in the dashboard with the reason).
  - Error classes: 401 → stop and report "invalid write key"; 413 → split the batch; 429 / 503 → wait for `Retry-After`; timeouts / 5xx → backoff.
  - Room v2 migration: `anonymousId`, `sessionId`, `nextAttemptAt` (persisted per event, the item their own roadmap lists), `lastError`; old queued events kept and sent.
  - An install-scoped `anonymousId`, a client `sessionId` (new after 30 minutes in the background), `sentAt`, and the batch `context`.
  - The fake API stays for unit tests only.
- **7B: control and insight.**
  - Remote config (`GET /v1/config` with ETag): batch size, interval, sampling, blocked events, kill switch.
  - Queue lifecycle: delete SENT rows after 24 h, a max queue size with drop-oldest, documented.
  - `TrackLite.reset()` (new anonymous id on logout) and `setEnabled(false)` (opt-out).
  - The sample app gets a **Server** tab: sign in as the dashboard user, then today's events, DAU, top events, a funnel and the live stream. Tap "Track purchase" and watch it arrive.

### iOS integration (TrackLite iOS, branch `feature/api-binding`)

Also **7A / 7B**, the same scope as Android (Android is the spec). The differences: `URLSession`, a SwiftData lightweight migration, the write key from an untracked `.xcconfig`, `Retry-After` stored in the existing `lastAttemptAt`/backoff logic, and the iOS wire format moves from `Date` seconds-since-2001 to ISO-8601. The Server tab polls (SwiftUI) and uses SSE for the live stream (as in Evently iOS).

---

## Decisions for the Plan Review

1. **TrackLite now, with the 8 backend phases above** (recommended), then Android 7A/7B, then iOS 7A/7B, as before.
2. **Plain PostgreSQL with daily partitions** (recommended), not ClickHouse or TimescaleDB. Learning partitions, rollups and pruning by hand first is the point; a column store is a natural "future improvement" in the docs.
3. **A 200 means the events are in Postgres** (recommended). The Redis Stream buffer is measured in Phase 8 as a comparison, not used.
4. **Write keys for SDKs + dashboard users for queries** (recommended), instead of one kind of login.
5. **No new dependencies in the SDK libraries** (`HttpURLConnection` / `URLSession`) (recommended).
6. **Per-event results with a terminal `DROPPED` state in the SDKs** (recommended). It changes the SDKs' "all or nothing" batch rule.
7. **A Server tab in both sample apps** (recommended), so you can see the whole loop from a button tap to a chart. The alternative is a small web dashboard served by FastAPI, which would teach web pages, not backend.
8. **App phase names 7A / 7B** on both platforms (both roadmaps end at Phase 6).
