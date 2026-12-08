# Phase 8 Summary: Production

## 🎯 Phase Goal

Run TrackLite the way it would run for real, and PROVE the promises the earlier phases made, under load and under failure:
- **Run it:** one image, two API replicas behind nginx, the worker, PostgreSQL, Redis and Jaeger in Docker Compose.
- **See inside it:** OpenTelemetry traces from a phone's batch down to each SQL statement and Redis call, off by default.
- **Attack its contract:** Schemathesis generates thousands of requests from the OpenAPI schema, against every operation.
- **Prove exactly-once:** thousands of simulated SDKs with retries and lost answers, through a rolling restart and a `kill -9`; every event sent must be stored once, no more, no less.
- **Choose the write path with numbers:** plain INSERT vs COPY vs a Redis Stream buffer, and what each can lose.
- **Check the scale story:** 10M+ events, and the jobs and queries when a project keeps 400 days of partitions.

## 🧱 What Was Implemented

**Docker Compose** (`docker-compose.yml`, `Dockerfile`, `deploy/nginx/nginx.conf`):

| Service | What | Notes |
| --- | --- | --- |
| `db` | PostgreSQL 18 (alpine) | `pg_stat_statements`, `random_page_cost=1.1` (Phase 7's finding), `127.0.0.1:5452` only |
| `redis` | Redis 8 | `--appendonly yes` (see Measurements: what a crash loses) |
| `migrate` | the image, `alembic upgrade head` | runs once; the API and worker wait for it |
| `seed` | the image, the demo data | profile `demo` only (`docker compose --profile demo run --rm seed`) |
| `api` | the image, uvicorn, **2 replicas** | no published port; pool 20 / overflow 0 each; healthcheck `/ready`; 20 s to stop |
| `worker` | the image, arq | pool 10 / 0; 40 s to stop (a job finishes) |
| `proxy` | nginx 1.28 | `:8092`, the only way in |
| `jaeger` | Jaeger 2.23 | OTLP on 4318, the UI on `127.0.0.1:16692` |

- **One image for every role** (`python:3.15-slim`, non-root user `tracklite` uid 1000; `var/archives`, `var/exports` on a volume the API mounts read-only). uvicorn with `--proxy-headers --forwarded-allow-ips '*'` (only nginx can reach it), `--timeout-graceful-shutdown 10`, `--timeout-keep-alive 75` (longer than nginx's 60 s, so nginx never reuses a connection uvicorn is closing).
- **The connection budget:** 2 × 20 (API) + 10 (worker) + migrate/seed ≈ 55 of PostgreSQL's 100.
- **Secrets** come from `.env` (gitignored, chmod 600): `POSTGRES_PASSWORD` (new), `JWT_SECRET_KEY`, the demo account's. Nothing secret is in the compose file or the image.

**nginx** (`deploy/nginx/nginx.conf`):
- `X-Forwarded-For $remote_addr`: OVERWRITTEN, never appended, so a client can't plant a fake IP in front of its own (the rate limits key on it).
- Upstream `api` with both replicas (Docker's DNS), `max_fails=1 fail_timeout=3s`, keep-alive connections.
- `proxy_next_upstream error timeout` with **2 tries**: a replica that is restarting (connection refused) costs a retry on the other one, not an error.
- **`location = /v1/batch` adds `non_idempotent`**: nginx may retry a POST that it had already SENT (the replica died mid-request). Safe ONLY because a batch is idempotent by event id: the retry answers DUPLICATE for what the first attempt stored (a batch is one transaction: all or nothing). Every other POST keeps nginx's default (no retry after sending).
- The live stream's location: `proxy_buffering off`, a 1 h read timeout.
- A log format with `upstream=$upstream_addr upstream_status=$upstream_status rt=$request_time`: a retried request shows two upstreams (the load test counts them).

**OpenTelemetry tracing** (`app/core/tracing.py`; settings `OTEL_ENABLED` false, `OTEL_EXPORTER_ENDPOINT`, `OTEL_SAMPLE_RATIO` 1.0; Compose: on, 0.1):
- FastAPI, SQLAlchemy and Redis instrumented; one span per request, a child per SQL statement and Redis command.
- **Sampler:** `ParentBased(SkipOrphanClientSpans(TraceIdRatioBased(ratio)))`: a DB or Redis call with NO parent (a pool ping, a startup query) is dropped instead of becoming a one-span trace.
- **The batch's story on its span:** `tracklite.project_id`, `tracklite.sdk`, `tracklite.batch.events` / `accepted` / `duplicates` / `rejected`. Never the write key, an event's properties, a user id or an IP (a test reads every attribute of every span).
- **The query string is dropped** from `http.url` / `url.full` (a dashboard filter can hold a user id).
- **Not traced:** `/health`, `/ready` (every few seconds, forever) and the live stream (one span an hour long).
- **`X-Trace-Id`** on the answer and **`trace_id`** in the JSON log line, ONLY when the trace was sampled: an id that leads to no trace is worse than none.
- **Cron jobs** are wrapped with `traced_job`: each run is its own trace (`job build_rollups`), an exception marks it as an error.

**Schemathesis** (`scripts/fuzz_api.py`, `scripts/fuzz_baseline.json`, `tests/test_fuzz_findings.py`):
- Fresh TEST tables, the API on `:8013`, Redis db 10, rate limits off; an owner, a project and a write key made through the API.
- **Two passes:** the SDK API (`^/v1/`) with the write key, then the dashboard API with the owner's JWT (the dashboard pass can switch the SDK off, so the SDK pass goes first). Every `{project_id}` is the fuzz project's (`schemathesis.toml`): random ids only reach the 404.
- All checks: no 500, documented status codes, response bodies match the schema, invalid input refused, valid input accepted, auth not ignored.
- **The final run** (`--seed 4242 --examples 100`): 5,398 generated requests, **0 new findings**.

What it found (each fixed, each now a test):

| Finding | Cause | Fix |
| --- | --- | --- |
| `GET /people/9223372036854775808` → **500** (×3 routes) | asyncpg can't send 2^63 as a BIGINT | `person_id: RowId` (1 … 2^63 − 1) → 422 |
| `results[i].id` documented as required, missing for an event with no usable id | the schema lied | `EventResult.id: str \| None = None` |
| `?to=0` → 200, 31 empty days | Pydantic's lax mode: a number is seconds since 1970 | `IsoDay`: a day only as `YYYY-MM-DD` (query, path, body) |
| `samplingRate: false` → 200, everyone sampled OUT | lax: a bool is a number | `strict=True` |
| `enabled: 1`, `batchSize: "20"` / `true` → 200 | lax | `enabled` strict; `JsonInt`: a JSON number, never a bool or a string |
| `flushIntervalSeconds: 900.0` → 422 (after the strict fix) | strict int refuses a float | `JsonInt` accepts a whole float (JSON has one number type) |
| `required: 0` in a tracking plan → 200 | lax | `strict=True` |
| `blockedEvents: [""]` refused, schema said any string | the rule lived only in code | `EventNameText`: the pattern and lengths in the schema |

**The baseline: 16 findings READ and accepted.** Schemathesis' `positive_data_acceptance` sends schema-valid requests and expects a 2xx; these are business rules no schema can express:

| Operation | The API's answer | Why it's right |
| --- | --- | --- |
| `POST /auth/register` | `VALIDATION_ERROR` email | a reserved domain (`.invalid`, `.test`) is not a real address |
| `POST /projects`, `PATCH /projects/{id}` | `VALIDATION_ERROR` timeZone | must be a real IANA name |
| `POST /projects/{id}/members` | `USER_NOT_FOUND` | the email has no account |
| `PATCH`, `DELETE /projects/{id}/members/{user}` | `LAST_OWNER` | a project keeps one owner |
| `POST …/data-requests` | `VALIDATION_ERROR` | either `userId` or `anonymousId` |
| `POST …/insights/funnel` | `INVALID_RANGE` | at most 31 days |
| `POST …/insights/retention`, `GET …/insights/events` | `INVALID_RANGE` | at most 400 days |
| `GET …/insights/active-users`, `GET …/tracking-plan/violations` | `INVALID_RANGE` | at most 92 days |
| `GET …/people` | `BUSINESS_RULE` | a cursor must be one the API gave out |
| `PUT …/pii-rules` | `VALIDATION_ERROR` | a pattern's characters |
| `PUT …/tracking-plan` | `VALIDATION_ERROR` | each event once |
| `POST /v1/batch` | `VALIDATION_ERROR` `context.sdkVersion` | no NUL or broken UTF-16 (PostgreSQL can't store them) |

**The ingestion load test** (`scripts/load_ingest.py`, against the Compose stack through nginx):
- `SimulatedSdk`: an install with its own queue; events at a rate, flushed at the batch size or the flush interval, **retried with backoff** on a network error, 5xx or 429 (honouring `Retry-After`), the same batch with the same ids until it gets an answer.
- `--lose-responses 0.02`: the batch reaches the server, the SDK pretends the answer was lost and sends it again (the worst case for exactly-once).
- `--rolling-restart`: restarts each API replica in turn mid-run; `--crash`: `kill -9` of each replica.
- At the end it counts in PostgreSQL: **missing** (sent, not stored), **extra** (stored twice), **unknown** (stored, never sent): all must be 0.
- Two modes: `fleet` (thousands of SDKs at a realistic rate) and `flood` (a few hundred as fast as possible: the ceiling).

**The write-path benchmark** (`scripts/measure_ingest_paths.py`): 200,000 events in batches of 100 by 8 writers, through:
- `insert`: today's code (multi-row `INSERT … ON CONFLICT DO NOTHING RETURNING id`);
- `insert-async`: the same with `SET LOCAL synchronous_commit = off`;
- `copy-staging`: `COPY` into a temp table, then `INSERT … SELECT … ON CONFLICT` (COPY can't skip duplicates);
- `copy-direct`: `COPY` straight into `events` (no dedupe: a duplicate fails the whole batch);
- `stream`: `XADD` to a Redis Stream and answer at once; 2 consumers (`XREADGROUP`) copy into PostgreSQL and `XACK`.
- `--loss`: a throwaway Redis, `kill -9` mid-stream, with persistence none / AOF everysec / AOF always.

**The partitions check** (`scripts/measure_partitions.py`): after `measure_rollups --keep` (10M events), the job's read, the dashboard's, the dedupe and a timeline with 39 partitions and with 400 days of them, and the people and rollup jobs on one more hour of events each time.

**The jobs' reads are bounded by date** (`app/services/partitions.py: event_days_received_between`), the one CODE change the measurements asked for:
- The people job and the rollup job read "what arrived since the watermark", by `received_at`, which is not the partition key: every such query planned and opened EVERY partition. At 400 days of retention (408 partitions) that is ~55 ms of planning per query instead of 0.5 ms, and the jobs ran ~33 % slower.
- Ingest's own rules give a bound: an event received at R has its corrected time in [R − 31 days, R + 24 h] (`TOO_OLD`, `IN_FUTURE`), and `event_date` is that time's UTC day. So the window (after, until] adds `event_date BETWEEN after − 32 days AND until + 24 h + 1 day`. It uses 31 (the most the setting allows), not the current setting: lowering it today doesn't re-date yesterday's events.
- The days are computed in Python and sent as **date parameters**. The first try, `CAST(:after AS date) - 32` in SQL, didn't help: a timestamptz → date cast depends on the session's time zone, so only the executor can prune with it, after planning all 408 partitions anyway (measured: 57 ms).
- Tests: an event 31 days old and one 24 h ahead, sent in the same batch, are both read by both jobs; the bound's days, in UTC.

## 🧠 Backend Concepts Demonstrated

- **Horizontal scaling behind a reverse proxy:** replicas, health checks, graceful shutdown, keep-alive timeouts in the right order.
- **Retries at the proxy** and why only an idempotent endpoint may be retried after it was sent.
- **Exactly-once = at-least-once delivery + deduplication by id**, proven end to end under failure.
- **Distributed tracing:** spans, parent-based sampling, what never goes in a span, linking logs to traces.
- **Property-based API testing** from the OpenAPI schema; a baseline of reviewed findings.
- **Strict vs lax validation:** where "helpful" coercion is a bug (a bool is not a rate, a number is not a date).
- **Load testing that counts:** client-side queueing vs server latency; percentiles for the steady state, not the synchronized final flush.
- **Write paths:** row INSERT vs COPY, the cost of deduplication, async commit; durability of a queue in front of the database (AOF fsync policies).
- **Partition pruning:** which queries the planner can cut down to a few days, the price of the ones it can't (planning time grows with the partition count), and plan-time vs run-time pruning (a STABLE cast prunes only at run time).

## 🔄 Data Flow

```text
PHONE   POST /v1/batch -> nginx :8092 (X-Forwarded-For overwritten)
          -> api-1 (or api-2; if the connect fails or api-1 dies mid-request: the other one)
             span "POST /v1/batch" (1 in 10 sampled)
               ├─ redis EVALSHA (rate limit)          ├─ SELECT policy (cached 30 s)
               ├─ INSERT events … ON CONFLICT RETURNING ├─ redis pipeline (ingest stats)
               attributes: project, sdk, events 20, accepted 19, duplicates 1, rejected 0
          <- 200 {"results": [...]}  X-Trace-Id: 4bf9…  (log line: "trace_id": "4bf9…")

RETRY   the same batch again (a lost answer, or nginx's retry after api-1 died)
          -> every event DUPLICATE: nothing stored twice

WORKER  every minute: job build_rollups (its own trace) -> SELECT events by received_at -> rollups
JAEGER  127.0.0.1:16692: search "tracklite-api", tag tracklite.project_id=…
```

## 📁 Important Files

| File | What |
| --- | --- |
| `Dockerfile`, `.dockerignore` | the one image |
| `docker-compose.yml` | the stack |
| `deploy/nginx/nginx.conf` | the proxy: retries, forwarded headers, SSE |
| `app/core/tracing.py` | OpenTelemetry setup, sampler, `traced_job`, `current_trace_id` |
| `app/core/logging.py`, `app/core/middleware.py` | `trace_id` in logs, `X-Trace-Id` |
| `app/schemas/common.py` | `IsoDay`, `JsonInt`, `EventNameText` |
| `scripts/fuzz_api.py`, `scripts/fuzz_baseline.json` | the fuzzer and its reviewed findings |
| `scripts/load_ingest.py` | the load test |
| `scripts/measure_ingest_paths.py` | INSERT vs COPY vs a Redis Stream |
| `app/services/partitions.py` | `event_days_received_between`: the jobs' date bound |
| `scripts/measure_partitions.py` | 38 vs 408 partitions |
| `tests/test_tracing.py`, `tests/test_fuzz_findings.py` | the Phase 8 tests |

## 🧩 Important Classes

- `SkipOrphanClientSpans` (a `Sampler`): drops parentless DB/Redis spans, delegates the rest.
- `SimulatedSdk`: one phone: queue, flush, retry with backoff, lost answers.
- `Totals`: what the load test sent, what it was told, what it saw fail.

## 🎤 Interview Notes

- *"How do you guarantee exactly-once ingestion?"* You can't get exactly-once delivery over a network; you get at-least-once (the client retries until it has an answer) plus idempotent writes (a client-generated id, `ON CONFLICT DO NOTHING`, one transaction per batch). Then you prove it: a load test that loses answers, restarts and kills servers, and counts what's stored against what was sent.
- *"Should the proxy retry POSTs?"* Only those that are idempotent. nginx retries a request it hasn't sent by default; `non_idempotent` lets it retry one it has, which is safe for our batch endpoint and nothing else.
- *"Would you put Kafka or a Redis queue in front of the database for ingestion?"* Measure first. Here the API's CPU is the ceiling at ~10,000 events/s and PostgreSQL has ~9× headroom; a buffer would change "200 = stored" into "200 = in Redis" (lost on a crash without AOF, up to 1 s with everysec) and add a consumer to run. It becomes the right call when the database, not the API, is the limit, or to absorb spikes larger than it can take.
- *"COPY is faster than INSERT, why not use it?"* COPY can't skip duplicates; through a staging table it was slower than a multi-row INSERT for 100-event batches. COPY wins for bulk loads (backfills, imports), not for small idempotent batches.
- *"What do you never put in a trace?"* Credentials, personal data, query strings, request bodies. Sample (1 in 10 here, -2 % throughput), and drop noise (health checks, orphan DB spans).
- *"What did fuzzing find that tests didn't?"* Lax validation: `false` accepted as a sampling rate of 0, `0` as a date. Tests check what you thought of; the fuzzer sends what you didn't.

## 📏 Measurements

All on this Mac (Apple Silicon, 10 cores): the Compose stack in Colima (4 CPUs, 6 GB), the client scripts outside it.

**The ingestion load test, rolling restart** (`load_ingest --installs 2000 --duration 60 --lose-responses 0.02 --rolling-restart`):

| | |
| --- | --- |
| events created by 2,000 SDKs | 62,114 |
| stored | **62,114: 0 missing, 0 extra, 0 unknown** |
| answers "lost" on purpose (the SDK sent again) | 242 |
| events answered DUPLICATE (those resends) | 1,254 |
| batches nginx moved to the other replica (connection refused) | 2 |
| network errors seen by an SDK | 0 |
| latency, steady state | p50 6.4 ms, p95 12.7 ms, p99 22.4 ms |
| slowest batch during a restart | 112 ms |
| the final flush (2,035 batches at the same second) | up to 14.8 s, queued in the CLIENT (nginx's `rt` max 0.66 s) |

The first run reported a p95 of 13 s: the final flush, when every simulated phone sends at once, was mixed in with the steady state. nginx's log (`rt=`) showed the server answering in under 0.7 s, so the time was spent waiting for one of the client's 200 connections. The report now gives the two apart.

**`kill -9` of each replica under flood** (300 SDKs, batches of 50): 144,100 events, **all stored exactly once**, 3,262 events/s. One batch was cut mid-request (`recv() failed` in nginx's log) and retried on the other replica thanks to `non_idempotent`: its events answered ACCEPTED or DUPLICATE, none were lost.

**The ceiling** (flood mode, batches of 50):

| Clients | Events/s | API replicas | PostgreSQL |
| --- | --- | --- | --- |
| 1 | 3,309 | ~65 % CPU | 31 % |
| 2 | 5,853 | | |
| 4 | ~10,120 | **99 %** (the limit) | 31 % |

**The cost of tracing** at the ceiling: off 10,163 events/s; 1 in 10 → 9,963 (**−2 %**); every request → 9,483 (−7 %).

**One write key over its limit** (2,000 events/s, burst 10,000): 2,223 events/s accepted, 566 answers of 429 honoured by the SDKs (`Retry-After`), and still every event stored exactly once.

**The write paths** (`measure_ingest_paths`, 200,000 events, 8 writers, batches of 100; acks = the answer the phone would get):

| Path | Mac (Postgres.app) | Linux (Compose PostgreSQL) | Dedupes? | A 200 means |
| --- | --- | --- | --- | --- |
| `insert` (today) | 208,025/s, p50 3.7 ms | 90,904/s, p50 7.8 ms, p99 20.1 ms | yes | in PostgreSQL |
| `insert-async` | 182,539/s | 94,131/s | yes | in PostgreSQL's memory (≤ 0.6 s lost on a crash) |
| `copy-staging` | 128,997/s | 78,540/s | yes | in PostgreSQL |
| `copy-direct` | 318,200/s | 192,416/s | **no**: a duplicate fails all 100 | in PostgreSQL |
| `stream` (Redis) | 127,245/s | 146,657/s, p50 3.3 ms; PostgreSQL behind at 68,468/s, lag p50 0.9 s | yes (later) | **only in Redis** |

- PostgreSQL takes ~90,000 events/s on the Linux VM, ~9× what the API can parse (~10,100). The ceiling is the API's CPU, so a faster write path buys nothing today.
- COPY is fast only without deduplication; through a staging table it is SLOWER than a multi-row INSERT for 100-event batches (a temp table per batch).
- `synchronous_commit = off` changes little on the Mac: Postgres.app's `wal_sync_method = open_datasync` makes a commit almost free there (macOS doesn't flush the disk cache), which is also why the Mac beats the Linux VM.

**What a Redis crash loses** (`--loss`: a stream being written, `kill -9`, restart):

| Persistence | Batches lost | Write speed |
| --- | --- | --- |
| none | **41,060 (4,106,000 events)**: everything since the start | |
| AOF `everysec` | 0 (a process kill; a machine crash loses up to 1 s) | 9,133 batches/s |
| AOF `always` | 0 | 7,050 batches/s |

So the Compose Redis runs with `--appendonly yes` (everysec): the ingest counters, the rate limits and the policy cache survive a restart.

**Partitions at 400 days of retention** (`measure_rollups --keep`, then `measure_partitions`): 10,013,878 events, 3.8 GB with indexes, 30 days in 38 partitions; then 370 empty older partitions created (in 7.7 s), 408 in all. Median of 5 EXPLAIN ANALYZE runs:

| Query | Planning 38 → 408 | Execution 38 → 408 | Partitions |
| --- | --- | --- | --- |
| job window (10 min of `received_at`), before | 0.54 → **63.6 ms** | 143 → 186 ms | 38 → 408 |
| … with `CAST(:after AS date) - 32` | 0.78 → 53.7 ms | 140 → 155 ms | 32 → 35 (at run time) |
| … with date parameters (**shipped**) | 0.62 → **1.45 ms** | 141 → 152 ms | 32 → 35 |
| dashboard events per day, 7 days | 0.27 → 0.31 ms | 750 → 774 ms | 9 → 9 |
| ingest dedupe (100 ids, 3 days) | 0.11 → 0.12 ms | 0.9 → 1.0 ms | 3 → 3 |
| a person's timeline (no lower date) | 0.46 → **57 ms** | 0.11 → 1.6 ms | 38 → 408 |

The jobs, on one hour of events (13,908; generated, read, then deleted, so both runs read the same amount):

| Job | Before the fix, 38 → 408 | With the date bound, 38 → 408 |
| --- | --- | --- |
| people and sessions | 3,624 → 4,781 ms (+32 %) | 2,861 → 2,831 ms |
| rollups | 1,695 → 2,268 ms (+34 %) | 1,659 → 1,727 ms |

- Queries that already had the partition key (the dashboard, the dedupe) don't notice 400 days at all.
- The job's window reads 189,000 buffers for 10 minutes here because the generator writes each day in random order (the BRIN index on `received_at` can't skip anything); in production rows arrive in `received_at` order. The planning time is the real finding.
- **The timeline stays as it is:** a lower date bound would have to come from the person's first-seen time, which late events and identity merges make a risky thing to rely on, for ~55 ms on one dashboard screen at maximum retention.

**The 10M-event load itself:** rollups from scratch 474.7 s (21,064 events/s); the dashboard's 30-day "all events per day" 3,301 ms from raw events vs 2.1 ms from the rollups (as in Phase 4).

**The fuzz runs:** 5,398 generated requests in the final run (seed 4242, 100 examples per operation), 0 new findings; the two passes take ~1 minute.

**Mutation checks** (`tests/test_tracing.py`, `test_fuzz_findings.py`, `test_partitions.py`, `test_rollups.py`): **20 of 20 caught**. Each change below made a test fail, then the file was restored:

| Mutation | Caught by |
| --- | --- |
| `X-Trace-Id` / `current_trace_id` returned for unsampled traces | ratio 0 → no header |
| `drop_query_string` does nothing | the query string test |
| the live stream traced | the URL-exclusion test |
| orphan DB / Redis spans kept | "lonely DB calls are dropped" |
| no batch attributes on the span | the batch trace test |
| `X-Trace-Id` never set; `trace_id` missing from the log | their tests |
| a cron job not wrapped in `traced_job` | "every cron job is traced" |
| `person_id: int` (no BIGINT bound) | 2^63 → 422 |
| a number accepted as a day | `?to=0` → 422 |
| `JsonInt` accepting `true`; `JsonInt` as strict int (refusing `900.0`) | the lax-value and "either spelling" tests |
| `samplingRate`, `enabled`, `required` without `strict` | the lax-value tests |
| `EventResult.id` required | the result-without-an-id test |
| event names without their pattern in the schema | the schema test |
| the date bound 2 days short, without the 24 h ahead, or in local days | the bound's tests (the edge events) |

## ✅ Learning Checklist

- [x] Compose a production-like stack: replicas, a proxy, migrations as a step, a worker, secrets from `.env`.
- [x] Configure nginx retries and forwarded headers safely.
- [x] Add OpenTelemetry tracing with sampling, safe attributes and log correlation.
- [x] Fuzz an API from its OpenAPI schema and triage the findings.
- [x] Close lax-validation holes without breaking valid JSON.
- [x] Load-test ingestion and prove exactly-once through restarts and crashes.
- [x] Compare write paths and their durability with real numbers.
- [x] Measure partition pruning at long retention.

## 🔮 Future Improvements

- Metrics next to traces (Prometheus: requests, ingest counts, job durations, Redis lag) and an alert on the volume alerts.
- TLS at nginx, and a real secret store instead of `.env`.
- Kubernetes (or a managed platform) with autoscaling on CPU, the API being the ceiling.
- A Redis Stream buffer (with AOF everysec) only if the database becomes the limit.
- Fuzz in CI on every pull request (a few examples per operation, the baseline committed).
- Run the load test against a staging environment on Linux machines, not a laptop's VM.
