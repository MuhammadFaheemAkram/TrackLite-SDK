# Phase 2 Summary: Ingestion

## 🎯 Phase Goal

Give the SDKs somewhere real to send their events: `POST /v1/batch`. It must be:
- **safe to retry**: the SDKs retry until they get an answer, so the same event can arrive many times and must be stored once;
- **forgiving per event**: one bad event must not send the other 99 back;
- **honest about time**: phone clocks are wrong, and the server corrects them;
- **protected**: size limits, gzip without zip bombs, a rate limit per key;
- **fast enough**, and measured.

## 🧱 What Was Implemented

**The endpoint (`app/api/routes/sdk.py`, `app/core/request_body.py`):**
- `POST /v1/batch` through a custom route class, `LimitedBodyRoute`:
  - `Content-Length` over 512 KB → 413 before reading;
  - the stream read with a running count → 413;
  - gzip undone with zlib's `max_length`, so a zip bomb is never expanded → 413;
  - other encodings → 415 `UNSUPPORTED_ENCODING`; broken or truncated gzip → 400 `INVALID_GZIP`.
- The envelope (`BatchRequest`): `sentAt` (ISO with an offset; never a number), `context` (`sdkName` + `sdkVersion` required, 8 optional fields, unknown ones ignored), `events: list[Any]`. A wrong envelope is a 422 for the whole batch.
- More than 100 events → 413 `TOO_MANY_EVENTS` (checked in the route: "split it", not "broken").
- The answer: `{accepted, duplicates, rejected, results}`, `results[i]` for `events[i]`; `code` and `message` only on `REJECTED`.

**The rules for one event (`app/domain/events.py`, pure Python):**
- `id` a UUID (stored lowercase, so iOS's uppercase ids match); `name` 1–100 characters from a small alphabet (`fullmatch`); `timestamp` ISO-8601 with an offset;
- `anonymousId` and/or `userId` (1–200), `sessionId` (1–100);
- `properties` flat: ≤ 50 keys, text ≤ 1024, integers within ±2^53, finite floats, booleans, null;
- no NUL and no lone UTF-16 surrogates anywhere (PostgreSQL can't store them; they were 500s waiting to happen);
- the clock-skew correction and the two time rules: `TOO_OLD` (> 31 days) and `IN_FUTURE` (> 24 h), on the CORRECTED time;
- 8 rejection codes; unknown fields ignored.

**Storage:**
- `events` (migration `e9167bac2d89`): `PARTITION BY RANGE (event_date)`, primary key `(project_id, event_date, id)`, a B-tree on `(project_id, name, ts)`, a BRIN on `received_at`, three times per event (`client_ts`, `ts`, `received_at`), `properties` JSONB, `context_id`. No foreign keys.
- `event_contexts`: one row per distinct SDK / app / OS / device combination per project, unique by a SHA-256 of its JSON.
- `ingest_stats`: per project and minute: accepted, duplicates, rejected, `rejected_by_code`.

**Partitions (`app/services/partitions.py`):**
- one table per UTC day, `events_YYYYMMDD`, kept ready from 31 days back to 7 days ahead;
- `CREATE TABLE … (LIKE events INCLUDING DEFAULTS)` + `ALTER TABLE events ATTACH PARTITION …` (a lighter lock than `PARTITION OF`); the parent's three indexes are created on each new child;
- under a transaction-level advisory lock (7301), so two processes never collide;
- run at API startup, by the seed, by the worker (startup + 00:05 UTC daily) and, as a last resort, by the ingest service when an INSERT finds no partition (roll back, create, retry once);
- Alembic ignores the partition tables (`is_events_partition` in `alembic/env.py`).

**Ingestion (`app/services/ingest_service.py`):**
1. validate each event; a second copy of an id in the same batch → `DUPLICATE`;
2. the context row: SELECT, else INSERT … ON CONFLICT DO NOTHING RETURNING, else SELECT again;
3. `_already_stored`: one SELECT over each event's day and its two neighbours;
4. ONE multi-row `INSERT … ON CONFLICT DO NOTHING RETURNING id`;
5. COMMIT, then the per-event answer;
6. the counters into Redis (best effort).

**Rate limit (`app/core/token_bucket.py`):** a Lua token bucket per write key in Redis; 1 token per event, 10,000 burst, 2,000/s refill (all in settings); our clock passed in; `Retry-After` rounded up; fails open with a warning.

**Ingest counters (`app/services/ingest_stats.py`):** `HINCRBY` into `tl:ingest:<project>:<minute>` + a pending set; the worker copies every minute that ended ≥ 2 minutes ago with overwrite semantics, then deletes the keys; keys expire after a day.

**Worker (`app/jobs/`):** arq, two cron jobs (`ensure_event_partitions`, `flush_ingest_stats`), the RoamReady pattern.

**Contract (`docs/SDK_CONTRACT.md`, `tests/fixtures/contract/`):** the Android and iOS batches as files (Android: lowercase ids, `Instant.toString()` timestamps with and without milliseconds; iOS: UPPERCASE ids, `en_PK` locale), and a response example checked against the model.

**Measurement (`scripts/measure_ingest.py`):** logs in as demo, uses a "Benchmark" project with a key made for the run (revoked after), sends fresh gzipped batches from N concurrent clients.

**Tests:** 188 (133 new):

| File | Tests |
| --- | --- |
| test_event_rules.py | 80 (most are parametrized cases) |
| test_batch.py | 20 |
| test_ingest_limits_and_stats.py | 12 |
| test_batch_body.py | 10 |
| test_partitions.py | 6 |
| test_sdk_contract.py | 5 |
| Phase 1 files | 55 |

Two tests were checked to FAIL without the code they protect:
- the racing-copies test, with `ON CONFLICT DO NOTHING` removed: failed 3 of 3 runs;
- the midnight-retry test, with the neighbour-day lookup reduced to the same day: failed.

**Live check (dev server):**
- a gzipped batch of 20 (805 bytes instead of 3,589): 18 accepted, 2 rejected (`INVALID_ID`, `TOO_OLD`); the retry gave 18 `DUPLICATE`, no new rows;
- a phone 2 hours slow: `ts − client_ts` = 2:00:00.047 (the 47 ms is the network);
- a 48 KB gzip bomb (50 MB unpacked) refused in 1 ms; `br` → 415; a cut gzip → 400; 120 events → 413; `demo_key` → 401;
- the worker copied the minute's counters, and they matched the events table exactly (84,764 = 84,764).

**Measured** (one uvicorn process, 8 concurrent clients, gzip, rate limit off):

| Events per request | Events/s | p50 | p95 |
| --- | --- | --- | --- |
| 1 | 849 | 9.0 ms | 12.0 ms |
| 20 | 6,295 | 24.4 ms | 35.0 ms |
| 100 | 8,498 | 92.7 ms | 118.6 ms |

With 16 clients, throughput stayed flat (~8,500 events/s) while latency doubled: one process is CPU-bound.

## 🧠 Backend Concepts Demonstrated

1. **At-least-once delivery + idempotent storage = exactly-once effect.** Client-made ids, a unique key, `ON CONFLICT DO NOTHING RETURNING`.
2. **Partial success.** Per-item results inside a 200, and the difference between "this item is bad" (final) and "this request failed" (retry).
3. **Clock-skew correction** with a send-time stamp, and why the limits apply AFTER it.
4. **Range partitioning by day**: partition pruning, the unique-key rule, creating partitions ahead and on demand, `ATTACH` vs `PARTITION OF` locks, BRIN indexes.
5. **Defensive body reading**: size limits before, during and after decompression (zip bombs).
6. **A token bucket** (events, not requests; bursts; refill) made atomic with a Lua script; **fail open** vs fail closed.
7. **Hot rows and how to avoid them**: counters in Redis, copied with overwrite semantics (idempotent jobs).
8. **Normalizing repeated data** (contexts), and the READ COMMITTED snapshot detail behind "INSERT … ON CONFLICT, then SELECT again".
9. **Contract tests** with fixed files both ends share.
10. **Measuring**: throughput vs latency, batch size, and spotting a CPU-bound process.

## 🔄 Data Flow

**A batch, start to finish:** the README's "One Request, Start to Finish: POST /v1/batch".

**A retry after a lost answer:**
1. The phone sends 20 events; we COMMIT; the answer is lost in a tunnel.
2. The phone sends the same 20 again (new `sentAt`).
3. `_already_stored` finds all 20 (same day, or a neighbour day if the new skew moved them across midnight).
4. Nothing is inserted; 20 × `DUPLICATE`; the SDK marks them sent.

**Two copies at once** (a retry fired while the first attempt is still running):
1. Both SELECT, both find nothing.
2. Copy A inserts its rows (not yet committed). Copy B's INSERT reaches the same keys and **waits** for A.
3. A commits. B's `ON CONFLICT DO NOTHING` skips every row; `RETURNING` gives B nothing.
4. A answers 10 `ACCEPTED`; B answers 10 `DUPLICATE`. 10 rows.

**The counters:** request → `HINCRBY` (no lock) → every minute at :10 the worker copies minutes that ended 2+ minutes ago → `INSERT … ON CONFLICT DO UPDATE SET accepted = EXCLUDED.accepted` → COMMIT → `DEL`.

## 📁 Important Files

| File | What |
| --- | --- |
| `app/domain/events.py` | the rules for one event; clock skew |
| `app/services/ingest_service.py` | a batch from JSON to rows; the two dedupe checks; the partition retry |
| `app/services/partitions.py` | daily partitions: names, window, CREATE + ATTACH, the advisory lock |
| `app/core/request_body.py` | size limit + gzip as a route class |
| `app/core/token_bucket.py` | the Lua token bucket, fail open |
| `app/services/ingest_stats.py` | Redis counters → `ingest_stats` |
| `app/models/event.py` | `events` and `event_contexts`, and why no foreign keys |
| `app/schemas/batch.py` | the envelope and the answer |
| `app/jobs/worker.py`, `maintenance_jobs.py` | the arq worker and its cron jobs |
| `docs/SDK_CONTRACT.md` | the contract, for the SDK side |
| `tests/fixtures/contract/` | the exact batches both SDKs will send |
| `scripts/measure_ingest.py` | the measurement |

## 🧩 Important Classes

- **`ValidEvent` / `Rejection`:** the two outcomes of `validate_event`.
- **`BatchRequest`, `BatchContext`, `BatchResponse`, `EventResult`, `EventStatus`:** the wire format.
- **`IngestService`:** `ingest()`, `_store()`, `_already_stored()`, `_context_id()`.
- **`Event`, `EventContext`, `IngestStats`:** the three new tables.
- **`LimitedBodyRoute`:** the route class that reads the body first.
- **`BucketDecision`:** allowed, or how long to wait.
- **`PayloadTooLargeError`, `TooManyEventsError`, `UnsupportedEncodingError`, `InvalidGzipError`:** the new error codes.

## 🎤 Interview Notes

- **"How do you guarantee an analytics event isn't counted twice?"**
  - The SDK makes the id when the event is tracked and keeps it on every retry.
  - The server makes it unique: `INSERT … ON CONFLICT DO NOTHING RETURNING id`. Rows not returned were duplicates.
  - With day partitions, the unique key includes the day, so also check the neighbouring days.
- **"One event in a batch of 100 is invalid. What do you return?"**
  - 200 with a result per event. The 99 are stored; the bad one is `REJECTED` with a code, and the client drops it (it will never become valid).
  - Whole-request errors (auth, size, rate limit, server down) are HTTP errors, and the client retries those.
- **"The phone's clock is wrong. Now what?"**
  - Send `sentAt` with the batch: `corrected = timestamp + (received − sentAt)`. The clock's error cancels out.
  - Judge "too old / in the future" on the corrected time, and keep the raw one for debugging.
- **"Why partition an events table by day?"**
  - Queries on a date range read only those days (pruning); deleting old data is `DROP TABLE` (instant, no vacuum); indexes stay small.
  - The costs: unique keys must include the partition key, and partitions must exist before the rows arrive.
- **"How do you rate-limit an ingestion API?"**
  - A token bucket per key, in Redis, cost = events. A Lua script makes "read, refill, take, write" one atomic step.
  - Fail open: if the limiter is down, don't refuse everyone.
- **"Counting events per minute per customer: what's wrong with UPDATE … SET n = n + 1?"**
  - Every request of that customer locks the same row: they queue up. Count in Redis (`HINCRBY`) and copy totals periodically, with overwrite so a re-run is harmless.
- **"What's a zip bomb, and how do you stop it?"**
  - A small compressed body that expands to gigabytes. Decompress with an output limit (`zlib.decompressobj().decompress(data, max_length)`), not "decompress, then check".

## ✅ Learning Checklist

- [ ] I can explain why `events` is `list[Any]` in the schema and not `list[EventIn]`.
- [ ] I can compute a corrected timestamp from `timestamp`, `sentAt` and the server's time, and say which rule it's judged by.
- [ ] I can explain why the partition day is the corrected day, and what the neighbour-day lookup protects against.
- [ ] I can walk through two copies of a batch racing, and say which line makes the second one `DUPLICATE`.
- [ ] I can say why partitions are made with CREATE + ATTACH, and what happens when one is missing.
- [ ] I can explain how `read_limited_body` stops a zip bomb, and why it runs before FastAPI's own handler.
- [ ] I can work out the `Retry-After` of the token bucket for a given state.
- [ ] I can explain why the ingest counters live in Redis first, and why copying a minute twice is harmless.
- [ ] I can read the measurement table and explain why 100 events per request is 10× faster than 1.

## 🔮 Future Improvements

- **More processes, `COPY`, a Redis Stream buffer:** Phase 8 compares them; today one process is CPU-bound at ~8,500 events/s.
- **Validation in a faster place:** the per-event Python checks are the hot loop; `orjson` and a compiled validator would help.
- **A per-process cache of context ids:** most batches repeat a context, so even the one SELECT could be skipped.
- **A limit for requests without a valid key:** today an unauthenticated client can still make us read (and gunzip) up to 512 KB per request; nginx limits connection rates in Phase 8.
- **Dropping old partitions:** retention per project, Phase 6.
- **Typed properties in the SDKs:** the server already accepts numbers and booleans; the SDKs still send text.
- **Server-side sampling and blocked events:** Phase 7's remote config.
