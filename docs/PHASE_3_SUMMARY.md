# Phase 3 Summary: Identity and Sessions

## 🎯 Phase Goal

Turn a stream of events into **people** and **visits**:
- an install's anonymous events and the same person's logged-in events (on every device) belong to ONE person, so Phase 5's funnels can start before sign-up;
- two different users are **never** merged, even on a shared tablet;
- every event belongs to a **session**: the SDK's `sessionId` when it sends one, otherwise cut at 30-minute gaps (gaps and islands with window functions);
- built by the worker **incrementally** from a watermark: safe to crash, safe to run twice, never skipping an event;
- readable through the dashboard API: people, a person's timeline, their sessions.

## 🧱 What Was Implemented

**The identity rules (`app/domain/identity.py`, pure Python):**
- `IdentityGraph.observe(anonymous_id, user_id, ts)` for each event, in arrival order. It returns the event's person and collects the changes: new people (temporary negative ids), user ids given to anonymous people, new installs, merges.
- The rules:
  - a new install becomes an anonymous person;
  - logging in on it gives that person the user id (no new person);
  - a known user's new install joins their person;
  - an existing anonymous person who logs in as a known user is **merged** into that user's person;
  - an install that already belongs to ANOTHER user is a **shared device**: never merged; the event goes to its own user.
- The person of an event: **the person of its `userId` if it has one, otherwise the person its `anonymousId` belongs to.** The user id always wins.
- Merges are always one step: only people without a user id are ever dropped, and the kept person always has one. If the user's person is new in this chunk and the anonymous one is stored, the stored one gets the user id instead, so no stored id changes.

**The session reference (`app/domain/sessions.py`):** `sessionize(timestamps)`, the plain Python version of the 30-minute-gap rule. A gap of exactly 30 minutes stays in the same session. `SESSION_GAP` is the same constant `GET /v1/config` sends the SDKs.

**Tables (migration `228a26b8cb90`):**

| Table | What |
| --- | --- |
| `people` | `id` (BIGINT), `project_id`, `user_id` (unique per project, partial), `first_seen_at`, `last_seen_at`, `merged_into_id` |
| `identities` | `(project_id, anonymous_id)` → `person_id`, plus the install's first and last seen times |
| `sessions` (`AppSession`) | `source` SDK / INFERRED, `sdk_session_id`, `anonymous_id`, `user_id` (the last one seen), `started_at`, `ended_at`, `event_count` |
| `worker_watermarks` | `name` → `position` (a `received_at`) |

- `sessions` has a unique index on `(project_id, sdk_session_id, anonymous_id)` with `NULLS NOT DISTINCT` and `WHERE sdk_session_id IS NOT NULL`, used by the upsert.
- `events` gets two indexes: `(project_id, anonymous_id, ts)` and `(project_id, user_id, ts) WHERE user_id IS NOT NULL`. New partitions get them automatically when they are ATTACHed (a test checks).

**The job (`app/services/derive_service.py`, cron `derive_people_and_sessions` every minute at :40).** One chunk = one transaction:
1. `pg_try_advisory_xact_lock(7302)`: a second worker skips instead of waiting.
2. `SET LOCAL plan_cache_mode = force_custom_plan` (the measured trap below).
3. Read up to 5,000 events received after the watermark, within a 10-minute window, and never closer than `now − 2 min`.
   - A full chunk drops the rows of its last `received_at`, since a batch could be cut in half. If every row shares one `received_at`, it reads all of them.
   - An empty window jumps straight to the next event.
4. People, per project:
   - load only the people and installs these events mention;
   - `IdentityGraph` decides;
   - then ONE insert of new people (`RETURNING … sort_by_parameter_order`), ONE update for logins, the merges (move installs, widen seen times, set the pointer), ONE upsert of installs, ONE update of seen times.
5. Sessions:
   - SDK sessions are **upserted**: earliest start, latest end, `event_count + n`, and the newer events' user id wins.
   - Inferred sessions are **deleted and re-computed** around the new events. Delete the install's sessions within 30 minutes of them, widen the range to cover what was deleted, then `INSERT … SELECT` with `lag()` and a running `sum()` over the raw events.
6. Move the watermark, then COMMIT.

**The ingest time limit (`app/services/ingest_service.py`):**
- Every ingest transaction starts with `SET LOCAL transaction_timeout = '20s'` (PostgreSQL 17+).
- The settings refuse a `DERIVE_LAG_SECONDS` below 2 × that + 30, so the watermark can't pass a batch that hasn't committed yet.

**The dashboard API (`app/api/routes/people.py`, `app/services/people_service.py`, any member):**

| Endpoint | What |
| --- | --- |
| `GET /projects/{id}/people` | most recently seen first, keyset pages; `?userId=` / `?anonymousId=` find one; `processedUntil` |
| `GET /projects/{id}/people/{personId}` | user id, installs, `mergedIds`; a merged-away id answers with the person it went into |
| `GET /projects/{id}/people/{personId}/events` | the timeline from RAW events, newest first, with each event's context |
| `GET /projects/{id}/people/{personId}/sessions` | newest first, with `durationSeconds` and `source` |

Opaque cursors live in `app/core/cursors.py`; a bad cursor is a 422.

**Measurement scripts:**
- `scripts/measure_derive.py` runs a hard mix (10,000 installs, logins, merges, half without session ids) on the TEST database.
- `scripts/measure_ingest.py` now gives each fake install its own session id.

**Tests: 262** (74 new):
- `test_identity_rules.py` (23): every identity rule, plus the session reference;
- `test_derive.py` (36): people, merges, shared devices, SDK and inferred sessions, late events, the watermark (lag, cut batches, jumps, backlogs), a crash halfway, a second worker, the time limits, and 12 random event streams compared with `sessionize()`;
- `test_people_api.py` (15): lists, lookups, merged ids, the timeline (shared device, pages with ties, fresh events), sessions, access.

## 🧠 Backend Concepts Demonstrated

1. **Identity resolution.** Anonymous id → user id, merges, and the one rule that never bends (never merge two users).
2. **Derived data built by a worker.** Ingestion stays fast; the derived tables can be rebuilt from the raw log.
3. **A watermark, and the commit-order trap.** `received_at` is set at arrival, but rows become visible at commit. The fix is a lag plus a transaction time limit enforced by PostgreSQL.
4. **Exactly-once processing in a batch job.** The watermark is committed with the rows; a try-lock stops a second worker.
5. **Gaps and islands** with `lag()` and a running `sum()`.
6. **Incremental maintenance:** upsert what can be added (SDK sessions); delete and re-compute what can't (inferred sessions, where one late event can join two).
7. **A reference implementation as the test oracle.** The SQL must agree with obvious Python on random streams in random arrival orders.
8. **Prepared statements and generic plans.** Measured, explained and fixed (below).
9. **Keyset pagination** with a tie-breaker, across partitions (`event_date` in the cursor condition for pruning).
10. **The cost of an index.** Measured on the ingest path.

## 🔄 Data Flow

**Sara, from first launch to her tablet:**
1. 10:00, install A, anonymous. Person 9 is created (no user); A → 9.
2. 10:05, `signed_up` with A + `sara`. Person 9 gets user id `sara` (no new person; her anonymous history is now hers).
3. 10:20, the tablet (install B) with `sara`. B → 9.
4. 10:30, Omar logs in on install A (no `reset()` on logout). A belongs to Sara, so Omar gets person 10 and A stays Sara's. Omar's event carries his user id, so it's his.

**A late event joins two sessions:**
1. Install A's events at 10:00 and 10:10, then 10:50 and 11:00: two inferred sessions (a 40-minute gap).
2. An event at 10:30 arrives late (the phone was offline).
3. The job deletes A's sessions within 30 minutes of 10:30 (both), widens the range to 10:00–11:00, and re-computes it from the raw events: one session of 5 events.

**One run of the job:** lock → plan mode → read (lag, window, limit) → people → sessions → watermark → COMMIT, repeated until caught up (at most 20 chunks with events per run).

## 📁 Important Files

| File | What |
| --- | --- |
| `app/domain/identity.py` | the identity rules: decide in memory, temporary ids, merges |
| `app/domain/sessions.py` | the gap rule, as the reference |
| `app/services/derive_service.py` | the job: watermark, chunks, writes, gaps and islands, the plan trap |
| `app/services/people_service.py` | the reads: the "person of an event" WHERE clause, pages |
| `app/api/routes/people.py` | the four endpoints |
| `app/models/person.py`, `app_session.py`, `watermark.py` | the new tables |
| `app/core/cursors.py` | opaque keyset cursors |
| `app/jobs/maintenance_jobs.py`, `worker.py` | the new cron job and its log line |
| `scripts/measure_derive.py` | the job's throughput on a hard mix (test database) |

## 🧩 Important Classes

- **`IdentityGraph`, `IdentityChanges`, `PersonDraft`:** the rules and what they decide.
- **`SessionSpan`, `sessionize()`:** the reference.
- **`ChunkDeriver`:** one chunk, one transaction (`run`, `_read_chunk`, `_people`, `_sdk_sessions`, `_inferred_sessions`).
- **`DeriveReport`:** what a run did (events, chunks, people, merges, sessions, busy, caught up).
- **`Person`, `Identity`, `AppSession`, `Watermark`, `SessionSource`:** the tables.
- **`PeopleService`:** list, get, timeline, sessions.

## 🎤 Interview Notes

- **"A user browses anonymously, then signs up. How do you connect the two?"**
  - Every event carries the install's anonymous id; after login it also carries the user id. An event with both links them: the install's (anonymous) person gets the user id.
  - If the user already has a person (another device), the anonymous person is merged into it, and a pointer stays for old links.
- **"Two people share an iPad. What happens?"**
  - Never merge two known users. The install stays with its first user; the second user's events carry their own user id, which wins.
  - Only the second user's anonymous events on that iPad go to the first user. The SDK avoids even that by resetting its anonymous id on logout.
- **"How do you process new rows incrementally without missing any?"**
  - A watermark on arrival time, committed with the results.
  - The trap: rows become visible at COMMIT, not at arrival. So read only up to `now − lag`, and make sure no writer can take longer than the lag (`transaction_timeout`).
- **"How do you compute sessions in SQL?"**
  - Gaps and islands. `lag(ts)` marks rows more than 30 minutes after the previous one; a running `sum()` of the marks numbers the islands; `GROUP BY` island.
- **"A late event arrives. What has to change?"**
  - Only what it touches: the sessions within the gap of it, deleted and re-computed from the raw events. A count can be incremented; an island can't.
- **"A query is fast in psql but slow in the app. Why?"**
  - Prepared statements: after 5 runs PostgreSQL may cache a generic plan made without the real values (here, while the table was still small and never analyzed).
  - Measured: 2 ms → 650 ms per DELETE, growing with the table. Fix: `plan_cache_mode = force_custom_plan` for batch statements whose best plan depends on the values.
- **"Why build people in a worker and not in the ingest request?"**
  - Ingestion must be fast and must not fail because of derived data. Merges touch several rows, and two batches of one person would fight over them. The price is freshness; say it in the API (`processedUntil`).

## 📏 Measurements

**Ingest, before and after the two new event indexes** (one process, 8 clients, gzip, rate limit off; events/s):

| Events per request | Before | After (two runs) |
| --- | --- | --- |
| 1 | 783 | 718 / 739 |
| 20 | 6,330 | 6,082 / 6,201 |
| 100 | 9,231 | 8,873 / 8,789 |

About 5–8 % slower at one event per request (two more index entries per event, plus the `SET LOCAL` round trip), about 2–5 % at 20 and 100.

**The job** (`scripts/measure_derive.py`, events/s):

| Data | Events/s |
| --- | --- |
| dev Benchmark project: 50 installs, all SDK sessions | ~117,000 (the easy case) |
| 100,000 events, 10,000 installs, before the plan fix | 8,466 |
| the same, after `force_custom_plan` | ~20,600 |
| the same, after batching the login updates too | 21,250 |
| 300,000 events, 30,000 installs | 14,617 |

One worker keeps up with more than one API process's ingest rate (~8,800 events/s), even on the hard mix.

**The generic-plan trap, chunk by chunk:**
- The DELETE of inferred sessions took 1–2 ms for chunks 1–5, then 193 ms at chunk 6 (the 6th run of the prepared statement), growing to 650 ms by chunk 19.
- The same DELETE run as a fresh statement, even with a forced generic plan, took 3 ms.
- After the fix: 3–5 ms in every chunk. The final graph was identical: 9,860 people, 5,017 SDK sessions, 13,935 inferred.

**Checking the tests can fail:**
- Without the 30-minute widening in the DELETE: 13 tests fail, including 11 of the 12 random streams.
- With chunks allowed to cut a batch: 3 fail.

## ✅ Learning Checklist

- [ ] I can apply the identity rules to a sequence of events by hand, including a merge and a shared device.
- [ ] I can say why a user id wins over an install, and why two users are never merged.
- [ ] I can explain why a watermark on `received_at` can skip rows, and the two settings that prevent it.
- [ ] I can say what happens when the worker crashes after writing people but before sessions.
- [ ] I can write the gaps-and-islands query from memory, and say why a late event needs delete-and-recompute.
- [ ] I can explain why SDK sessions can use `event_count + n` safely.
- [ ] I can explain the generic-plan trap and how the measurement found it.
- [ ] I can say why the timeline is fresher than the people list.

## 🔮 Future Improvements

- **Person ids on events for Phase 4–5 queries.** Resolving through `identities` at query time is simple and always right. At scale, products copy the person id onto events and keep an "overrides" table for later merges (PostHog's approach). Phase 4 decides when it builds rollups.
- **Rollups after merges.** Phase 4's daily-people rollups will need to follow `merged_into_id` (or be rebuilt for the days a merge touches).
- **Per-project session timeout.** Phase 7 makes `sessionTimeoutSeconds` editable; inferred sessions would then use the project's value.
- **`ANALYZE` derived tables after big backfills**, and watch autovacuum on `sessions` (delete-and-recompute leaves dead rows).
- **A `$identify` event from `setUserId()` (SDK 7A)**, so the link exists even if no other event follows the login. And `reset()` on logout (7B), so a shared device can't mix people.
- **More than one worker in parallel**, per project (a lock per project instead of one global lock) if one worker ever falls behind.
- **Deleting a person (GDPR)**: Phase 6 removes their events from every partition, their installs, sessions and rollups.
