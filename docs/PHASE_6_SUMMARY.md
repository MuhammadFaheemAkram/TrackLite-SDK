# Phase 6 Summary: Data Lifecycle and Governance

## 🎯 Phase Goal

Make TrackLite safe to run for years, with other people's data in it:
- **What may come in?** A tracking plan per project: which events, with which property types. Mistakes are counted, or refused.
- **What must never be stored?** PII rules: emails and phone numbers hashed, passwords and tokens dropped, before anything is written.
- **How long is raw data kept?** Retention per project. Old days are archived to files, then deleted, with the cheapest delete PostgreSQL has (DROP a partition) wherever possible. The charts keep their history.
- **"Show me / forget me."** Data requests (GDPR articles 15 and 17): export everything about one person, or delete it everywhere, archives included.

And measure it on 10 million events.

## 🧱 What Was Implemented

**The tracking plan: `GET` / `PUT /projects/{id}/tracking-plan` (member / OWNER):**

```json
{"mode": "BLOCK",
 "events": [{"name": "app_opened"},
            {"name": "purchase", "description": "A completed purchase",
             "properties": {"plan": {"type": "string", "required": true}, "amount": {"type": "number"}}}]}
```

- Replaced WHOLE by a PUT, in one transaction under the project's lock (two owners saving at once take turns).
- Types `string`, `number`, `boolean`. The SDKs send `Map<String, String>`, so a number may arrive as `"12.5"` and a boolean as `"true"` / `"false"`. `null` counts as "not sent".
- **Modes** (`app/domain/tracking_plan.py`, pure Python):

  | Violation | FLAG | BLOCK |
  | --- | --- | --- |
  | `UNPLANNED_EVENT` | stored, counted | REJECTED `PLAN_VIOLATION`, counted |
  | `WRONG_TYPE` | stored, counted | REJECTED, counted |
  | `MISSING_PROPERTY` | stored, counted | REJECTED, counted |
  | `UNPLANNED_PROPERTY` | stored, counted | the PROPERTY removed, the event stored, counted |

  OFF checks nothing. The rejection message names the reason that blocked it (a wrong type, not the unplanned property next to it).
- **Counting** (`app/services/plan_violations.py`): per (UTC day, event, kind, property), only for events that were STORED or BLOCKED (a duplicate never counts twice). `HINCRBY tl:plan:<project>:<day>` in Redis at ingest (a `b:` field for the blocked part), copied to `schema_violations` every minute by the worker as running totals (overwrite: safe to run twice). A day's key is deleted 10 minutes after the day ends. Redis down: the batch is stored, the count is lost (logged).
- **`GET /projects/{id}/tracking-plan/violations?from=&to=`**: summed over the days (≤ 92), most frequent first, with `blocked`.

**PII rules: `GET` / `PUT /projects/{id}/pii-rules` (member / OWNER):**

```json
{"rules": [{"pattern": "*email*", "action": "HASH"}, {"pattern": "*phone*", "action": "HASH"},
           {"pattern": "*password*", "action": "DROP"}, {"pattern": "*token*", "action": "DROP"}, {"pattern": "*secret*", "action": "DROP"}]}
```

- Every new project starts with these five; at most 50 rules. Patterns are matched against the LOWER-CASED key, `*` = any characters; the first matching rule wins (`app/domain/pii.py`).
- **HASH**: the value becomes `h:` + the first 32 hex characters of HMAC-SHA256 with the project's own `pii_salt` (32 random bytes; every existing project got its own in the migration). Text is stripped and lower-cased first, so `"Sara@Example.com "` and `"sara@example.com"` give the same hash. **DROP**: the key is removed.
- Applied to every event in `POST /v1/batch` **before** the plan check, the INSERT and the live view's PUBLISH. Events already stored are not changed.
- **The policy cache** (`app/core/ingest_policy.py`): each API process keeps a project's plan and rules for 30 s (`INGEST_POLICY_CACHE_SECONDS`); a PUT through a process forgets its copy at once.

**Retention and archives** (`app/services/archive_service.py`, the worker, every hour at :20):
- `projects.retention_days`: 35–400, default 90 (`PATCH /projects/{id}`, `DEFAULT_RETENTION_DAYS`). At least 35: ingest accepts events 31 days old, so a deleted day can never get a new event.
- One run, under `pg_try_advisory_lock(7304)` held by one autocommit connection:
  1. **archive** every CLOSED day (older than today − 32) not archived yet: per project, the day's events streamed 5,000 at a time into `ARCHIVE_DIR/<project>/2026/09/20260920.ndjson.gz` (written to `.tmp`, fsynced, renamed; `mtime=0` so the same day gives the same bytes), and an `event_archives` row (`events`, `bytes`, `sha256`). A watermark ("archives") remembers how far it got;
  2. **mark** `projects.events_kept_from = today − retention_days` (forward only), before anything is deleted, under the rollups' lock;
  3. **drop** each partition older than EVERY project's `events_kept_from`: rows per project counted against the archives, then `DETACH PARTITION … CONCURRENTLY` and `DROP TABLE` (`FINALIZE` for one left "detach pending");
  4. **delete** each archived day older than ONE project's `events_kept_from`: `DELETE FROM events_<day> WHERE project_id = P`, which must remove exactly `archive.events` rows or it rolls back.
- A count that doesn't match stops the job (`ArchiveMismatchError`): nothing unarchived is ever deleted.
- **The rollups are kept.** A time-zone change now recounts only the days from `events_kept_from + 1`; older rollup rows stay, cut at the old zone's midnight.
- `GET /projects/{id}/archives` (member): `retentionDays`, `eventsKeptFrom`, each archive with `deletedAt` (when its raw rows left PostgreSQL) and `rewrittenAt`. `GET /projects/{id}/archives/{day}` (OWNER): the file, with `X-Archive-SHA256`.

**Data requests** (`app/services/data_request_service.py`):
- `POST /projects/{id}/data-requests` (OWNER) `{"kind": "EXPORT" | "DELETE", "userId" | "anonymousId"}` → **202**, PENDING. At most 20 waiting per project (**409 TOO_MANY_OPEN_REQUESTS**). `subjectHash` = HMAC-SHA256 of the subject with the project's salt.
- `GET …/data-requests` (newest 100), `GET …/{rid}`, `GET …/{rid}/file` (an EXPORT's file for 7 days; **409 NOT_READY**, **410 GONE**).
- **The person**: the userId's person, or the person the install belongs to; plus everyone merged into them (a recursive CTE down `merged_into_id`), and all their installs. Their events: `user_id = U OR (user_id IS NULL AND anonymous_id IN installs)`. Another user's events on one of their installs stay. Not derived yet: only the id given.
- **The worker** (every minute at :25): expired export files deleted; then up to 10 requests, each claimed with `FOR UPDATE SKIP LOCKED` → RUNNING, attempts + 1.
  - **EXPORT**: one `.ndjson.gz` in `EXPORT_DIR`: a `request` line, then `person`, `install`, `session`, and `event` lines (from PostgreSQL, then from the archives of days already deleted, marked `"archived": true`).
  - **DELETE**: ONE transaction holding the people (7302) and rollups (7303) locks and TRYING the archive lock (7304; retention running → back to PENDING, this attempt not counted). Deletes events, sessions, the person's `rollup_daily_people` / `rollup_daily_event_people` rows and the people (identities and merged people cascade). Rewrites the archives of the days they were active (±1 day for the time zone), with a byte pre-filter, updating `events`, `bytes`, `sha256`, `rewrittenAt`. Then DONE, with `userId` / `anonymousId` cleared.
  - An error → PENDING for the next run (never the same run), FAILED after 3 attempts. RUNNING for 15 minutes (`DATA_REQUEST_STALE_MINUTES`) = a dead worker → taken again.
- What stays after a DELETE: `rollup_hourly` counts and the HyperLogLog sketches (no person in them).

**The SDK contract** ([SDK_CONTRACT.md](SDK_CONTRACT.md)): the new rejection code `PLAN_VIOLATION` (final, like every REJECTED), properties that may be hashed or removed, numbers and booleans as text.

**New settings:** `DEFAULT_RETENTION_DAYS`, `ARCHIVE_DIR`, `EXPORT_DIR` (both under `var/`, gitignored), `EXPORT_KEEP_DAYS`, `INGEST_POLICY_CACHE_SECONDS`, `DATA_REQUEST_STALE_MINUTES`. **Migration** `ab91a61fb630`: `tracking_plan_events`, `schema_violations`, `event_archives`, `data_requests`, and on `projects` `retention_days`, `tracking_plan_mode`, `pii_rules`, `pii_salt`, `events_kept_from`.

## 🧠 Backend Concepts Demonstrated

- **Privacy at the point of entry**: scrub before the first write, so no copy exists in tables, WAL, backups, Redis or dashboards.
- **Keyed hashing (HMAC)** vs plain hashing for guessable values; normalizing before hashing.
- **Schema enforcement on schemaless data**: a tracking plan with a migration path (OFF → FLAG → BLOCK).
- **Hot-row-free counting**: Redis counters, overwritten totals, a settle time before a key is deleted.
- **Data lifecycle**: hot rows in PostgreSQL, cold files in an archive, aggregates kept forever.
- **Partition maintenance**: DETACH CONCURRENTLY + DROP against row-by-row DELETE; why one is instant.
- **Crash-safe file writing**: temp name, fsync, atomic rename; deterministic gzip.
- **Session-level advisory locks** for a job that spans transactions and DDL; try-locks to avoid waiting on long jobs.
- **Verify before destroy**: counts against the archive before every DELETE and DROP.
- **A job queue in a table**: `FOR UPDATE SKIP LOCKED`, attempts, stale-claim recovery, retry at the next run.
- **Right to erasure on a derived data model**: following the identity graph, deciding what's personal data (per-person rows) and what isn't (hourly counts, HLL).

## 🔄 Data Flow

```text
POST /v1/batch
  validate each event (Phase 2)
  PII rules  ->  "email": "h:3f9c…", "password" gone           app/domain/pii.py
  plan check ->  FLAG: violations noted / BLOCK: REJECTED PLAN_VIOLATION or unplanned keys removed
  INSERT … ON CONFLICT DO NOTHING RETURNING id  -> COMMIT
  counters, HLL, PUBLISH (scrubbed events only)
  HINCRBY tl:plan:<project>:<day>  (stored + blocked, never duplicates)
          │
worker :15 every minute ──► schema_violations (running totals)

worker :20 every hour (archive_service)
  closed days ──► var/archives/<project>/YYYY/MM/YYYYMMDD.ndjson.gz + event_archives
  events_kept_from ──► DROP partitions no project needs / DELETE one project's old days

POST /data-requests ──► PENDING
worker :25 every minute (data_request_service)
  SKIP LOCKED ──► RUNNING ──► EXPORT: var/exports/<id>.ndjson.gz (7 days)
                             DELETE: one transaction (7302, 7303, try 7304), archives rewritten
                  ──► DONE (subject cleared for DELETE) / PENDING again / FAILED after 3
```

## 📁 Important Files

| File | What it holds |
| --- | --- |
| `app/domain/tracking_plan.py` | the plan rules: types, modes, `TrackingPlan.check` |
| `app/domain/pii.py` | the PII rules: matching keys, HMAC values, `PiiScrubber` |
| `app/core/ingest_policy.py` | a project's plan + rules, loaded and cached 30 s per process |
| `app/services/ingest_service.py` | `apply_policy` (PII, then the plan), `PLAN_VIOLATION`, counting |
| `app/services/plan_violations.py` | violation counters: Redis at ingest, PostgreSQL every minute |
| `app/services/governance_service.py` | the plan, violations, PII rules, retention status, archive files |
| `app/services/archive_service.py` | the hourly job: archive, mark, drop, delete; the NDJSON writer |
| `app/services/data_request_service.py` | data requests: the API side and the worker side |
| `app/services/rollup_service.py` | `_rebuild`: recount only the days still raw |
| `app/api/routes/governance.py`, `data_requests.py` | the new endpoints |
| `app/models/governance.py` | the four new tables |
| `scripts/measure_retention.py` | the measurements below |
| `tests/test_governance.py`, `test_archives.py`, `test_data_requests.py` | the tests |

## 🧩 Important Classes

- **`TrackingPlan`, `PlannedEvent`, `PlannedProperty`, `Violation`, `PlanCheck`**; **`PiiScrubber`, `PiiRule`, `PiiAction`**; **`IngestPolicy`**.
- **`GovernanceService`**: `get_plan` / `put_plan`, `violations`, `get_pii_rules` / `put_pii_rules`, `retention`, `archive_file`.
- **`NdjsonGzWriter`**: `.tmp`, hashing while writing, `finish` (fsync + rename) / `abandon`; **`RetentionReport`**; **`ArchiveMismatchError`**.
- **`DataRequestService`**: `create`, `list`, `get`, `export_file`; **`Subject`**: `events_where`, `owns_line`, `needles`; **`RunReport`**.
- **`TooManyOpenRequestsError`** (409), **`ExportNotReadyError`** (409 `NOT_READY`).

## 🎤 Interview Notes

- *"How do you keep PII out of an analytics pipeline?"* Rules applied at ingestion, before the first write: drop what must never be kept, HMAC what must stay countable. Per-tenant keys, normalized values. Then nothing downstream (WAL, backups, caches, replicas) has to be cleaned.
- *"Why not SHA-256 the email?"* Emails are guessable; a dictionary reverses an unkeyed hash. HMAC with a secret per tenant doesn't reverse without the secret, and still gives equal hashes for equal values.
- *"How do you stop bad analytics data?"* A tracking plan, rolled out in steps: count violations (FLAG), fix the apps, then refuse (BLOCK). Remove unknown properties instead of refusing the event.
- *"How would you delete old data from a 10-billion-row table?"* Partition by time and DROP whole partitions (detached concurrently, so inserts don't wait). Row-by-row DELETE only where tenants share a partition and need different retention. Archive first, verify the counts, then delete.
- *"How do you implement GDPR erasure?"* Resolve the identifier to the whole person (all devices, merged histories), delete every row that names them in one transaction, including cold storage, and decide explicitly which aggregates stay (those without a person). Keep a keyed hash of the subject as the record, not the identifier.
- *"How do workers share a job table?"* `SELECT … FOR UPDATE SKIP LOCKED LIMIT 1`, a status and `started_at`, attempts with a limit, and stale-claim recovery.

## 📏 Measurements

`scripts/measure_retention.py`, on the TEST database: 10,000,000 events with the shape of Phase 4's data (50,000 installs, a few very active, 40 % logged in, 20 event names), on the 30 closed days that end 33 days ago. One laptop (Apple silicon), PostgreSQL 18 with default settings.

**1. The ingest policy, per event** (`apply_policy`, a 5-property `purchase`, a 20-event plan):

| Policy | Per event | Per 100-event batch |
| --- | --- | --- |
| no PII rules, plan OFF | 0.28 µs | 0.03 ms |
| default PII rules (one value hashed), plan OFF | 3.7 µs | 0.37 ms |
| default rules, plan FLAG | 4.8 µs | 0.48 ms |
| default rules, plan BLOCK | 4.9 µs | 0.49 ms |

Phase 2 measured ~12 ms of server time per 100-event batch, so the policy adds about 4 %, almost all of it the HMAC of the email. Loading the policy costs one query per project per 30 s per process.

**2. Archiving every closed day** (the job's first run): 30 files, 9,999,990 events in **144 s (69,000 events/s)**. In PostgreSQL the 30 days take 3,829 MB (table + indexes, 402 bytes per event); the archives take **485 MB (51 bytes per event), 7.9× smaller**. A run with nothing to do: 16 ms.

**3. One full day of one project (332,000 rows): DELETE against DETACH + DROP**

| | Time | WAL written | Disk after |
| --- | --- | --- | --- |
| `DELETE … WHERE project_id = P` | 575 ms | 56.3 MB | 127.7 MB (unchanged; `VACUUM` 0.3 s → 78.5 MB, the indexes stay) |
| count check + `DETACH … CONCURRENTLY` + `DROP` | 13 ms + 17 ms | 0.3 MB | 0 |

The DROP's cost doesn't grow with the day's size; the DELETE's does, and it leaves dead rows for VACUUM. The job doing the rest: 10 days of one project DELETEd (3.3M events) in 6.4 s (0.6 s a day); then 26 partitions DROPPED in 3.6 s (140 ms each, the count check included).

**4. Data requests** (the events in PostgreSQL AND in the archives):

| Request | Time | Events (PostgreSQL / archives) | Notes |
| --- | --- | --- | --- |
| EXPORT, a light person | 0.1 s | 170 / – | the archived days are still raw: read from PostgreSQL |
| DELETE, the same person | **41.9 s** | 170 / 170 | WAL 6.8 MB |
| EXPORT, the most active person | 0.7 s | 44,444 / – | a 2.1 MB file |
| DELETE, the same person | **44.0 s** | 44,444 / 44,444 | WAL 312 MB |

The rows go in under a second. **The archive files are the cost**: one file per project and day, so even a light person (170 events) appears on most of the 30 days, and each of those ~333,000-line files is read and written again (gzip both ways). The byte pre-filter took the first version's 2.5 s → 1.1 s at 300k events (no JSON parsing of other people's lines, and a file without them isn't rewritten), but recompressing is the floor. 42 s in a background job is acceptable for a request the law gives a month to answer, and 10 requests fit in one run's 15 minutes. Smaller archive files (per hour, or a person → file index) are the fix if it ever isn't (Future Improvements).

The 312 MB of WAL for 44,444 deleted rows is **full-page writes**: the first change to a page after a checkpoint logs the whole 8 KB page, and her rows are spread over ~40,000 pages.

**The tests can fail** (each break made on purpose from a backup, then restored; 43 mutants, all caught in the end):

| Broken on purpose | Caught by |
| --- | --- |
| The closed-day margin removed | 2 tests |
| No count check before a DROP / before a DELETE | the mismatch tests (both paths) |
| Partitions dropped when only one project is past retention | the drop / delete test |
| `events_kept_from` allowed to move back | the longer-retention test |
| A rebuild deletes every rollup row | the time-zone test |
| Another user's events on her install deleted | the delete test |
| Merged people not followed; archives looked up by the local day only | 2 tests |
| A plain SHA-256 subject hash; identifiers kept after a DELETE | the delete test |
| No archive lock; a retry in the same run; stale requests never retaken | 3 tests |
| Exports never expire / served after expiry; no open-request limit | 3 tests |
| The person's rollup rows kept; archived events not exported | 2 tests |
| The plan checks unscrubbed properties; duplicates or blocked events (not) counted | 3 tests |
| The hash not normalized / not keyed; keys not lower-cased; a pattern of only `*` | 4 tests |
| BLOCK keeps unplanned properties; `null` not missing; `true` a number; a wrong type doesn't block | 4 tests |
| The flush adds instead of overwriting; Redis errors raise | 2 tests |

Ten mutants **survived the first round**, and each one meant a missing test, not dead code:
- *The archive watermark not moved past days without a partition*: only visible on a database with no old partitions; a test now runs the job on one.
- *A line owned by install only*: the story had no old-day event of ANOTHER user on Sara's phone. It does now (and that event must stay).
- *No `SKIP LOCKED`*: the result is still right, a worker just WAITS. The test now holds a request locked and requires the run to finish in 5 seconds.
- *The rejection message from any violation*: a batch now has an unplanned property BEFORE the wrong type.
- *`forget_policy` doing nothing*: no test had a cached policy when the PUT came. One now sends a batch first.
- *Today's Redis key deleted at the flush*: no test flushed, sent more, and flushed again on the same day.
- *Four pre-filter mutants* (no userId needle, no install needle, a needle without the field name, rewriting untouched files): a person never derived, by userId and by anonymousId, with an archive day they're not in; and a unit test on which lines are candidates.

**Found while measuring**: the shared `GENERATE_DAY` statement (from Phase 4's script) wrote `event_date` one day early for 19 of every 24 rows. PostgreSQL typed `:day` as `timestamptz` (from the subquery), and asyncpg sent a Python `date` as local midnight (19:00 UTC the day before, in UTC+5). Phase 4's and Phase 5's published numbers were measured on that data and weren't re-run; the counts are the same rows, but some queries may have read one partition more or less than real data would need. Its script now passes a UTC datetime too.

**On the dev server** (the demo project, the real worker): with a FLAG plan, a batch with `"userEmail": "Dev.Check@Example.com "` and `"password"` was stored as `{"userEmail": "h:b6d7…"}`. Within a minute the violations showed the unplanned property and the unplanned event. An EXPORT for the test user was DONE within a minute; its file's sha256 matched, with a `request` line and 2 `event` lines. The DELETE was DONE, left 0 events and cleared the user id; the plan was set back to OFF. (The person wasn't derived yet, 2 minutes of lag, so `people` was 0: the "not derived" path.) No errors in the logs; neither the write key nor the password appears in them.

## ✅ Learning Checklist

- [ ] I can explain why PII rules run at ingestion and not in a cleanup job.
- [ ] I can say why the hash is an HMAC with a per-project secret, and why values are normalized first.
- [ ] I can say what FLAG and BLOCK do with each kind of violation, and why an unplanned property is removed rather than rejected.
- [ ] I can explain why violations are counted in Redis and how running the flush twice stays correct.
- [ ] I can say when a day is "closed", and why retention is at least 35 days.
- [ ] I can explain DROP against DELETE (time, WAL, disk, VACUUM), and when the job can only DELETE.
- [ ] I can explain why DETACH CONCURRENTLY needs an autocommit connection, and what FINALIZE is for.
- [ ] I can explain why the job holds a session-level lock and the DELETE request only tries it.
- [ ] I can say which rows a DELETE request removes, which stay, and why.
- [ ] I can explain SKIP LOCKED, attempts and stale claims.

## 🔮 Future Improvements

- **Smaller archive files** (one per project and HOUR, or a person → file index written with the archive): a DELETE request would rewrite only the pieces the person is in, instead of ~40 s of recompressing whole days.
- **Object storage** (S3) for archives and exports, with presigned download links instead of streaming through the API.
- **Partitions per project** (or per project group) for the biggest tenants, so their shorter retention is a DROP too.
- **Restoring** an archived day into a temporary table for an old funnel.
- **Tracking-plan versions** with an audit log of who changed what, and per-app-version plans ("this property is required from 2.4.0").
- **PII detection by value** (an email-shaped string under any key), not just by key.
- **Data request notifications** (email when an export is ready) and a signed, expiring download link.
