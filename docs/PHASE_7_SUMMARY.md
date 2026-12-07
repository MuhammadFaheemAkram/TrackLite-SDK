# Phase 7 Summary: SDK Control Plane and Ingestion Health

## 🎯 Phase Goal

Give the people who run an app a way to STEER their SDKs and to SEE whether the data is arriving, without shipping an app release:
- **Steer:** a remote config per project: the kill switch, batch size, flush interval, sampling, blocked events. Versioned, cached with an ETag, and readable by SDKs that will never know the fields added later.
- **See:** ingestion health: accepted / duplicate / rejected by reason and by SDK version, and how late events arrive.
- **Rotate keys** end to end: a new key, both working, the old one stopping on time, and a 401 that tells the developer what happened.
- **Notice** when an app goes quiet: an hourly volume alert against the same hour last week.

## 🧱 What Was Implemented

**The remote SDK config: `GET` / `PUT /api/v1/projects/{id}/sdk-config` (member / OWNER), `GET …/sdk-config/history`:**

```json
{"enabled": true, "batchSize": 50, "flushIntervalSeconds": 900, "samplingRate": 0.25,
 "blockedEvents": ["debug_tap"], "sessionTimeoutSeconds": 1800,
 "version": 3, "updatedAt": "2026-12-07T10:02:00.000Z", "updatedBy": "Sara Ahmed"}
```

- **Versions, append-only** (`sdk_config_versions`, primary key (project_id, version)): a PUT inserts version N + 1, taken under the project's row lock (two saves at once get 1 and 2, never a clash). The same settings again make NO new version, so no ETag changes and no phone downloads anything. The history is the older rows: who changed what, when. Version 0 = the defaults (a project that never saved one).
- **Stored as only what was set, read as defaults + stored** (`app/domain/sdk_config.py`): a setting added next year has its default for every project that saved before it existed. No data migration.
- **Every field required in a PUT** (it replaces the config; a forgotten field must not silently reset). Limits: batch 1–100, flush 60–86,400 s, sampling 0–1, ≤ 100 blocked names (valid event names, sorted, de-duplicated), session timeout 60–86,400 s.
- **`GET /v1/config`** now answers the project's own config with the new `version` field, from the per-process policy cache (30 s; the cache now holds the plan, the PII rules AND the SDK config, read in ONE query with a `LEFT JOIN LATERAL` to the newest version). ETag and `max-age=300` as before.
- **The server enforces the kill switch and blocked events** in `POST /v1/batch`, within 30 s, for every app version: `enabled: false` → every event `REJECTED` `SDK_DISABLED` (nothing checked or stored, still counted); a blocked name → `REJECTED` `EVENT_BLOCKED` (after the basic rules: a broken event keeps its own code). Sampling is the phone's decision.

**Sampling per install** (the rule both SDKs copy):

```
bucket  = first 4 bytes of SHA-256(lower-cased, trimmed anonymousId) as an unsigned 32-bit integer
sampled = bucket < samplingRate × 2^32
```

Consistent (an install is in or out with all its events), nested (raising the rate keeps everyone who was in; a Hypothesis test), platform-proof (lower-case for iOS' capital UUIDs; `× 2^32` is exact in floating point). `tests/fixtures/contract/sampling_vectors.json`: 16 ids with their buckets and answers at 6 rates, for the SDKs' tests.

**Forward compatibility, tested:** a model with only Phase 1's six fields (`extra="ignore"`, what kotlinx `ignoreUnknownKeys`, org.json and Codable do) decodes today's answer; every Phase 1 field keeps its JSON type. `tests/fixtures/contract/config_response.json` is a real answer PLUS two made-up future fields (`minimumSdkVersion`, `remoteFlags`); the test checks that its known part is exactly what the server answers, and the SDKs' 7B tests will decode the same file.

**Ingestion health: `GET /api/v1/projects/{id}/ingestion-health?hours=24` (member, 1–168 hours):**

```json
{"from": "…", "to": "…",
 "totals": {"accepted": 4, "duplicates": 1, "rejected": 3, "rejectedByCode": {"INVALID_NAME": 2, "MISSING_IDENTITY": 1}},
 "bySdk": [{"sdkName": "tracklite-android", "sdkVersion": "1.0.0", "accepted": 3, "duplicates": 1, "rejected": 2,
            "rejectedByCode": {…}, "lastSeenAt": "…"}, …],
 "hourly": [{"hour": "…", "accepted": 3, "duplicates": 1, "rejected": 2}, …],
 "freshness": {"buckets": [{"upTo": "1m", "events": 3, "share": 0.75}, …],
               "medianWithin": "1m", "p95Within": "6h", "lastEventReceivedAt": "…"},
 "volumeAlerts": [{"hour": "…", "expected": 1000, "actual": 400, "dropPercent": 60.0, "createdAt": "…"}]}
```

- **`ingest_stats` gained the SDK** (primary key (project_id, minute, sdk_name, sdk_version)) and a **lateness histogram** (`lateness` JSONB). In Redis: one hash per (project, minute, SDK), the key ending with a 12-hex hash of name + version (a version is free text and could contain `:`), the hash holding them in clear, plus `late:<bucket>` counters, all in the SAME pipeline as before. A Phase 2-style key (during a rolling deploy) is still copied, as SDK `''`.
- **Lateness** = stored time − the event's CORRECTED time (`ts`, not the phone's clock), in 8 buckets: 1m, 5m, 15m, 1h, 6h, 1d, 7d, older. Histograms add, so a week is a SUM; "95 % within 1 h" is a bucket, which is the precision a health screen needs.
- **`lastEventReceivedAt`** is live: the batch pipeline also sets `tl:last_event:<project>` (only when something was stored). The rest trails real time by ~3 minutes (the per-minute copy).
- Four small queries, grouped in PostgreSQL (`jsonb_each_text` unpacks the code and lateness maps into rows), through the primary key: the service sets `SET LOCAL random_page_cost = 1.1` so the planner doesn't choose a full-table scan (see Measurements). Redis down: only `lastEventReceivedAt` becomes null.

**Key rotation: `POST /api/v1/projects/{id}/keys/{keyId}/rotate` (OWNER):**

```json
{"name": "Android 2.4", "expiresInHours": 168}
→ 201 {"newKey": {…, "key": "tl_live_…"}, "oldKey": {…, "active": true, "expiresAt": "…+7 days"}}
```

- One transaction: the new key, and the old one's `expires_at` (0 hours = revoked at once, for a leak). "Active" = not revoked AND not past `expires_at` (one function, `key_is_active`, used by the model and the key check).
- The limit (2 active) counts expiring keys too: rotating with 2 active is **409 KEY_LIMIT**; rotating a revoked or expired key is **409 KEY_NOT_ACTIVE**.
- **The key check** (`app/core/write_keys.py`) reads revoked and expired keys too, to say so: `401 INVALID_WRITE_KEY` "This write key was revoked. …" / "…expired after a key rotation. Ship the app with the project's current write key." A key that never existed keeps the general message. Same code, so every SDK still treats it as terminal.
- **Refused keys are cached** for 60 s like good ones (only keys that exist, so made-up keys can't fill the cache), and `last_refused_at` is touched at most hourly: the dashboard shows that old app versions still send the old key.
- **A cached good key is remembered only until its `expiresAt`**, so it stops on time on every process, not up to a minute late.

**The volume alert** (`app/services/volume_alerts.py`, the worker at :05:30 every hour):
- For the last 3 COMPLETE hours, each project's stored events against the same hours 7 days earlier. An alert when last week's hour had ≥ 100 events (`VOLUME_ALERT_MIN_EVENTS`) and this one has fewer than half (`VOLUME_ALERT_DROP_RATIO` 0.5; exactly half is not an alert). Total silence (no row this week) counts as 0.
- A `volume_alerts` row (UNIQUE (project, hour), `INSERT … ON CONFLICT DO NOTHING RETURNING`) and a WARNING log line, only for new ones: re-checking an hour, or two workers, never report twice. No email (a later step).
- An hour whose minutes still wait in Redis is skipped this run (a delay is not a drop); Redis unreadable → the run is skipped. A project with the kill switch off is expected to be quiet: no alert.
- **The daily prune** (00:35): ingest stats older than 35 days, alerts older than 90.

**The migration** (`fee783e85278`): two tables, four columns, an index on `ingest_stats.minute` (the alert and the prune read by minute across projects), and the primary key change written by hand (autogenerate doesn't see it). The downgrade merges each minute's SDK rows back into one, summing the counts and the rejection codes. Checked up → down → up on a throwaway database.

## 🧠 Backend Concepts Demonstrated

- **A config API as a long-lived contract:** add fields, never rename or remove; test with an "old client" model and a fixture holding future fields.
- **Append-only versioning** with a lock for the next number, and "no change = no version".
- **Defaults + stored** reading, so new settings need no data migration.
- **Deterministic, nested sampling** by hashing a stable id; floating point you can trust across platforms.
- **Server-side enforcement** of client controls, for clients that will never update.
- **Negative caching** (bounded to things that exist) and **TTL capped by the data's own expiry**.
- **Histograms** for latency-like numbers that must be summed over time.
- **Alerting on seasonality** (week-over-week), with a minimum volume, idempotent alert rows, and a guard against judging incomplete data.
- **Changing a primary key** in a migration, with a downgrade that merges rows.
- **Planner cost settings** (`random_page_cost` for SSDs) and custom vs generic plans of prepared statements: why a median can hide the slow first calls.

## 🔄 Data Flow

```text
OWNER   PUT /sdk-config {enabled: false, …}
          lock the project row -> newest version 4 -> settings differ -> INSERT version 5 -> COMMIT
          forget this process's policy (the others: within 30 s)

PHONE   GET /v1/config  If-None-Match: "cfg-…v4"
          key check (cache) -> policy cache miss -> ONE query: project + newest config (LATERAL)
          -> {"enabled": false, …, "version": 5}, new ETag -> 200 (the SDK stops, drops its queue)

OLD APP POST /v1/batch (an SDK that never reads the config)
          policy: enabled = false -> every event REJECTED SDK_DISABLED, nothing stored
          Redis pipeline: HSET sdk fields, HINCRBY rej:SDK_DISABLED, EXPIRE, SADD pending

WORKER  every minute: finished minutes -> ingest_stats (project, minute, sdk) with lateness
        :05:30 hourly: last 3 hours vs last week -> volume_alerts (+ WARNING), skipping
                       hours still in Redis and switched-off projects
        00:35 daily: prune stats > 35 days, alerts > 90 days

OWNER   GET /ingestion-health?hours=24 -> 4 grouped queries + Redis' last-event time
```

## 📁 Important Files

| File | What |
| --- | --- |
| `app/domain/sdk_config.py` | the settings, defaults + stored, the sampling rule |
| `app/domain/ingestion_health.py` | lateness buckets, "share reached by", the volume rule |
| `app/models/sdk_control.py` | `sdk_config_versions`, `volume_alerts` |
| `app/services/sdk_config_service.py` | versions under a lock, history |
| `app/services/ingestion_health_service.py` | the health screen's queries |
| `app/services/volume_alerts.py` | the hourly alert, the daily prune |
| `app/services/ingest_stats.py` | counters per SDK + lateness, Redis → PostgreSQL |
| `app/services/ingest_service.py` | the kill switch and blocked events at ingest |
| `app/core/write_keys.py` | refused keys cached, expiry-capped cache, clearer 401 |
| `app/services/write_key_service.py` | `rotate`, the active-key limit with expiry |
| `app/core/ingest_policy.py` | the SDK config joins the cached policy |
| `app/api/routes/sdk_control.py` | the SDK config and health routes |
| `tests/test_sdk_control.py`, `tests/test_ingestion_health.py` | the Phase 7 tests |
| `tests/fixtures/contract/config_response.json`, `sampling_vectors.json` | shared with the SDKs |
| `scripts/measure_health.py` | the measurements below |

## 🧩 Important Classes

- `SdkSettings` (frozen dataclass): one version of the config, with `blocked_set` for O(1) checks.
- `SdkConfigService`: get / put (versioned) / history.
- `IngestionHealthService`: the health report.
- `VolumeCheck`, `VolumeReport`, `PruneReport`: the alert's inputs and results.
- `WriteKeyService.rotate`, `key_is_active`: rotation and THE active-key rule.

## 🎤 Interview Notes

- *"How do you roll out a kill switch to apps that are already in users' hands?"* Two layers: the SDK reads a remote config (cached with an ETag, max-age 5 minutes) and stops itself; the server enforces the same switch at ingest within 30 seconds, so apps that predate the config, or haven't re-read it, are covered too. Both answer per event, so nothing retries.
- *"How do you sample analytics without breaking funnels?"* Per user/install, not per event: hash a stable id into 2^32 buckets, keep `bucket < rate × 2^32`. Deterministic, the same on every platform, and nested when you raise the rate.
- *"How do you change an API response without breaking old clients?"* Only add fields; clients must ignore unknown ones; test it with a model of the old client and a fixture with future fields that the clients' own tests decode.
- *"How would you rotate an API key embedded in mobile apps?"* Create the new key, keep the old one valid for a release cycle (an expiry, so it can't be forgotten), watch whether the old key is still being sent, and return a clear 401 after the expiry. Cache refusals, because old installs keep trying for weeks.
- *"How do you alert on a traffic drop without false alarms?"* Compare with the same hour last week (weekly seasonality), require a minimum volume, use a ratio, make alerts idempotent per hour, and don't judge data that hasn't finished arriving.

## 📏 Measurements

`python -m scripts.measure_health` (the TEST database, Redis db 10), on this Mac (PostgreSQL 18, Postgres.app). The data: ONE big project with 5 SDK versions, every minute busy for 36 days (259,200 rows), plus 1,000 projects with 8 days each: **11,779,200 `ingest_stats` rows, 2.9 GB** with indexes. In every 10th small project, the last hour the job checks drops to a fifth.

**Sampling** (1,000,000 random install ids):

| Rate | Sampled | Off by |
| --- | --- | --- |
| 0.01 | 0.98 % | 1.6 % of the rate |
| 0.1 | 10.01 % | 0.06 % |
| 0.5 | 50.07 % | 0.14 % |

One decision costs 0.46 µs, once per install (not per event). Every install that is in at 0.1 is in at 0.2.

**The health screen** (the big project; the service's whole call, 4 queries):

| Window | Rows read | First call | Median of 8 |
| --- | --- | --- | --- |
| 1 hour | 300 | 30 ms | 9 ms |
| 24 hours | 7,200 | 28 ms | 17 ms |
| 168 hours | 50,400 | 159 ms | 84 ms |

**The finding of this phase: the planner thought the disk was a spinning one.** The per-SDK query for a week, warm:

| `random_page_cost` | Plan | Time |
| --- | --- | --- |
| 4 (PostgreSQL's default) | Parallel Seq Scan of the whole table | 162 ms |
| 1.1 (SSD, what the service sets) | Parallel Index Scan on the primary key | 8 ms |

Before the fix, the whole 168-hour call took **~670 ms** on each of the first 5 calls on a connection, and ~93 ms from the 6th. The first 5 executions of a prepared statement get CUSTOM plans (the full scan); the 6th gets a GENERIC plan, which happened to use the index. My first measurement reported a median of 15 runs (~100 ms) and hid the slow calls a real user gets on a fresh connection. Now the script prints the first call separately. The full scan grows with EVERY project's rows; the index scan grows only with this project's. What's left of the 84 ms is mostly unpacking 50,400 small JSONB maps (`rejected_by_code`, `lateness`).

**The volume alert** over 1,001 projects (3 hours against the same 3 hours a week earlier, one query on the `minute` index):

| Run | Time | Alerts |
| --- | --- | --- |
| first | 167 ms | 100 (exactly every 10th project) |
| second | 111 ms | 0 (UNIQUE per project and hour: nothing new) |

The query itself: 85 ms, two bitmap index scans on `ix_ingest_stats_minute`. Once an hour, that's nothing.

**Keys and the config:**

| | First (SELECT) | Then (cache) |
| --- | --- | --- |
| an active key | 2.6 ms | 1.1 µs |
| a REVOKED key | 1.1 ms | 1.4 µs |

Before Phase 7, a revoked key cost the SELECT on every request.

| `GET /v1/config` (one process, in-process client) | Requests/s | Each |
| --- | --- | --- |
| policy cached (30 s, the default) | 1,555 | 0.6 ms |
| no policy cache | 629 | 1.6 ms |

**Counting one batch in Redis** (now with the SDK fields and the lateness histogram): 0.15 ms, still one round trip.

**The daily prune**: 7,205 rows (one day of the big project) in 22 ms.

**Mutation checks:** 38 mutants, run against the 5 test files that cover this phase. 33 were killed in the first round. The 5 survivors each pointed at a missing test:
- the blocked list read from storage wasn't sorted or de-duplicated (would change the ETag);
- a rotated key wasn't checked at EXACTLY its expiry;
- lateness was never checked with a phone whose clock was wrong;
- `lastEventReceivedAt` was never checked after a batch that stored nothing;
- copying a minute again never checked that the lateness was replaced too.

With those tests, all 38 are killed.

## ✅ Learning Checklist

- [x] A remote config that is versioned, cached with an ETag, and safe for old SDKs (tested both ways)
- [x] Sampling per install that is deterministic, nested and identical on every platform (shared vectors)
- [x] The kill switch and blocked events enforced by the server for old app versions
- [x] Ingestion health per SDK version and by rejection reason, from per-minute counters
- [x] Data freshness as a summable histogram
- [x] Key rotation in one call, a clear 401 after the expiry, refusals cached, `lastRefusedAt`
- [x] A week-over-week volume alert that never judges incomplete data and never reports twice
- [x] A primary key changed by a hand-written migration with a merging downgrade
- [x] An index scan restored by telling the planner the disk is an SSD, measured both ways
- [x] Mutation-checked: every surviving mutant got a test

## 🔮 Future Improvements

- **Send the alerts:** email / Slack / push from the `volume_alerts` rows (with "resolved" when the volume comes back).
- **Scale sampled counts back up** in the insights (each event carries the rate it was sampled at), or show "sampled at 25 %" on the charts.
- **Targeted configs:** a different config per app version or platform (e.g. block an event only for Android 2.3).
- **Push the kill switch** instead of waiting for the next config check (a silent push, FCM / APNs).
- **More alerts:** a jump in rejections (a broken release), an SDK version that stops sending, freshness getting worse.
- **Per-key ingest stats**, to see exactly how much an old key still sends after a rotation.
