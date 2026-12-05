# Phase 4 Summary: Rollups and Insights

## 🎯 Phase Goal

Answer the dashboard's questions **without scanning raw events**:
- events and unique people over time, per hour / day / week / month, in the project's own time zone;
- a breakdown of one event by app version, OS or any property;
- daily, weekly and monthly active users;
- a live, approximate "people today" that doesn't wait for the worker;
- and prove it on 10 million events: how much faster, how much smaller, how wrong the approximation is.

## 🧱 What Was Implemented

**Tables (migration `fe65fea24ef7`):**

| Table | Primary key | What |
| --- | --- | --- |
| `rollup_hourly` | project, **local** hour, name | `events`: how many. Plus an index `(project_id, name, hour)` for one-event charts |
| `rollup_daily_people` | project, local day, person | `events`: who was active that day (and how much) |
| `rollup_daily_event_people` | project, name, local day, person | who did THAT event that day |
| `rollup_rebuilds` | project | "count this project again": its time zone changed |

- `hour` and `day` are the project's **wall-clock** time (TIMESTAMP / DATE without a zone), from `ts AT TIME ZONE projects.time_zone`.
- No foreign key on `person_id` (as on events); the project's foreign key stays, so deleting a project deletes its rollups.

**The rollup job (`app/services/rollup_service.py`, cron `build_rollups` every minute at :50).** One step = one transaction:
1. `pg_try_advisory_xact_lock(7303)`; `SET LOCAL plan_cache_mode = force_custom_plan` (Phase 3's lesson).
2. **Rebuilds** first: for each requested project, delete its rollups, count all its events up to the current watermark, delete the request it served (a newer request, if the zone changed again meanwhile, stays).
3. **One window**: events received after the rollups' watermark, up to 60 minutes later and **never past the people job's watermark** (every event then has its person). An empty window inside a backlog jumps to just before the next event.
4. **One SQL statement** for the window, with data-modifying CTEs:
   - `new`: the window's events with their local time and person (`COALESCE(person of user_id, person of the install)`, Phase 3's rule);
   - `hourly`: `INSERT … GROUP BY local hour, name … ON CONFLICT DO UPDATE SET events = events + excluded.events`;
   - `daily_people`: the same per (local day, person);
   - `event_people`: `INSERT … SELECT DISTINCT … ON CONFLICT DO NOTHING`.
5. Move the watermark, COMMIT.
- `ProjectService.update` calls `request_rebuild` when the time zone really changes (not when it's set to the same value).

**The insights API (`app/api/routes/insights.py`, `app/services/insights_service.py`, any member):**

| Endpoint | Reads | What |
| --- | --- | --- |
| `GET /insights/events` | `rollup_hourly`, `rollup_daily_(event_)people` | buckets (zero-filled) with `label` (local) and `start` (UTC), `events`, `people` (null for hours), `totalEvents`, `totalPeople`, `rolledUpTo` |
| `… ?breakdown=` | raw events of ONE event | `segments`: top 10 values by count + `$other`; `$none` for "not set". By `appVersion`, `appBuild`, `os`, `osVersion`, `deviceModel`, `deviceManufacturer`, `locale`, `sdkName`, `sdkVersion` or `properties.<key>` |
| `GET /insights/active-users` | `rollup_daily_people` (exact) or Redis (approx) | DAU / WAU / MAU per day |
| `GET /insights/overview` | rollups + Redis | today and yesterday (events, people), `peopleTodayLive`, top 5 events today |
| `GET /insights/event-names` | `rollup_hourly` | the last 30 days' names, most frequent first |

- Ranges are whole local days, `?from=` and `?to=` both included. Defaults: today for hours, 30 days for days, 12 weeks, a year of months.
- Limits: 31 days of hours, 400 days otherwise, 92 days of active users, approximate counts for the last 32 days. Otherwise **422 INVALID_RANGE**. A breakdown without `?event=` is **422 BUSINESS_RULE**; an unknown breakdown name is a validation 422.
- Weeks start on Monday, months on the 1st; the first and last can be partial.
- A person merged into another after their rollup rows were written is counted as the one they went into: every query reads `COALESCE(people.merged_into_id, person_id)`.

**Live uniques (`app/services/live_uniques.py`):**
- After the ingest COMMIT, the ACCEPTED events' ids go into `PFADD tl:hll:<project>:<local YYYYMMDD>` (one pipeline per batch), with a 62-day TTL.
- The id is `u:<userId>` or `a:<anonymousId>`: the person isn't known at ingest.
- A Redis error is logged and ignored there. Reading: `mode=approx` answers **503 LIVE_COUNTS_UNAVAILABLE**; the overview's `peopleTodayLive` is `null`.
- `WriteKeyIdentity` now carries the project's `time_zone` (one join in the key lookup, cached with the key), so ingest knows the local day without another query.

## 🧠 Backend Concepts Demonstrated

- **Pre-aggregation**: storing the pieces of the answers people ask for, rebuilt from the raw events at any time.
- **Additive rollups**: SUM and SET are order-independent, so late events add to old buckets with no recomputation.
- **Chained watermarks**: a downstream job never passes its upstream's watermark.
- **Data-modifying CTEs**: one scan of the window, three tables written, in one statement.
- **Local calendars**: `AT TIME ZONE`, half-hour zones, a rebuild when the zone changes.
- **`GROUP BY ROLLUP`**: per-bucket and total COUNT(DISTINCT) in one query.
- **A sweep for sliding windows**: +1 / −1 changes and a running sum instead of COUNT(DISTINCT) per window.
- **HyperLogLog**: distinct counts in a fixed 12 KB, mergeable across days, with a known error.
- **Consistent numbers**: a breakdown limited to the rollups' watermark adds up to the chart.
- **Partition pruning** on the raw-event queries that remain (`event_date BETWEEN …`).

## 🔄 Data Flow

```text
phone ── POST /v1/batch ──> events (partitioned)          ──┐
              │                                              │
              └── after COMMIT: PFADD tl:hll:<p>:<day> ──> Redis (live, approximate)
                                                             │
worker :40  people job ──> people, identities, sessions      │  watermark "people_and_sessions"
worker :50  rollup job ──> rollup_hourly                     │  watermark "rollups" ≤ the one above
                           rollup_daily_people               │
                           rollup_daily_event_people  <──────┘
                                     │
dashboard ── GET /insights/... ──────┴── rollups (charts, exact people)
                                     └── events of ONE name (breakdowns, received_at ≤ "rollups")
                                     └── Redis PFCOUNT (live / approx)
```

## 📁 Important Files

| File | What |
| --- | --- |
| `app/models/rollups.py` | the four tables, and why three rollups instead of one |
| `app/services/rollup_service.py` | the job: lock, rebuilds, windows, the one-statement SQL, the watermark |
| `app/services/insights_service.py` | every chart's SQL: bucket sums, people with ROLLUP, the breakdown, the DAU/WAU/MAU sweep |
| `app/services/live_uniques.py` | HyperLogLog: the key, the id, PFADD at ingest, PFCOUNT |
| `app/schemas/insights.py` | buckets, segments, freshness, explained for the app developers |
| `app/api/routes/insights.py` | the four endpoints and their parameters |
| `app/jobs/maintenance_jobs.py`, `worker.py` | the new cron job at :50 |
| `scripts/measure_rollups.py` | 10M events: raw vs rollups, the sweep, HyperLogLog's error |
| `tests/test_rollups.py` | the job: local time, late events, the people job's watermark, crashes, locks, rebuilds, random streams |
| `tests/test_insights.py` | the API: buckets, breakdowns, active users, approximate counts, validation, access |

## 🧩 Important Classes

- **`RollupReport`**: what one run did (windows, events, rebuilt projects, events without a person, busy / caught up).
- **`InsightsService`**: one method per endpoint; all of them start with the same `ProjectAccess` check (VIEWER).
- **`DayRange`**: whole local days in one zone: its local start / end and their UTC instants.
- **`Interval`, `CountMode`**: the `?interval=` and `?mode=` values, as enums the OpenAPI document lists.
- **`EventInsights`, `Bucket`, `Segment`, `ActiveUsers`, `Overview`**: the response shapes.

## 🎤 Interview Notes

- *"How do you make a dashboard fast over billions of events?"* Pre-aggregate what the dashboard asks for (counts per hour, people per day), incrementally from a watermark. Keep raw events as the source of truth. Read raw only for what can't be pre-counted (arbitrary breakdowns), and then only one event name over pruned partitions.
- *"What about late data?"* Make rollups additive. A late event adds `+1` to its own old bucket. Recomputation is only needed for non-additive results (Phase 3's sessions).
- *"Why can't you sum daily uniques into a weekly number?"* Someone active on 5 days would count 5 times. Keep one row per person per day, and count distinct over the week's rows, or merge HyperLogLog sketches.
- *"How does HyperLogLog work?"* Hash each id; the longest run of leading zeros estimates how many distinct hashes were seen. 16,384 registers averaged harmonically give ~0.8 % error in 12 KB. Sketches merge by taking each register's maximum, so unions are free; intersections and deletes aren't possible.
- *"Exact or approximate?"* Both, labelled. Exact people for reports (minutes behind, mergeable identities); approximate distinct ids for live tiles (instant, cheap, can't merge identities).
- *"Time zones?"* Bucket in the customer's reporting zone at write time. UTC buckets can't make a Kolkata day. Changing the zone means a rebuild, done in one transaction by the worker.
- *"DAU/WAU/MAU efficiently?"* A sweep: +1 when a person enters a window, −1 when they leave (or when their next active day takes over), then a running sum. Linear in person-days instead of 30× that.

## 📏 Measurements

`scripts/measure_rollups.py`, on the TEST database: **10,000,000 events** over 30 days, 50,000 installs (≈ 48,000 active people a day), 20 event names, a project in Asia/Karachi. Three runs; the numbers agreed within 4 %. One laptop (Apple silicon), PostgreSQL 18 with default settings.

**Building the rollups:**

| | |
| --- | --- |
| From scratch, 720 one-hour windows | 430–448 s: **~23,000 events/s** |
| One more hour (13,888 events, one window) | 1.25–1.35 s |
| The job's real work at this volume (~230 events a minute) | a few ms per run |

**Rows and disk (tables + indexes):**

| Table | Rows | Disk | Rows vs `events` |
| --- | --- | --- | --- |
| `events` (31 partitions) | 10,013,878 | 3,836 MB | |
| `rollup_hourly` | 14,420 | 3 MB | 694× fewer |
| `rollup_daily_people` | 1,493,032 | 207 MB | 6.7× fewer |
| `rollup_daily_event_people` | 6,297,738 | 875 MB | 1.6× fewer |

**The dashboard's queries over 30 days** (EXPLAIN ANALYZE, server time, median of 3; the raw versions get partition pruning too, to be fair):

| Question | Raw events | Rollups | Faster |
| --- | --- | --- | --- |
| All events per day | 3,085 ms (1.5 GB read) | 1.9 ms | **×1,600** |
| One event per day | 287 ms (1.3 GB) | 0.2 ms | **×1,600** |
| Unique people per day + total | 5,689 ms | 783 ms | ×7 |
| Unique people per day, one event (3.7M / 396k / 198k events) | 2,350 / 585 / 382 ms | 573 / 132 / 67 ms | ×4–6 |
| Breakdown of one event by a property, 30 days | 451 ms (31 partitions) | (raw by design) | |
| … the same, 7 days | 75 ms (7 partitions) | | |

**DAU / WAU / MAU for 30 days:**

| | |
| --- | --- |
| COUNT(DISTINCT) per day's window | 15.8–16.8 s |
| The sweep, first version (+1 / −1 rows, UNION ALL) | 1.87 s |
| **The sweep, final version** (starts and ends counted per day) | **1.43–1.58 s**, same answers |

**HyperLogLog** (distinct ids per local day, 31 days, Redis):

| | |
| --- | --- |
| DAU error | mean 0.57–0.59 %, worst 0.82–0.89 % |
| 7-day and 30-day unions (merged sketches) | 0.60 % |
| Memory of one day's key | 14.1 KB for ~48,000 ids; 1.3 KB for 377 ids (Redis's sparse encoding) |

**What the numbers say:**
- **Counts are where rollups shine**: ×1,600, because 10M events become 14k hour rows.
- **Unique people gain much less** (×4–7): a person-day table is as big as the number of active people times days. Here that's 1.5M rows for 30 days, and COUNT(DISTINCT) over them still takes ~0.8 s. The two levers that didn't help: a hash-based DISTINCT (slower here: 950 ms) and more `work_mem` (only 17 %).
- **`rollup_daily_event_people` is a trade-off, kept on purpose**: 875 MB (23 % of the events' disk) for a 4–6× faster "unique people who did X". With more events per person per day (real apps send dozens), the ratio gets better.
- **The breakdown is the slowest chart that remains**: ~450 ms for 30 days of a 400k-event name, reading 1.3 GB. A column store, or pre-counted breakdowns of the common fields, is the next step (Future Improvements).
- **HyperLogLog is as good as promised**: under 1 % error at 12–14 KB, live. Its limit is the meaning (distinct ids, not people), not the accuracy.
- **What I tried and dropped:** joining only merged people (no gain: the 50,000-row hash is 4–10 ms); a separate hash DISTINCT for people (slower).

**The tests can fail** (each break made on purpose from a backup, then restored):

| Broken on purpose | Tests that failed |
| --- | --- |
| `events = excluded.events` (overwrite, not add) | 12, including late events and the random streams |
| Ignore the people job's watermark | 15 |
| Rebuild without deleting first | 2 |
| UTC hours instead of local | 14 |
| People not resolved through merges | 1 (the merge test) |
| WAU window not cut at the next active day | 5 (by hand + the 4 random comparisons) |
| Breakdown counting not-yet-rolled-up events | 1 |
| Live counts on the UTC day | 1 |

**The live check on the dev server:** the job rolled up the dev database's 193,730 events in 0.34 s. Every endpoint answered for both projects, and the breakdown segments added up to the totals. A batch sent with the demo key showed in `peopleTodayLive` at once (3), while the exact count waited for the worker.

## ✅ Learning Checklist

- [ ] I can explain why counts can be summed across hours but unique people can't.
- [ ] I can say why a late event is easy for these rollups and hard for Phase 3's sessions.
- [ ] I can trace one window of the rollup job and say what a crash in the middle leaves behind.
- [ ] I can explain why the rollup job must never pass the people job's watermark.
- [ ] I can say why the rollups store local time, and what a time-zone change costs.
- [ ] I can write the +1 / −1 rows of the DAU/WAU/MAU sweep for one person by hand.
- [ ] I can explain HyperLogLog's error, size and merge, and what it can't do.
- [ ] I can say why the live "people today" can be higher than the exact one.
- [ ] I can explain why the breakdown is limited to `received_at <= rolledUpTo`.

## 🔮 Future Improvements

- **A column store** (ClickHouse, or TimescaleDB continuous aggregates) when raw breakdowns over long ranges get slow: columnar scans of one property are what they're built for.
- **Pre-counted breakdowns for the common context fields** (app version, OS): a fourth additive rollup keyed by (hour, name, field, value).
- **Unique people per hour** with HyperLogLog sketches stored per hour (PostgreSQL's `hll` extension), mergeable into any range.
- **Retention of rollups vs raw events** (Phase 6): raw events are kept 31 days; rollups can be kept for years.
- **Incremental rebuilds**: a time-zone change on a huge project counts everything in one transaction; batching it by day would keep transactions short.
- **Caching chart answers** per (query, `rolledUpTo`): the answer can't change until the watermark moves.
