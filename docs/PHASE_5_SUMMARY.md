# Phase 5 Summary: Funnels, Retention and the Live View

## 🎯 Phase Goal

Answer the three questions a product team asks after "how many?":
- **Do people get through the flow?** Funnels: of the people who opened the app, how many viewed pricing after, then bought, within a day? Where do they drop, and how long does each step take?
- **Do they come back?** Retention: of the people who started on a given day or week, how many were back 1, 2, 3 … days or weeks later?
- **Is it working right now?** A live stream of the events arriving, on a phone, without hurting ingest.

And prove the SQL right: each query against a slow, obvious Python version on random data, plus measurements on 10 million events.

## 🧱 What Was Implemented

**Funnels: `POST /projects/{id}/insights/funnel` (any member):**

```json
{"steps": [{"event": "app_opened"}, {"event": "viewed_pricing"}, {"event": "purchase", "where": {"plan": "pro"}}],
 "from": "2026-11-06", "to": "2026-12-05", "windowMinutes": 1440, "breakdown": "appVersion"}
```

- 2–6 steps. Each step is an event name, with up to 3 property filters (`where`, matched with `properties @> filter`).
- `from` / `to`: the local days a person may ENTER the funnel (step 1). They have the whole window after that to finish, even past `to`. At most 31 days (`FUNNEL_MAX_DAYS`); the window is 1 minute to 30 days.
- **The rule** (`app/domain/funnels.py`, plain Python, the tests' reference):
  - every step-1 event inside the range starts an attempt;
  - each next step must be **strictly later** than the step before, and within the window **counted from step 1** (the end included);
  - each person counts **once**, at their **furthest** attempt; when two attempts get equally far, the one that got there first is reported (its times between steps feed the medians).
- **The answer:** per step `people`, `conversionFromPrevious`, `conversionFromFirst` (0 to 1), `medianSecondsFromPrevious`. With a breakdown, `segments` holds people per step for the top 10 values of the reported attempt's step-1 event, plus `$other`; `$none` means "not set". `processedUntil` is the people job's watermark: only events up to it are counted (each needs its person).
- **The SQL** (`app/services/funnel_service.py`), one statement:
  - `candidates`: events of the step names (index `(project_id, name, ts)`), in the partitions the range touches, joined to the steps with `unnest(names, filters) WITH ORDINALITY` (one row per event and step it matches), each with its person found as the rollup job finds it (identities are re-pointed on a merge, so no merged-away person appears);
  - `level1`: a step-1 event in the range starts an attempt `ARRAY[ts]`;
  - `level2 … levelN`: one window function per step. The latest attempt at step k−1 among the person's **strictly earlier** events (`max(path) OVER (… ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING)`), extended with this event if it's in the window;
  - `chosen`: per person, the first row of their highest step (`DISTINCT ON`);
  - counts and medians in one SELECT (`count(*) FILTER`, `percentile_cont(0.5) … FILTER`).

**Retention: `POST /projects/{id}/insights/retention` (any member):**

```json
{"unit": "week", "from": "2026-10-12", "to": "2026-12-05", "periods": 4, "startEvent": "signed_up", "returnEvent": "purchase"}
```

- `unit`: `day` (default: the last 14 days of cohorts) or `week` (Monday weeks; default 8 weeks). `periods`: 1–30 after period 0. At most 400 days of cohorts.
- **Cohort:** a person's first day: `people.first_seen_at` in the project's zone, or with `startEvent` their first day in `rollup_daily_event_people`. Merged-away people aren't cohort members; their days count for the person they went into.
- **Coming back:** any event (`rollup_daily_people`) or `returnEvent` (`rollup_daily_event_people`).
- **Periods are counted from each person's own first day:** days 0–6 are week 0 for everyone, whatever weekday they started.
- **Cells:** `people`, `rate` (of the cohort's size), `complete` (false while the period is still running for anyone in the cohort). Periods that haven't started for anyone aren't listed. `rolledUpTo` says how fresh.
- No raw events at all: retention works over the whole history the rollups keep, not just the 31 days of raw events.

**The live view: `GET /projects/{id}/events/live` (any member, `text/event-stream`):**

```text
retry: 3000

event: ready
data: {"projectId": "…", "maxEventsPerSecond": 50}

event: events
data: {"events": [{"id": "…", "name": "purchase", "timestamp": "2026-12-05T10:00:00.000Z", "anonymousId": "…", "userId": null, "properties": {…}}], "skipped": 0}

: keep-alive

event: closed
data: {"reason": "The live view was interrupted. Reconnect to continue."}
```

- **Publishing** (`app/services/live_events.py`): after the ingest COMMIT, the batch's ACCEPTED events (never duplicates) go to `PUBLISH tl:live:<project>`: at most 20 events plus the batch's `total`. Best effort: a Redis error is logged and ignored.
- **Quiet when nobody watches:** PUBLISH answers with how many subscribers got it. 0 means this process doesn't publish for that project for 2 s (`LIVE_QUIET_SECONDS`).
- **The hub** (`app/core/live_hub.py`), one per API process:
  - ONE Redis pub/sub connection for all its viewers;
  - subscribes to a project's channel when its first viewer arrives, unsubscribes after the last leaves (under an `asyncio.Lock`);
  - one reader task hands each message to every viewer of the project;
  - a bounded queue per viewer (100 messages): when full, the message is dropped and its events counted in that viewer's `skipped`;
  - a broken connection closes every stream (`event: closed`), and the phones reconnect.
- **The stream** (`live_events`): at most 50 events a second per viewer, a keep-alive comment every 15 s of silence, `skipped` with every message. It unsubscribes however it ends (disconnect, error, server shutdown).
- **The route:** checks access, then **closes its database session** before streaming. **503 LIVE_UNAVAILABLE** when Redis is down or the process already has 500 viewers.
- On shutdown the lifespan closes the hub before the Redis client.

**New settings** (`app/core/config.py`, each can be set in `.env`): `FUNNEL_MAX_DAYS`, `FUNNEL_MAX_WINDOW_MINUTES`, `RETENTION_MAX_DAYS`, `LIVE_HEARTBEAT_SECONDS`, `LIVE_MAX_EVENTS_PER_SECOND`, `LIVE_MAX_VIEWERS`, `LIVE_QUEUE_SIZE`, `LIVE_EVENTS_PER_MESSAGE`, `LIVE_QUIET_SECONDS`. No migration this phase: funnels and retention read what Phases 2–4 store.

## 🧠 Backend Concepts Demonstrated

- **Sequence analysis in SQL**: ordered steps per person with window functions, no self-joins.
- **Window frames**: `RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING` for "strictly earlier", and why a frame exclusion (`EXCLUDE GROUP`) is quadratic.
- **Arrays as tuples**: `max()` over arrays compares element by element, picking the latest start; the array also carries the step times.
- **A greedy rule with a proof**: the latest start dominates, so one pass replaces trying every start.
- **Property-based testing** (Hypothesis): random event streams, SQL vs the plain Python rule, shrunk to the smallest failure.
- **Cohort analysis** over pre-aggregated person-days, with merges resolved when reading.
- **Honest numbers**: `complete`, `processedUntil`, `rolledUpTo`, `skipped`.
- **Pub/sub fan-out**: one subscription per process, bounded per-consumer queues, drop-newest with a count (backpressure without blocking the producer).
- **Server-Sent Events**: `retry`, named events, comments as keep-alives, disconnect detection.
- **Long-lived responses vs connection pools**: release the database before streaming.
- **asyncio races**: a check and an act with an `await` between them need a lock.

## 🔄 Data Flow

```text
FUNNEL      dashboard ── POST /insights/funnel
                 │  ProjectAccess (VIEWER), the range in local days, the people job's watermark
                 ▼
            events (step names only, pruned partitions, received_at ≤ watermark)
              + person (identities / people, merges resolved)
                 │  level1 → level2 → … → levelN    (one window function per step)
                 ▼
            chosen (furthest attempt per person) → counts, medians, segments

RETENTION   dashboard ── POST /insights/retention
                 ▼
            people.first_seen_at  or  rollup_daily_event_people (first startEvent)   → cohorts
            rollup_daily_people   or  rollup_daily_event_people (returnEvent)         → returns
                 │  period = (day − person's first day) / 1 or 7
                 ▼
            cohorts × periods, rate, complete

LIVE        phone ── POST /v1/batch ── COMMIT ── PUBLISH tl:live:<p> {≤ 20 events, total}
                                                     │ (0 listeners → quiet 2 s)
                                    Redis pub/sub ───┤ every API process
                                                     ▼
                                    LiveHub (1 connection) → viewer queues (100 each)
                                                     ▼
            dashboard ◄── SSE ── live_events (≤ 50 events/s, skipped, keep-alive)
```

## 📁 Important Files

| File | What |
| --- | --- |
| `app/domain/funnels.py` | the funnel rule in plain Python: every start tried; the tests' reference |
| `app/services/funnel_service.py` | the one-pass explanation, the SQL fragments, `build_funnel_sql`, segments |
| `app/services/retention_service.py` | cohorts, returns, person-relative periods, `complete` |
| `app/schemas/funnels.py` | funnel and retention requests and answers, documented for the app developers |
| `app/core/live_hub.py` | one pub/sub connection per process, viewers, bounded queues, the lock |
| `app/services/live_events.py` | what ingest publishes (and when it stays quiet), the SSE generator and its limits |
| `app/api/routes/live.py` | the stream endpoint: access, close the session, 503s, headers |
| `app/api/routes/insights.py` | `POST funnel`, `POST retention` |
| `app/services/ingest_service.py` | PUBLISH after the commit, accepted events only |
| `scripts/measure_funnels.py` | funnels and retention on the 10M events of `measure_rollups --keep` |
| `tests/test_funnels.py` | the rule by hand, the SQL by hand, Hypothesis SQL vs Python, breakdowns, validation |
| `tests/test_retention.py` | cohorts by hand, weeks, merges, start/return events, the whole way from ingest, random vs Python |
| `tests/test_live.py` | the stream, sampling, slow viewers, quiet publishing, a broken hub, a race, a real HTTP server |

## 🧩 Important Classes

- **`FunnelEvent`, `steps_reached`**: one candidate event (time, step) and the reference rule.
- **`FunnelService`**: access, range, watermark, the statement, the answer; `_segments` turns (value, reached, people) rows into people per step.
- **`FunnelRequest`, `FunnelStep`, `FunnelResponse`, `FunnelStepResult`, `FunnelSegment`**.
- **`RetentionService`**; **`RetentionRequest`, `RetentionUnit`, `RetentionResponse`, `RetentionCohort`, `RetentionCell`**.
- **`LiveHub`**: `subscribe`, `unsubscribe`, the reader task, `_reset` on errors, `close`; **`Viewer`**: a queue, `deliver` (drop-newest), `skipped`.
- **`LiveUnavailableError`**: 503 `LIVE_UNAVAILABLE`.

## 🎤 Interview Notes

- *"How do you compute a funnel in SQL?"* Per person, in time order: for each step, a window function finds the best attempt at the step before among strictly earlier events, and extends it if this event is within the window. One window function per step over the same sorted rows; no self-join per step.
- *"Which attempt counts if someone tries twice?"* Decide it explicitly. Here every start is tried and the furthest one counts; one pass suffices because the latest start at a step dominates the earlier ones (more of its window left).
- *"How do you test a query like that?"* Write the rule in the simplest possible code, then generate random inputs (Hypothesis) and compare. Plus deliberate mutations of the SQL to check the tests can fail.
- *"Retention: calendar periods or relative?"* Relative to each person's start, or a 23:50 starter is "back on day 1" ten minutes later. Name the cohort by calendar day/week; count periods per person.
- *"Why is the newest retention cell lower?"* It's not over yet. Return `complete: false`, don't show periods that haven't started.
- *"How do you build a live event feed for many viewers?"* PUBLISH after the commit; per process one subscription and a bounded queue per viewer; drop and count when a consumer is slow; sample and say so. Don't keep a database connection per stream.
- *"Pub/sub, a Stream, or Kafka?"* Pub/sub when a missed message doesn't matter (a live view); a Stream or Kafka when it does (consumers with offsets, replay).
- *"SSE or WebSockets?"* SSE: one direction, plain HTTP, automatic reconnect, works through proxies. WebSockets when the client talks back (ConnectHub's chat).

## 📏 Measurements

`scripts/measure_funnels.py`, on the 10,013,878 events that `scripts/measure_rollups.py --keep` leaves in the TEST database. That's 50,000 installs over 30 days, 20 event names skewed so `event_0` is about 37 % of all events, and a few installs sending most events (like real apps). The real services were called (SQL + Python), median of 3. One laptop (Apple silicon), PostgreSQL 18 with default settings.

**Funnels (window 1 day)**:

| Funnel | First version | Final | People per step |
| --- | --- | --- | --- |
| 3 steps, common start (`event_0` → 5 → 15), 30 days, 4.1M candidate events | 105 s | **6.3 s** | 50,000 → 48,911 → 15,989 |
| the same, 7 days | 6.1 s | **1.1 s** | 49,995 → 31,123 → 5,131 |
| 3 steps, rarer start (`event_5` → 10 → 15), 30 days | 8.5 s | **4.1 s** | 49,650 → 25,308 → 4,514 |
| … + breakdown by `properties.plan` | 13.0 s | **2.8 s** | the same, in 5 segments |
| … + a property filter on step 2 | 10.2 s | **3.4 s** | 49,650 → 9,150 → 1,641 |
| 6 steps (`event_5` … `event_10`), 30 days | 47.2 s | **3.6 s** | 49,650 → 29,547 → 7,284 → 1,861 → 643 → 286 |

(The breakdown run is not really cheaper than the plain one: the times vary by ±30 % from run to run. The point is that it costs nothing extra.)

**What changed between the two columns**, found with `EXPLAIN (ANALYZE, BUFFERS)`:

1. **The frame: 101 s → 11 s.** The two window functions took 56 s and 38 s. With `… AND CURRENT ROW EXCLUDE GROUP`, PostgreSQL recomputes `max()` over the whole frame for every row (a frame exclusion prevents a running aggregate), which is quadratic in a person's events. `RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING` selects the same rows (timestamps have microsecond precision), and the frame only grows, so `max()` runs along: 1.4 s each. The answers didn't change; the tests and Hypothesis passed before and after.
2. **The planner's guess: 10.1 s → 7.5 s.** The planner expected 2,588 candidate rows (it guesses that any `@>` keeps 0.1 %) where 4.1M came. So it looked up each event's person with index lookups, 8M of them: 3.5 s. Writing the filter as `CASE WHEN filter = '{}' THEN true ELSE properties @> filter END` gives an estimate it can live with (128k), and it chose hash joins: 1.2 s.
3. **Tried and dropped:** more `work_mem` (the 46 MB sort spills to disk) saved nothing at 64 MB and 7 % at 256 MB. Turning nested loops off for the funnel would be wrong for a rare funnel in a project with millions of installs (a few lookups beat hashing every install), so the estimate was fixed instead.

Where the remaining 6.3 s goes: reading and joining the 4.1M events ~1.5 s, the two window functions ~2.7 s, picking each person's furthest attempt (a sort of 4M rows) ~2.4 s. A 30-day funnel over the most common event is the worst case; one over rarer events, or 7 days, takes 1–4 s.

**Retention (from the rollups):**

| Query | Time |
| --- | --- |
| 14 daily cohorts, 7 days each (50,000 people) | 656 ms |
| 5 weekly cohorts, 3 weeks each (50,000 people) | 1,445 ms |
| first `event_5` → back with `event_5`, 30 daily cohorts (39,091 people) | 226 ms |

(In this data nearly every person is first seen in the first three days, so the cohorts are few and large: the hardest case for the returns join.)

**The tests can fail** (each break made on purpose from a backup, then restored):

| Broken on purpose | Tests that failed |
| --- | --- |
| Frame ends at `CURRENT ROW` (same-moment events chain) | 3, the Hypothesis test included |
| Window end excluded (`<` instead of `<=`) | 1 by hand + Hypothesis |
| `min()` of paths (earliest start, not latest) | 2 by hand + Hypothesis |
| Step 1 allowed after the range | 1 by hand + Hypothesis |
| Property filters ignored | 1 |
| Retention periods from the calendar, not the person | 5 |
| Retention returns not resolved through merges | 8 |
| Duplicates published to the live view | 1 |
| The live route keeps its database session | 1 (the real-HTTP test) |
| No lock in the hub | 1 (see below) |
| A slow viewer's drops not counted | 1 |

Three things the first round of these checks found:
- **The Hypothesis test caught none of the four funnel bugs at first.** Random minutes over two days almost never produced two events at the same moment, or a step exactly at the window's end. A 2-hour grid for times and windows, and 20–60 events per example, fixed it: it now catches all four from an empty Hypothesis database, in 7 s.
- **The hub's race test passed without the lock.** On an open connection, redis-py's SUBSCRIBE returns without yielding to the event loop, so nothing could interleave. The test now gives SUBSCRIBE a 50 ms delay (a slow network) and starts from a fresh hub, and it fails without the lock. Every test now gets a fresh hub: a failed test had left its viewer behind for the next one.
- **Removing merge resolution from the funnel broke nothing, because it was dead code.** A merge re-points the install's identity to the kept person, so live events never reach a merged-away one. The join was removed. Retention's merge resolution is needed (its rollup rows keep old person ids), and its 8 failing tests show it.

**On the dev server:** with the demo key, a batch appeared on the live stream at once. The SDK's retry of it (3 duplicates) published nothing. After the worker's next runs, the demo funnel `app_opened → screen_viewed → purchase_completed` showed 5 → 1 → 1 with a 60 s median between steps (the events were sent a minute apart). Sent at the same instant, they had correctly counted as 5 → 0 → 0. Retention, the breakdown and every endpoint answered 200. No errors in the log, and neither the write key nor the password appears in it.

Not measured: the cost of the PUBLISH on ingest. It's one Redis round trip after the commit, skipped for 2 s after nobody heard one; Phase 8's load test will show it.

## ✅ Learning Checklist

- [ ] I can state the funnel rule (starts, order, window, which attempt) and say why each choice was made.
- [ ] I can explain why keeping only the latest start at each step is enough.
- [ ] I can read the window frame `RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING`, say what ending it at `CURRENT ROW` would get wrong, and why `EXCLUDE GROUP` made it 10× slower.
- [ ] I can explain why `max()` of arrays picks the latest start.
- [ ] I can say why funnels read raw events but retention reads only rollups.
- [ ] I can work out a retention row by hand, with person-relative periods and `complete`.
- [ ] I can draw the live view's path from a batch to a phone and say where each limit is applied.
- [ ] I can explain why the live route closes its database session, and how the test proves it.
- [ ] I can explain the race the hub's lock prevents, and why it needs an `await` to happen.

## 🔮 Future Improvements

- **Funnels over longer ranges**: pre-computed per-person step sequences, or a column store's `windowFunnel()`, when 31 days of raw events stop being fast enough.
- **Funnel options other tools have**: "any order", exclusion steps ("viewed pricing, then NOT cancel"), "same property value across steps" (the same product id), conversion over time.
- **Retention by property** (cohorts by app version, country) and "unbounded" retention (back in period N **or later**).
- **Caching** funnel and retention answers per (query, watermark): they can't change until it moves.
- **Live view filters** (only `purchase`, only one user) applied in the hub, before the queues.
- **Resumable streams** with `Last-Event-ID` and a Redis Stream, if replay after a reconnect is ever needed.
