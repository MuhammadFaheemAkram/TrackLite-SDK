# TrackLite API: Learning Notes

Short notes on each new idea, phase by phase. The README explains how to run things; the PHASE_N_SUMMARY files list what was built.

---

## Phase 1: Foundation, Dashboard Accounts, Projects and Write Keys

### Two callers, two credentials
People log in (email + password → a JWT that expires in an hour). Apps don't: they carry a project **write key** for years. Different callers get different API prefixes (`/api/v1` vs `/v1`), different security schemes in Swagger and different error codes (`UNAUTHORIZED` vs `INVALID_WRITE_KEY`).

### A key that is allowed to leak
Anything inside an APK can be extracted. So the write key is built to be harmless: it can only ADD events to one project. Reading data always needs a person. This is the "publishable key" pattern (Stripe's `pk_…`, Firebase's API key, Segment's write key).

### Which hash for which secret
- **Passwords:** people pick guessable ones, so the hash must be SLOW (Argon2, ~40 ms), to make guessing expensive.
- **Random keys and tokens:** 192 random bits can't be guessed, so a FAST hash (SHA-256) is enough. It still protects a leaked backup, and the lookup stays one index search.

### Show once
The server can't show a key again, because it doesn't have it. The create answer is the only place it exists. The `prefix` column lets a list say WHICH key, without saying WHAT key.

### A cache trades freshness for speed
Each process remembers a checked key for 60 s. That turns thousands of identical SELECTs into one a minute, and costs up to 60 s of "revoked but still accepted" on other processes. Always write that cost down, and test it (`test_another_process_still_accepts_a_revoked_key_until_its_cache_expires`).

### Don't write on every read
"Last used" on every request would make the hottest read path also a write path: row locks, WAL, vacuum. Write it at most once an hour, and put the same condition in the UPDATE's WHERE so two processes racing to write it produce only one change.

### Roles belong to the relationship
A user isn't "an owner". A user is an owner OF a project. So the role is a column on `project_members`, not on `users`.

### Lock the parent, then count
"Count the owners, then demote one" is two steps. Between them, another request can do the same. Locking the project row (`SELECT … FOR UPDATE`) first makes the second request wait and then count again. The same pattern guards the 2-key limit. (RoamReady locked the trip before reading memberships.)

### A race test must be able to fail
Firing two requests with `asyncio.gather` doesn't guarantee they overlap: here, the first one often committed before the second read anything, so the test passed even with the lock removed. An `asyncio.Barrier` placed between the check and the write forces both requests to finish checking before either writes. With the lock, the second request is blocked before the barrier, so the barrier waits 0.5 s and then lets the first one go. The proof that a race test works: remove the fix and watch it fail (it did, 3 runs out of 3).

### ETag: version or hash?
- **A version number** (RoamReady's catalog): the 304 check doesn't need the body. Best when building the answer is expensive.
- **A hash of the body** (the SDK config): no version column to forget to bump. Best when the body is tiny and cheap to build.

### Seeds and secrets
A seed that invents a new key on every run breaks every client after each database reset. Taking the key from `.env` keeps the sample apps' config valid, and only the hash goes into the database.

### Counting queries in tests
`QueryCounter` hooks SQLAlchemy's `before_cursor_execute`. Two traps showed up here:
- resetting the counter must clear the list of statements too, not just the number;
- the pool sends its own `SELECT 1` (`pool_pre_ping`) when it hands out a connection, so count the statements you care about (here, those touching `write_keys`), not every SELECT.

---

## Phase 2: Ingestion

### Per-item answers inside a 200
A batch is 100 independent things. Answering with one status would force the phone to retry all 100 for one bad event (forever, since it stays bad), or drop 99 good ones. So: HTTP status for the REQUEST (auth, size, rate limit, server trouble: retry those), and a result per EVENT inside the 200 (`REJECTED` is final). That's why the schema has `events: list[Any]` and the event rules are plain Python.

### Exactly-once is a team effort
The network can only promise "at least once": the phone retries until it hears back, and sometimes the answer is what got lost. The server turns that into "counted once" with an id made on the PHONE and a unique key. `INSERT … ON CONFLICT DO NOTHING RETURNING id` returns only the rows it really inserted, so the answer can say which were duplicates.

### A unique key on a partitioned table includes the partition key
Each partition checks uniqueness on its own rows. So the key is (project, day, id), and the day must be the same on every retry, or the retry lands in another partition and isn't caught. Our day is the corrected day, which can shift a little between retries, so we also look for the id on the neighbouring days before inserting.

### Clock skew
`corrected = timestamp + (received_at − sentAt)`. The phone's error appears in both `timestamp` and `sentAt`, so it cancels out. What's left is the network delay. Rules like "older than 31 days" must be judged AFTER the correction, or every phone with a wrong clock gets its events refused.

### Partitions must exist before the rows
No partition for a row = the INSERT fails. Create them ahead (worker), at startup (API), and on demand (catch SQLSTATE 23514 "no partition", create, retry once). `CREATE TABLE … (LIKE events)` + `ATTACH PARTITION` takes a lighter lock than `CREATE TABLE … PARTITION OF`. An advisory lock stops two processes creating the same table.

### One statement, one snapshot
`WITH ins AS (INSERT … ON CONFLICT DO NOTHING RETURNING id) SELECT … UNION SELECT …` looks clever, but when another transaction inserts the same row at the same time, our INSERT waits for it and then does nothing, and our SELECT (same statement, same snapshot, taken BEFORE the other one committed) can't see it either. A second, separate SELECT can.

### Never decompress first and check after
gzip lets 50 KB become 50 MB. `zlib.decompressobj().decompress(data, max_length)` stops producing output at the limit. Check `Content-Length`, count while reading, cap while decompressing.

### Where to read a body in FastAPI
FastAPI reads the body inside a try/except that turns ANY error into a plain 400. To keep our own 413 / 415 codes, a custom `APIRoute` reads the body BEFORE calling FastAPI's handler and leaves the result in Starlette's cache (`request._body`).

### Token bucket vs fixed window
A fixed window ("100 per minute") counts requests and allows double the limit around the window edge. A token bucket counts what you choose (events), allows bursts up to the bucket size, and refills smoothly. In Redis it's one Lua script, so concurrent requests can't both spend the same tokens.

### Fail open, or fail closed?
The login limiter fails CLOSED (it's in PostgreSQL: if that's down, nothing works anyway). The ingest limiter fails OPEN: Redis being down must not make every phone in the world get errors and retry harder. Decide per limiter, and write it down.

### Hot rows
`UPDATE stats SET n = n + 1 WHERE minute = now` from every request makes them all queue on one row lock. Count in Redis (`HINCRBY`, no lock), copy the totals later. Copy with OVERWRITE semantics (`SET n = EXCLUDED.n`), so a job that crashes after its COMMIT and runs again writes the same numbers.

### A race test needs the right barrier
The dedupe race test first hung: the second request was waiting for the first one's uncommitted CONTEXT row, before ever reaching the barrier. A barrier only works if nothing before it can block on the other request. The fix: create the context in a warm-up batch first.

### Batching is the whole game
One process stored ~850 events/s at 1 event per request and ~8,500 at 100. Doubling the clients doubled the latency and added nothing: a CPU-bound process. The per-request overhead (HTTP, auth, a transaction, a COMMIT) is paid once per batch, so bigger batches win until the work per event dominates.

---

## Phase 3: Identity and Sessions

### An event knows a device; a report wants a person
The SDK only knows the install (`anonymousId`) and, after login, the app's user id. "Did people who saw pricing buy within a day?" needs both halves of Sara's story joined. The identity graph is a small table (`identities`: install → person) plus `people.user_id`, and ONE rule for an event's person: its user id if it has one, otherwise its install's person.

### The rule that never bends
Merging two people is forever; not merging only leaves some anonymous events with the wrong person. So two different user ids are never merged, and only anonymous people are ever folded into another. That also keeps merges one step deep, with no chains to follow.

### Decide in memory, write in bulk
`IdentityGraph` is pure Python: it reads a chunk's events and returns "create these people, give this one a user id, merge that one". New people get negative temporary ids until ONE insert gives them real ones (`RETURNING … sort_by_parameter_order=True` matches the ids to the rows). The rules are unit-tested without a database; the service only translates decisions into statements.

### A watermark can skip rows
`received_at` is set when the request ARRIVES, but its rows appear when it COMMITS. A slow batch received at 12:00:00.1 can commit after a fast one received at 12:00:00.2, and a worker that already moved past 12:00:00.2 never sees it. Two fixes together: read only up to `now − 2 min`, and let PostgreSQL end any ingest transaction after 20 s (`SET LOCAL transaction_timeout`). Then the lag is a guarantee, and the settings check it.

### Commit the watermark with the work
The watermark moves in the same transaction as the people and sessions it describes. A crash rolls back both, so the next run redoes the same events. That's what makes `event_count = event_count + n` safe for SDK sessions.

### Try-lock, don't wait
`pg_try_advisory_xact_lock` answers at once: a second worker skips its run instead of queueing behind the first one and then redoing nothing. The `_xact_` version releases itself at COMMIT, ROLLBACK, or when the connection dies.

### Gaps and islands
`lag(ts) OVER (PARTITION BY install ORDER BY ts)` gives each row the previous time. A `CASE` marks the rows that start an island (the first, or > 30 minutes later). `sum(mark) OVER (… ROWS UNBOUNDED PRECEDING)` turns the marks into island numbers: 1, 1, 1, 2, 2, 3. `GROUP BY island` gives the sessions.

### Some results can be patched, others must be recomputed
A count can take `+ n` from a late event. An island can't: one late event in a gap joins two sessions into one. So inferred sessions near new events are deleted and recomputed from the raw events. The range is widened by the gap and then to cover the deleted sessions, so nothing outside it can change.

### A slow reference makes a fast query trustworthy
`sessionize()` is ten obvious lines of Python. The test feeds random event streams to both it and the SQL, in random chunks and orders with the job running in between, and compares. Removing the gap widening made 11 of 12 random streams fail, plus the hand-written tests.

### Prepared statements: the 6th run can be the slow one
asyncpg prepares every statement. After 5 runs PostgreSQL may switch to a GENERIC plan (made without the actual values) and keep it. Our DELETE's generic plan was made while `sessions` was small and never analyzed, and it got slower as the table grew: 2 ms, then 193 ms, then 650 ms. An `EXPLAIN` in psql showed nothing wrong, because it plans fresh each time. What found it was timing each run of the statement inside the job. The fix for a batch statement whose best plan depends on its values: `SET LOCAL plan_cache_mode = force_custom_plan`. Planning costs well under a millisecond, and the statement runs a few times a minute.

### Every index is paid for on every insert
Two indexes for the timeline cost ingestion about 2–8 % (two more index entries per event). The partial one (`WHERE user_id IS NOT NULL`) costs nothing for anonymous events. Measure before and after: the noise between two runs was about 2 %.

### Keyset pages across partitions
`(ts, id) < (cursor_ts, cursor_id)` with `ORDER BY ts DESC, id DESC`: no OFFSET, no repeats, and `id` breaks ties between events of one batch. The cursor's day also goes in as `event_date <= …`, so PostgreSQL skips later partitions without opening them.

## Phase 4: Rollups and Insights

### Pre-count what people ask, not what you store
A dashboard asks the same few questions all day: events per hour, unique people per day, active users. Each answer over raw events reads every event of the range. A rollup table keeps the answer's pieces (one row per hour per event name, one per person per day), so a 30-day chart reads hundreds of rows instead of millions. The raw events stay the source of truth; the rollups can always be rebuilt from them.

### Counts add up, uniques don't
37 purchases at 14:00 and 12 at 15:00 are 49 purchases: an hour table answers days, weeks and months by summing. 30 buyers at 14:00 and 20 at 15:00 could be anything from 30 to 50 people. So unique people keep one row per person per day, and a week is `COUNT(DISTINCT person)` over 7 days of rows, never a sum of 7 daily counts.

### Additive rollups make late events easy
Every rollup here is a SUM (`+ n` on conflict) or a SET (insert the row if it's missing). Both give the same result whatever order the events arrive in. So a phone offline since Monday that comes back on Thursday just adds to Monday's buckets. Nothing is re-opened or recomputed. (Phase 3's sessions were the opposite case: an island can't be patched.)

### A downstream job follows the upstream watermark
The rollups need each event's person, which the people job decides. So the rollup job never reads past the people job's watermark. Two watermarks, one chasing the other, both committed with their own work.

### One scan, several tables: data-modifying CTEs
`WITH new AS (SELECT …), a AS (INSERT … SELECT FROM new), b AS (INSERT … SELECT FROM new) SELECT …` reads the window's events once and writes three tables in ONE statement. PostgreSQL runs each data-modifying CTE exactly once, even if the final SELECT doesn't mention it.

### Local days are a storage decision
"Today" in Karachi starts at 19:00 UTC; in Kolkata at 18:30 UTC. UTC hours can't be summed into Kolkata days. So the rollups store the project's wall-clock hour and day (`ts AT TIME ZONE p.time_zone`, a TIMESTAMP without a zone). The price: changing a project's time zone means counting it again (a rebuild request, served by the worker in one transaction).

### GROUP BY ROLLUP: per-bucket and total in one query
`GROUP BY ROLLUP (bucket)` adds one extra row with `bucket = NULL`: the same aggregate over everything. For COUNT(DISTINCT) that's exactly what's needed, because the total can't be computed from the buckets.

### Sliding windows without COUNT(DISTINCT) per window
DAU/WAU/MAU the obvious way joins every day to its 30 days before and counts distinct people: every person-day is read 30 times. The sweep instead gives each person-day a +1 where its window starts and a −1 where it ends (or where that person's next active day takes over). A running `sum() OVER (ORDER BY day)` of the changes is then the number of people inside each window. Every row is read once, and it's tested against the obvious way.

### HyperLogLog: count distinct without remembering
Hash each id; the longest run of leading zero bits says roughly how many different ids were hashed (a run of 20 needs about a million). Redis keeps 16,384 such maximums in 12 KB (less while small), with ~0.8 % standard error. Two sketches merge by taking the larger register of each pair, so `PFCOUNT` of 7 day keys is the week's distinct ids, with no double counting. What it can't do: list the ids, remove one, or know that two ids are the same person.

### Exact and approximate answer different questions
The exact count is of PEOPLE (installs merged on login), a few minutes behind, for any day. The approximate one is of distinct IDS, live, for the last month. Someone who logs in today counts twice in the live number (their install and their user id). Each is right for its use: the live tile on the dashboard, the report that people compare month to month.

### A breakdown must count what the chart counts
"Purchases by plan" reads raw events, because a property's values can't be known in advance. If it read every event while the chart reads the rollups, the segments would add up to more than the bar (the last 2 minutes of events). So the breakdown is limited to `received_at <= the rollups' watermark`, and a test checks that the segments add up to the total.

### Rollups don't help every question equally
On 10M events, counts got 1,600× faster and unique people only 4–7×. A count collapses into one row per hour; "who" can only collapse into one row per person per day. Before adding a rollup, compare its size with the events it replaces: `rollup_daily_event_people` is 1.6× fewer rows and 23 % of the events' disk, worth it for a 4–6× faster chart, but only just.

### Try the obvious speed-ups, then keep what the numbers keep
For the slow people query I tried a hash DISTINCT (slower), joining only merged people (no change) and more `work_mem` (17 %). None went in. For DAU/WAU/MAU, counting starts and ends per day instead of a UNION ALL of change rows saved 20 %, with the same answers, so that one went in. Every variant was checked to give identical results before its time counted.

---

## Phase 5: Funnels, Retention and the Live View

### A funnel question has more than one honest answer
"Opened, then viewed pricing, then bought, within a day" sounds exact. It isn't until you decide: does the same step twice count? Does a second try on Tuesday replace Monday's? Must steps be strictly later, or can two events at the same millisecond chain? TrackLite's answer: every step-1 event starts an attempt, steps must be strictly later and inside the window (its end included), and each person counts once, at their furthest attempt. Write the rule down first (`app/domain/funnels.py`, plain Python), then make the SQL agree with it.

### Keep only the attempt that can still win
Trying every start is O(starts × events) per person. But a LATER start has more of its window left, so whatever an earlier attempt at the same step could still reach, the later one can reach too. So at each step only the latest start matters, and one pass in time order is enough (ClickHouse's `windowFunnel()` does the same).

### Arrays as sortable tuples
An attempt is stored as an array of its step times: `[09:00, 09:05]`. PostgreSQL compares arrays element by element, so `max(path)` picks the latest START in one aggregate. The same array then gives the time between steps for the median. Data shaped for the comparison you need saves a self-join.

### Window frames say exactly which rows are "before"
"This person's events strictly earlier than this one" is `max(path) OVER (PARTITION BY person ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL '1 microsecond' PRECEDING)`. A frame ending at `CURRENT ROW` would also see other events at the same moment, and two events in one millisecond would chain into two steps. Switching it on purpose fails two hand tests and the Hypothesis test.

### The same frame, ten times slower
I first wrote "strictly earlier" as `… AND CURRENT ROW EXCLUDE GROUP`: the same rows. On 10M events the funnel took 101 s, 94 s of it in the two window functions. With a frame EXCLUSION, PostgreSQL can't keep a running aggregate: it recomputes `max()` over the whole frame for every row, which is quadratic in a person's events (and analytics data always has a few very active users). With an offset frame end and an unbounded start the frame only grows, so `max()` is kept running: 11 s, the window functions 3 s. `EXPLAIN ANALYZE` showed where the time went; the 7-day test (6 s) had hidden it.

### When the planner guesses wrong, fix the guess
PostgreSQL can't look inside a JSON filter, so it assumes `properties @> filter` keeps 0.1 % of rows. It planned for 2,588 funnel candidates, got 4.1M, and looked up each one's person with an index probe (8M probes, 3.5 s). Turning nested loops off would fix this query and hurt the next one (a rare funnel in a huge project). Instead, `CASE WHEN filter = '{}' THEN true ELSE properties @> filter END` gives the planner a guess it can work with (128k rows), and it picks hash joins by itself: 10.1 s → 7.5 s. Compare `rows=` (estimated) with `actual … rows=` in EXPLAIN ANALYZE: a factor of 1,000 between them is the bug.

### Hypothesis: a generator finds the cases you didn't think of
The hand tests cover the cases I imagined. A Hypothesis test generates random event streams (same moments, repeated steps, merges, edges of the window and of the range) and checks the SQL against the Python rule. It shrinks a failure to the smallest stream that still fails. It found a bug in my TEST first: every example used the same arrival time, so the people job's watermark had already passed it.

### Random data must make the edges likely
My first Hypothesis test caught NONE of the four funnel bugs I planted: random minutes over two days almost never put two events at the same moment, or a step exactly at the window's end. Putting times and windows on a 2-hour grid, and giving each person 20–60 events instead of a few, made those cases common. Then it caught all four, from an empty Hypothesis database, in 7 seconds. A property test is only as good as the inputs it's likely to generate; plant bugs to find out.

### A surviving mutant can mean dead code
Removing the funnel's `COALESCE(merged_into_id, …)` broke no test, and no test COULD break: a merge re-points the install's identity to the kept person, so live events never reach a merged-away one. The fix was deleting the line (one join fewer over millions of rows), not writing a test. The same COALESCE in retention is needed, because rollup rows keep the person id they were written with, and its mutant fails 8 tests.

### A race test that can't race proves nothing
The test for the hub's lock passed without the lock. On an open connection, redis-py's SUBSCRIBE writes to the socket and returns without ever yielding to the event loop, so nothing could interleave. A race needs a real wait between the check and the act: a slow network. The test now makes each SUBSCRIBE take 50 ms and starts from a fresh hub, and it fails without the lock.

### Retention periods belong to the person, not the calendar
"Day 1" for someone who started at 23:50 is the next day, ten minutes later. For weeks the choice matters more: counting calendar weeks would put a Sunday starter's Monday visit in "week 1". TrackLite counts each person's periods from their own first day, and names the cohort after its calendar day or week.

### Say whether a number can still change
A retention cell for a period that's still running looks like a drop. `complete: false` tells the dashboard to draw it differently, and periods that haven't started for anyone aren't sent at all (a 0 % there would be a lie).

### Pub/sub is fire-and-forget, and that's the right tool here
Redis PUBLISH delivers to whoever is subscribed RIGHT NOW and keeps nothing. That's wrong for data (a Stream or the database is for that) and right for a live view: a viewer who wasn't there doesn't want history, and the events are safely in PostgreSQL already. Publishing happens after the COMMIT, so the live view never shows an event that later rolled back.

### One subscription per process, a queue per viewer
A Redis connection per open dashboard would run out of connections. The hub keeps ONE pub/sub connection per API process, subscribes to a project's channel when its first viewer arrives, and fans messages out to small per-viewer queues. A slow viewer's queue fills and it loses the NEWEST messages (counted in `skipped`), never slowing ingest or the other viewers.

### A streaming response must not hold a database connection
FastAPI keeps a dependency's session open until the response ends, and an SSE response may last an hour. 100 open dashboards would take every connection in the pool. The live route checks access, then closes its session before it starts streaming; a real-server test checks `pool.checkedout() == 0` while the stream is open.

### Sampled is fine if you say so
A project ingesting 5,000 events a second can't show all of them on a phone. The stream shows at most 50 a second and sends `skipped` with every message. A live view is for "is it working?"; the counts are in the charts.

### Don't publish into the void
PUBLISH answers with the number of subscribers it reached. When that's 0, this process skips publishing for that project for 2 seconds. A busy project nobody watches then costs one PUBLISH every 2 s, not one per batch. The price, written down: a new viewer may miss up to 2 s of events.

### An asyncio race needs an `await` between check and act
Two first viewers of a project: both see "no viewers yet", both SUBSCRIBE, and the second replaces the first's viewer set. In asyncio that only happens if there's an `await` between the check and the write (the SUBSCRIBE is one). The hub's `asyncio.Lock` closes it, and `asyncio.gather` of two subscribes is a test that fails without the lock.

## Phase 6: Data Lifecycle and Governance

### Privacy rules belong before the first write
Scrubbing "later" means the email sat in PostgreSQL, in the WAL, in backups, in Redis' live channel and on a dashboard first. TrackLite applies the PII rules inside ingestion, before the INSERT and before the PUBLISH. There is no copy of the raw value anywhere to clean up.

### A hash of a guessable value is not anonymous
`sha256("sara@example.com")` is the same everywhere: hash a list of emails and you get them back. An HMAC keyed with a secret per project (`pii_salt`, 32 random bytes, a different one for every existing project thanks to a volatile server default) keeps the useful part (the same value gives the same hash, so counts and funnels still work) and removes the dangerous one. The data request's `subjectHash` uses the same key for the same reason.

### Normalize before you hash
"Sara@Example.com " and "sara@example.com" are one person, and without strip + lower they'd be two hashes. Decide the normal form once, in one function.

### A schema for data you don't control
The app sends whatever its code sends. A tracking plan is the contract, and the modes are a migration path: OFF, then FLAG (store, count what's wrong, show it), then BLOCK once the numbers are clean. BLOCK rejects with a final code, so the SDK drops the event instead of retrying it forever.

### Count where it's cheap, keep where it's queryable
A buggy release can produce thousands of identical violations a second, all into one row. HINCRBY in Redis takes them without a lock; the worker copies running TOTALS every minute (an overwrite, so running it twice is harmless), and deletes a day's key only 10 minutes after the day ended. The same pattern as Phase 2's ingest stats, reused.

### Archive what can no longer change
A day is "closed" when ingest can no longer accept an event for it (31 days, plus a day of margin). Before that, an archive could miss a late event. After it, the archive is final, so the job writes each day once and keeps a watermark of how far it got.

### Write to a temporary name, then rename
A crash halfway through writing leaves `day.ndjson.gz.tmp`, never a half file under the real name. `fsync` before `os.replace`, so the rename never points at data that's still only in memory. gzip's header has a timestamp: `mtime=0` makes the same day give the same bytes (and the same sha256) every time.

### DROP vs DELETE
DELETE reads every row, marks each one dead, writes WAL for each, and leaves the table its full size until VACUUM. DROP removes a file. Partitioning by day is what makes DROP possible, but only for a day no project still needs; a shorter retention for one project still means a DELETE of its rows (docs/PHASE_6_SUMMARY.md has the numbers).

### DETACH CONCURRENTLY can't run in a transaction
Plain DETACH locks the parent and every INSERT waits. DETACH ... CONCURRENTLY doesn't, but it runs as two transactions of its own, so it needs an autocommit connection, and it waits for every transaction that might still see the partition (an idle-in-transaction session blocks it for ever: the tests avoid them). If it's interrupted the partition is left "detach pending", and `DETACH PARTITION ... FINALIZE` finishes it.

### A session-level advisory lock for a job that isn't one transaction
`pg_advisory_xact_lock` ends with the transaction. The retention job is many transactions plus DDL outside any transaction, so it holds `pg_advisory_lock` on one dedicated connection and unlocks in `finally`. If the process dies, the connection closes and the lock goes with it. The first version of my lock test let the session return its connection to the pool WITH the lock still held, and the next test silently skipped: a session lock belongs to a connection, not to a session object.

### Before deleting, prove the copy is complete
The DELETE must remove exactly the number of events the archive holds, and before a DROP the partition is counted per project. A mismatch stops the job. It "can't happen" by the rules, which is exactly when a check is cheapest to add and most valuable to have.

### Claim early, never late
`events_kept_from` tells the rollup rebuild which days it can still recount. It is moved BEFORE anything is deleted, under the rollups' lock. Claiming a day gone too early is harmless (the rebuild keeps its old rows); claiming it late would let a rebuild delete rows it can't recount.

### Erasure is about a person, not an id
"Delete user-42" means the person: every install, every anonymous history merged into them, their sessions and rollup rows, and their lines in the archives. It also means NOT deleting another user's events on their shared tablet. The identity graph from Phase 3 answers both, read backwards.

### Aggregates without a person can stay
After a DELETE, `rollup_hourly` still says "41 purchases at 14:00" and the HyperLogLog sketches still hold the bits she set. Neither can be traced back to her or have her removed, and neither is personal data. The rows that name her are what go. Write this decision down: someone will ask.

### SKIP LOCKED: a job queue in a table
`SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` gives each worker a different row and never makes one wait for another. Without SKIP LOCKED the second worker waits for the first's lock, then finds the row taken. That's correct but slow, and a test can't see it unless it checks the time: mine holds a row locked and demands the worker finish in 5 seconds.

### A retry belongs to the next run
My first retry loop re-took a failed request immediately and burned all 3 attempts in milliseconds. A disk that's full now is still full a millisecond later. Each run tries a request at most once; the next attempt is a minute away.

### Don't parse what you can rule out
Rewriting an archive without one person's lines parsed every line as JSON. A line can only be theirs if it contains `"userId":"sara"` or `"anonymousId":"<one of her installs>"` as exact bytes (the writer controls the format), so other lines are copied byte for byte and a file without a match isn't rewritten at all. The check must match the field, not just the value: a property that happens to contain "sara-phone" is not hers.

### A shared parameter gets ONE type
`CAST(:day AS date)` and `CAST(:day AS timestamptz)` in one statement: PostgreSQL gives `:day` one type, from the subquery it analyses first (timestamptz). asyncpg then sent a Python `date` as LOCAL midnight, 19:00 UTC the day before on a machine in UTC+5, so the measurement script's `event_date` was one day early for 19 of every 24 rows. It hid in Phase 4 because the neighbouring partitions existed; Phase 6's script created only the days it needed and failed with "no partition". Pass a timezone-aware datetime, and be suspicious of a parameter used twice.

## Phase 7: SDK Control Plane and Ingestion Health

### A remote config is a contract you can't take back
Every app ever shipped keeps reading `GET /v1/config` for years. So the answer only ever GROWS: a new field (`version`) is fine because every SDK ignores what it doesn't know, and renaming or removing one would need `/v2`. The test that proves it decodes today's answer with a model that knows only Phase 1's six fields, and the contract file carries two made-up future fields that the SDKs' own tests must survive. Android analogy: `ignoreUnknownKeys = true` in kotlinx.serialization is not a convenience, it's the deal.

### Store what was set, read as defaults + stored
A version row keeps the settings as JSON, and reading it starts from the DEFAULTS and lays the stored values over them. A setting added next year then simply has its default for every project that saved its config before, with no data migration. It's how `prefs[KEY] ?: DEFAULT` already works on Android.

### Append-only versions instead of an UPDATE
Saving the config never updates a row: it inserts version N + 1. The current one is the newest (`ORDER BY version DESC LIMIT 1` on the primary key), and the older rows are the history ("who switched the kill switch off at 10:02?") for free. The version number is taken under the project's row lock, otherwise two saves read the same N. A save that changes nothing makes no version, so no ETag changes and no phone downloads anything.

### Sample people, not events
"Keep 10 % of events" cuts every journey into random pieces: a funnel sees step 1 without step 2. Deciding per INSTALL keeps each person whole. The decision must be deterministic (a hash, not `random()`), the same on every platform (lower-case first: iOS writes UUIDs in capitals), and NESTED: `bucket < rate × 2^32` means raising the rate only adds installs. `× 2^32` is exact in floating point, so Kotlin, Swift and Python agree to the last install; shared test vectors prove it.

### Enforce on the server what must hold for old clients
The kill switch and blocked events reach a 7B SDK at its next config check, and never reach an app built before 7B. The server checks both in ingestion too (within 30 s, through the same policy cache), as normal REJECTED results, so every SDK drops those events instead of retrying. Sampling can't be enforced there (the server can't tell a skipped install from an old SDK), and doesn't need to be.

### Cache the "no" too
After a rotation the OLD key lives on in every copy of the old app version, and each of their requests used to cost a SELECT that found it revoked. A refused key is now cached for the same 60 s as a good one: one lookup per key per process per minute, however many phones. Only keys that EXIST are cached as refusals, so a flood of made-up keys can't fill the cache.

### A cache entry must not outlive what it caches
A key with an `expiresAt` is remembered only until that moment, not for the usual 60 s. Otherwise a rotated key would keep working up to a minute past its deadline on every process. The test caches the key one second before the expiry and is refused one second after.

### An error message is part of the product
"Missing or invalid write key" is the right answer for a guess. For a key that WAS valid, "this key expired after a key rotation: ship the current key" is the developer's next step, and telling them leaks nothing: only someone holding a real key can see it, and 192 random bits can't be guessed either way. Same code (`INVALID_WRITE_KEY`, terminal), better words.

### Histograms add, percentiles don't
Freshness ("how late do events arrive?") is kept as 8 counters per minute (≤ 1 min, 5 min, … 7 days, older). Two minutes' histograms simply add, so a week is a SUM. A p95 per minute could never be combined into a p95 per week. The price, knowing the p95 only to a bucket ("within 1 hour"), is the precision a health screen needs.

### Compare with the same hour last week
Analytics traffic has a daily AND a weekly rhythm: Sunday morning is not Saturday morning. A drop is judged against the same hour seven days earlier, only when that hour had enough events to judge (100), and only when "more than half" is gone. A threshold of exactly half is not an alert, and a quiet app's 3 instead of 8 is noise.

### Never alert on data that hasn't arrived
The counts reach PostgreSQL 2–3 minutes after each minute ends, later if the worker was down. Judging an hour whose minutes still wait in Redis would report a "drop" that's only a delay. The job skips such an hour and checks it next run (it looks at the last 3 hours, and the alert table's UNIQUE (project, hour) keeps it from reporting anything twice).

### A changed primary key is invisible to autogenerate
`alembic revision --autogenerate` saw the new `sdk_name` / `sdk_version` columns but not that they joined the primary key. The migration drops and re-creates `pk_ingest_stats` by hand, and the downgrade MERGES each minute's per-SDK rows back into one (summing the counts and the rejection codes) before restoring the old key, checked on a throwaway database.

### `rollback()` expires what you loaded
"Nothing changed, so roll back and return the current config" failed with `MissingGreenlet`: the rollback expired the loaded objects (the user, the version row), and reading one again needed IO outside the async context. The fix was not to roll back at all: build the answer from what's already loaded, and let the request's session end (and release the lock) as usual.

### Tell the planner the disk is an SSD
The week-long health query (50,000 rows of one project) ran as a parallel scan of the whole 2.9 GB `ingest_stats` table: ~670 ms, and growing with every OTHER project's rows. PostgreSQL's default `random_page_cost = 4` models spinning disks and priced the index path just above the full scan. With 1.1, the usual value for SSDs and every cloud database, it takes the primary key: ~55 ms, growing only with this project's rows. The health service sets it with `SET LOCAL` (this transaction only); Phase 8 sets it server-wide. And a trap in measuring it: the first 5 executions of a prepared statement get custom plans (the full scan), the 6th a generic one (the index). A median of 15 runs looked fine and hid the slow first calls a real user gets on a fresh connection.

## Phase 8: Production

### One image, many roles
The same Docker image runs as `migrate` (then exits), `seed` (by hand), two `api` replicas and the `worker`: only the command differs. Every container gets ONLY the environment variables Compose lists, never `.env` itself (`.dockerignore`), and runs as a non-root user. Android analogy: one APK, several entry points (an Activity, a Service, a WorkManager worker).

### The proxy is the only door, so it decides what "the client's address" is
Uvicorn trusts `X-Forwarded-For` from anyone (`--forwarded-allow-ips '*'`), which is only safe because the API has no published port AND nginx OVERWRITES the header with the address it saw. Appending (`$proxy_add_x_forwarded_for`) would let a client pick its own address, and a fresh login limit, on every request.

### Retrying a POST is safe exactly when the POST is idempotent
nginx never resends a POST that reached the backend: it can't know whether the first try did something. `/v1/batch` CAN be resent: every event carries its id, and the server answers DUPLICATE for one it already stored. So that one location says `proxy_next_upstream error timeout non_idempotent`: a replica that dies mid-request (the crash test's `recv() failed`) costs the phone nothing. Never for a payment.

### At-least-once + idempotency = an exactly-once effect, and it can be counted
The load test remembers the id of every event it created, the SDKs retry until they hear "stored", 2 % of the answers are thrown away on purpose, and the API replicas are restarted, then killed, mid-run. Afterwards every id is looked up: missing 0, extra copies 0, unknown 0, for 62,114 events (1,254 answered DUPLICATE). The proof is the count, not the design.

### A graceful shutdown makes a rolling restart nearly invisible
`docker restart` sends SIGTERM; Uvicorn stops accepting, finishes what's in flight (10 s at most), exits. nginx's next connect to it is refused, and a refused connect is retried on the other replica by nginx's default rule (the request never reached the API). Result: no SDK saw an error, the slowest batch during the restarts took 112 ms. The `fail_timeout 3s` and the "wait until healthy, then 4 s" between replicas are what keeps nginx from finding NO replica it trusts (RoamReady's finding).

### Find the bottleneck before you fix it
The first flood topped out at ~3,300 events/s. `docker stats`: the API replicas at ~65 % CPU, PostgreSQL at 31 %. Nothing on the server was full, so the limit was the load generator (one Python process). Two clients: 5,900; four: 10,100, with both replicas at 99 % CPU. That is the real ceiling, and it's the API's Python (validation, JSON, the ORM), not the database.

### A latency spike can be the test's own making
p95 was 13 s in the first run, while nginx's own request times never passed 0.7 s. The timeline showed why: every simulated SDK flushed at the same instant when the run ended, 2,000 requests through one client's 200 connections. Real phones don't close the app together. The script now reports the run and the final flush apart: steady-state p99 22 ms.

### Measure the write path before buffering it
The Redis Stream buffer acknowledges ~1.6× faster than INSERT (147k vs 91k events/s in the Linux database), but the API itself tops out near 10k events/s: the database has 9× headroom, and the buffer would speed up a part that isn't slow, while making a 200 mean "in Redis". COPY through a staging table was SLOWER than INSERT for 100-row batches (the temporary table per batch costs more than COPY saves); COPY straight into the table is the fastest and unusable, because one retried event fails the whole batch.

### What a crash loses depends on WHICH crash
Killing the Redis process lost nothing with the append-only file, even with `appendfsync everysec`: Redis writes every command to the file before it answers, and the operating system keeps the bytes. Only a MACHINE crash (or power loss) loses the last second, which a `kill -9` can't show. Without persistence (many managed caches' default) the same kill lost all 41,060 acknowledged batches. PostgreSQL's `synchronous_commit = off` is the same trade inside the database, and it bought 3 % here: with 8 writers, commits already share each WAL flush (group commit).

### macOS fsync isn't Linux fsync
On this Mac, Postgres.app (`wal_sync_method = open_datasync`) doesn't make the drive flush its cache, so a COMMIT is nearly free: plain INSERT ran 208k events/s, and turning off synchronous commit changed nothing. In the Compose database (Linux, a real flush) the same test ran 91k. Benchmark durability where it will run.

### Tracing costs what it records
At the ceiling (4 clients, both replicas at 99 % CPU): 10,163 events/s untraced, 9,963 keeping 1 trace in 10 (-2 %), 9,483 keeping every trace (-7 %). Compose keeps one in ten. The decision is made once at the root and every child follows it (`ParentBased`), so a trace is never half-kept.

### An id that leads nowhere is worse than none
With sampling, an unsampled request still HAS a trace id (it travels on, so its children follow the "no"), and the first Compose run returned it in `X-Trace-Id` on every response: 9 in 10 led to nothing in Jaeger. The header (and the log field) now appear only for sampled traces.

### What a trace must never hold
Spans go to another system, read by other people. The write key is in a header the instrumentation doesn't record; the events are in a body it doesn't record; SQL is recorded with `$1` placeholders, not values; the query string (`?userId=`) is dropped. A test sends a batch full of recognisable values and searches every span for them.

### A fuzzer finds the contract's lies
Schemathesis sent 5,000+ generated requests and found: a person id of 2^63 → 500 (the BIGINT bound existed as a type since Phase 1, Phase 3's routes didn't use it: the same lesson as RoamReady's); `results[i].id` documented as required but left out; `?to=0` accepted as 1970-01-01 and `samplingRate: false` as 0.0 (Pydantic's lax mode: a bool is a number, a number is a timestamp). The fix for the config was not plain `strict=True`, which then refused `900.0`, a valid JSON integer (the fuzzer's next finding): a JSON number of either spelling, never a bool or a string. What's left in the baseline are business rules no schema can say (the last owner, date-range limits, IANA time zones).

### A partition count is a planning cost, and a cast can hide the key
Ten million events in 38 daily partitions, then 370 more (empty) for 400 days of retention: the queries that filter on `event_date` didn't move; the ones that don't (the jobs' "received since the watermark", a person's timeline) went from 0.5 ms to ~55 ms of PLANNING each, and the jobs ran a third slower. The bound comes from the data's own rules (an event is at most 31 days older and 24 h newer than its arrival). The first try, `CAST(:after AS date) - 32` in SQL, planned in 57 ms all the same: a timestamptz → date cast depends on the session's time zone, so the planner may not use it (only the executor prunes, after planning everything). The same days computed in Python and sent as `date` parameters: 1.5 ms. Android analogy: a `WHERE` that Room can't match to an index because the column is wrapped in a function.
