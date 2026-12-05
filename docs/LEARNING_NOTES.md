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
