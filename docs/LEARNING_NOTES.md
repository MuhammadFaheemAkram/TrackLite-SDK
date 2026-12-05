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
