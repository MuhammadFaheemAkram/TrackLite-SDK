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
