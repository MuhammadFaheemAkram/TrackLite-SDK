# Phase 1 Summary: Foundation, Dashboard Accounts, Projects and Write Keys

## 🎯 Phase Goal

Stand up the async backend and the two ways of talking to it:
- the **dashboard API** (`/api/v1`) for people: accounts, projects, members and write keys;
- the **SDK API** (`/v1`) for apps, authenticated by a project **write key**, with its first endpoint, `GET /v1/config`.

No events yet: Phase 2 adds `POST /v1/batch`. This phase builds everything that endpoint needs to know "which project is this?".

## 🧱 What Was Implemented

**Foundation (ported from RoamReady, trimmed):**
- config, the async engine, the error shape with `requestId`, the request-id middleware, logging, the injectable clock;
- JWT access tokens + rotating refresh tokens with reuse detection, Argon2 passwords in a thread, the database rate limiter for login and sign-up;
- documented error responses in `/openapi.json`, NUL characters as 422, 405 with a full `Allow`;
- `/health` and `/ready`.
- Removed: PostGIS, devices and push, settings, tracing, the worker. `refresh_tokens` lost its `installation_id` (dashboard sessions have no devices).

**Accounts:** `users` without a global role. `GET/PATCH /me`.

**Projects and members:**
- `projects` (name, IANA `time_zone`, `created_by_id` with `SET NULL`);
- `project_members` (primary key project + user, role `OWNER` / `VIEWER`, a PostgreSQL ENUM). The owner is a member row.
- `POST /projects` creates the project, the OWNER row and the first write key in ONE transaction.
- `app/services/project_access.py`: the one access check. 404 for strangers and unknown ids (the same message), 403 for a role too low, `lock=True` = `SELECT … FOR UPDATE` on the project row before reading the membership.
- Members: add an existing account by email, change a role, remove, leave. The last-owner rule (422 `LAST_OWNER`) is counted under the lock.

**Write keys:**
- `write_keys`: `prefix` (`tl_live_` + 4 characters), `key_hash` (SHA-256, unique), `name`, `last_used_at`, `revoked_at`; a partial index over the active keys.
- `app/core/write_keys.py`:
  - `new_write_key()`: `tl_live_` + `secrets.token_urlsafe(24)` (192 random bits);
  - a shape check before hashing (garbage never reaches the database);
  - `authenticate_write_key()`: a per-process cache (60 s, at most 10,000 entries), one SELECT on a miss, `last_used_at` written at most once an hour (the WHERE repeats the age check), `forget_key()` on revoke;
  - `InvalidWriteKeyError`: 401 `INVALID_WRITE_KEY`, one message for missing / malformed / unknown / revoked.
- At most 2 active keys per project (409 `KEY_LIMIT`), checked under the project lock. Revoke is idempotent and keeps the row.

**SDK API:**
- `GET /v1/config`: the default settings (`enabled`, `batchSize` 20, `flushIntervalSeconds` 900, `samplingRate` 1.0, `blockedEvents`, `sessionTimeoutSeconds` 1800); an ETag from the canonical JSON's SHA-256; `If-None-Match` → 304 with the same headers; `Cache-Control: private, max-age=300`.
- Swagger shows two security schemes: `OAuth2PasswordBearer` (people) and `WriteKey` (apps).

**Seed:** `demo@tracklite.app` (OWNER) and `viewer@tracklite.app` (VIEWER) in "TrackLite Sample" (fixed id `7e1a1c4e-…`, Asia/Karachi), with the write key from `DEMO_WRITE_KEY` (hash only). Running it twice changes nothing.

**Tests:** 55, against a real PostgreSQL test database:

| File | Tests |
| --- | --- |
| test_auth.py | 15 |
| test_projects.py | 8 |
| test_write_keys.py | 7 |
| test_members.py | 7 |
| test_sdk_config.py | 11 |
| test_errors_and_health.py | 7 |

The two race tests (two "create key" at once; two owners demoting each other) wait at an `asyncio.Barrier` between the check and the write. Both were run with the lock removed: they **fail 3 out of 3** times without it, and pass with it. (Before the barrier, the owners race passed even WITHOUT the lock: the first request committed before the second one read.)

**Live check (dev server, port 8012):** demo login → 1 project (OWNER), 2 members; `GET /v1/config` with `DEMO_WRITE_KEY` 200 in 6.4 ms (a miss), then 0.4 ms (the cache), then 304 with 0 bytes; the sample apps' `demo_key` → 401 `INVALID_WRITE_KEY`; `lastUsedAt` filled in; the key appears nowhere in the server log.

## 🧠 Backend Concepts Demonstrated

1. **Machine credentials vs user credentials:** a write key (public-ish, narrow, long-lived) vs a JWT (personal, broad, short-lived).
2. **Hashing bearer secrets:** SHA-256 is right for random keys (nothing to guess); Argon2 is for passwords (people choose guessable ones).
3. **Show once, keep a prefix:** the plain secret exists only in the create answer.
4. **Key rotation with overlap:** two active keys, `last_used_at` as the signal, then revoke.
5. **A read-through cache with a TTL**, and its consistency cost (revocation delay), stated and tested.
6. **Avoiding a write per read:** a throttled `last_used_at`, with the throttle repeated in the UPDATE's WHERE.
7. **Authorization as a row:** roles per project; one access check; 404 vs 403.
8. **Check-then-act races** and the fix: lock the parent row, then count.
9. **Proving a race test works:** a barrier forces the overlap, and the test must fail when the fix is removed.
10. **Content-hash ETags and 304s** for a small, rarely changing document.
11. **Separate API surfaces** (prefixes, security schemes, error codes) for different callers.
12. **Idempotent seeding** with a secret from the environment.

## 🔄 Data Flow

**Create a project:** `POST /api/v1/projects` → JWT → `ProjectService.create`:
1. INSERT the project (RETURNING `created_at`);
2. INSERT the OWNER member row;
3. INSERT the write key (hash + prefix);
4. COMMIT → 201 with the project and the key, in full, this once.

**An SDK asks for its config:** see the README, "One Request, Start to Finish". In short: shape check → SHA-256 → cache or one SELECT → maybe the hourly `last_used_at` → config → ETag → 304 or 200.

**Two owners demote each other:** each request locks the project row first. The second waits; when it gets the lock, it reads ITS OWN role again (now VIEWER) → 403. The project keeps one owner.

## 📁 Important Files

| File | What |
| --- | --- |
| `app/core/write_keys.py` | making, hashing and checking keys; the cache |
| `app/models/write_key.py` | the table, and why a write key is not a password |
| `app/models/project.py` | projects, members, the reporting time zone |
| `app/services/project_access.py` | the one access check, with the lock option |
| `app/services/write_key_service.py` | list / create (limit under lock) / revoke |
| `app/services/member_service.py` | add / change / remove, the last-owner rule |
| `app/api/routes/sdk.py` | `GET /v1/config` with ETag / 304 |
| `app/api/deps.py` | `get_current_user` and `get_write_key` side by side |
| `app/core/http_cache.py` | `content_etag`, `if_none_match_matches`, `not_modified` |
| `scripts/seed_demo_data.py` | the demo project and its key from `.env` |

## 🧩 Important Classes

- **`WriteKey`:** prefix, `key_hash`, `last_used_at`, `revoked_at`; `is_active`.
- **`WriteKeyIdentity`:** what every SDK route gets: `project_id` + `key_id`.
- **`InvalidWriteKeyError`:** 401 `INVALID_WRITE_KEY` (terminal for the SDKs).
- **`ProjectAccess` / `Access`:** `require(project_id, minimum, lock)` → the project and your role.
- **`ProjectMember`:** the (project, user, role) row; the owner is one too.
- **`SdkConfigResponse`:** the SDK's settings; new fields may be added, never renamed.
- **`KeyLimitError`, `AlreadyMemberError`, `LastOwnerError`, `UnknownUserError`:** the new error codes.

## 🎤 Interview Notes

- **"How do mobile SDKs authenticate to an analytics backend?"**
  - A publishable, project-scoped write key in the app. It can only write events.
  - Anything that reads data needs a real user login or a secret server-side key.
- **"Why hash API keys if they're random?"**
  - A leaked database backup shouldn't hand out working keys.
  - SHA-256 is enough because the keys are random; slow hashes are for human passwords.
- **"How do you rotate a key that's baked into apps?"**
  - Allow two active keys, ship the new one, watch the old key's last use, then revoke.
- **"You cache API keys. What happens on revoke?"**
  - Other processes accept it until their entry expires (60 s here).
  - Shorter TTL = more queries. Pub/sub invalidation = instant, but more moving parts.
- **"404 or 403 for someone else's project?"**
  - 404 for strangers (don't confirm it exists), 403 for members whose role is too low.
- **"How do you stop a project losing its last owner?"**
  - Lock the project row, then count owners in the same transaction.
  - And prove it with a test that forces the overlap.

## ✅ Learning Checklist

- [ ] I can explain why a write key can be public and a refresh token can't.
- [ ] I can follow `authenticate_write_key` and say when it queries the database.
- [ ] I know what a revoked key does in the 60 seconds after revocation, and why.
- [ ] I can explain why `last_used_at` isn't written on every request, and why the UPDATE repeats the age check.
- [ ] I can say which routes give 404 and which give 403, and why.
- [ ] I can explain the two-owners race and why the barrier was needed to test it.
- [ ] I can send an `If-None-Match` to `/v1/config` and explain the 304.

## 🔮 Future Improvements

- **A checksum in the key** (like GitHub's tokens): a secret scanner could then verify a found key offline before reporting it.
- **Instant revocation across processes:** publish revocations on Redis pub/sub (Phase 2 brings Redis) instead of waiting for the TTL.
- **A negative cache** for unknown keys, so a flood of random keys can't each cost a SELECT (Phase 2's per-key rate limit covers part of this).
- **Secret (server-side) keys** for reading data from a company's own backend without a person logging in.
- **Email invitations** for members who don't have an account yet.
- **Deleting a project** (and all its events): it belongs with data retention in Phase 6.
