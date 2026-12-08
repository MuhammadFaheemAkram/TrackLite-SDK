# The SDK Contract (`/v1`)

What the TrackLite SDKs (Android and iOS) send, what they get back, and what they must do with each answer. The server side is tested against the exact files in `tests/fixtures/contract/` (`tests/test_sdk_contract.py`); Android 7A and iOS 7A copy those files into their own tests, so both ends check the same bytes.

**Rules that never change inside `/v1`:**
- The server may ADD fields to answers. SDKs must ignore fields they don't know.
- The server never renames or removes a field, and never changes what one means. That would be `/v2`.
- The server ignores fields it doesn't know in requests, so a newer SDK still works against an older server.

---

## Authentication

Every request: `Authorization: Bearer tl_live_…` (the project's write key, from the app's config).

A **401 `INVALID_WRITE_KEY`** is final: the key is wrong, revoked or expired. The SDK stops sending, keeps its queue, and logs one clear message for the developer. Retrying won't help. Log the server's `detail` as it is: since Phase 7 it says when the key was revoked or expired after a rotation ("Ship the app with the project's current write key."), which is the developer's next step.

```json
{"detail": "This write key expired after a key rotation. Ship the app with the project's current write key.",
 "code": "INVALID_WRITE_KEY", "requestId": "…"}
```

**Key rotation (Phase 7).** The owner rotates a key (`POST /api/v1/projects/{id}/keys/{keyId}/rotate`): a new key is created and the old one keeps working until its `expiresAt` (7 days by default). Apps built with the old key get the 401 above from then on. Nothing in the SDK changes; the app ships the new key in its config.

---

## `GET /v1/config`

The settings the server wants this project's SDKs to use. Since Phase 7 the project's owner changes them in the dashboard (`PUT /api/v1/projects/{id}/sdk-config`); each saved change is a new `version`.

```json
{"enabled": true, "batchSize": 20, "flushIntervalSeconds": 900, "samplingRate": 1.0,
 "blockedEvents": [], "sessionTimeoutSeconds": 1800, "version": 0}
```

| Field | What the SDK does |
| --- | --- |
| `enabled` | `false` = **the kill switch**: stop collecting (track() does nothing), stop sending, and **delete the queue**. Check the config again as usual: `true` later turns it back on. |
| `batchSize` | Events per `POST /v1/batch` (1–100). |
| `flushIntervalSeconds` | How often to send in the background (60–86,400). Android's periodic work runs at most every 900 s: smaller values apply while the app is open. |
| `samplingRate` | 0–1: the share of **installs** that send. Decide per install with the rule below; an install that is out tracks nothing (not even into the queue). |
| `blockedEvents` | Event names to drop in `track()`, before they are queued (exact, case-sensitive). |
| `sessionTimeoutSeconds` | Background time after which the next event starts a new session. |
| `version` | Phase 7: 0 = the defaults, then 1, 2, 3… Log it ("config v7") for support. |

- Store the `ETag` and send it back as `If-None-Match`. **304** = nothing changed (no body).
- `Cache-Control: private, max-age=300`: don't ask again within 5 minutes.
- No network or an error: keep using the last stored config (or the defaults).
- **Ignore fields you don't know.** The server adds fields without a new API version. `tests/fixtures/contract/config_response.json` contains two made-up future fields (`minimumSdkVersion`, `remoteFlags`): decode that exact file in the SDK's tests.

**The sampling rule** (the same on both platforms, to the last install):

```
bucket  = the first 4 bytes of SHA-256(UTF-8 of the trimmed, LOWER-CASED anonymousId),
          read as an unsigned big-endian 32-bit integer
sampled = bucket < samplingRate × 2^32
```

Lower-cased, because iOS writes UUIDs in capitals. `samplingRate × 2^32` is exact in floating point, so Kotlin's `Double`, Swift's `Double` and Python agree. Raising the rate keeps every install that was in. A new `anonymousId` (`reset()` on logout) is decided again. `tests/fixtures/contract/sampling_vectors.json` lists ids with their buckets and answers at six rates: the SDKs' tests check their copy of the rule against it.

**The server enforces two of them too**, so old app versions and apps that haven't fetched the new config yet follow them as well (within 30 seconds of the change): while `enabled` is `false` every event is `REJECTED` with **`SDK_DISABLED`**, and a name in `blockedEvents` is `REJECTED` with **`EVENT_BLOCKED`**. Sampling is decided only on the phone.

---

## `POST /v1/batch`

### The request

```json
{
  "sentAt": "2026-12-05T12:00:29.512Z",
  "context": {
    "sdkName": "tracklite-android", "sdkVersion": "1.0.0",
    "appVersion": "1.0", "appBuild": "1",
    "os": "Android", "osVersion": "15",
    "deviceModel": "Pixel 9", "deviceManufacturer": "Google",
    "locale": "en-US", "timeZone": "Asia/Karachi"
  },
  "events": [
    {
      "id": "5b0f8a52-7c1e-4b9a-8f3d-2a6c1e9b7d40",
      "name": "purchase_completed",
      "timestamp": "2026-12-05T12:00:27.981Z",
      "anonymousId": "e3a1c6f0-9d2b-4f57-a8c4-61b0d7e2f913",
      "userId": "user-42",
      "sessionId": "c8d2f1a4-3b6e-4e09-9a75-0f4e2d1c8b36",
      "properties": {"plan": "pro", "price": "9.99"}
    }
  ]
}
```

**Headers:** `Content-Type: application/json`. Gzip is recommended: `Content-Encoding: gzip` (a batch of 100 events shrinks about 10×).

**The envelope:**

| Field | Rule |
| --- | --- |
| `sentAt` | **Required.** The phone's clock when the request is SENT (set it again on every retry). ISO-8601 with an offset. Never a number. |
| `context.sdkName`, `context.sdkVersion` | **Required**, 1–50 / 1–30 characters. |
| `context.*` (the rest) | Optional: `appVersion`, `appBuild`, `os`, `osVersion`, `deviceModel`, `deviceManufacturer`, `locale`, `timeZone`. |
| `events` | A list, at most **100** events. An empty list is allowed (a no-op). |

**Each event:**

| Field | Rule | Rejection code |
| --- | --- | --- |
| `id` | **Required.** A UUID made by the SDK when the event is tracked, stored with it, and sent unchanged on every retry. Upper or lower case (the same event either way). | `INVALID_ID` |
| `name` | **Required.** 1–100 characters: letters, digits, space, `_ . : $ -`; starts with a letter, digit, `_` or `$`. | `INVALID_NAME` |
| `timestamp` | **Required.** When it happened, by the phone's clock. ISO-8601 with an offset (`…Z` or `…+05:00`), milliseconds welcome. Not epoch milliseconds. | `INVALID_TIMESTAMP` |
| `anonymousId` | The install's id (made once, kept until uninstall). 1–200 characters. | `INVALID_EVENT` |
| `userId` | The app's own user id, after `setUserId()`. 1–200 characters. | `INVALID_EVENT` |
| (both missing) | At least one of `anonymousId` / `userId`. | `MISSING_IDENTITY` |
| `sessionId` | Optional, 1–100 characters. | `INVALID_EVENT` |
| `properties` | Optional, flat: at most 50 keys (1–100 characters); values text (≤ 1024 characters), number (integers within ±2^53, finite), `true`/`false` or `null`. No objects or lists. | `INVALID_PROPERTIES` |
| (not an object) | | `INVALID_EVENT` |

No text may contain the NUL character (`\u0000`) or half of a UTF-16 surrogate pair.

### Time: clock skew and the limits

The server corrects the phone's clock: `ts = timestamp + (server's receive time − sentAt)`. A phone 2 hours slow gets its events placed correctly. After correction:
- older than **31 days** → `TOO_OLD`;
- more than **24 hours** in the future → `IN_FUTURE`.

So a phone that was offline for 3 weeks still delivers everything. One offline for 2 months loses what's older than 31 days.

### The project's rules (Phase 6): PII and the tracking plan

The project's owner can set two rules the server applies to every new event. The SDK needs to change nothing for either; it only needs to treat the new code like every other `REJECTED`.

- **PII rules** change what is stored, never the answer. Property keys matching a rule are **removed** (`*password*`, `*token*`, `*secret*` by default) or **hashed** (`*email*`, `*phone*` by default: the value is stored as `h:` + 32 hex characters, the same for the same value in this project). The event is `ACCEPTED`.
- **The tracking plan**, in mode `BLOCK`, refuses events the plan doesn't allow: `REJECTED` with code **`PLAN_VIOLATION`** (an event name not in the plan, a property of the wrong type, a required property missing). A property the plan doesn't list is **removed** and the event `ACCEPTED`. In mode `FLAG` everything is stored and only counted. A number may be sent as text (`"12.5"`), a boolean as `"true"` / `"false"`.

Like every `REJECTED`, `PLAN_VIOLATION` is final: drop the event from the queue. The plan is the app team's own contract; the fix is in the app (or the plan), not in retrying.

### The SDK config (Phase 7): `SDK_DISABLED` and `EVENT_BLOCKED`

Two more final codes, from the project's SDK config (see `GET /v1/config`): **`SDK_DISABLED`** (the kill switch is off: every event of the batch) and **`EVENT_BLOCKED`** (this event name is blocked). An SDK that reads the config never sends such events; older ones get these codes and drop the events like any other `REJECTED`. An event that breaks a basic rule keeps that rule's code (`INVALID_NAME`, `MISSING_IDENTITY`…) even if its name is blocked.

### The answer: 200 with one result per event

```json
{
  "accepted": 2, "duplicates": 1, "rejected": 1,
  "results": [
    {"id": "5b0f8a52-…", "status": "ACCEPTED"},
    {"id": "9e4c2d71-…", "status": "DUPLICATE"},
    {"id": "1f7a3e90-…", "status": "REJECTED", "code": "INVALID_NAME", "message": "name must be …"},
    {"id": "4d8e1f20-…", "status": "ACCEPTED"}
  ]
}
```

`results[i]` is the answer for `events[i]` (same order). `id` echoes what was sent; it is left out when the event had no usable id. `code` and `message` appear only on `REJECTED`.

| Status | What the SDK does |
| --- | --- |
| `ACCEPTED` | Stored. Delete it from the local queue. |
| `DUPLICATE` | An earlier attempt already stored it (the answer was lost). **Treat it exactly like `ACCEPTED`.** It can also come back for a batch the SDK sent only ONCE: since Phase 8 the proxy resends a batch to another server when the first one died mid-request, and the first may already have stored it (a batch is stored in one transaction: all of it or none). |
| `REJECTED` | Refused for good. Delete it from the queue (debug-log the `code`). Sending it again gives the same answer. |

A 200 means the accepted events are **committed in PostgreSQL**. Nothing that was accepted can be lost afterwards.

### Errors for the whole request

| Status | Code | What the SDK does |
| --- | --- | --- |
| 401 | `INVALID_WRITE_KEY` | Stop. Keep the queue. Log it for the developer. |
| 413 | `TOO_MANY_EVENTS`, `PAYLOAD_TOO_LARGE` | Split the batch (e.g. in half) and send the parts. Don't drop events. |
| 415 | `UNSUPPORTED_ENCODING` | A bug: only `gzip` or no encoding. |
| 400 | `INVALID_GZIP` | Corrupted upload: retry once; if it repeats, it's a bug. |
| 422 | `VALIDATION_ERROR` | The envelope is wrong (an SDK bug: no `sentAt`, a number instead of a date, no `sdkName`). Log it; retrying the same bytes won't help. |
| 429 | `RATE_LIMITED` | Wait at least `Retry-After` seconds, then send the SAME batch. |
| 503 | `SERVER_BUSY` | Same as 429. |
| 5xx, network error, timeout | | Retry the SAME batch later with backoff (the SDKs' existing 1, 2, 4, 8 … minutes). The event ids make the retry safe. |

### The rate limit

Per write key: a token bucket of **10,000 events**, refilled at **2,000 events per second**. One event costs one token. A phone sending its backlog after days offline fits easily; only a runaway loop (or many installs flushing at the same second) hits it.

---

## Identity and sessions (what the server does with the ids, Phase 3)

- **`anonymousId`**: made once per install and sent on EVERY event, before and after login. It is what lets the server join a person's pre-login events to their account.
- **`userId`**: sent on every event after `setUserId()`, until `clearUser()`. An event with both ids links the install to the user. When a user id is present, the event belongs to that user, even on another user's install.
- **Recommended:** `setUserId()` also tracks an event named `$identify`, so the link exists even if the app sends nothing else after login.
- **On logout:** `clearUser()` should also start a NEW `anonymousId` (`TrackLite.reset()`, 7B). Otherwise the next person to use the device starts out as the previous user's install. The server never merges two users, so nothing breaks, but their anonymous events land with the wrong person.
- **`sessionId`**: a new one when the app returns after more than `sessionTimeoutSeconds` (from `GET /v1/config`, 1800) in the background. Events without one are grouped by the server at 30-minute gaps instead.
- People and sessions appear on the dashboard 2–3 minutes after the events (the server's worker builds them).

---

## What changes in the SDKs (7A / 7B)

The SDKs' public API stays the same (`track(name, Map<String, String>)`). The internal changes:
- `FakeAnalyticsApi` / `FakeAnalyticsService` → a real client (`HttpURLConnection` / `URLSession`), gzip, the write key from the config.
- Every event gets an `anonymousId` (made once per install) and a `sessionId`.
- Timestamps go out as ISO-8601 strings (iOS: not `JSONEncoder`'s default seconds-since-2001; Android: not epoch milliseconds).
- `sentAt` is set on every attempt, not when the batch was built.
- The per-event results drive the queue: `ACCEPTED` / `DUPLICATE` / `REJECTED` all leave it; whole-request errors follow the table above.
- 7B: `GET /v1/config` with the ETag; the kill switch, blocked events, sampling per install (the rule above, checked against the shared vectors), batch size, flush interval and session timeout from it; unknown fields ignored (checked against `config_response.json`).
