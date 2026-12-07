"""
The SDK config: settings the server sends to every SDK (GET /v1/config).

Phase 1 answered one set of DEFAULTS for every project. Phase 7 lets an
OWNER change them per project (PUT /api/v1/projects/{id}/sdk-config):

    enabled                 the KILL SWITCH: false = the SDK stops collecting
                            and sending, and drops its queue
    batchSize               events per POST /v1/batch
    flushIntervalSeconds    how often the SDK sends in the background
    samplingRate            the share of INSTALLS that send (see below)
    blockedEvents           event names the SDK drops before queueing them
    sessionTimeoutSeconds   background time that starts a new session

Every change is a new VERSION (1, 2, 3...; 0 = the defaults, never changed):
the SDK can log "config v7", and the dashboard can show who changed what.

STORED AS "ONLY WHAT WE KNOW", READ AS "DEFAULTS + STORED"
A version row keeps the settings as JSON. Reading one starts from the
defaults and lays the stored values over them. So a setting ADDED in a
later server release simply has its default for projects that saved their
config before it existed: no migration of old rows needed. (Android analogy:
DataStore preferences read with `prefs[KEY] ?: DEFAULT`.)

SAMPLING, DECIDED PER INSTALL
"Send 10 % of events" would cut every person's journey into random pieces:
a funnel would see step 1 without step 2. So the SDK decides per INSTALL
(its anonymousId), once, and the same install always gets the same answer:

    bucket  = the first 4 bytes of SHA-256(lower-cased anonymousId), as an
              unsigned 32-bit number (0 ... 4 294 967 295)
    sampled = bucket < samplingRate x 2^32

Two properties worth having:
  - CONSISTENT: an install is in or out, all of its events together, on
    every app start;
  - NESTED: raising the rate from 0.1 to 0.2 keeps every install that was
    in, and adds new ones (bucket < 0.1 x 2^32 implies bucket < 0.2 x 2^32).
    Lowering it removes installs, never swaps them.

Lower-cased, because iOS writes UUIDs in CAPITALS (UUID().uuidString) and
Android in small letters: the rule must give the same answer for both.
`rate x 2^32` is exact in floating point (a power-of-two scale), so Kotlin,
Swift and Python agree to the last install. tests/fixtures/contract/
sampling_vectors.json holds ids and answers that both SDKs copy into their
tests.

The server does NOT sample: it can't tell an SDK that skipped an install
from one that predates sampling. (A note for a future version: insights
could scale sampled counts back up.) It does enforce the two settings that
are about WHICH data is wanted, so they also hold for old SDKs and for apps
still running with a cached config: see app/services/ingest_service.py.

Plain functions and constants, no database: the "domain" layer
(Android analogy: the pure Kotlin in your domain module, no Room, no Retrofit).
"""

import hashlib
from dataclasses import dataclass, field
from typing import Any

DEFAULT_BATCH_SIZE = 20
DEFAULT_FLUSH_INTERVAL_SECONDS = 15 * 60  # Android's WorkManager can't run periodic work more often
DEFAULT_SESSION_TIMEOUT_SECONDS = 30 * 60  # the usual analytics definition (Google Analytics, Amplitude)

# 2^32: the number of possible buckets.
BUCKETS = 1 << 32


@dataclass(frozen=True)
class SdkSettings:
    """One version of a project's SDK config (what GET /v1/config answers)."""

    enabled: bool = True
    batch_size: int = DEFAULT_BATCH_SIZE
    flush_interval_seconds: int = DEFAULT_FLUSH_INTERVAL_SECONDS
    sampling_rate: float = 1.0
    # A tuple, sorted: the same set of names is always the same value
    # (so the same JSON, so the same ETag).
    blocked_events: tuple[str, ...] = ()
    session_timeout_seconds: int = DEFAULT_SESSION_TIMEOUT_SECONDS
    # 0 = the defaults (nothing saved yet).
    version: int = 0
    # A set, for the ingestion hot path: "is this name blocked?" in O(1).
    blocked_set: frozenset[str] = field(default=frozenset(), init=False, compare=False, repr=False)

    def __post_init__(self) -> None:
        # frozen=True: object.__setattr__ is the documented way to fill a
        # derived field in __post_init__.
        object.__setattr__(self, "blocked_set", frozenset(self.blocked_events))


DEFAULT_SETTINGS = SdkSettings()

# The keys stored in a version row (snake_case: our JSON, not the API's).
_STORED_KEYS = (
    "enabled",
    "batch_size",
    "flush_interval_seconds",
    "sampling_rate",
    "blocked_events",
    "session_timeout_seconds",
)


def settings_to_json(settings: SdkSettings) -> dict[str, Any]:
    """What a version row stores: every setting, without the version (that's its own column)."""
    stored: dict[str, Any] = {}
    for key in _STORED_KEYS:
        value = getattr(settings, key)
        if isinstance(value, tuple):
            value = list(value)
        stored[key] = value
    return stored


def settings_from_json(stored: dict[str, Any] | None, version: int = 0) -> SdkSettings:
    """
    A version row -> the settings: the DEFAULTS, with every known stored
    value laid over them. Unknown keys are ignored (a row written by a newer
    server that was rolled back), missing ones keep their default.
    """
    if not stored:
        return SdkSettings(version=version)
    values: dict[str, Any] = {}
    for key in _STORED_KEYS:
        if key in stored:
            values[key] = stored[key]
    if "blocked_events" in values:
        values["blocked_events"] = tuple(sorted(set(values["blocked_events"])))
    return SdkSettings(version=version, **values)


def same_settings(first: SdkSettings, second: SdkSettings) -> bool:
    """Equal settings, whatever their versions: a PUT that changes nothing makes no new version."""
    return settings_to_json(first) == settings_to_json(second)


# ------------------------------------------------------------------ sampling


def install_bucket(anonymous_id: str) -> int:
    """The install's place among 2^32 buckets: the first 4 bytes of SHA-256(lower-cased id)."""
    digest = hashlib.sha256(anonymous_id.strip().lower().encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big")


def install_is_sampled(anonymous_id: str, sampling_rate: float) -> bool:
    """True = this install sends events. The reference for the SDKs' own copy of the rule."""
    return install_bucket(anonymous_id) < sampling_rate * BUCKETS
