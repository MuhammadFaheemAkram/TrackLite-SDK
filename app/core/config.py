"""
Application settings, loaded from environment variables or the `.env` file.
(Carried over from RoamReady; settings for later phases arrive with them.)

Android analogy: BuildConfig / local.properties. Values that change per
environment (dev, test, production) live here, never hard-coded in the code.
"""

from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# app/core/config.py -> go up 3 levels to reach the project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


class Settings(BaseSettings):
    """Each attribute is read from the env variable with the same (upper-case) name."""

    app_name: str = "TrackLite API"
    app_version: str = "0.8.0"  # 0.<phase>.0: shown in /docs

    # Log every SQL statement. Turn on while learning to SEE what the ORM sends.
    sql_echo: bool = False

    # Required (no default): the app refuses to start without it.
    # postgresql+asyncpg://... = PostgreSQL through the ASYNC driver.
    database_url: str

    # Only needed by the test suite.
    test_database_url: str | None = None

    # Connection pool: in an async app, THE limit on concurrent database work
    # (see app/core/database.py).
    db_pool_size: int = 10
    db_max_overflow: int = 10
    # How long a request may WAIT for a free connection before giving up (503).
    db_pool_timeout_seconds: float = 10

    # TWO API SURFACES (docs/ROADMAP.md, "Two kinds of credentials"):
    #   /api/v1/...  the DASHBOARD API: people (JWT logins) manage projects and,
    #                from Phase 4, ask questions about the data
    #   /v1/...      the SDK API: apps (write keys) send events and read their config
    # The SDK paths are short and separate on purpose: one day they could move
    # to their own host (ingest.tracklite.dev) and scale on their own.
    api_v1_prefix: str = "/api/v1"
    sdk_v1_prefix: str = "/v1"

    # --- Authentication of dashboard users (as in every earlier project) ---
    # Signs the access tokens. Required, at least 32 characters.
    jwt_secret_key: str = Field(min_length=32)
    jwt_algorithm: str = "HS256"
    access_token_expire_minutes: int = 60
    refresh_token_expire_days: int = 30

    # How many Argon2 hashes may run at the same time (Evently Phase 2's
    # measurement: about CPU cores / 4).
    password_hash_concurrency: int = Field(default=2, ge=1)

    # Used by scripts/seed_demo_data.py: every seeded account logs in with it.
    demo_user_password: str | None = None
    # The demo project's write key. The seed stores only its SHA-256 hash; the
    # sample apps keep the plain key in their own untracked config files.
    demo_write_key: str | None = Field(default=None, pattern=r"^tl_live_[A-Za-z0-9_-]{20,64}$")

    # --- Rate limits for the dashboard logins, requests per minute ---------
    rate_limit_enabled: bool = True
    login_limit_per_ip_per_minute: int = Field(default=20, ge=1)
    login_limit_per_email_per_minute: int = Field(default=5, ge=1)
    register_limit_per_ip_per_minute: int = Field(default=10, ge=1)

    # --- Write keys (app/core/write_keys.py) --------------------------------
    # How many write keys a project may have ACTIVE at the same time. Two is
    # what rotation needs: the new key ships in the next app release while the
    # old one keeps working for people who haven't updated yet.
    max_active_write_keys: int = Field(default=2, ge=1, le=10)
    # Each API process remembers a key it has checked for this long, so most
    # SDK requests cost no database query. The price: a REVOKED key keeps
    # working on a process for up to this long.
    write_key_cache_seconds: int = Field(default=60, ge=0)
    # last_used_at is written at most this often per key (not on every request).
    write_key_touch_interval_seconds: int = Field(default=3600, ge=1)

    # --- GET /v1/config ------------------------------------------------------
    # How long the SDK may reuse its copy before asking again (with If-None-Match).
    sdk_config_max_age_seconds: int = Field(default=300, ge=0)

    # --- Redis (Phase 2) -----------------------------------------------------
    # Database 8 is TrackLite's (the tests use 11). The other backends use 0,
    # 2, 4, 6 and 12-15.
    redis_url: str = "redis://localhost:6379/8"

    # --- POST /v1/batch (Phase 2) --------------------------------------------
    # The most events in one request. The SDKs send 20 by default; 100 gives
    # room for a phone catching up after days offline.
    max_events_per_batch: int = Field(default=100, ge=1, le=1000)
    # The body, AFTER gzip is undone. 100 events of ~2 KB fit with room to spare.
    max_batch_bytes: int = Field(default=512 * 1024, ge=1024)
    # CLOCK SKEW: events are kept if their corrected time is at most this old...
    max_event_age_days: int = Field(default=31, ge=1, le=31)
    # ...and at most this far in the future.
    max_event_future_hours: int = Field(default=24, ge=1)

    # Rate limit per write key: a TOKEN BUCKET (app/core/token_bucket.py).
    # Each event costs one token; the bucket refills at `rate` per second and
    # holds at most `burst`. So a key can send 10,000 events at once after a
    # quiet spell, and 2,000 a second for as long as it likes.
    ingest_rate_limit_enabled: bool = True
    ingest_events_per_second: float = Field(default=2000, gt=0)
    ingest_burst_events: int = Field(default=10_000, ge=1)

    # Daily partitions of `events` (app/services/partitions.py): kept ready
    # this many days ahead of today. The past is covered back to
    # max_event_age_days (older events are refused anyway).
    partition_days_ahead: int = Field(default=7, ge=2, le=60)

    # --- Worker (arq, Phase 2) ------------------------------------------------
    worker_max_jobs: int = Field(default=10, ge=1)
    worker_shutdown_wait_seconds: int = Field(default=30, ge=1)

    # --- People and sessions (Phase 3, app/services/derive_service.py) --------
    # An ingest transaction is cut off by PostgreSQL after this long
    # (SET LOCAL transaction_timeout). It normally takes milliseconds.
    ingest_transaction_timeout_seconds: int = Field(default=20, ge=1)
    # The worker only reads events received at least this long ago, so no
    # batch that is still being written can commit BEHIND its watermark.
    # Must exceed two ingest transactions (the missing-partition retry) plus
    # some clock difference between servers: checked below.
    derive_lag_seconds: int = Field(default=120, ge=1)
    # One chunk = one transaction: at most this many events...
    derive_chunk_events: int = Field(default=5000, ge=1)
    # ...received within at most this much time (keeps each query to a
    # small slice of the BRIN index on received_at, even in a big backlog).
    derive_window_minutes: int = Field(default=10, ge=1)
    # Chunks per job run (the job runs every minute and continues next time).
    derive_max_chunks_per_run: int = Field(default=20, ge=1)

    # Logging: LOG_JSON=true for servers (one JSON object per line).
    log_level: str = "INFO"
    log_json: bool = False

    # --- Rollups and insights (Phase 4, app/services/rollup_service.py) -----
    # One rollup step aggregates the events received within this much time
    # (in SQL: one GROUP BY per step, no event passes through Python).
    rollup_window_minutes: int = Field(default=60, ge=1)
    # Steps with events per job run (the job runs every minute).
    rollup_max_windows_per_run: int = Field(default=100, ge=1)
    # Live approximate uniques (HyperLogLog in Redis): kept this many days
    # (12 KB per project per day). A month's approximate count needs the
    # 30 days before it, so 62 days answer for the last 32.
    live_uniques_days: int = Field(default=62, ge=31, le=400)
    # The longest range an insights query may ask for, per interval.
    insights_max_hour_days: int = Field(default=31, ge=1)
    insights_max_days: int = Field(default=400, ge=1)
    insights_max_active_days: int = Field(default=92, ge=1)

    # --- Funnels, retention, live view (Phase 5) ------------------------------
    # Funnels read raw events, which are kept 31 days (the partitions).
    funnel_max_days: int = Field(default=31, ge=1)
    funnel_max_window_minutes: int = Field(default=30 * 24 * 60, ge=1)
    retention_max_days: int = Field(default=400, ge=1)
    # The live stream (GET /projects/{id}/events/live, app/core/live_hub.py).
    live_heartbeat_seconds: float = Field(default=15.0, gt=0)
    live_max_events_per_second: int = Field(default=50, ge=1)  # per viewer; the rest are counted as skipped
    live_max_viewers: int = Field(default=500, ge=1)  # per API process
    live_queue_size: int = Field(default=100, ge=1)  # messages waiting for one slow viewer
    live_events_per_message: int = Field(default=20, ge=1)  # per published batch; the rest are counted
    live_quiet_seconds: float = Field(default=2.0, ge=0)  # after a PUBLISH nobody heard, skip publishing this long

    # --- Data lifecycle and governance (Phase 6) -------------------------------
    # Raw events are kept this many days by default (each project can choose
    # 35-400 days: app/schemas/governance.py). Older days are archived to files
    # first (app/services/archive_service.py). Rollups are kept regardless.
    default_retention_days: int = Field(default=90, ge=35, le=400)
    # Where the day archives and the data-request exports are written. On a
    # real server: a mounted volume, or object storage (S3) in a later version.
    archive_dir: Path = PROJECT_ROOT / "var" / "archives"
    export_dir: Path = PROJECT_ROOT / "var" / "exports"
    # An export can be downloaded for this many days, then its file is deleted.
    export_keep_days: int = Field(default=7, ge=1)
    # Each API process remembers a project's tracking plan and PII rules this
    # long (app/core/ingest_policy.py): a change reaches every process within it.
    ingest_policy_cache_seconds: int = Field(default=30, ge=0)
    # A data request RUNNING this long is taken to be abandoned (a worker that
    # crashed) and is tried again.
    data_request_stale_minutes: int = Field(default=15, ge=1)

    # --- SDK control plane and ingestion health (Phase 7) ---------------------
    # The volume alert (app/services/volume_alerts.py): an hour whose stored
    # events fell below this share of the same hour a week earlier...
    volume_alert_drop_ratio: float = Field(default=0.5, gt=0, lt=1)
    # ...when that earlier hour had at least this many (below it, a quiet app's
    # normal ups and downs would raise alerts all night).
    volume_alert_min_events: int = Field(default=100, ge=1)
    # The per-minute ingest stats are kept this long (the volume alert needs 8
    # days; the health screen shows at most 7), the alerts a little longer.
    ingest_stats_keep_days: int = Field(default=35, ge=8)
    volume_alerts_keep_days: int = Field(default=90, ge=1)

    # --- Tracing (Phase 8, app/core/tracing.py) ------------------------------
    # Off by default: no exporter, no instrumentation, nothing to pay. Docker
    # Compose turns it on and sends the spans to Jaeger.
    otel_enabled: bool = False
    otel_exporter_endpoint: str = "http://localhost:4318"
    otel_sample_ratio: float = Field(default=1.0, ge=0, le=1)  # 0.1 = keep one trace in ten

    # --- Docker Compose (Phase 8) ----------------------------------------------
    # The Compose database's password (docker-compose.yml reads it from .env).
    # Declared so .env may hold it: the app itself connects with DATABASE_URL.
    # The load test reads it to count the stored events (scripts/load_ingest.py).
    postgres_password: str | None = None

    @model_validator(mode="after")
    def lag_covers_ingest(self) -> "Settings":
        # A watermark is only safe if nothing can still commit behind it.
        if self.derive_lag_seconds < 2 * self.ingest_transaction_timeout_seconds + 30:
            raise ValueError("DERIVE_LAG_SECONDS must be at least 2 x INGEST_TRANSACTION_TIMEOUT_SECONDS + 30")
        return self

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
    )


# One shared instance: `from app.core.config import settings`
settings = Settings()
