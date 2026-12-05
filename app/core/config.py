"""
Application settings, loaded from environment variables or the `.env` file.
(Carried over from RoamReady; settings for later phases arrive with them.)

Android analogy: BuildConfig / local.properties. Values that change per
environment (dev, test, production) live here, never hard-coded in the code.
"""

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# app/core/config.py -> go up 3 levels to reach the project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


class Settings(BaseSettings):
    """Each attribute is read from the env variable with the same (upper-case) name."""

    app_name: str = "TrackLite API"
    app_version: str = "0.1.0"  # 0.<phase>.0: shown in /docs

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

    # Logging: LOG_JSON=true for servers (one JSON object per line).
    log_level: str = "INFO"
    log_json: bool = False

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
    )


# One shared instance: `from app.core.config import settings`
settings = Settings()
