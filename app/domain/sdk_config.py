"""
The SDK config: settings the server sends to every SDK (GET /v1/config).

Phase 1: one set of DEFAULTS for every project. They equal the SDKs' own
defaults today (TrackLiteConfig: batchSize 20, flush every 15 minutes), so
the first SDK that reads this endpoint (Android/iOS 7B) behaves exactly as
before. Phase 7 stores an OWNER's changes per project (kill switch, sampling,
blocked events) and merges them over these defaults.

Plain functions and constants, no database: the "domain" layer
(Android analogy: the pure Kotlin in your domain module, no Room, no Retrofit).
"""

from app.schemas.sdk import SdkConfigResponse

DEFAULT_BATCH_SIZE = 20
DEFAULT_FLUSH_INTERVAL_SECONDS = 15 * 60  # Android's WorkManager can't run periodic work more often
DEFAULT_SESSION_TIMEOUT_SECONDS = 30 * 60  # the usual analytics definition (Google Analytics, Amplitude)


def default_sdk_config() -> SdkConfigResponse:
    return SdkConfigResponse(
        enabled=True,
        batch_size=DEFAULT_BATCH_SIZE,
        flush_interval_seconds=DEFAULT_FLUSH_INTERVAL_SECONDS,
        sampling_rate=1.0,
        blocked_events=[],
        session_timeout_seconds=DEFAULT_SESSION_TIMEOUT_SECONDS,
    )
