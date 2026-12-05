"""
The SDK API's shapes (under /v1): what the Android and iOS SDKs read.

Phase 1: GET /v1/config. Phase 2 adds POST /v1/batch.

FORWARD COMPATIBILITY
An app built today keeps running for years with today's SDK. So:
  - the server may ADD fields to these answers at any time; the SDKs must
    ignore fields they don't know (kotlinx/org.json and Codable do, as
    long as the DTO doesn't demand every key);
  - the server must never RENAME or REMOVE one, or change its meaning:
    that needs /v2.
"""

from pydantic import Field

from app.schemas.common import CamelModel


class SdkConfigResponse(CamelModel):
    """
    GET /v1/config: settings the server can change without an app release.

    Phase 1 answers the same defaults for every project (they match the SDKs'
    own defaults, so nothing changes yet). Phase 7 lets an OWNER change them
    per project: the kill switch, sampling, blocked events.
    """

    enabled: bool = Field(description="false = the kill switch: the SDK stops collecting and sending, and drops its queue.")
    batch_size: int = Field(ge=1, le=100, description="Events per POST /v1/batch (the server accepts at most 100).")
    flush_interval_seconds: int = Field(ge=60, description="How often the SDK sends in the background (Android needs >= 900 for periodic work).")
    sampling_rate: float = Field(ge=0, le=1, description="Share of INSTALLS that send events (1.0 = all). Decided per install, so a person is in or out consistently.")
    blocked_events: list[str] = Field(description="Event names the SDK must drop before queueing them.")
    session_timeout_seconds: int = Field(ge=60, description="Time in the background after which the next event starts a new session (Phase 2).")
