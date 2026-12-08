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

from typing import Annotated

from pydantic import AfterValidator, ConfigDict, Field

from app.domain.events import EVENT_NAME
from app.domain.sdk_config import SdkSettings
from app.schemas.common import CamelModel, EventNameText, JsonInt, UtcDateTime

MAX_BLOCKED_EVENTS = 100
MAX_CONFIG_HISTORY = 50


class SdkConfigResponse(CamelModel):
    """
    GET /v1/config: settings the server can change without an app release.

    Phase 7: an OWNER changes them per project (PUT /api/v1/projects/{id}/sdk-config);
    a project that never did gets the defaults (`version` 0).
    """

    enabled: bool = Field(description="false = the kill switch: the SDK stops collecting and sending, and drops its queue.")
    batch_size: int = Field(ge=1, le=100, description="Events per POST /v1/batch (the server accepts at most 100).")
    flush_interval_seconds: int = Field(ge=60, description="How often the SDK sends in the background (Android needs >= 900 for periodic work).")
    sampling_rate: float = Field(ge=0, le=1, description="Share of INSTALLS that send events (1.0 = all). Decided per install, so a person is in or out consistently.")
    blocked_events: list[str] = Field(description="Event names the SDK must drop before queueing them.")
    session_timeout_seconds: int = Field(ge=60, description="Time in the background after which the next event starts a new session (Phase 2).")
    # Phase 7. ADDED to the answer: SDKs built before it ignore it (the
    # forward-compatibility rule above, tested in tests/test_sdk_control.py).
    version: int = Field(ge=0, description="Phase 7: 1, 2, 3... one per saved change; 0 = the defaults. For logs and support.")

    @classmethod
    def of(cls, settings: SdkSettings) -> "SdkConfigResponse":
        return cls(
            enabled=settings.enabled,
            batch_size=settings.batch_size,
            flush_interval_seconds=settings.flush_interval_seconds,
            sampling_rate=settings.sampling_rate,
            blocked_events=list(settings.blocked_events),
            session_timeout_seconds=settings.session_timeout_seconds,
            version=settings.version,
        )


def _event_names(names: list[str]) -> list[str]:
    """Each a valid event name (the same rule as POST /v1/batch); the list sorted, without repeats."""
    for name in names:
        if not EVENT_NAME.fullmatch(name):
            raise ValueError(f"{name!r} is not a valid event name")
    return sorted(set(names))


class SdkConfigUpdate(CamelModel):
    """
    PUT /api/v1/projects/{id}/sdk-config (OWNER): the WHOLE config.

    Every field is required: a PUT replaces the config, and "I forgot a
    field" must not silently reset it to its default.
    """

    model_config = ConfigDict(extra="forbid")

    # STRICT types (Phase 8): this config reaches every phone, so `false` is
    # not a sampling rate and "100" is not a batch size. Pydantic's lax mode
    # would read false as 0.0 (sampling everyone OUT) and true as 1: found by
    # Schemathesis ("schema-violating request accepted"). A JSON number like
    # 1 is still a valid float, and 900.0 a valid whole number (JsonInt).
    enabled: bool = Field(strict=True)
    batch_size: JsonInt = Field(ge=1, le=100)
    # Up to a day. Android's periodic work runs at most every 15 minutes:
    # a smaller value only applies while the app is open.
    flush_interval_seconds: JsonInt = Field(ge=60, le=86_400)
    sampling_rate: float = Field(ge=0, le=1, strict=True)
    blocked_events: Annotated[list[EventNameText], AfterValidator(_event_names)] = Field(max_length=MAX_BLOCKED_EVENTS)
    session_timeout_seconds: JsonInt = Field(ge=60, le=86_400)

    def to_settings(self) -> SdkSettings:
        return SdkSettings(
            enabled=self.enabled,
            batch_size=self.batch_size,
            flush_interval_seconds=self.flush_interval_seconds,
            sampling_rate=self.sampling_rate,
            blocked_events=tuple(self.blocked_events),
            session_timeout_seconds=self.session_timeout_seconds,
        )


class SdkConfigVersionResponse(SdkConfigResponse):
    """The dashboard's view of one version: the settings, and who saved them when (null for version 0)."""

    updated_at: UtcDateTime | None
    updated_by: str | None = Field(description="The name of the member who saved it (null: the defaults, or a removed account).")
