"""
GET /api/v1/projects/{id}/ingestion-health (Phase 7): "is my app's data
arriving, complete and on time?"

Read from the per-minute ingest stats (copied from Redis 2-3 minutes after
each minute ends), so the numbers trail real time by about 3 minutes;
`lastEventReceivedAt` comes straight from Redis and doesn't.
"""

from pydantic import Field

from app.schemas.common import CamelModel, UtcDateTime

MAX_HEALTH_HOURS = 168  # 7 days


class IngestCounts(CamelModel):
    accepted: int = Field(description="Stored.")
    duplicates: int = Field(description="Sent again by a retry, stored once (normal on bad networks).")
    rejected: int = Field(description="Refused for good; `rejectedByCode` says why.")
    rejected_by_code: dict[str, int] = Field(examples=[{"TOO_OLD": 2, "EVENT_BLOCKED": 40}])


class SdkIngestCounts(IngestCounts):
    sdk_name: str = Field(examples=["tracklite-android"], description="'' = counted before Phase 7.")
    sdk_version: str = Field(examples=["1.0.0"])
    last_seen_at: UtcDateTime = Field(description="The start of the last minute with a batch from this SDK version.")


class HourCounts(CamelModel):
    hour: UtcDateTime
    accepted: int
    duplicates: int
    rejected: int


class LatenessBucket(CamelModel):
    up_to: str = Field(examples=["5m"], description="1m, 5m, 15m, 1h, 6h, 1d, 7d, older.")
    events: int
    share: float = Field(description="Of all stored events in the window, 0-1.")


class Freshness(CamelModel):
    """How long after they happened the stored events arrived."""

    buckets: list[LatenessBucket]
    median_within: str | None = Field(description="Half of the events arrived within this bucket (null: no events).")
    p95_within: str | None = Field(description="95 % arrived within this bucket. Phones that are often offline push it up.")
    last_event_received_at: UtcDateTime | None = Field(description="The last batch with a stored event, live from Redis.")


class VolumeAlertResponse(CamelModel):
    hour: UtcDateTime = Field(description="The start of the UTC hour that dropped.")
    expected: int = Field(description="Events stored in the same hour 7 days earlier.")
    actual: int = Field(description="Events stored in this hour.")
    drop_percent: float
    created_at: UtcDateTime


class IngestionHealth(CamelModel):
    first: UtcDateTime = Field(serialization_alias="from", description="Window start (a whole minute, UTC), included.")
    to: UtcDateTime = Field(description="Window end (the current minute, UTC), excluded.")
    totals: IngestCounts
    by_sdk: list[SdkIngestCounts] = Field(description="Most events first.")
    hourly: list[HourCounts] = Field(description="Hours with any batch, oldest first.")
    freshness: Freshness
    volume_alerts: list[VolumeAlertResponse] = Field(description="The last 7 days, newest first.")
