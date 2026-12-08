"""
Request and response shapes for funnels and retention (Phase 5).

Both are POST: a funnel is a small document (a list of steps, each with
optional property filters), which doesn't fit a query string. They read
and change nothing: POST here means "run this query", like a search API.
Ranges are whole local days in the project's time zone, as in Phase 4.
"""

from datetime import date
from enum import StrEnum
from typing import Annotated

from pydantic import Field, StringConstraints, field_validator

from app.schemas.common import CamelModel, IsoDay, UtcDateTime
from app.services.insights_service import BREAKDOWN_PATTERN

EventName = Annotated[str, StringConstraints(min_length=1, max_length=100)]
# Property values a step can require: the same scalar types events carry.
PropertyValue = str | int | float | bool | None

MAX_STEPS = 6
MAX_FILTERS = 3


class FunnelStep(CamelModel):
    event: EventName
    where: dict[str, PropertyValue] = Field(
        default_factory=dict,
        description='Property values the event must have, e.g. {"plan": "pro"} (at most 3). Types matter: 3 is not "3".',
    )

    @field_validator("where")
    @classmethod
    def few_filters(cls, value: dict[str, PropertyValue]) -> dict[str, PropertyValue]:
        if len(value) > MAX_FILTERS:
            raise ValueError(f"At most {MAX_FILTERS} property filters per step")
        for key in value:
            if not 1 <= len(key) <= 100:
                raise ValueError("Property names must be 1 to 100 characters")
        return value


class FunnelRequest(CamelModel):
    steps: list[FunnelStep] = Field(min_length=2, max_length=MAX_STEPS)
    # `from` is a Python keyword: the field is `first`, the JSON key "from".
    first: IsoDay | None = Field(default=None, alias="from", description="First local day to ENTER the funnel.")
    last: IsoDay | None = Field(default=None, alias="to", description="Last local day to enter (default: today).")
    window_minutes: int = Field(
        default=24 * 60, ge=1, le=30 * 24 * 60, description="Time to finish, from step 1 (default: 1 day)."
    )
    breakdown: Annotated[str | None, Field(pattern=BREAKDOWN_PATTERN)] = Field(
        default=None, description="Split by a value of the step-1 event: appVersion, os, ..., properties.<name>."
    )


class FunnelStepResult(CamelModel):
    event: str
    people: int
    conversion_from_previous: float = Field(description="0 to 1: people here / people at the step before.")
    conversion_from_first: float
    median_seconds_from_previous: float | None = Field(
        description="Among the people who reached this step. null for step 1."
    )


class FunnelSegment(CamelModel):
    value: str = Field(description='The step-1 event\'s value; "$none" = not set, "$other" = beyond the top 10.')
    people: list[int] = Field(description="People who reached each step, in step order.")


class FunnelResponse(CamelModel):
    time_zone: str
    first: date = Field(serialization_alias="from")
    last: date = Field(serialization_alias="to")
    window_minutes: int
    steps: list[FunnelStepResult]
    breakdown: str | None
    segments: list[FunnelSegment] | None
    processed_until: UtcDateTime | None = Field(
        description="Events received after this aren't in the funnel yet (their people are decided by the worker)."
    )


class RetentionUnit(StrEnum):
    DAY = "day"
    WEEK = "week"


class RetentionRequest(CamelModel):
    unit: RetentionUnit = RetentionUnit.DAY
    first: IsoDay | None = Field(default=None, alias="from", description="First local day of the first cohort.")
    last: IsoDay | None = Field(default=None, alias="to", description="Last local day of the last cohort (default: today).")
    periods: int = Field(default=7, ge=1, le=30, description="Periods after period 0 (days or weeks).")
    start_event: EventName | None = Field(
        default=None, description="Cohort = the day of each person's FIRST such event. Default: their first event of any kind."
    )
    return_event: EventName | None = Field(default=None, description="What counts as coming back. Default: any event.")


class RetentionCell(CamelModel):
    period: int
    people: int
    rate: float = Field(description="0 to 1: people / the cohort's size.")
    complete: bool = Field(description="false while the period is still running for some of the cohort.")


class RetentionCohort(CamelModel):
    start: date = Field(description="The cohort's first day (a Monday for weeks).")
    size: int
    periods: list[RetentionCell] = Field(description="Only periods that have started; period 0 is the first one.")


class RetentionResponse(CamelModel):
    time_zone: str
    unit: RetentionUnit
    cohorts: list[RetentionCohort]
    rolled_up_to: UtcDateTime | None
