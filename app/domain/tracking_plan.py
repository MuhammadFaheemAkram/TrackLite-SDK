"""
THE TRACKING PLAN (Phase 6): which events an app should send, with which
properties of which types. Pure Python, no database: the rules every event
is checked against at ingest (app/services/ingest_service.py).

Why a plan? Analytics data rots quietly. One developer sends "Purchase",
another "purchase_completed"; a release sends `price` as text instead of a
number; a property is renamed and last month's chart silently drops to zero.
A plan is the contract between the app and the charts, and checking every
event against it turns those mistakes into numbers someone can see.

    {"name": "purchase", "properties": {"plan":   {"type": "string", "required": true},
                                        "amount": {"type": "number"}}}

WHAT IS CHECKED, AND WHAT EACH MODE DOES (projects.tracking_plan_mode):

    violation            FLAG            BLOCK
    UNPLANNED_EVENT      stored, counted REJECTED (PLAN_VIOLATION), counted
    WRONG_TYPE           stored, counted REJECTED, counted
    MISSING_PROPERTY     stored, counted REJECTED, counted
    UNPLANNED_PROPERTY   stored, counted the PROPERTY is removed, the event stored, counted

(OFF: nothing is checked.) An unplanned property doesn't reject the event in
BLOCK mode: the event is still right, it just carries something nobody
agreed to store (maybe personal data). Removing it is the careful middle way.

TYPES: "string", "number", "boolean". null counts as "not sent". Because the
SDKs' public API is Map<String, String> (docs/ROADMAP.md, "Property types"),
a NUMBER may also arrive as the text of a number ("12.5"), and a BOOLEAN as
"true" / "false". Anything else is WRONG_TYPE.

Android analogy: a JSON schema (or a Room entity) for events, checked at runtime.
"""

import math
import re
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from app.models.enums import TrackingPlanMode


class PropertyType(StrEnum):
    STRING = "string"
    NUMBER = "number"
    BOOLEAN = "boolean"


class ViolationKind(StrEnum):
    UNPLANNED_EVENT = "UNPLANNED_EVENT"
    UNPLANNED_PROPERTY = "UNPLANNED_PROPERTY"
    WRONG_TYPE = "WRONG_TYPE"
    MISSING_PROPERTY = "MISSING_PROPERTY"


# A decimal number as text: "12", "-0.5", "1e3". Not "0x10", not " 12", not "NaN".
NUMBER_TEXT = re.compile(r"-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?")


@dataclass(frozen=True)
class PlannedProperty:
    type: PropertyType
    required: bool = False


@dataclass(frozen=True)
class PlannedEvent:
    name: str
    properties: dict[str, PlannedProperty] = field(default_factory=dict)


@dataclass(frozen=True)
class Violation:
    kind: ViolationKind
    event_name: str
    property: str = ""  # "" for UNPLANNED_EVENT


@dataclass(frozen=True)
class PlanCheck:
    """One event's result. `properties` is what to store (unplanned ones removed in BLOCK mode)."""

    violations: tuple[Violation, ...]
    blocked: bool
    properties: dict[str, Any]


def matches_type(value: Any, expected: PropertyType) -> bool:
    if expected is PropertyType.STRING:
        return isinstance(value, str)
    if expected is PropertyType.BOOLEAN:
        return isinstance(value, bool) or value in ("true", "false")
    # NUMBER. bool is a subclass of int in Python: True is not a number here.
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(value)
    return isinstance(value, str) and NUMBER_TEXT.fullmatch(value) is not None


class TrackingPlan:
    """One project's plan and mode, ready to check many events."""

    def __init__(self, mode: TrackingPlanMode, events: dict[str, PlannedEvent]):
        self.mode = mode
        self.events = events

    def check(self, name: str, properties: dict[str, Any]) -> PlanCheck:
        if self.mode is TrackingPlanMode.OFF:
            return PlanCheck((), False, properties)
        blocking = self.mode is TrackingPlanMode.BLOCK

        planned = self.events.get(name)
        if planned is None:
            return PlanCheck((Violation(ViolationKind.UNPLANNED_EVENT, name),), blocking, properties)

        violations: list[Violation] = []
        blocked = False
        kept: dict[str, Any] = {}
        for key, value in properties.items():
            spec = planned.properties.get(key)
            if spec is None:
                violations.append(Violation(ViolationKind.UNPLANNED_PROPERTY, name, key))
                if not blocking:
                    kept[key] = value  # FLAG: stored as sent
                continue
            if value is not None and not matches_type(value, spec.type):
                violations.append(Violation(ViolationKind.WRONG_TYPE, name, key))
                blocked = blocked or blocking
            kept[key] = value
        for key, spec in planned.properties.items():
            if spec.required and properties.get(key) is None:
                violations.append(Violation(ViolationKind.MISSING_PROPERTY, name, key))
                blocked = blocked or blocking

        if not violations:
            return PlanCheck((), False, properties)
        return PlanCheck(tuple(violations), blocked, kept if blocking else properties)


def plan_from_rows(mode: TrackingPlanMode, rows: list[tuple[str, dict[str, Any]]]) -> TrackingPlan:
    """(name, properties JSON) rows of tracking_plan_events -> a TrackingPlan."""
    events = {}
    for name, properties in rows:
        events[name] = PlannedEvent(
            name=name,
            properties={
                key: PlannedProperty(PropertyType(spec["type"]), bool(spec.get("required", False)))
                for key, spec in (properties or {}).items()
            },
        )
    return TrackingPlan(mode, events)
