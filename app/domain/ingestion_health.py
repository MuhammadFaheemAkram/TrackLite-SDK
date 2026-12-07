"""
Ingestion health (Phase 7): the pure rules behind the health screen and
the volume alert. No database, no Redis: plain functions, easy to test.

DATA FRESHNESS: HOW LATE DO EVENTS ARRIVE?
An event's LATENESS = when the server stored it - when it happened (its
skew-corrected `ts`). A phone that is online sends within a flush interval
(seconds to 15 minutes); a phone in airplane mode sends hours or days
later. Per minute, the ingest counters keep a HISTOGRAM, not every value:

    bucket   "1m"   "5m"   "15m"   "1h"   "6h"   "1d"   "7d"   "older"
    up to    1 min  5 min  15 min  1 h    6 h    1 day  7 days  (31 days: older is TOO_OLD)

Eight counters per minute instead of one number per event, and two
histograms ADD: the health screen sums the minutes of a whole week. The
price: percentiles are known to a bucket only ("95 % arrived within 1 h"),
which is exactly the precision a health screen needs.

Android analogy: Firebase Performance's duration buckets, rather than
keeping every trace.

THE VOLUME ALERT
"Events fell by more than half compared with the same hour last week."
Last WEEK, not yesterday: most apps have a weekly rhythm (quiet Sundays),
and comparing Sunday with Saturday would alert every week. Below a minimum
of events (100 by default), an hour is too small to judge: 3 events instead
of 8 is noise, not an outage.
"""

from dataclasses import dataclass

# (label, upper bound in seconds), in order. The last one has no bound.
LATENESS_BUCKETS: tuple[tuple[str, float], ...] = (
    ("1m", 60),
    ("5m", 5 * 60),
    ("15m", 15 * 60),
    ("1h", 3600),
    ("6h", 6 * 3600),
    ("1d", 86_400),
    ("7d", 7 * 86_400),
    ("older", float("inf")),
)
LATENESS_LABELS = tuple(label for label, _ in LATENESS_BUCKETS)


def lateness_bucket(seconds: float) -> str:
    """The bucket of one event's lateness. Up to the bound, INCLUDED (exactly 60 s is "1m")."""
    for label, bound in LATENESS_BUCKETS:
        if seconds <= bound:
            return label
    return LATENESS_BUCKETS[-1][0]  # not reached (the last bound is infinite)


def bucket_reaching(counts: dict[str, int], share: float) -> str | None:
    """
    The first bucket by which `share` of the events had arrived:
    bucket_reaching(counts, 0.95) == "1h" means "95 % arrived within an hour".
    None when there are no events.
    """
    total = sum(counts.get(label, 0) for label in LATENESS_LABELS)
    if total == 0:
        return None
    running = 0
    for label in LATENESS_LABELS:
        running += counts.get(label, 0)
        if running >= share * total:
            return label
    return LATENESS_LABELS[-1]


@dataclass(frozen=True)
class VolumeCheck:
    expected: int  # the same hour, 7 days earlier
    actual: int  # this hour


def is_volume_drop(check: VolumeCheck, drop_ratio: float, min_expected: int) -> bool:
    """
    True = alert: last week's hour was big enough to judge, and this hour
    has fewer than `drop_ratio` of it ("fell by more than 50 %": actual <
    0.5 x expected; exactly half is not an alert).
    """
    if check.expected < min_expected:
        return False
    return check.actual < drop_ratio * check.expected


def drop_percent(check: VolumeCheck) -> float:
    """How far it fell, in % (60.0 = 40 % of last week's events arrived). 0 when it rose."""
    if check.expected <= 0 or check.actual >= check.expected:
        return 0.0
    return round(100.0 * (check.expected - check.actual) / check.expected, 1)
