"""
THE FUNNEL RULE in plain Python (Phase 5): the definition, and the
reference the SQL in app/services/funnel_service.py is tested against.

    steps:  app_opened -> viewed_pricing -> purchase       window: 1 day

A person ENTERS the funnel with a step-1 event inside the date range. From
that moment they have `window` to do step 2, then step 3, IN ORDER: each
step strictly after the one before (an event at the very same moment
doesn't count as "after"), and all of them within the window from step 1.
Other events in between don't matter.

A person who started several times (opened the app every day) is counted
by their BEST attempt: the one that got furthest. So the result is, per
person, a number from 1 to len(steps): how many steps they reached.

    09:00 app_opened  09:05 viewed_pricing  (no purchase)          -> 2
    next day 10:00 app_opened  10:01 viewed_pricing  10:30 purchase -> 3   (best attempt: 3)

From one start, taking the EARLIEST next step each time is never worse
than any other choice: an earlier step 2 leaves more time and more events
for step 3. So one start is followed greedily, and every start is tried.
That's O(starts x events): slow and obvious, which is the point. The SQL
gets the same answer in one pass (see funnel_service.py).
"""

from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class FunnelEvent:
    ts: datetime
    step: int  # 1-based; one event matching two steps appears twice


def steps_reached(
    events: list[FunnelEvent],
    step_count: int,
    window: timedelta,
    enter_from: datetime,
    enter_until: datetime,
) -> int:
    """How far ONE person got (0 = never entered). `events` in any order."""
    ordered = sorted(events, key=lambda event: event.ts)
    best = 0
    for start in ordered:
        if start.step != 1 or not (enter_from <= start.ts < enter_until):
            continue
        reached = 1
        last = start.ts
        for wanted in range(2, step_count + 1):
            following = [
                event.ts
                for event in ordered
                if event.step == wanted and last < event.ts <= start.ts + window
            ]
            if not following:
                break
            last = min(following)
            reached = wanted
        best = max(best, reached)
    return best
