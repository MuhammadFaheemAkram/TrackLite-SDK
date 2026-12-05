"""
SESSIONS: one visit to the app, from opening it to leaving it.

"How long do people use the app?", "how many screens per visit?" and,
in Phase 4, "sessions per day" all need sessions. Two ways to get them:

1. THE SDK SAYS SO (the usual case from Android/iOS 7A on).
   Each event carries a `sessionId` the SDK made: a new one when the app
   comes back after 30 minutes in the background. The server just groups
   the events by it: started = the first event, ended = the last one.
   Source "SDK".

2. THE SERVER WORKS IT OUT ("INFERRED"), for events WITHOUT a sessionId
   (today's SDKs, old app versions that stay in the wild for years). The
   classic rule (Google Analytics, Amplitude): an install's events belong to
   the same session until there is a GAP of more than 30 minutes.

       install A:  10:00  10:05  10:20 | 11:30  11:31 | 18:00
                   └── session 1 ───┘   └ session 2 ┘   └ 3 ┘
                                  70 min gap      6 h gap

   In SQL this is "gaps and islands" with two window functions
   (app/services/derive_service.py): lag(ts) marks every event that starts
   an island (first one, or > 30 min after the previous), then a running
   sum() of those marks numbers the islands.

THIS FILE is the plain Python version of rule 2: obviously right, slow,
and used by the tests as the REFERENCE the SQL must agree with
(tests/test_derive.py feeds both random event streams in random arrival
orders and compares the results).

Sessions belong to an INSTALL, not a person: Sara on her phone and her
tablet at the same time has two sessions. Events with no anonymousId
(server-side events like "subscription_renewed") belong to no session:
they didn't happen in the app.

Android analogy: ProcessLifecycleOwner's ON_STOP / ON_START, with a
30-minute timer deciding whether ON_START is a new session.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta

# The same value GET /v1/config tells the SDKs (app/domain/sdk_config.py),
# so a session means the same thing whether the SDK or the server cut it.
from app.domain.sdk_config import DEFAULT_SESSION_TIMEOUT_SECONDS

SESSION_GAP = timedelta(seconds=DEFAULT_SESSION_TIMEOUT_SECONDS)


@dataclass(frozen=True)
class SessionSpan:
    started_at: datetime
    ended_at: datetime
    event_count: int


def sessionize(timestamps: list[datetime], gap: timedelta = SESSION_GAP) -> list[SessionSpan]:
    """
    The sessions of ONE install's events (without a sessionId), oldest first.

    A gap of EXACTLY `gap` stays in the same session; only a longer one
    starts a new session (the SQL uses the same `>`).
    """
    sessions: list[SessionSpan] = []
    started = None
    previous = None
    count = 0
    for ts in sorted(timestamps):
        if previous is not None and ts - previous > gap:
            sessions.append(SessionSpan(started, previous, count))
            started = None
        if started is None:
            started = ts
            count = 0
        count += 1
        previous = ts
    if started is not None:
        sessions.append(SessionSpan(started, previous, count))
    return sessions
