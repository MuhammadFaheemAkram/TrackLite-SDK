"""
INGESTION (Phase 2): one POST /v1/batch, from JSON to rows.

    0. Phase 7: the project's kill switch is off -> every event REJECTED
       (SDK_DISABLED), nothing stored
    1. check each event (app/domain/events.py): ValidEvent or Rejection
       Phase 7: a name in the SDK config's blockedEvents -> EVENT_BLOCKED
       Phase 6: then the project's PII rules (app/domain/pii.py) and its
       tracking plan (app/domain/tracking_plan.py): personal data removed
       or hashed, BLOCK mode rejects with PLAN_VIOLATION
    2. a second copy of an id INSIDE the batch -> DUPLICATE
    3. the batch's context -> one event_contexts row (found or created)
    4. which ids are ALREADY stored? one SELECT (today's, yesterday's and
       tomorrow's partitions of each event's day)
    5. the rest: ONE multi-row INSERT ... ON CONFLICT DO NOTHING RETURNING id
    6. COMMIT, then answer: ACCEPTED (returned by the INSERT) or DUPLICATE
    7. count the batch in Redis (best effort, after the commit): per SDK
       version and with how late the events arrived (Phase 7); add the
       accepted events' ids to the live unique counts (Phase 4, HyperLogLog),
       publish them to the live view (Phase 5, Redis pub/sub), and count
       the tracking-plan violations (Phase 6)

WHY THE SERVER ENFORCES THE KILL SWITCH AND BLOCKED EVENTS TOO (Phase 7)
The SDK applies them itself, but only an SDK that reads GET /v1/config
(Android/iOS 7B and later), and only after its cached copy expires. Old
app versions never will. Checking them here makes the owner's decision
hold within 30 seconds (the policy cache) for every app version. Both are
REJECTED results, so every SDK drops those events instead of retrying.

The answer is sent only after the COMMIT: a 200 means "safe in PostgreSQL",
and the SDK may delete its copies. (Phase 8 measures the faster alternative,
"safe in a Redis stream", and what it risks.)


EXACTLY-ONCE EFFECT FROM AT-LEAST-ONCE DELIVERY
-----------------------------------------------
The SDK retries a batch until it gets an answer. If the answer was lost
(the phone went into a tunnel after we committed), the SAME events come
back. Those must not count twice. Every analytics product's answer: the
event id is made on the PHONE, and the server keeps it unique.

Two checks, because the primary key is (project, DAY, id), not (project, id)
(a partitioned table's unique key must include the partition key):

  - step 4 finds a retry even if its corrected time moved it to the NEXT or
    PREVIOUS day (another skew, near midnight);
  - step 5's ON CONFLICT DO NOTHING catches two copies racing each other
    (both pass step 4 before either commits): the second INSERT waits for
    the first's row, then skips it. RETURNING lists only the rows really
    inserted, so the loser reports DUPLICATE, as it should.

What this does NOT catch: a retry whose corrected time moved by MORE than a
day (a phone whose clock was changed by a day between two attempts). That
would be stored twice; it's documented, and rare enough to accept.


A TIME LIMIT ON THE TRANSACTION (Phase 3)
-----------------------------------------
Steps 3-6 run under `SET LOCAL transaction_timeout = '20s'`: if they ever
took longer (a lock, a stuck disk), PostgreSQL ends the connection and the
SDK retries. It never happens in normal use (milliseconds). It's there for
the worker's watermark (app/services/derive_service.py): the worker reads
only events received more than 2 minutes ago, which is safe only if no
transaction can still be writing events received before that.


A MISSING PARTITION LOSES NOTHING
---------------------------------
The worker creates partitions 7 days ahead. If it hasn't run (a fresh
install, a worker down for a week), the INSERT fails with "no partition of
relation events found for row". We roll back, create the partitions for
this batch's days (app/services/partitions.py), and run the batch ONCE
more. It's the rare path, so its cost doesn't matter. Losing events would.
"""

import dataclasses
import hashlib
import json
import logging
import uuid
from collections import Counter
from datetime import datetime, timedelta

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import clock
from app.core.config import settings
from app.core.ingest_policy import IngestPolicy, get_ingest_policy
from app.core.redis_client import get_redis
from app.domain.events import (
    EVENT_BLOCKED,
    PLAN_VIOLATION,
    SDK_DISABLED,
    Rejection,
    ValidEvent,
    clock_offset,
    echo_id,
    validate_event,
)
from app.domain.ingestion_health import lateness_bucket
from app.domain.tracking_plan import Violation, ViolationKind
from app.models import Event, EventContext
from app.schemas.batch import BatchContext, BatchRequest, BatchResponse, EventResult, EventStatus
from app.services.ingest_stats import record_batch
from app.services.live_events import publish_events
from app.services.live_uniques import record_uniques
from app.services.partitions import create_missing_partitions
from app.services.plan_violations import record_violations

logger = logging.getLogger(__name__)

# "no partition of relation ... found for row" is a check_violation.
CHECK_VIOLATION = "23514"


def _is_missing_partition(error: DBAPIError) -> bool:
    driver_error = getattr(error.orig, "__cause__", None)
    return getattr(driver_error, "sqlstate", None) == CHECK_VIOLATION and "no partition" in str(driver_error)


def violation_message(violation: Violation) -> str:
    """The REJECTED event's message: what to fix, in the app or in the plan."""
    match violation.kind:
        case ViolationKind.UNPLANNED_EVENT:
            return f"{violation.event_name!r} is not in the project's tracking plan"
        case ViolationKind.WRONG_TYPE:
            return f"Property {violation.property!r} has the wrong type for the tracking plan"
        case ViolationKind.MISSING_PROPERTY:
            return f"Property {violation.property!r} is required by the tracking plan"
    return "The event doesn't match the project's tracking plan"


def apply_policy(policy: IngestPolicy, event: ValidEvent) -> tuple[ValidEvent, tuple[Violation, ...], bool]:
    """
    PII rules first, then the plan: (the event to store, its violations, blocked?).

    In that order because a HASHED value is what gets stored, so it's what
    the plan should check (an email hashed into "h:…" is still a string),
    and a DROPPED key was never "sent" as far as the plan is concerned.
    """
    properties, scrubbed = policy.scrubber.scrub(event.properties)
    check = policy.plan.check(event.name, properties)
    if check.blocked:
        return event, check.violations, True
    if scrubbed or check.properties is not event.properties:
        event = dataclasses.replace(event, properties=check.properties)
    return event, check.violations, False


def context_hash(context: BatchContext) -> str:
    """SHA-256 of the context's canonical JSON (keys sorted): the same context, the same hash."""
    canonical = json.dumps(context.model_dump(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class IngestService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def ingest(self, project_id: uuid.UUID, batch: BatchRequest, time_zone: str = "UTC") -> BatchResponse:
        received_at = clock.utc_now()
        offset = clock_offset(batch.sent_at, received_at)
        max_age = timedelta(days=settings.max_event_age_days)
        max_future = timedelta(hours=settings.max_event_future_hours)
        policy = await get_ingest_policy(self.db, project_id)

        # 0. The kill switch: nothing is checked or stored.
        if not policy.sdk.enabled:
            return await self._refuse_all(project_id, batch)

        # 1 + 2: check every event, in order. results[i] answers events[i].
        results: list[EventResult | None] = [None] * len(batch.events)
        valid: list[tuple[int, ValidEvent]] = []
        ids_in_batch: set[uuid.UUID] = set()
        rejected_codes: Counter[str] = Counter()
        # Phase 6: violations by event id (counted only if the event is stored), and the blocked ones.
        violations_of: dict[uuid.UUID, tuple[Violation, ...]] = {}
        blocked: Counter[Violation] = Counter()
        for index, raw in enumerate(batch.events):
            outcome = validate_event(raw, offset, received_at, max_age, max_future)
            if not isinstance(outcome, Rejection) and outcome.name in policy.sdk.blocked_set:
                outcome = Rejection(EVENT_BLOCKED, f"{outcome.name!r} is blocked in the project's SDK config")
            if not isinstance(outcome, Rejection) and outcome.id not in ids_in_batch:
                outcome, violations, is_blocked = apply_policy(policy, outcome)
                if is_blocked:
                    blocked.update(violations)
                    outcome = Rejection(PLAN_VIOLATION, violation_message(next(v for v in violations if v.kind is not ViolationKind.UNPLANNED_PROPERTY)))
                elif violations:
                    violations_of[outcome.id] = violations
            if isinstance(outcome, Rejection):
                results[index] = EventResult(id=echo_id(raw), status=EventStatus.REJECTED, code=outcome.code, message=outcome.message)
                rejected_codes[outcome.code] += 1
            elif outcome.id in ids_in_batch:
                # The same event twice in ONE batch (an SDK bug, or a retry
                # merged into a new batch): the first copy is the one stored.
                results[index] = EventResult(id=echo_id(raw), status=EventStatus.DUPLICATE)
            else:
                ids_in_batch.add(outcome.id)
                valid.append((index, outcome))

        # 3-6: store what passed.
        inserted: set[uuid.UUID] = set()
        if valid:
            events = [event for _, event in valid]
            try:
                inserted = await self._store(project_id, batch.context, events, received_at)
            except DBAPIError as error:
                if not _is_missing_partition(error):
                    raise
                await self.db.rollback()
                days = {event.event_date for event in events}
                logger.warning("No partition for %d day(s) of a batch; creating them and retrying", len(days))
                await create_missing_partitions(self.db, days)
                await self.db.commit()
                inserted = await self._store(project_id, batch.context, events, received_at)

            for index, event in valid:
                status = EventStatus.ACCEPTED if event.id in inserted else EventStatus.DUPLICATE
                results[index] = EventResult(id=echo_id(batch.events[index]), status=status)

        final_results = [result for result in results if result is not None]
        accepted = len(inserted)
        rejected = sum(rejected_codes.values())
        duplicates = len(final_results) - accepted - rejected

        # Only the ACCEPTED ones: a duplicate's id was added (and shown) the first time.
        stored = [event for _, event in valid if event.id in inserted]
        # 7: the per-minute counters (never fails the request: see ingest_stats.py).
        if final_results:
            lateness: Counter[str] = Counter()
            for event in stored:
                lateness[lateness_bucket((received_at - event.ts).total_seconds())] += 1
            await record_batch(
                get_redis(),
                project_id,
                clock.utc_now(),
                accepted,
                duplicates,
                rejected_codes,
                sdk_name=batch.context.sdk_name,
                sdk_version=batch.context.sdk_version,
                lateness=lateness,
            )
        await record_uniques(get_redis(), project_id, time_zone, stored)
        await publish_events(get_redis(), project_id, stored)
        counted: Counter[Violation] = Counter(blocked)
        for event in stored:
            counted.update(violations_of.get(event.id, ()))
        await record_violations(get_redis(), project_id, received_at, counted, blocked)

        return BatchResponse(accepted=accepted, duplicates=duplicates, rejected=rejected, results=final_results)

    async def _refuse_all(self, project_id: uuid.UUID, batch: BatchRequest) -> BatchResponse:
        """The kill switch is off: every event REJECTED with SDK_DISABLED, still counted for the health screen."""
        message = "Collection is switched off in the project's SDK config"
        results = [
            EventResult(id=echo_id(raw), status=EventStatus.REJECTED, code=SDK_DISABLED, message=message)
            for raw in batch.events
        ]
        if results:
            await record_batch(
                get_redis(),
                project_id,
                clock.utc_now(),
                0,
                0,
                Counter({SDK_DISABLED: len(results)}),
                sdk_name=batch.context.sdk_name,
                sdk_version=batch.context.sdk_version,
            )
        return BatchResponse(accepted=0, duplicates=0, rejected=len(results), results=results)

    async def _store(
        self,
        project_id: uuid.UUID,
        context: BatchContext,
        events: list[ValidEvent],
        received_at: datetime,
    ) -> set[uuid.UUID]:
        """Steps 3-6 in one transaction. Returns the ids really inserted. Commits."""
        # The time limit (above). An int from the settings, not user input:
        # SET can't take a bind parameter, so it's formatted into the SQL.
        timeout = int(settings.ingest_transaction_timeout_seconds)
        await self.db.execute(text(f"SET LOCAL transaction_timeout = '{timeout}s'"))

        context_id = await self._context_id(project_id, context)

        # 4. Already stored?
        existing = await self._already_stored(project_id, events)

        # 5. ONE INSERT for every new event (not one per event: one round
        # trip, one statement to plan, one WAL flush at commit).
        rows = [
            {
                "project_id": project_id,
                "event_date": event.event_date,
                "id": event.id,
                "name": event.name,
                "ts": event.ts,
                "client_ts": event.client_ts,
                "received_at": received_at,
                "anonymous_id": event.anonymous_id,
                "user_id": event.user_id,
                "session_id": event.session_id,
                "properties": event.properties,
                "context_id": context_id,
            }
            for event in events
            if event.id not in existing
        ]
        inserted: set[uuid.UUID] = set()
        if rows:
            statement = insert(Event).values(rows).on_conflict_do_nothing().returning(Event.id)
            inserted = set(await self.db.scalars(statement))

        # 6. Only now is a 200 true.
        await self.db.commit()
        return inserted

    async def _already_stored(self, project_id: uuid.UUID, events: list[ValidEvent]) -> set[uuid.UUID]:
        """The ids among `events` this project already has: looked up in each event's day AND its neighbours."""
        days = set()
        for event in events:
            for shift in (-1, 0, 1):
                days.add(event.event_date + timedelta(days=shift))
        ids = [event.id for event in events]
        # event_date IN (...) lets PostgreSQL open only those days' partitions
        # ("partition pruning"), not all 39.
        rows = await self.db.scalars(
            select(Event.id).where(Event.project_id == project_id, Event.event_date.in_(days), Event.id.in_(ids))
        )
        return set(rows)

    async def _context_id(self, project_id: uuid.UUID, context: BatchContext) -> int:
        """
        The id of this context's row, created if it's new.

        SELECT first, INSERT only if missing: the usual case (a known
        context) costs one index lookup and uses no sequence number. (An
        INSERT ... ON CONFLICT DO NOTHING burns a sequence value even when it
        inserts nothing.)

        Two batches with a NEW context at the same time: both SELECT nothing,
        both INSERT; the second waits for the first, then does nothing, and
        RETURNING gives it no row. Its last SELECT finds the first one's row:
        a new statement sees rows committed after the previous one started
        (READ COMMITTED). The same SELECT inside the INSERT statement (a CTE)
        would NOT see it: one statement, one snapshot.
        """
        digest = context_hash(context)
        find = select(EventContext.id).where(EventContext.project_id == project_id, EventContext.context_hash == digest)

        found = await self.db.scalar(find)
        if found is not None:
            return found

        statement = (
            insert(EventContext)
            .values(project_id=project_id, context_hash=digest, **context.model_dump())
            .on_conflict_do_nothing(index_elements=[EventContext.project_id, EventContext.context_hash])
            .returning(EventContext.id)
        )
        created = await self.db.scalar(statement)
        if created is not None:
            return created
        return await self.db.scalar(find)
