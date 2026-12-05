"""
PeopleService: reading the identity graph and sessions (any project member).

    list       people, most recently seen first (or one, by user id / install)
    get        one person: user id, installs, merged ids
    timeline   a person's events, newest first, from the RAW events table
    sessions   a person's sessions, newest first

THE PERSON OF AN EVENT (app/domain/identity.py), as a WHERE clause:

    events.user_id = <the person's user id>
    OR (events.user_id IS NULL AND events.anonymous_id IN <the person's installs>)

The user id wins: on a shared tablet that belongs to Sara, Omar's logged-in
events carry HIS user id, so they stay out of Sara's timeline even though
the install is hers. Sessions follow the same rule with their own user_id.

A MERGED-AWAY ID still works: GET /people/8 answers with person 7 (the one
it went into), so a link copied before the merge doesn't break. The answer's
`id` shows the change.
"""

import uuid
from datetime import UTC

from sqlalchemy import and_, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.cursors import INVALID_CURSOR, decode_cursor, encode_cursor
from app.core.exceptions import BusinessRuleError, NotFoundError
from app.models import AppSession, Event, EventContext, Identity, Person, ProjectRole, User
from app.schemas.people import (
    EventContextSummary,
    InstallResponse,
    PeoplePage,
    PersonResponse,
    PersonSummary,
    SessionPage,
    SessionResponse,
    TimelineEvent,
    TimelinePage,
)
from app.services.derive_service import read_watermark
from app.services.project_access import ProjectAccess

PERSON_NOT_FOUND = "Person not found."
MAX_INSTALLS_SHOWN = 100


class PeopleService:
    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user

    # ------------------------------------------------------------------ people

    async def list(
        self,
        project_id: uuid.UUID,
        user_id: str | None,
        anonymous_id: str | None,
        limit: int,
        cursor: str | None,
    ) -> PeoplePage:
        await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)

        query = select(Person).where(Person.project_id == project_id, Person.merged_into_id.is_(None))
        if user_id is not None:
            query = query.where(Person.user_id == user_id)
        if anonymous_id is not None:
            owner = select(Identity.person_id).where(
                Identity.project_id == project_id, Identity.anonymous_id == anonymous_id
            )
            query = query.where(Person.id == owner.scalar_subquery())
        if cursor is not None:
            last_seen_at, key = decode_cursor(cursor)
            query = query.where(tuple_(Person.last_seen_at, Person.id) < (last_seen_at, _int_key(key)))

        rows = list(await self.db.scalars(query.order_by(Person.last_seen_at.desc(), Person.id.desc()).limit(limit + 1)))
        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            next_cursor = encode_cursor(rows[-1].last_seen_at, rows[-1].id)
        return PeoplePage(
            items=[PersonSummary.model_validate(person) for person in rows],
            next_cursor=next_cursor,
            processed_until=await read_watermark(self.db),
        )

    async def get(self, project_id: uuid.UUID, person_id: int) -> PersonResponse:
        await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)
        person = await self._person(project_id, person_id)

        installs = await self.db.scalars(
            select(Identity)
            .where(Identity.person_id == person.id)
            .order_by(Identity.last_seen_at.desc())
            .limit(MAX_INSTALLS_SHOWN)
        )
        merged_ids = await self.db.scalars(
            select(Person.id).where(Person.merged_into_id == person.id).order_by(Person.id)
        )
        return PersonResponse(
            id=person.id,
            user_id=person.user_id,
            first_seen_at=person.first_seen_at,
            last_seen_at=person.last_seen_at,
            installs=[InstallResponse.model_validate(install) for install in installs],
            merged_ids=list(merged_ids),
        )

    # ------------------------------------------------------------------ timeline

    async def timeline(self, project_id: uuid.UUID, person_id: int, limit: int, cursor: str | None) -> TimelinePage:
        await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)
        person = await self._person(project_id, person_id)
        belongs = await self._belongs(person, Event.user_id, Event.anonymous_id)

        query = (
            select(Event, EventContext)
            .outerjoin(EventContext, EventContext.id == Event.context_id)
            .where(Event.project_id == project_id, belongs)
        )
        if cursor is not None:
            ts, key = decode_cursor(cursor)
            query = query.where(
                # The same condition twice, for the planner: event_date (the
                # partition key) lets PostgreSQL skip every partition AFTER
                # the cursor's day without opening it.
                Event.event_date <= ts.astimezone(UTC).date(),
                tuple_(Event.ts, Event.id) < (ts, _uuid_key(key)),
            )
        query = query.order_by(Event.ts.desc(), Event.id.desc()).limit(limit + 1)
        rows = list(await self.db.execute(query))

        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            last_event = rows[-1][0]
            next_cursor = encode_cursor(last_event.ts, last_event.id)
        return TimelinePage(items=[_timeline_event(event, context) for event, context in rows], next_cursor=next_cursor)

    # ------------------------------------------------------------------ sessions

    async def sessions(self, project_id: uuid.UUID, person_id: int, limit: int, cursor: str | None) -> SessionPage:
        await ProjectAccess(self.db, self.user).require(project_id, ProjectRole.VIEWER)
        person = await self._person(project_id, person_id)
        belongs = await self._belongs(person, AppSession.user_id, AppSession.anonymous_id)

        query = select(AppSession).where(AppSession.project_id == project_id, belongs)
        if cursor is not None:
            started_at, key = decode_cursor(cursor)
            query = query.where(tuple_(AppSession.started_at, AppSession.id) < (started_at, _int_key(key)))
        query = query.order_by(AppSession.started_at.desc(), AppSession.id.desc()).limit(limit + 1)
        rows = list(await self.db.scalars(query))

        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            next_cursor = encode_cursor(rows[-1].started_at, rows[-1].id)
        return SessionPage(
            items=[_session(row) for row in rows],
            next_cursor=next_cursor,
            processed_until=await read_watermark(self.db),
        )

    # ------------------------------------------------------------------ helpers

    async def _person(self, project_id: uuid.UUID, person_id: int) -> Person:
        """The person (in THIS project), or the one a merged id went into. 404 otherwise."""
        person = await self.db.scalar(select(Person).where(Person.id == person_id, Person.project_id == project_id))
        if person is None:
            raise NotFoundError(PERSON_NOT_FOUND)
        if person.merged_into_id is not None:
            # One step is enough: the kept person has a user id, so it is
            # never merged again (app/domain/identity.py).
            person = await self.db.scalar(select(Person).where(Person.id == person.merged_into_id))
        return person

    async def _belongs(self, person: Person, user_column, install_column):
        """The WHERE clause 'this row is the person's' (see the module docstring)."""
        installs = list(await self.db.scalars(select(Identity.anonymous_id).where(Identity.person_id == person.id)))
        conditions = []
        if person.user_id is not None:
            conditions.append(user_column == person.user_id)
        if installs:
            conditions.append(and_(user_column.is_(None), install_column.in_(installs)))
        if not conditions:
            # A person with neither can't exist (every person was created for
            # an event), but an empty OR would match everything: match nothing.
            return False
        return or_(*conditions)


def _int_key(key: str) -> int:
    try:
        return int(key)
    except ValueError:
        raise BusinessRuleError(INVALID_CURSOR)


def _uuid_key(key: str) -> uuid.UUID:
    try:
        return uuid.UUID(key)
    except ValueError:
        raise BusinessRuleError(INVALID_CURSOR)


def _timeline_event(event: Event, context: EventContext | None) -> TimelineEvent:
    summary = None
    if context is not None:
        summary = EventContextSummary.model_validate(context)
    return TimelineEvent(
        id=event.id,
        name=event.name,
        timestamp=event.ts,
        received_at=event.received_at,
        anonymous_id=event.anonymous_id,
        user_id=event.user_id,
        session_id=event.session_id,
        properties=event.properties,
        context=summary,
    )


def _session(row: AppSession) -> SessionResponse:
    return SessionResponse(
        id=row.id,
        source=row.source,
        sdk_session_id=row.sdk_session_id,
        anonymous_id=row.anonymous_id,
        user_id=row.user_id,
        started_at=row.started_at,
        ended_at=row.ended_at,
        duration_seconds=(row.ended_at - row.started_at).total_seconds(),
        event_count=row.event_count,
    )
