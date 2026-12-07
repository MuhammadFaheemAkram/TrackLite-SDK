"""
DATA REQUESTS (Phase 6): "send me everything you have about me" (EXPORT)
and "forget me" (DELETE), the two requests privacy laws (GDPR articles 15
and 17, CCPA) let a person make. The app's owner files them here; the
worker carries them out.

    POST /projects/{id}/data-requests  {"kind": "DELETE", "userId": "user-42"}
        -> a row, status PENDING                              (DataRequestService, the API)
    every minute at :25, the worker (app/jobs/maintenance_jobs.py):
        run_data_requests()
            take one PENDING request (FOR UPDATE SKIP LOCKED)  -> RUNNING
            resolve the person                                  -> the people, installs, user id
            EXPORT: write one .ndjson.gz file                   -> DONE, downloadable 7 days
            DELETE: one transaction removes every row           -> DONE, the subject cleared
        and deletes export files past their expiry.


WHO IS "THE PERSON"? (Phase 3's identity graph)
------------------------------------------------
The request names a userId OR an anonymousId. Either one leads to the
person, and the request is about the WHOLE person:

    userId "user-42"     -> the person with that user id
    anonymousId "e3a1…"  -> the person that install belongs to

    people:    that person + everyone merged into it (anonymous people who
               later logged in as this user), followed down the chain
    installs:  every install of those people, plus the one named
    events:    user_id = U  OR  (user_id IS NULL AND anonymous_id IN installs)

The last line is Phase 3's rule read backwards. An event with ANOTHER user
id on one of these installs (a shared tablet) belongs to that other user,
and stays.

Not derived yet (events from the last 2 minutes, or the worker was down):
only the named id is used (user_id = U, or anonymous_id = A without a user).


DELETE: ONE TRANSACTION, THREE LOCKS
------------------------------------
    pg_advisory_xact_lock(7302)   the people job can't be halfway through a chunk
    pg_advisory_xact_lock(7303)   nor the rollups job (it would re-add the person's rows)
    pg_try_advisory_xact_lock(7304)  nor retention (it checks archive counts):
                                     if it's running (it can take a while),
                                     the request waits for the next minute

    DELETE events, sessions, rollup_daily_people / rollup_daily_event_people
           rows of those people, the people (identities and merged people
           go with them: ON DELETE CASCADE)
    REWRITE the day archives the person appears in (without their lines)
    COMMIT

What stays: rollup_hourly ("41 purchases at 14:00") and the live
HyperLogLog sketches. They are counts with no person in them; removing one
person from "41" isn't possible and isn't needed (an anonymous aggregate
is not personal data). docs/PHASE_6_SUMMARY.md has the reasoning.

The archives a person appears in are found from their rollup rows (the
local days they were active, +-1 day for the time-zone shift): a person
active on 3 days rewrites 3 to 9 files, not 400. A request whose person
was never derived rewrites every archive of the project.

Events the app sends AFTER the DELETE are a new record. The app should
stop tracking that person first (the SDK's reset()).


RETRIES
-------
A request is RUNNING with `started_at`. A worker that dies leaves it
RUNNING; after DATA_REQUEST_STALE_MINUTES another run takes it again. An
error puts it back to PENDING for the NEXT run (a minute later, not the
next loop of this one: a full disk doesn't empty in a millisecond); after
MAX_ATTEMPTS it is FAILED, with the error. A DELETE is safe to repeat (deleting what's gone deletes nothing),
and so is an EXPORT (the file is written again).
"""

import asyncio
import hashlib
import hmac
import logging
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core import clock
from app.core.config import settings
from app.core.exceptions import ExportNotReadyError, GoneError, NotFoundError, TooManyOpenRequestsError
from app.models import (
    AppSession,
    DataRequest,
    DataRequestKind,
    DataRequestStatus,
    EventArchive,
    Identity,
    Person,
    ProjectRole,
    RollupDailyEventPeople,
    RollupDailyPeople,
    User,
)
from app.schemas.governance import DataRequestCreate, DataRequestResponse
from app.services.archive_service import (
    ARCHIVE_LOCK_ID,
    EVENT_LINES_SQL,
    STREAM_ROWS,
    NdjsonGzWriter,
    WrittenFile,
    event_line,
    field_needle,
    matching_lines,
    resolve,
    rewrite_without,
)
from app.services.derive_service import DERIVE_LOCK_ID
from app.services.project_access import ProjectAccess
from app.services.rollup_service import ROLLUP_LOCK_ID

logger = logging.getLogger(__name__)

MAX_OPEN_REQUESTS = 20  # per project, PENDING or RUNNING
MAX_ATTEMPTS = 3
MAX_LISTED = 100
REQUESTS_PER_RUN = 10


def subject_hash(salt: bytes, user_id: str | None, anonymous_id: str | None) -> str:
    """HMAC-SHA256 of "user:<id>" or "anonymous:<id>", keyed with the project's pii_salt."""
    subject = f"user:{user_id}" if user_id is not None else f"anonymous:{anonymous_id}"
    return hmac.new(salt, subject.encode(), hashlib.sha256).hexdigest()


# ---------------------------------------------------------------- the API side


class DataRequestService:
    """OWNER only: a data request is about one person's raw data."""

    def __init__(self, db: AsyncSession, user: User):
        self.db = db
        self.user = user
        self.access = ProjectAccess(db, user)

    async def create(self, project_id: uuid.UUID, body: DataRequestCreate) -> DataRequestResponse:
        # lock: two owners filing at once can't both pass the limit check.
        access = await self.access.require(project_id, ProjectRole.OWNER, lock=True)
        open_requests = await self.db.scalar(
            select(func.count())
            .select_from(DataRequest)
            .where(
                DataRequest.project_id == project_id,
                DataRequest.status.in_([DataRequestStatus.PENDING, DataRequestStatus.RUNNING]),
            )
        )
        if open_requests >= MAX_OPEN_REQUESTS:
            raise TooManyOpenRequestsError(f"{MAX_OPEN_REQUESTS} requests are waiting already; try again when some are done")
        request = DataRequest(
            project_id=project_id,
            kind=body.kind,
            status=DataRequestStatus.PENDING,
            user_id=body.user_id,
            anonymous_id=body.anonymous_id,
            subject_hash=subject_hash(access.project.pii_salt, body.user_id, body.anonymous_id),
            requested_by_id=self.user.id,
            attempts=0,
            created_at=clock.utc_now(),
        )
        self.db.add(request)
        await self.db.commit()
        logger.info("Data request %s (%s) filed for project %s", request.id, request.kind.value, project_id)
        return DataRequestResponse.model_validate(request, from_attributes=True)

    async def list(self, project_id: uuid.UUID) -> list[DataRequestResponse]:
        await self.access.require(project_id, ProjectRole.OWNER)
        rows = await self.db.scalars(
            select(DataRequest)
            .where(DataRequest.project_id == project_id)
            .order_by(DataRequest.created_at.desc(), DataRequest.id)
            .limit(MAX_LISTED)
        )
        return [DataRequestResponse.model_validate(row, from_attributes=True) for row in rows]

    async def _get(self, project_id: uuid.UUID, request_id: uuid.UUID) -> DataRequest:
        await self.access.require(project_id, ProjectRole.OWNER)
        request = await self.db.get(DataRequest, request_id)
        if request is None or request.project_id != project_id:
            raise NotFoundError("Data request not found")
        return request

    async def get(self, project_id: uuid.UUID, request_id: uuid.UUID) -> DataRequestResponse:
        return DataRequestResponse.model_validate(await self._get(project_id, request_id), from_attributes=True)

    async def export_file(self, project_id: uuid.UUID, request_id: uuid.UUID) -> tuple[Path, DataRequest]:
        request = await self._get(project_id, request_id)
        if request.kind is not DataRequestKind.EXPORT:
            raise NotFoundError("A DELETE request has no file")
        if request.status is not DataRequestStatus.DONE:
            raise ExportNotReadyError(f"The export is {request.status.value}, not DONE")
        if request.file_path is None or (request.expires_at is not None and request.expires_at <= clock.utc_now()):
            raise GoneError("The export file has expired: file a new EXPORT request")
        path = resolve(settings.export_dir, request.file_path)
        if not path.is_file():
            raise GoneError("The export file is no longer on this server: file a new EXPORT request")
        return path, request


# ---------------------------------------------------------------- the worker side


@dataclass
class Subject:
    """Who a request is about, as found in the identity graph."""

    user_id: str | None
    installs: list[str]
    person_ids: list[int] = field(default_factory=list)

    def events_where(self) -> tuple[str, dict[str, Any]]:
        """The WHERE (alias e) for this person's events, and its values."""
        if self.user_id is not None and self.installs:
            return (
                "e.project_id = :project_id AND (e.user_id = :user_id "
                "OR (e.user_id IS NULL AND e.anonymous_id = ANY(CAST(:installs AS text[]))))",
                {"user_id": self.user_id, "installs": self.installs},
            )
        if self.user_id is not None:
            return "e.project_id = :project_id AND e.user_id = :user_id", {"user_id": self.user_id}
        return (
            "e.project_id = :project_id AND e.user_id IS NULL AND e.anonymous_id = ANY(CAST(:installs AS text[]))",
            {"installs": self.installs},
        )

    def needles(self) -> list[bytes]:
        """What one of this person's archive lines must contain (archive_service.field_needle)."""
        found = [field_needle("anonymousId", install) for install in self.installs]
        if self.user_id is not None:
            found.append(field_needle("userId", self.user_id))
        return found

    def owns_line(self, line: dict[str, Any]) -> bool:
        """The same rule as events_where, for an archive line."""
        if self.user_id is not None and line.get("userId") == self.user_id:
            return True
        return line.get("userId") is None and line.get("anonymousId") in self.installs


# The person + everyone merged into them, down the chain (A -> B -> C).
MERGED_PEOPLE_SQL = """
WITH RECURSIVE tree(id) AS (
    SELECT CAST(:person_id AS bigint)
    UNION
    SELECT p.id FROM people AS p JOIN tree ON p.merged_into_id = tree.id
)
SELECT id FROM tree
"""


async def resolve_subject(db: AsyncSession, request: DataRequest) -> Subject:
    project_id = request.project_id
    person_id: int | None = None
    if request.user_id is not None:
        person_id = await db.scalar(select(Person.id).where(Person.project_id == project_id, Person.user_id == request.user_id))
    else:
        person_id = await db.scalar(
            select(Identity.person_id).where(Identity.project_id == project_id, Identity.anonymous_id == request.anonymous_id)
        )
    if person_id is None:
        # Never derived: only the id the request names.
        return Subject(user_id=request.user_id, installs=[request.anonymous_id] if request.anonymous_id else [])

    person_ids = sorted(set(await db.scalars(text(MERGED_PEOPLE_SQL), {"person_id": person_id})))
    user_id = await db.scalar(select(Person.user_id).where(Person.id == person_id))
    installs = set(await db.scalars(select(Identity.anonymous_id).where(Identity.person_id.in_(person_ids))))
    if request.anonymous_id is not None:
        installs.add(request.anonymous_id)
    return Subject(user_id=user_id, installs=sorted(installs), person_ids=person_ids)


async def archives_of(db: AsyncSession, project_id: uuid.UUID, subject: Subject) -> list[EventArchive]:
    """The day archives this person may appear in (see the module docstring)."""
    query = select(EventArchive).where(EventArchive.project_id == project_id).order_by(EventArchive.day)
    if subject.person_ids:
        days = set(
            await db.scalars(
                select(RollupDailyPeople.day)
                .where(RollupDailyPeople.project_id == project_id, RollupDailyPeople.person_id.in_(subject.person_ids))
                .distinct()
            )
        )
        # A LOCAL day of the project's zone touches the UTC day before and after.
        utc_days: set[date] = set()
        for day in days:
            utc_days.update((day - timedelta(days=1), day, day + timedelta(days=1)))
        if not utc_days:
            return []
        query = query.where(EventArchive.day.in_(sorted(utc_days)))
    return list(await db.scalars(query))


@dataclass
class RunReport:
    done: int = 0
    failed: int = 0
    retried: int = 0
    waiting: int = 0  # a DELETE that found retention running: next minute
    expired_files: int = 0


async def run_data_requests(sessions: async_sessionmaker[AsyncSession], now: datetime) -> RunReport:
    """The worker's job: expire old export files, then carry out waiting requests."""
    report = RunReport()
    async with sessions() as db:
        report.expired_files = await expire_exports(db, now)
    tried: set[uuid.UUID] = set()  # a request that failed waits for the NEXT run, not the next loop
    for _ in range(REQUESTS_PER_RUN):
        async with sessions() as db:
            request = await _claim(db, now, tried)
            if request is None:
                break
            tried.add(request.id)
            outcome = await _run_one(db, request, now)
        if outcome == "done":
            report.done += 1
        elif outcome == "failed":
            report.failed += 1
        elif outcome == "retry":
            report.retried += 1
        else:
            report.waiting += 1
            break  # retention is running: every DELETE would wait the same
    return report


async def _claim(db: AsyncSession, now: datetime, tried: set[uuid.UUID]) -> DataRequest | None:
    """
    Take the oldest waiting request. FOR UPDATE SKIP LOCKED: two workers
    each get a DIFFERENT row (the second skips the row the first locked),
    instead of both taking the same one or one waiting for the other.
    """
    stale = now - timedelta(minutes=settings.data_request_stale_minutes)
    request = await db.scalar(
        select(DataRequest)
        .where(
            or_(
                DataRequest.status == DataRequestStatus.PENDING,
                (DataRequest.status == DataRequestStatus.RUNNING) & (DataRequest.started_at < stale),
            )
        )
        .where(DataRequest.id.not_in(tried))
        .order_by(DataRequest.created_at)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    if request is None:
        await db.rollback()
        return None
    if request.attempts >= MAX_ATTEMPTS:
        request.status = DataRequestStatus.FAILED
        request.error = request.error or f"Gave up after {MAX_ATTEMPTS} attempts"
        request.finished_at = now
        await db.commit()
        logger.error("Data request %s failed: %s", request.id, request.error)
        return await _claim(db, now, tried)
    request.status = DataRequestStatus.RUNNING
    request.attempts += 1
    request.started_at = now
    await db.commit()
    return request


async def _run_one(db: AsyncSession, request: DataRequest, now: datetime) -> str:
    request_id = request.id
    try:
        if request.kind is DataRequestKind.EXPORT:
            await _export(db, request, now)
        else:
            if not await _delete(db, request, now):
                # Retention holds the archive lock: back in line, this try not counted.
                await db.execute(
                    update(DataRequest)
                    .where(DataRequest.id == request_id)
                    .values(status=DataRequestStatus.PENDING, attempts=DataRequest.attempts - 1, started_at=None)
                )
                await db.commit()
                return "waiting"
        logger.info("Data request %s (%s) done", request_id, request.kind.value)
        return "done"
    except Exception as error:  # noqa: BLE001 - recorded on the request, and logged
        await db.rollback()
        message = f"{type(error).__name__}: {error}"[:500]
        attempts = await db.scalar(select(DataRequest.attempts).where(DataRequest.id == request_id))
        final = attempts >= MAX_ATTEMPTS
        await db.execute(
            update(DataRequest)
            .where(DataRequest.id == request_id)
            .values(
                status=DataRequestStatus.FAILED if final else DataRequestStatus.PENDING,
                error=message,
                finished_at=now if final else None,
            )
        )
        await db.commit()
        logger.exception("Data request %s failed (attempt %d of %d)", request_id, attempts, MAX_ATTEMPTS)
        return "failed" if final else "retry"


# ---- EXPORT


def _iso(value: datetime | None) -> str | None:
    return value.isoformat().replace("+00:00", "Z") if value is not None else None


async def _export(db: AsyncSession, request: DataRequest, now: datetime) -> None:
    subject = await resolve_subject(db, request)
    path = resolve(settings.export_dir, f"{request.id}.ndjson.gz")
    writer = await asyncio.to_thread(NdjsonGzWriter, path)
    try:
        header = {
            "type": "request",
            "requestId": str(request.id),
            "projectId": str(request.project_id),
            "userId": request.user_id,
            "anonymousId": request.anonymous_id,
            "createdAt": _iso(now),
        }
        lines: list[dict[str, Any]] = [header]
        if subject.person_ids:
            for person in await db.scalars(select(Person).where(Person.id.in_(subject.person_ids)).order_by(Person.id)):
                lines.append(
                    {
                        "type": "person",
                        "id": person.id,
                        "userId": person.user_id,
                        "mergedIntoId": person.merged_into_id,
                        "firstSeenAt": _iso(person.first_seen_at),
                        "lastSeenAt": _iso(person.last_seen_at),
                    }
                )
            for identity in await db.scalars(
                select(Identity).where(Identity.person_id.in_(subject.person_ids)).order_by(Identity.anonymous_id)
            ):
                lines.append(
                    {
                        "type": "install",
                        "anonymousId": identity.anonymous_id,
                        "firstSeenAt": _iso(identity.first_seen_at),
                        "lastSeenAt": _iso(identity.last_seen_at),
                    }
                )
        for session in await db.scalars(
            select(AppSession).where(_sessions_of(request.project_id, subject)).order_by(AppSession.started_at)
        ):
            lines.append(
                {
                    "type": "session",
                    "source": session.source.value,
                    "sdkSessionId": session.sdk_session_id,
                    "anonymousId": session.anonymous_id,
                    "userId": session.user_id,
                    "startedAt": _iso(session.started_at),
                    "endedAt": _iso(session.ended_at),
                    "eventCount": session.event_count,
                }
            )
        await asyncio.to_thread(writer.write, lines)

        # Events still in PostgreSQL...
        where, values = subject.events_where()
        result = await db.stream(text(EVENT_LINES_SQL.format(where=where)), {"project_id": request.project_id, **values})
        events = 0
        async for rows in result.partitions(STREAM_ROWS):
            batch = [{"type": "event", **event_line(row)} for row in rows]
            events += len(batch)
            await asyncio.to_thread(writer.write, batch)
        # ...and in the archives of the days already deleted from it (the
        # others are still in PostgreSQL: read above, not twice).
        archived = 0
        for archive in await archives_of(db, request.project_id, subject):
            if archive.deleted_at is None:
                continue
            found = await asyncio.to_thread(
                matching_lines, resolve(settings.archive_dir, archive.path), subject.needles(), subject.owns_line
            )
            archived += len(found)
            await asyncio.to_thread(writer.write, [{"type": "event", "archived": True, **line} for line in found])
        written: WrittenFile = await asyncio.to_thread(writer.finish)
    except BaseException:
        await asyncio.to_thread(writer.abandon)
        raise

    await db.execute(
        update(DataRequest)
        .where(DataRequest.id == request.id)
        .values(
            status=DataRequestStatus.DONE,
            error=None,
            people=len(subject.person_ids),
            events=events,
            archived_events=archived,
            file_path=path.name,
            file_bytes=written.bytes,
            file_sha256=written.sha256,
            expires_at=now + timedelta(days=settings.export_keep_days),
            finished_at=clock.utc_now(),
        )
    )
    await db.commit()


def _sessions_of(project_id: uuid.UUID, subject: Subject):
    """Sessions of this person: theirs by user id, or anonymous / theirs on one of their installs."""
    conditions = []
    if subject.user_id is not None:
        conditions.append(AppSession.user_id == subject.user_id)
    if subject.installs:
        on_install = AppSession.anonymous_id.in_(subject.installs)
        if subject.user_id is not None:
            conditions.append(on_install & (AppSession.user_id.is_(None) | (AppSession.user_id == subject.user_id)))
        else:
            conditions.append(on_install & AppSession.user_id.is_(None))
    return (AppSession.project_id == project_id) & or_(*conditions)


# ---- DELETE


async def _delete(db: AsyncSession, request: DataRequest, now: datetime) -> bool:
    """Everything in one transaction. False: retention is running, try later."""
    project_id = request.project_id
    request_id = request.id
    # Waits (seconds at most) for a people / rollups step to finish.
    await db.execute(select(func.pg_advisory_xact_lock(DERIVE_LOCK_ID)))
    await db.execute(select(func.pg_advisory_xact_lock(ROLLUP_LOCK_ID)))
    if not await db.scalar(select(func.pg_try_advisory_xact_lock(ARCHIVE_LOCK_ID))):
        await db.rollback()
        return False

    # Resolved UNDER the locks: no merge can happen meanwhile.
    subject = await resolve_subject(db, request)
    where, values = subject.events_where()
    deleted = await db.execute(text(f"DELETE FROM events AS e WHERE {where}"), {"project_id": project_id, **values})
    await db.execute(delete(AppSession).where(_sessions_of(project_id, subject)))
    archives = await archives_of(db, project_id, subject)
    if subject.person_ids:
        for table in (RollupDailyPeople, RollupDailyEventPeople):
            await db.execute(delete(table).where(table.project_id == project_id, table.person_id.in_(subject.person_ids)))
        # identities and merged people go with them (ON DELETE CASCADE)
        await db.execute(delete(Person).where(Person.id.in_(subject.person_ids)))

    archived = 0
    for archive in archives:
        path = resolve(settings.archive_dir, archive.path)
        if not path.is_file():
            continue
        written, removed = await asyncio.to_thread(rewrite_without, path, subject.needles(), subject.owns_line)
        if written is not None:
            archived += removed
            archive.events = written.lines
            archive.bytes = written.bytes
            archive.sha256 = written.sha256
            archive.rewritten_at = now

    await db.execute(
        update(DataRequest)
        .where(DataRequest.id == request_id)
        .values(
            status=DataRequestStatus.DONE,
            error=None,
            # The identifiers go; subject_hash stays as the record.
            user_id=None,
            anonymous_id=None,
            people=len(subject.person_ids),
            events=deleted.rowcount,
            archived_events=archived,
            finished_at=clock.utc_now(),
        )
    )
    await db.commit()
    return True


# ---- expiry


async def expire_exports(db: AsyncSession, now: datetime) -> int:
    """Delete export files past expires_at. The request row stays (without a file)."""
    expired = (
        await db.execute(
            select(DataRequest.id, DataRequest.file_path).where(
                DataRequest.file_path.is_not(None), DataRequest.expires_at <= now
            )
        )
    ).all()
    for request_id, file_path in expired:
        await asyncio.to_thread(resolve(settings.export_dir, file_path).unlink, missing_ok=True)
        await db.execute(
            update(DataRequest).where(DataRequest.id == request_id).values(file_path=None, file_bytes=None, file_sha256=None)
        )
    await db.commit()
    return len(expired)

