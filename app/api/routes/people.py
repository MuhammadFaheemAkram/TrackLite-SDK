"""
People: who sent the events (Phase 3, under /api/v1, any project member).

    GET  /projects/{id}/people                          most recently seen first; ?userId= / ?anonymousId= to find one
    GET  /projects/{id}/people/{personId}               one person: user id, installs, merged ids
    GET  /projects/{id}/people/{personId}/events        their events, newest first (the timeline)
    GET  /projects/{id}/people/{personId}/sessions      their sessions, newest first

People and sessions are built by the worker 2-3 minutes after the events
arrive (`processedUntil` in the answers says how far it got). The timeline
reads the raw events, so it's current for the installs a person already has.

Android analogy: the "User explorer" of Firebase Analytics / the user
profile of Amplitude, as an API for the sample app's Server tab (7B).
"""

import uuid
from typing import Annotated

from fastapi import APIRouter, Query

from app.api.deps import PeopleServiceDep
from app.api.params import RowId
from app.schemas.people import PeoplePage, PersonResponse, SessionPage, TimelinePage

router = APIRouter(prefix="/projects/{project_id}/people", tags=["People"])

PageSize = Annotated[int, Query(ge=1, le=100)]
Cursor = Annotated[str | None, Query(max_length=200, description="The `nextCursor` of the previous page.")]


@router.get("", response_model=PeoplePage)
async def list_people(
    project_id: uuid.UUID,
    service: PeopleServiceDep,
    user_id: Annotated[str | None, Query(alias="userId", max_length=200)] = None,
    anonymous_id: Annotated[str | None, Query(alias="anonymousId", max_length=200)] = None,
    limit: PageSize = 20,
    cursor: Cursor = None,
):
    """
    Most recently seen first. `?userId=user-42` or `?anonymousId=…` finds one
    person (a page of 0 or 1). Merged-away people are not listed.
    """
    return await service.list(project_id, user_id, anonymous_id, limit, cursor)


@router.get("/{person_id}", response_model=PersonResponse)
async def read_person(project_id: uuid.UUID, person_id: RowId, service: PeopleServiceDep):
    """A merged-away id answers with the person it went into (look at `id`)."""
    return await service.get(project_id, person_id)


@router.get("/{person_id}/events", response_model=TimelinePage)
async def person_timeline(
    project_id: uuid.UUID,
    person_id: RowId,
    service: PeopleServiceDep,
    limit: PageSize = 50,
    cursor: Cursor = None,
):
    """
    The person's events from every install, newest first: anonymous ones from
    before they logged in included. An event with ANOTHER user id is never
    here, even from one of this person's installs (a shared device).
    """
    return await service.timeline(project_id, person_id, limit, cursor)


@router.get("/{person_id}/sessions", response_model=SessionPage)
async def person_sessions(
    project_id: uuid.UUID,
    person_id: RowId,
    service: PeopleServiceDep,
    limit: PageSize = 20,
    cursor: Cursor = None,
):
    """`source`: SDK (the app's own session ids) or INFERRED (cut at 30-minute gaps)."""
    return await service.sessions(project_id, person_id, limit, cursor)
