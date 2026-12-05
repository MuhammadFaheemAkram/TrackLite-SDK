"""
THE IDENTITY GRAPH: which events belong to the same PERSON?

Pure Python, no database (like app/domain/events.py): the worker loads the
part of the graph a chunk of events touches, this class DECIDES, and
app/services/derive_service.py WRITES the decisions. Every rule below is
tested with plain function calls (tests/test_identity_rules.py).


THE PROBLEM
-----------
An event names its sender in one or two ways:

    anonymousId   the INSTALL: a UUID the SDK makes on first launch and keeps
                  until the app is uninstalled (or TrackLite.reset() on logout)
    userId        the app's OWN user id, after TrackLite.setUserId("user-42")

Sara installs the app, browses for a while (anonymous events), signs up
(events now carry both ids), and later installs the app on her tablet too.
Three kinds of events, one person. "Did people who viewed the pricing
screen buy within a day?" (a Phase 5 funnel) must see that the anonymous
"pricing_viewed" and the logged-in "purchase_completed" are the SAME person.

    install A ──┐
                ├──> person 7 (userId "user-42")
    install B ──┘


THE DATA (two tables, app/models/person.py)
-------------------------------------------
    people       id, user_id (null for someone who never logged in), first/last seen
    identities   (project, anonymous_id) -> person id    "this install belongs to that person"

The PERSON OF AN EVENT is decided by one rule, used everywhere (the
timeline, and the rollups and funnels of Phases 4-5):

    the event has a userId   -> the person with that user id
    otherwise                -> the person its anonymousId belongs to

So a user id always wins. That's what keeps a SHARED phone right (below).


THE RULES, for each event the worker reads (in the order they arrived)
---------------------------------------------------------------------
    only an install A (anonymous)
        A is known                  -> nothing new
        A is new                    -> a new ANONYMOUS person (no user id), A -> it

    only a user U (no install: a server-side event)
        U is known                  -> nothing new
        U is new                    -> a new person with user id U

    both A and U (the "identify" moment, and every logged-in event after it)
        both new                    -> a new person with user id U; A -> it
        A known, U new:
          A's person has no user    -> that person GETS user id U (no new person:
                                       the anonymous history simply becomes Sara's)
          A's person is another user-> SHARED DEVICE: U gets a NEW person, A stays
        A new, U known              -> A -> U's person (Sara's tablet)
        both known, same person     -> nothing new
        both known, different:
          A's person has no user    -> MERGE: A's anonymous person goes INTO U's
                                       (Sara browsed on a new phone, then logged in)
          A's person is another user-> SHARED DEVICE again: nothing changes

THE ONE RULE THAT NEVER BENDS: two people with DIFFERENT user ids are never
merged. On a family tablet where Sara logs out and Omar logs in (with an SDK
that doesn't reset its anonymous id on logout), the install stays Sara's
and Omar's events still count for Omar, because a user id always wins.
Merging would fuse two real people forever; not merging only leaves Omar's
pre-login events on that tablet with Sara. Mixpanel and Amplitude make the
same choice. (TrackLite.reset() on logout, Android/iOS 7B, avoids even that.)


MERGES, AND WHY ONLY ANONYMOUS PEOPLE ARE MERGED
------------------------------------------------
A merge moves the dropped person's installs to the kept person and leaves a
pointer (people.merged_into_id), so a dashboard link to the old id still
leads somewhere. Because only a person WITHOUT a user id is ever dropped,
a person never has more than one user id.

Which one is kept? The one already in the database: if Sara's person exists
and the anonymous one is new in this chunk, the new one simply isn't
created. If BOTH exist, the user's person is kept (its id is the one a
dashboard has most likely shown). Only when the user's person is the new
one does the anonymous (existing) person get the user id instead: then no
stored id changes at all.


NEW PEOPLE GET TEMPORARY IDS
----------------------------
A person created for this chunk has no database id yet. It gets a NEGATIVE
temporary id (-1, -2, ...); the service inserts all new people in ONE
statement and swaps the temporary ids for the real ones. A temporary person
that is merged away before that is simply never inserted.

Android analogy: deciding the whole Room transaction in memory first (a
use case), then writing it in one go.
"""

from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class PersonDraft:
    """One person as this chunk sees it: an existing one (id > 0) or a new one (id < 0)."""

    id: int
    user_id: str | None
    first_seen_at: datetime | None = None  # only for NEW people (an existing one's are in the database)
    last_seen_at: datetime | None = None


@dataclass
class IdentityChanges:
    """What the service must write, once the whole chunk has been observed."""

    new_people: dict[int, PersonDraft] = field(default_factory=dict)  # temporary id -> draft
    # Existing people who just got a user id (their anonymous history becomes the user's).
    users_added: dict[int, str] = field(default_factory=dict)  # person id -> user id
    # Installs seen for the first time (person id may be temporary).
    new_identities: dict[str, int] = field(default_factory=dict)  # anonymous id -> person id
    # Existing anonymous people merged into another person.
    merges: dict[int, int] = field(default_factory=dict)  # dropped person id -> kept person id
    # Events whose install already belonged to a DIFFERENT user (counted, for the logs).
    shared_device_events: int = 0


class IdentityGraph:
    """
    The identity graph of ONE project, for one chunk of events.

        graph = IdentityGraph(people_by_user, people_by_install, user_of_person)
        person_id = graph.observe(anonymous_id, user_id, ts)     # for each event, in order
        changes = graph.changes                                    # what to write

    The three dicts are what the database already knows about the ids in
    this chunk (and nothing more: the rest of the graph doesn't matter here).
    """

    def __init__(
        self,
        people_by_user: dict[str, int],
        people_by_install: dict[str, int],
        user_of_person: dict[int, str | None],
    ):
        self.by_user = dict(people_by_user)  # user id -> person id
        self.by_install = dict(people_by_install)  # anonymous id -> person id
        self.user_of = dict(user_of_person)  # person id -> its user id (or None)
        self.changes = IdentityChanges()
        self._next_temporary_id = -1
        # A merged-away person -> the person it went into. Earlier events of
        # this chunk may have been given the dropped id; final_person() fixes them.
        self._merged_into: dict[int, int] = {}

    # ------------------------------------------------------------------ the rules

    def observe(self, anonymous_id: str | None, user_id: str | None, ts: datetime) -> int:
        """Apply one event to the graph. Returns the person the event belongs to (perhaps temporary)."""
        if anonymous_id is None and user_id is None:
            raise ValueError("An event needs an anonymous id or a user id (the validator guarantees one).")

        if user_id is None:
            person = self._person_of_install(anonymous_id, ts)
        elif anonymous_id is None:
            person = self._person_of_user(user_id, ts)
        else:
            person = self._link(anonymous_id, user_id, ts)

        self._seen(person, ts)
        return person

    def _person_of_install(self, anonymous_id: str, ts: datetime) -> int:
        known = self.by_install.get(anonymous_id)
        if known is not None:
            return known
        person = self._new_person(None, ts)
        self._add_install(anonymous_id, person)
        return person

    def _person_of_user(self, user_id: str, ts: datetime) -> int:
        known = self.by_user.get(user_id)
        if known is not None:
            return known
        return self._new_person(user_id, ts)

    def _link(self, anonymous_id: str, user_id: str, ts: datetime) -> int:
        user_person = self.by_user.get(user_id)
        install_person = self.by_install.get(anonymous_id)

        if user_person is None and install_person is None:
            person = self._new_person(user_id, ts)
            self._add_install(anonymous_id, person)
            return person

        if user_person is None:
            # A known install, a new user id.
            if self.user_of[install_person] is None:
                self._give_user(install_person, user_id)
                return install_person
            # SHARED DEVICE: the install already belongs to someone else.
            self.changes.shared_device_events += 1
            return self._new_person(user_id, ts)

        if install_person is None:
            # A known user on a new install (Sara's tablet).
            self._add_install(anonymous_id, user_person)
            return user_person

        if install_person == user_person:
            return user_person

        if self.user_of[install_person] is not None:
            # SHARED DEVICE: never merge two users. The event is the user's.
            self.changes.shared_device_events += 1
            return user_person

        # The install's person is anonymous: merge it into the user's.
        return self._merge(anonymous_person=install_person, user_person=user_person, user_id=user_id)

    # ------------------------------------------------------------------ merging

    def _merge(self, anonymous_person: int, user_person: int, user_id: str) -> int:
        """Fold an anonymous person and a user's person into one. Returns the one kept."""
        if user_person > 0 or anonymous_person < 0:
            # The usual case: keep the user's person, drop the anonymous one.
            kept, dropped = user_person, anonymous_person
        else:
            # The user's person is NEW (this chunk) and the anonymous one is
            # stored: the stored one gets the user id, the new one is never inserted.
            kept, dropped = anonymous_person, user_person
            self._give_user(kept, user_id)

        # Every install of the dropped person now belongs to the kept one.
        for install, person in list(self.by_install.items()):
            if person == dropped:
                self.by_install[install] = kept
                if install in self.changes.new_identities:
                    self.changes.new_identities[install] = kept

        if dropped < 0:
            # Never inserted: just forget it, but keep its seen times.
            draft = self.changes.new_people.pop(dropped)
            if draft.first_seen_at is not None:
                self._seen(kept, draft.first_seen_at)
                self._seen(kept, draft.last_seen_at)
        else:
            self.changes.merges[dropped] = kept
        # (The kept person has a user id now, so it can never be dropped
        # later: merges are always ONE step, never chains.)
        self._merged_into[dropped] = kept
        return kept

    # ------------------------------------------------------------------ small steps

    def _new_person(self, user_id: str | None, ts: datetime) -> int:
        person = self._next_temporary_id
        self._next_temporary_id -= 1
        self.changes.new_people[person] = PersonDraft(id=person, user_id=user_id, first_seen_at=ts, last_seen_at=ts)
        self.user_of[person] = user_id
        if user_id is not None:
            self.by_user[user_id] = person
        return person

    def _add_install(self, anonymous_id: str, person: int) -> None:
        self.by_install[anonymous_id] = person
        self.changes.new_identities[anonymous_id] = person

    def _give_user(self, person: int, user_id: str) -> None:
        self.user_of[person] = user_id
        self.by_user[user_id] = person
        if person < 0:
            self.changes.new_people[person].user_id = user_id
        else:
            self.changes.users_added[person] = user_id

    def _seen(self, person: int, ts: datetime) -> None:
        """New people carry their seen times in the draft (existing ones are updated by the service)."""
        draft = self.changes.new_people.get(person)
        if draft is None:
            return
        if draft.first_seen_at is None or ts < draft.first_seen_at:
            draft.first_seen_at = ts
        if draft.last_seen_at is None or ts > draft.last_seen_at:
            draft.last_seen_at = ts

    def final_person(self, person: int) -> int:
        """The person an id ended up as, after the merges of this chunk."""
        while person in self._merged_into:
            person = self._merged_into[person]
        return person
