"""
The identity rules (app/domain/identity.py) and the session reference
(app/domain/sessions.py), as plain function calls: no database.

Existing people have positive ids (as the database gives them); people
created in the chunk get negative temporary ids (-1, -2, ...).
"""

from datetime import UTC, datetime, timedelta

import pytest

from app.domain.identity import IdentityGraph
from app.domain.sessions import SESSION_GAP, SessionSpan, sessionize

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def empty_graph() -> IdentityGraph:
    return IdentityGraph({}, {}, {})


# --- new ids ------------------------------------------------------------------------


def test_a_new_install_becomes_a_new_anonymous_person():
    graph = empty_graph()
    person = graph.observe("A", None, at(0))
    assert person == -1
    assert graph.changes.new_people[-1].user_id is None
    assert graph.changes.new_identities == {"A": -1}


def test_the_same_install_twice_is_the_same_person():
    graph = empty_graph()
    assert graph.observe("A", None, at(0)) == graph.observe("A", None, at(5))
    assert len(graph.changes.new_people) == 1


def test_a_user_without_an_install_gets_a_person_and_no_identity():
    graph = empty_graph()
    person = graph.observe(None, "user-42", at(0))
    assert graph.changes.new_people[person].user_id == "user-42"
    assert graph.changes.new_identities == {}


def test_both_new_make_one_person_with_the_user_and_the_install():
    graph = empty_graph()
    person = graph.observe("A", "user-42", at(0))
    assert graph.changes.new_people[person].user_id == "user-42"
    assert graph.changes.new_identities == {"A": person}


def test_an_event_needs_some_id():
    with pytest.raises(ValueError):
        empty_graph().observe(None, None, at(0))


# --- logging in ---------------------------------------------------------------------


def test_logging_in_on_a_known_anonymous_install_gives_that_person_the_user_id():
    graph = IdentityGraph({}, {"A": 9}, {9: None})
    assert graph.observe("A", "user-42", at(0)) == 9
    assert graph.changes.users_added == {9: "user-42"}
    assert graph.changes.new_people == {}


def test_logging_in_within_the_same_chunk_keeps_one_new_person():
    graph = empty_graph()
    first = graph.observe("A", None, at(0))
    second = graph.observe("A", "user-42", at(1))
    assert first == second
    assert graph.changes.new_people[first].user_id == "user-42"
    assert graph.changes.users_added == {}  # a NEW person: the user id is simply in its insert


def test_a_known_user_on_a_new_install_adds_the_install():
    graph = IdentityGraph({"user-42": 7}, {}, {7: "user-42"})
    assert graph.observe("B", "user-42", at(0)) == 7
    assert graph.changes.new_identities == {"B": 7}
    assert graph.changes.new_people == {}


def test_after_the_link_anonymous_events_of_the_install_are_the_users():
    graph = IdentityGraph({"user-42": 7}, {}, {7: "user-42"})
    graph.observe("B", "user-42", at(0))
    assert graph.observe("B", None, at(5)) == 7


# --- merges -------------------------------------------------------------------------


def test_an_existing_anonymous_person_merges_into_the_users_person():
    graph = IdentityGraph({"user-42": 7}, {"C": 8}, {7: "user-42", 8: None})
    assert graph.observe("C", "user-42", at(0)) == 7
    assert graph.changes.merges == {8: 7}
    assert graph.final_person(8) == 7


def test_a_new_anonymous_person_is_simply_never_created():
    graph = IdentityGraph({"user-42": 7}, {}, {7: "user-42"})
    anonymous = graph.observe("C", None, at(0))  # a new phone, before login
    assert graph.observe("C", "user-42", at(3)) == 7
    assert graph.changes.new_people == {}
    assert graph.changes.merges == {}
    assert graph.changes.new_identities == {"C": 7}
    assert graph.final_person(anonymous) == 7  # its earlier event counts for the user


def test_a_new_user_person_folds_into_the_stored_anonymous_one():
    """The stored id survives: the anonymous person gets the user id, the new one is never inserted."""
    graph = IdentityGraph({}, {"A": 9}, {9: None})
    server_side = graph.observe(None, "user-42", at(0))  # a server-side event first
    assert graph.observe("A", "user-42", at(1)) == 9
    assert graph.changes.new_people == {}
    assert graph.changes.users_added == {9: "user-42"}
    assert graph.final_person(server_side) == 9


def test_two_new_people_merge_into_the_users_one():
    graph = empty_graph()
    anonymous = graph.observe("A", None, at(0))
    user = graph.observe(None, "user-42", at(1))
    assert graph.observe("A", "user-42", at(2)) == user
    assert list(graph.changes.new_people) == [user]
    assert graph.changes.new_identities == {"A": user}
    assert graph.final_person(anonymous) == user


def test_a_merged_new_persons_seen_times_move_to_the_kept_one():
    graph = empty_graph()
    graph.observe("A", None, at(0))
    user = graph.observe(None, "user-42", at(30))
    graph.observe("A", "user-42", at(40))
    draft = graph.changes.new_people[user]
    assert (draft.first_seen_at, draft.last_seen_at) == (at(0), at(40))


# --- shared devices: never merge two users ---------------------------------------------


def test_another_user_on_an_install_that_belongs_to_a_user_gets_their_own_person():
    graph = IdentityGraph({}, {"A": 7}, {7: "sara"})
    omar = graph.observe("A", "omar", at(0))
    assert omar < 0 and graph.changes.new_people[omar].user_id == "omar"
    assert graph.by_install["A"] == 7  # the install stays Sara's
    assert graph.changes.shared_device_events == 1
    assert graph.changes.merges == {} and graph.changes.users_added == {}


def test_two_known_users_on_one_install_are_never_merged():
    graph = IdentityGraph({"omar": 5}, {"A": 7}, {7: "sara", 5: "omar"})
    assert graph.observe("A", "omar", at(0)) == 5  # the event is Omar's
    assert graph.changes.merges == {}
    assert graph.by_install["A"] == 7
    assert graph.changes.shared_device_events == 1


def test_anonymous_events_on_a_shared_install_stay_with_its_owner():
    graph = IdentityGraph({"omar": 5}, {"A": 7}, {7: "sara", 5: "omar"})
    graph.observe("A", "omar", at(0))
    assert graph.observe("A", None, at(1)) == 7


def test_a_person_never_ends_up_with_two_user_ids():
    """Every user id maps to one person, and each person to at most one user id."""
    graph = empty_graph()
    for anonymous_id, user_id in [("A", None), ("A", "u1"), ("B", "u2"), ("A", "u2"), ("B", "u1"), ("C", None), ("C", "u2")]:
        graph.observe(anonymous_id, user_id, at(0))
    users_per_person = {}
    for user_id, person in graph.by_user.items():
        users_per_person.setdefault(graph.final_person(person), set()).add(user_id)
    assert all(len(users) == 1 for users in users_per_person.values())


# --- sessions: the reference --------------------------------------------------------------


def test_events_within_the_gap_are_one_session():
    assert sessionize([at(0), at(5), at(29)]) == [SessionSpan(at(0), at(29), 3)]


def test_a_gap_longer_than_30_minutes_starts_a_new_session():
    assert sessionize([at(0), at(10), at(80), at(81), at(500)]) == [
        SessionSpan(at(0), at(10), 2),
        SessionSpan(at(80), at(81), 2),
        SessionSpan(at(500), at(500), 1),
    ]


def test_a_gap_of_exactly_30_minutes_stays_in_the_session():
    assert SESSION_GAP == timedelta(minutes=30)
    assert len(sessionize([at(0), at(30)])) == 1
    assert len(sessionize([at(0), at(30) + timedelta(milliseconds=1)])) == 2


def test_the_order_of_arrival_does_not_matter():
    assert sessionize([at(80), at(0), at(10)]) == sessionize([at(0), at(10), at(80)])


def test_no_events_no_sessions():
    assert sessionize([]) == []
