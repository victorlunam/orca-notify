"""Transition table (spec 3.3), debounce, baseline, restart, vanish, failed polls."""

from __future__ import annotations

import re

import pytest

from orca_notify.source import PollResult
from orca_notify.transitions import Event, TransitionDetector
from tests.helpers import FAILED, poll, row


def feed(det: TransitionDetector, *polls: PollResult) -> list[Event]:
    events: list[Event] = []
    for i, p in enumerate(polls):
        events.extend(det.observe(p, now_ms=10_000 + i))
    return events


def baseline(*rows_: tuple[str, str]) -> TransitionDetector:
    det = TransitionDetector()
    assert det.observe(poll(*(row(k, s) for k, s in rows_)), now_ms=1) == []
    return det


@pytest.mark.parametrize(
    ("old", "new", "kind"),
    [
        ("working", "done", "finished"),
        ("blocked", "done", "finished"),
        ("waiting", "done", "finished"),
        ("working", "blocked", "needs_input"),
        ("done", "blocked", "needs_input"),
        ("working", "waiting", "needs_input"),
        ("done", "waiting", "needs_input"),
        ("blocked", "waiting", "needs_input"),
        ("waiting", "blocked", "needs_input"),
        ("done", "working", None),
        ("blocked", "working", None),
        ("waiting", "working", None),
    ],
)
def test_transition_table(old: str, new: str, kind: str | None) -> None:
    det = baseline(("a", old))
    first = det.observe(poll(row("a", new, updated_at=2)), now_ms=2)
    assert first == []  # one poll is never enough
    second = det.observe(poll(row("a", new, updated_at=2)), now_ms=3)
    if kind is None:
        assert second == []
    else:
        assert [(e.event_kind, e.state) for e in second] == [(kind, new)]
    # stable afterwards: no repeat
    assert det.observe(poll(row("a", new, updated_at=2)), now_ms=4) == []


def test_flap_under_two_polls_sends_nothing() -> None:
    det = baseline(("a", "working"))
    events = feed(
        det,
        poll(row("a", "done")),
        poll(row("a", "working")),
        poll(row("a", "blocked")),
        poll(row("a", "working")),
    )
    assert events == []


def test_baseline_sends_nothing_even_for_done_rows() -> None:
    det = TransitionDetector()
    assert det.observe(poll(row("a", "done"), row("b", "blocked")), now_ms=1) == []
    assert det.observe(poll(row("a", "done"), row("b", "blocked")), now_ms=2) == []


def test_baseline_waits_for_a_successful_untruncated_poll() -> None:
    det = TransitionDetector()
    assert det.observe(FAILED, now_ms=1) == []
    assert det.observe(poll(row("a", "done"), truncated=True), now_ms=2) == []
    assert not det.baselined
    det.observe(poll(row("a", "done")), now_ms=3)
    assert det.baselined
    assert feed(det, poll(row("a", "done")), poll(row("a", "done"))) == []


def test_new_row_already_done_emits_after_confirmation() -> None:
    det = baseline(("a", "working"))
    assert det.observe(poll(row("a", "working"), row("b", "done")), now_ms=2) == []
    ev = det.observe(poll(row("a", "working"), row("b", "done")), now_ms=3)
    assert [(e.event_kind, e.row.key) for e in ev] == [("finished", "b")]


@pytest.mark.parametrize("state", ["blocked", "waiting"])
def test_new_row_needing_input_emits(state: str) -> None:
    det = baseline()
    ev = feed(det, poll(row("b", state)), poll(row("b", state)))
    assert [(e.event_kind, e.state) for e in ev] == [("needs_input", state)]


def test_new_row_working_is_silent() -> None:
    det = baseline()
    assert feed(det, poll(row("b", "working")), poll(row("b", "working"))) == []


def test_rearming_done_working_done() -> None:
    det = baseline(("a", "working"))
    events = feed(
        det,
        poll(row("a", "done", updated_at=1)),
        poll(row("a", "done", updated_at=1)),
        poll(row("a", "working", updated_at=2)),
        poll(row("a", "working", updated_at=2)),
        poll(row("a", "done", updated_at=3)),
        poll(row("a", "done", updated_at=3)),
    )
    assert [(e.event_kind, e.ref) for e in events] == [("finished", 1), ("finished", 3)]


def test_rearming_needs_input() -> None:
    det = baseline(("a", "working"))
    events = feed(
        det,
        poll(row("a", "blocked", updated_at=1)),
        poll(row("a", "blocked", updated_at=1)),
        poll(row("a", "working", updated_at=2)),
        poll(row("a", "working", updated_at=2)),
        poll(row("a", "blocked", updated_at=3)),
        poll(row("a", "blocked", updated_at=3)),
    )
    assert [e.event_kind for e in events] == ["needs_input", "needs_input"]


def test_working_vanished_two_polls_is_ended_unexpectedly() -> None:
    det = baseline(("a", "working"), ("b", "working"))
    assert det.observe(poll(row("b", "working")), now_ms=2) == []
    ev = det.observe(poll(row("b", "working")), now_ms=3)
    assert [(e.event_kind, e.state, e.row.key) for e in ev] == [
        ("ended_unexpectedly", "working", "a")
    ]
    assert det.observe(poll(row("b", "working")), now_ms=4) == []


def test_vanish_uses_last_seen_when_updated_at_missing() -> None:
    det = TransitionDetector()
    det.observe(poll(row("a", "working", updated_at=None)), now_ms=77)
    ev = feed(det, poll(), poll())
    assert ev[0].ref == 77


@pytest.mark.parametrize("state", ["done", "blocked", "waiting"])
def test_notified_states_vanishing_are_silent(state: str) -> None:
    det = baseline(("a", state))
    assert feed(det, poll(), poll(), poll()) == []


def test_vanish_needs_two_consecutive_absences() -> None:
    det = baseline(("a", "working"))
    assert feed(det, poll(), poll(row("a", "working")), poll(), poll(row("a", "working"))) == []


def test_failed_polls_never_count_as_vanished() -> None:
    det = baseline(("a", "working"))
    assert feed(det, FAILED, FAILED, FAILED, FAILED) == []
    assert feed(det, poll(row("a", "working"))) == []


def test_truncated_polls_never_count_as_vanished() -> None:
    det = baseline(("a", "working"), ("b", "working"))
    trunc = poll(row("b", "working"), truncated=True)
    assert feed(det, trunc, trunc, trunc) == []


def test_truncated_poll_still_confirms_visible_changes() -> None:
    det = baseline(("a", "working"))
    trunc = poll(row("a", "done"), truncated=True)
    assert [e.event_kind for e in feed(det, trunc, trunc)] == ["finished"]


def test_failed_poll_is_neutral_for_debounce() -> None:
    det = baseline(("a", "working"))
    ev = feed(det, poll(row("a", "done")), FAILED, poll(row("a", "done")))
    assert [e.event_kind for e in ev] == ["finished"]


def test_restart_emits_change_that_happened_while_down_once() -> None:
    det = TransitionDetector(restored={"a": "working", "gone": "working"})
    assert det.confirmed_states() == {"a": "working", "gone": "working"}
    assert det.observe(poll(row("a", "done")), now_ms=1) == []  # baseline
    ev = det.observe(poll(row("a", "done")), now_ms=2)
    assert [e.event_kind for e in ev] == ["finished"]
    # the row that disappeared while we were down is never reported
    assert feed(det, poll(row("a", "done")), poll(row("a", "done")), poll()) == []
    assert "gone" not in det.confirmed_states()


def test_restart_without_change_replays_nothing() -> None:
    det = TransitionDetector(restored={"a": "done"})
    assert feed(det, poll(row("a", "done")), poll(row("a", "done"))) == []


def test_restart_unknown_rows_join_baseline_silently() -> None:
    det = TransitionDetector(restored={"a": "working"})
    assert feed(det, poll(row("a", "working"), row("n", "done")), poll(row("n", "done"))) == []


def test_ignore_regex_on_repo_and_workspace() -> None:
    det = TransitionDetector(ignore=[re.compile("^scratch-"), re.compile("-worker-[0-9]+$")])
    working = (
        row("a", "working", repo="scratch-repo"),
        row("b", "working", workspace="build-worker-3"),
        row("c", "working"),
    )
    det.observe(poll(*working), now_ms=1)
    rows = (
        row("a", "done", repo="scratch-repo"),
        row("b", "done", workspace="build-worker-3"),
        row("c", "done"),
    )
    ev = feed(det, poll(*rows), poll(*rows))
    assert [e.row.key for e in ev] == ["c"]


def test_confirmed_states_snapshot() -> None:
    det = baseline(("a", "working"), ("b", "done"))
    assert det.confirmed_states() == {"a": "working", "b": "done"}


def test_working_then_one_poll_done_then_vanished_emits_finished() -> None:
    det = baseline(("a", "working"))
    ev = feed(det, poll(row("a", "done", updated_at=9)), poll(), poll())
    assert [(e.event_kind, e.state, e.ref) for e in ev] == [("finished", "done", 9)]
    assert feed(det, poll(), poll()) == []


def test_working_then_one_poll_blocked_then_vanished_emits_needs_input() -> None:
    det = baseline(("a", "working"))
    ev = feed(det, poll(row("a", "blocked")), poll(), poll())
    assert [(e.event_kind, e.state) for e in ev] == [("needs_input", "blocked")]


def test_one_poll_done_vanish_needs_two_absent_polls() -> None:
    det = baseline(("a", "working"))
    assert feed(det, poll(row("a", "done")), poll()) == []
