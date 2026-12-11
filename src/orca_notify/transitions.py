"""Transition detection with 2-poll debounce, startup baseline and vanish detection."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from orca_notify.source import AgentRow, PollResult

CONFIRM_POLLS = 2
NEEDS_INPUT_STATES = frozenset({"blocked", "waiting"})


@dataclass(frozen=True)
class Event:
    event_kind: str
    state: str
    row: AgentRow
    # updatedAt from Orca when present, else lastSeenAt (epoch ms) of the row.
    ref: int | str


@dataclass
class _Track:
    confirmed: str | None
    row: AgentRow
    last_seen_ms: int
    pending: str | None = None
    pending_count: int = 0
    absent_count: int = 0


def _transition(old: str | None, new: str) -> str | None:
    if new == old:
        return None
    if new == "done":
        return "finished"
    if new in NEEDS_INPUT_STATES:
        return "needs_input"
    return None


class TransitionDetector:
    """Feed it every poll result; it returns the events confirmed by that poll.

    Failed polls are neutral: they neither advance nor reset any counter.
    Truncated polls update visible rows but never count as evidence of absence.
    """

    def __init__(
        self,
        ignore: Sequence[re.Pattern[str]] = (),
        restored: Mapping[str, str] | None = None,
    ) -> None:
        self._ignore = tuple(ignore)
        self._restored = dict(restored or {})
        self._tracks: dict[str, _Track] = {}
        self._baselined = False

    @property
    def baselined(self) -> bool:
        return self._baselined

    def confirmed_states(self) -> dict[str, str]:
        if not self._baselined:
            return dict(self._restored)
        return {k: t.confirmed for k, t in self._tracks.items() if t.confirmed is not None}

    def _ignored(self, row: AgentRow) -> bool:
        fields = [v for v in (row.repo, row.workspace) if v]
        return any(p.search(v) for p in self._ignore for v in fields)

    def observe(self, poll: PollResult, now_ms: int) -> list[Event]:
        if not poll.ok:
            return []
        rows = {k: r for k, r in poll.rows.items() if not self._ignored(r)}
        if not self._baselined:
            if poll.truncated:
                return []
            self._take_baseline(rows, now_ms)
            return []

        events: list[Event] = []
        for key, row in rows.items():
            track = self._tracks.get(key)
            if track is None:
                self._tracks[key] = _Track(
                    confirmed=None, row=row, last_seen_ms=now_ms, pending=row.state, pending_count=1
                )
                continue
            track.row = row
            track.last_seen_ms = now_ms
            track.absent_count = 0
            if row.state == track.confirmed:
                track.pending, track.pending_count = None, 0
                continue
            if row.state == track.pending:
                track.pending_count += 1
            else:
                track.pending, track.pending_count = row.state, 1
            if track.pending_count >= CONFIRM_POLLS:
                kind = _transition(track.confirmed, row.state)
                track.confirmed, track.pending, track.pending_count = row.state, None, 0
                if kind is not None:
                    events.append(Event(kind, row.state, row, _ref(row, now_ms)))

        if not poll.truncated:
            for key in [k for k in self._tracks if k not in rows]:
                track = self._tracks[key]
                track.absent_count += 1
                track.pending, track.pending_count = None, 0
                if track.absent_count < CONFIRM_POLLS:
                    continue
                del self._tracks[key]
                event = _vanish_event(track)
                if event is not None:
                    events.append(event)
        return events

    def _take_baseline(self, rows: Mapping[str, AgentRow], now_ms: int) -> None:
        for key, row in rows.items():
            previous = self._restored.get(key)
            track = _Track(confirmed=previous or row.state, row=row, last_seen_ms=now_ms)
            if previous is not None and previous != row.state:
                track.pending, track.pending_count = row.state, 1
            self._tracks[key] = track
        # Restored rows that are not visible now are forgotten, never reported as vanished.
        self._restored = {}
        self._baselined = True


def _vanish_event(track: _Track) -> Event | None:
    """Event for a row that disappeared for CONFIRM_POLLS successful polls.

    A confirmed `working` row whose last sample was still `working` ended unexpectedly.
    If its last sample was already `done`/`blocked`/`waiting` (seen for fewer than two polls
    before Orca removed it), report that transition instead of losing it."""
    if track.confirmed != "working":
        return None
    ref = _ref(track.row, track.last_seen_ms)
    if track.row.state == "working":
        return Event("ended_unexpectedly", "working", track.row, ref)
    kind = _transition("working", track.row.state)
    return None if kind is None else Event(kind, track.row.state, track.row, ref)


def _ref(row: AgentRow, last_seen_ms: int) -> int | str:
    return row.updated_at if row.updated_at is not None else last_seen_ms
