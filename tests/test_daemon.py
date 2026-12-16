"""End-to-end loop: baseline, send, restart without replay, failed polls, fail closed."""

from __future__ import annotations

import json
import threading
from pathlib import Path

from orca_notify.config import Config
from orca_notify.daemon import EXIT_SOURCE_UNAVAILABLE, Daemon
from orca_notify.outbox import Delivery
from orca_notify.payload import ALLOWED_KEYS, Payload
from orca_notify.source import PollResult
from tests.helpers import FAILED, poll, row


def config(tmp_path: Path) -> Config:
    return Config(
        webhook_url="https://hooks.example.com/webhook",
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=tmp_path,
        schema="factory.orca-event/1",
        credentials_dir=None,
    )


class Script:
    def __init__(self, *polls: PollResult) -> None:
        self.polls = list(polls)

    def __call__(self) -> PollResult:
        return self.polls.pop(0)


class Clock:
    def __init__(self) -> None:
        self.t = 1765467064.0

    def __call__(self) -> float:
        self.t += 5
        return self.t


class Sink:
    def __init__(self, result: Delivery = Delivery.DELIVERED) -> None:
        self.result = result
        self.sent: list[Payload] = []

    def __call__(self, payload: Payload) -> Delivery:
        self.sent.append(payload)
        return self.result


def run_all(d: Daemon, n: int) -> list[int | None]:
    return [d.tick() for _ in range(n)]


def test_legacy_payload_matches_golden_file(tmp_path: Path) -> None:
    sink = Sink()
    working = poll(row("pane-7", "working"))
    done = poll(row("pane-7", "done", updated_at=1765467064000))
    daemon = Daemon(
        config(tmp_path),
        poll=Script(working, done, done),
        deliver=sink,
        clock=lambda: 1765467064.0,
    )
    run_all(daemon, 3)
    golden = json.loads((Path(__file__).parent / "golden" / "finished.json").read_text())
    assert sink.sent == [golden]
    assert (tmp_path / "state.json").is_file()
    assert not (tmp_path / "targets").exists()


def test_finish_sends_exactly_one_event_and_persists(tmp_path: Path) -> None:
    sink = Sink()
    a_working, a_done = poll(row("a", "working")), poll(row("a", "done", updated_at=2))
    d = Daemon(config(tmp_path), poll=Script(a_working, a_done, a_done, a_done),
               deliver=sink, clock=Clock())
    run_all(d, 4)
    assert [p["event_kind"] for p in sink.sent] == ["finished"]
    assert set(sink.sent[0]) == set(ALLOWED_KEYS)
    assert (tmp_path / "state.json").exists()


def test_restart_mid_state_does_not_replay(tmp_path: Path) -> None:
    sink = Sink()
    a_working, a_done = poll(row("a", "working")), poll(row("a", "done", updated_at=2))
    d = Daemon(config(tmp_path), poll=Script(a_working, a_done, a_done), deliver=sink,
               clock=Clock())
    run_all(d, 3)
    assert len(sink.sent) == 1
    d2 = Daemon(config(tmp_path), poll=Script(a_done, a_done, a_done), deliver=sink,
                clock=Clock())
    run_all(d2, 3)
    assert len(sink.sent) == 1


def test_change_while_down_is_emitted_once_after_restart(tmp_path: Path) -> None:
    sink = Sink()
    a_working, a_blocked = poll(row("a", "working")), poll(row("a", "blocked", updated_at=3))
    run_all(Daemon(config(tmp_path), poll=Script(a_working, a_working), deliver=sink,
                   clock=Clock()), 2)
    d2 = Daemon(config(tmp_path), poll=Script(a_blocked, a_blocked, a_blocked), deliver=sink,
                clock=Clock())
    run_all(d2, 3)
    assert [p["event_kind"] for p in sink.sent] == ["needs_input"]


def test_five_failed_polls_exit_nonzero_without_vanish(tmp_path: Path) -> None:
    sink = Sink()
    d = Daemon(config(tmp_path), poll=Script(poll(row("a", "working")), *[FAILED] * 5),
               deliver=sink, clock=Clock())
    codes = run_all(d, 6)
    assert codes[:5] == [None] * 5 and codes[5] == EXIT_SOURCE_UNAVAILABLE
    assert sink.sent == []


def test_missing_credential_means_no_sends(tmp_path: Path) -> None:
    a_working, a_done = poll(row("a", "working")), poll(row("a", "done"))
    d = Daemon(config(tmp_path), poll=Script(a_working, a_done, a_done), deliver=None,
               clock=Clock())
    run_all(d, 3)
    assert not d.sending_enabled
    assert d.outbox is not None
    assert len(d.outbox.items) == 1  # queued, never sent; expires by TTL


def test_auth_gone_stops_sending_but_keeps_polling(tmp_path: Path) -> None:
    sink = Sink(Delivery.STOP)
    rows = [poll(row("a", "working"), row("b", "working"))]
    rows += [poll(row("a", "done"), row("b", "working"))] * 2
    rows += [poll(row("a", "done"), row("b", "done"))] * 3
    d = Daemon(config(tmp_path), poll=Script(*rows), deliver=sink, clock=Clock())
    assert run_all(d, 6) == [None] * 6
    assert len(sink.sent) == 1  # one try, then silence: no storm
    assert not d.sending_enabled


def test_run_once_returns_zero(tmp_path: Path) -> None:
    d = Daemon(config(tmp_path), poll=Script(poll()), deliver=Sink(), clock=Clock())
    assert d.run(threading.Event(), once=True) == 0


def test_state_file_written_only_on_change(tmp_path: Path) -> None:
    same = poll(row("a", "working"))
    d = Daemon(config(tmp_path), poll=Script(same, same, same), deliver=Sink(), clock=Clock())
    d.tick()
    first = (tmp_path / "state.json").stat().st_mtime_ns
    d.tick()
    d.tick()
    assert (tmp_path / "state.json").stat().st_mtime_ns == first


def test_idle_for_more_than_a_day_keeps_state_fresh_across_restart(tmp_path: Path) -> None:
    """Heartbeat: 30 quiet hourly ticks must not make state.json look stale (24 h cutoff)."""
    hour = 3600.0
    clock = Clock()
    clock.t = 1765467064.0
    ticks = {"n": 0}

    def hourly() -> float:
        ticks["n"] += 1
        return clock.t + ticks["n"] * hour

    quiet = poll(row("a", "working"))
    d = Daemon(config(tmp_path), poll=Script(*[quiet] * 30), deliver=Sink(), clock=hourly)
    run_all(d, 30)
    restored = Daemon(config(tmp_path), poll=Script(poll(row("a", "done")), poll(row("a", "done"))),
                      deliver=(sink := Sink()), clock=lambda: clock.t + 31 * hour)
    assert restored.detector.confirmed_states() == {"a": "working"}
    run_all(restored, 2)
    assert [p["event_kind"] for p in sink.sent] == ["finished"]  # not lost to a cold baseline
