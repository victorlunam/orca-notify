"""Dedup, outbox cap, TTL, rate cap and burst, retries, persistence."""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path

from orca_notify.outbox import (
    BACKOFF_SECONDS,
    MAX_ITEMS,
    RATE_LIMIT,
    Delivery,
    Outbox,
    atomic_write,
    load_state,
    state_to_json,
)
from orca_notify.payload import ALLOWED_KEYS, Payload


def make_payload(i: int, kind: str = "finished") -> Payload:
    p: Payload = {k: None for k in ALLOWED_KEYS}
    p.update(event_id=f"{i:016x}", event_kind=kind, state="done", schema="factory.orca-event/1")
    return p


class Recorder:
    def __init__(self, *results: Delivery) -> None:
        self.results = list(results)
        self.calls: list[Payload] = []

    def __call__(self, payload: Payload) -> Delivery:
        self.calls.append(payload)
        return self.results.pop(0) if self.results else Delivery.DELIVERED


def box() -> Outbox:
    return Outbox(host="h", schema="factory.orca-event/1", jitter=lambda d: 0.0)


def test_dedup_against_queue_and_sent() -> None:
    ob = box()
    assert ob.enqueue(make_payload(1), 0)
    assert not ob.enqueue(make_payload(1), 0)
    ob.drain(Recorder(), 0)
    assert not ob.enqueue(make_payload(1), 10)
    assert ob.sent == {f"{1:016x}": 0}


def test_sent_ids_expire_after_24h() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    ob.drain(Recorder(), 0)
    ob.expire(24 * 3600 + 1)
    assert ob.sent == {}


def test_outbox_cap_drops_oldest() -> None:
    ob = box()
    for i in range(MAX_ITEMS + 5):
        ob.enqueue(make_payload(i), 0)
    assert len(ob.items) == MAX_ITEMS
    assert ob.items[0].event_id == f"{5:016x}"


def test_ttl_drops_events_older_than_15_minutes() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    rec = Recorder()
    ob.drain(rec, 15 * 60 + 1)
    assert rec.calls == [] and ob.items == []


def test_retry_backoff_schedule_keeps_event_id() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    rec = Recorder(Delivery.RETRY, Delivery.RETRY, Delivery.RETRY, Delivery.RETRY)
    t = 0.0
    delays = []
    for _ in range(4):
        ob.drain(rec, t)
        delays.append(ob.items[0].next_attempt_at - t)
        t = ob.items[0].next_attempt_at
    assert delays == [*BACKOFF_SECONDS, BACKOFF_SECONDS[-1]]
    ob.drain(rec, t)
    assert ob.items == []
    assert {str(c["event_id"]) for c in rec.calls} == {f"{1:016x}"}
    assert len(rec.calls) == 5


def test_not_due_items_wait() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    rec = Recorder(Delivery.RETRY)
    ob.drain(rec, 0)
    ob.drain(rec, 1.0)
    assert len(rec.calls) == 1


def test_jitter_is_added() -> None:
    ob = Outbox(host="h", schema="s", jitter=lambda d: d * 0.1)
    ob.enqueue(make_payload(1), 0)
    ob.drain(Recorder(Delivery.RETRY), 0)
    assert ob.items[0].next_attempt_at == 2.2


def test_timeout_retried_once_then_dropped() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    rec = Recorder(Delivery.TIMEOUT, Delivery.TIMEOUT)
    ob.drain(rec, 0)
    assert len(ob.items) == 1
    ob.drain(rec, 100)
    assert ob.items == []
    assert len(rec.calls) == 2 and rec.calls[0]["event_id"] == rec.calls[1]["event_id"]


def test_stop_keeps_events_and_reports_false() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    ob.enqueue(make_payload(2), 0)
    rec = Recorder(Delivery.STOP)
    assert ob.drain(rec, 0) is False
    assert len(rec.calls) == 1 and len(ob.items) == 2


def test_rejected_event_is_dropped_and_next_is_sent() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    ob.enqueue(make_payload(2), 0)
    rec = Recorder(Delivery.REJECTED)
    ob.drain(rec, 0)
    assert ob.items == [] and len(rec.calls) == 2


def test_no_deliver_keeps_items_until_ttl() -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    ob.drain(None, 10)
    assert len(ob.items) == 1
    ob.drain(None, 15 * 60 + 1)
    assert ob.items == []


def test_rate_cap_collapses_to_one_burst() -> None:
    ob = box()
    for i in range(40):
        ob.enqueue(make_payload(i, "needs_input" if i % 2 else "finished"), 0)
    rec = Recorder()
    ob.drain(rec, 0)
    normal = [c for c in rec.calls if c["event_kind"] != "burst"]
    bursts = [c for c in rec.calls if c["event_kind"] == "burst"]
    assert len(normal) == RATE_LIMIT
    assert len(bursts) == 1
    assert bursts[0]["count"] == 10
    assert bursts[0]["kinds"] == ["finished", "needs_input"]
    assert "repos" not in bursts[0]
    assert ob.items == []


def test_one_burst_per_five_minute_window() -> None:
    ob = box()
    for i in range(31):
        ob.enqueue(make_payload(i), 0)
    rec = Recorder()
    ob.drain(rec, 0)
    for i in range(100, 105):
        ob.enqueue(make_payload(i), 60)
    ob.drain(rec, 60)
    assert sum(1 for c in rec.calls if c["event_kind"] == "burst") == 1
    assert ob.burst_count == 5
    ob.drain(rec, 301)
    bursts = [c for c in rec.calls if c["event_kind"] == "burst"]
    assert len(bursts) == 2 and bursts[1]["count"] == 5


def test_rate_window_rolls_after_an_hour() -> None:
    ob = box()
    for i in range(30):
        ob.enqueue(make_payload(i), 0)
    ob.drain(Recorder(), 0)
    assert ob.capacity() == 0
    ob.expire(3600)
    assert ob.capacity() == RATE_LIMIT


def test_atomic_write_and_roundtrip(tmp_path: Path) -> None:
    ob = box()
    ob.enqueue(make_payload(1), 100)
    ob.sent["abc"] = 100
    path = tmp_path / "state" / "state.json"
    atomic_write(path, state_to_json(ob, {"pane-1": "working"}, 100))
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert [p.name for p in path.parent.iterdir()] == ["state.json"]

    restored = box()
    confirmed = load_state(path, restored, 200)
    assert confirmed == {"pane-1": "working"}
    assert restored.sent == {"abc": 100}
    assert [i.event_id for i in restored.items] == [f"{1:016x}"]


def test_missing_and_corrupt_state_mean_cold_start(tmp_path: Path) -> None:
    assert load_state(tmp_path / "nope.json", box(), 0) is None
    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    assert load_state(bad, box(), 0) is None
    bad.write_text(json.dumps({"version": 99}))
    assert load_state(bad, box(), 0) is None


def test_stale_state_keeps_dedup_but_rebaselines(tmp_path: Path) -> None:
    ob = box()
    ob.sent["abc"] = 0
    path = tmp_path / "state.json"
    atomic_write(path, state_to_json(ob, {"a": "done"}, 0))
    assert load_state(path, box(), 25 * 3600) is None


def test_tampered_outbox_items_are_dropped(tmp_path: Path) -> None:
    ob = box()
    ob.enqueue(make_payload(1), 0)
    doc = json.loads(state_to_json(ob, {}, 0))
    doc["outbox"][0]["payload"]["title"] = "x"
    path = tmp_path / "state.json"
    path.write_text(json.dumps(doc))
    restored = box()
    load_state(path, restored, 1)
    assert restored.items == []
