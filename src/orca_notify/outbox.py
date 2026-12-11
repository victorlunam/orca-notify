"""Persisted outbox: dedup, rate cap with burst collapse, retry backoff, TTL, state file."""

from __future__ import annotations

import contextlib
import enum
import json
import logging
import os
import random
import tempfile
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path

from orca_notify.payload import Payload, build_burst_payload, is_allowed_payload

log = logging.getLogger("orca_notify.outbox")

MAX_ITEMS = 50
EVENT_TTL_SECONDS = 15 * 60
DEDUP_TTL_SECONDS = 24 * 3600
RATE_LIMIT = 30
RATE_WINDOW_SECONDS = 3600
BURST_WINDOW_SECONDS = 5 * 60
BACKOFF_SECONDS = (2.0, 10.0, 60.0)
MAX_TIMEOUT_RETRIES = 1
STATE_VERSION = 1
_STATES = frozenset({"working", "blocked", "waiting", "done"})


class Delivery(enum.Enum):
    DELIVERED = "delivered"
    RETRY = "retry"  # network error, 408, 429, 5xx
    TIMEOUT = "timeout"
    STOP = "stop"  # 401/403/404 or refused redirect: stop sending, keep polling
    REJECTED = "rejected"  # other 4xx: drop this event


Deliver = Callable[[Payload], Delivery]


def default_jitter(delay: float) -> float:
    return random.uniform(0.0, delay * 0.2)


@dataclass
class OutboxItem:
    event_id: str
    payload: Payload
    created_at: float
    attempts: int = 0
    timeouts: int = 0
    next_attempt_at: float = 0.0


@dataclass
class Outbox:
    host: str
    schema: str
    items: list[OutboxItem] = field(default_factory=list)
    sent: dict[str, float] = field(default_factory=dict)
    send_times: list[float] = field(default_factory=list)
    burst_count: int = 0
    burst_kinds: list[str] = field(default_factory=list)
    last_burst_at: float | None = None
    jitter: Callable[[float], float] = default_jitter

    def enqueue(self, payload: Payload, now: float) -> bool:
        event_id = str(payload["event_id"])
        if event_id in self.sent or any(i.event_id == event_id for i in self.items):
            log.info("event_duplicate event_id=%s", event_id)
            return False
        self.items.append(OutboxItem(event_id=event_id, payload=payload, created_at=now))
        while len(self.items) > MAX_ITEMS:
            dropped = self.items.pop(0)
            log.warning("outbox_full dropped_event_id=%s", dropped.event_id)
        return True

    def expire(self, now: float) -> None:
        keep: list[OutboxItem] = []
        for item in self.items:
            if now - item.created_at > EVENT_TTL_SECONDS:
                log.warning("event_expired event_id=%s", item.event_id)
            else:
                keep.append(item)
        self.items = keep
        self.sent = {k: t for k, t in self.sent.items() if now - t <= DEDUP_TTL_SECONDS}
        self.send_times = [t for t in self.send_times if now - t < RATE_WINDOW_SECONDS]

    def capacity(self) -> int:
        return RATE_LIMIT - len(self.send_times)

    def drain(self, deliver: Deliver | None, now: float) -> bool:
        """Send what is due. Returns False if the receiver told us to stop sending."""
        self.expire(now)
        if not self._send_pass(deliver, now):
            return False
        if self.burst_count and (
            self.last_burst_at is None or now - self.last_burst_at >= BURST_WINDOW_SECONDS
        ):
            burst = build_burst_payload(
                self.burst_count,
                self.burst_kinds,
                host=self.host,
                schema=self.schema,
                now=now,
                window=int(now // BURST_WINDOW_SECONDS),
            )
            log.warning("rate_cap_burst count=%d", self.burst_count)
            self.burst_count, self.burst_kinds, self.last_burst_at = 0, [], now
            self.items.append(
                OutboxItem(event_id=str(burst["event_id"]), payload=burst, created_at=now)
            )
            return self._send_pass(deliver, now)
        return True

    def _send_pass(self, deliver: Deliver | None, now: float) -> bool:
        for item in list(self.items):
            if item.next_attempt_at > now:
                continue
            is_burst = item.payload.get("event_kind") == "burst"
            if not is_burst and self.capacity() <= 0:
                self.items.remove(item)
                self.burst_count += 1
                kind = str(item.payload.get("event_kind"))
                if kind not in self.burst_kinds:
                    self.burst_kinds.append(kind)
                continue
            if deliver is None:
                continue
            self.send_times.append(now)
            result = deliver(item.payload)
            if result is Delivery.DELIVERED:
                self.items.remove(item)
                self.sent[item.event_id] = now
                log.info("event_sent event_id=%s", item.event_id)
                continue
            if result is Delivery.REJECTED:
                self.items.remove(item)
                log.warning("event_rejected event_id=%s", item.event_id)
                continue
            if result is Delivery.STOP:
                return False
            if result is Delivery.TIMEOUT:
                item.timeouts += 1
                if item.timeouts > MAX_TIMEOUT_RETRIES:
                    self.items.remove(item)
                    log.warning("event_timeout_gave_up event_id=%s", item.event_id)
                    break
            delay = BACKOFF_SECONDS[min(item.attempts, len(BACKOFF_SECONDS) - 1)]
            item.attempts += 1
            item.next_attempt_at = now + delay + self.jitter(delay)
            log.warning(
                "event_retry event_id=%s attempt=%d reason=%s",
                item.event_id,
                item.attempts,
                result.value,
            )
            break  # the receiver or the network is unhappy; do not hammer it
        return True


def state_to_json(outbox: Outbox, confirmed: dict[str, str], now: float) -> str:
    doc = {
        "version": STATE_VERSION,
        "saved_at": now,
        "confirmed": confirmed,
        "sent": outbox.sent,
        "outbox": [asdict(i) for i in outbox.items],
        "send_times": outbox.send_times,
        "burst": {
            "count": outbox.burst_count,
            "kinds": outbox.burst_kinds,
            "last_at": outbox.last_burst_at,
        },
    }
    return json.dumps(doc, sort_keys=True, separators=(",", ":"))


def atomic_write(path: Path, text: str) -> None:
    """Write via a temp file in the same directory, fsync, then os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".state.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise


def _num(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _restore_items(outbox: Outbox, items: object) -> None:
    if not isinstance(items, list):
        return
    for raw in items:
        payload = raw.get("payload") if isinstance(raw, dict) else None
        created = _num(raw.get("created_at")) if isinstance(raw, dict) else None
        if not isinstance(payload, dict) or created is None or not is_allowed_payload(payload):
            log.warning("state_outbox_item_dropped reason=shape")
            continue
        outbox.items.append(
            OutboxItem(
                event_id=str(payload["event_id"]),
                payload={str(k): v for k, v in payload.items()},
                created_at=created,
            )
        )


def load_state(path: Path, outbox: Outbox, now: float) -> dict[str, str] | None:
    """Restore the outbox, sent ids and confirmed states.

    Returns the confirmed states, or None when there is no usable state file
    (cold start: the first successful poll becomes a silent baseline)."""
    try:
        doc: object = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        log.warning("state_corrupt action=cold_start")
        return None
    if not isinstance(doc, dict) or doc.get("version") != STATE_VERSION:
        log.warning("state_corrupt action=cold_start")
        return None

    sent = doc.get("sent")
    if isinstance(sent, dict):
        outbox.sent = {str(k): t for k, v in sent.items() if (t := _num(v)) is not None}
    times = doc.get("send_times")
    if isinstance(times, list):
        outbox.send_times = [t for v in times if (t := _num(v)) is not None]
    burst = doc.get("burst")
    if isinstance(burst, dict):
        count = burst.get("count")
        kinds = burst.get("kinds")
        outbox.burst_count = count if isinstance(count, int) and count > 0 else 0
        outbox.burst_kinds = [str(k) for k in kinds] if isinstance(kinds, list) else []
        outbox.last_burst_at = _num(burst.get("last_at"))
    _restore_items(outbox, doc.get("outbox"))
    outbox.expire(now)

    saved_at = _num(doc.get("saved_at"))
    confirmed = doc.get("confirmed")
    if saved_at is None or now - saved_at > DEDUP_TTL_SECONDS or not isinstance(confirmed, dict):
        log.info("state_stale action=baseline")
        return None
    return {str(k): str(v) for k, v in confirmed.items() if v in _STATES}
