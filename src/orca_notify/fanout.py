"""Per-target delivery. Routing reads a SubscriptionStore; senders are injected.

This module does not parse TOML and does not open credential files. A later writer can
replace the store or the secret source without changing the loop here.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from pathlib import Path

from orca_notify.config import Config
from orca_notify.outbox import (
    DEDUP_TTL_SECONDS,
    HEARTBEAT_SECONDS,
    Deliver,
    Delivery,
    GlobalBudget,
    Outbox,
    atomic_write,
    load_state,
    state_to_json,
)
from orca_notify.payload import Payload, build_stop_notice, observed_at
from orca_notify.subscriptions import SubscriptionStore, matching_targets

log = logging.getLogger("orca_notify.fanout")

_STATES = frozenset({"working", "blocked", "waiting", "done"})
_SHARED_VERSION = 1


class Fanout:
    def __init__(
        self,
        config: Config,
        delivers: Mapping[str, Deliver | None],
        store: SubscriptionStore,
    ) -> None:
        self._config = config
        self._delivers = {target.name: delivers.get(target.name) for target in config.targets}
        self._store = store
        self._budget = GlobalBudget(config.global_rate_limit)
        self._stopped: set[str] = set()
        self._notified: set[str] = set()
        self._unrouted_day = ""
        self._unrouted: dict[str, int] = {}
        self._shared_fp: str | None = None
        self._shared_write_at = 0.0
        self._target_fp: dict[str, str] = {}
        self._legacy_noted = False
        self._state_path = Path(config.state_dir) / "state.json"
        self._outboxes: dict[str, Outbox] = {}
        for target in config.targets:
            self._outboxes[target.name] = Outbox(
                host=config.host,
                schema=config.schema,
                track_repos=True,
                budget=self._budget,
                target_name=target.name,
            )
            if self._delivers[target.name] is None:
                log.error("target_disabled name=%s reason=no_credential", target.name)

    @property
    def sending_enabled(self) -> bool:
        return any(
            name not in self._stopped and self._delivers.get(name) is not None
            for name in self._outboxes
        )

    def restore(self, now: float) -> dict[str, str] | None:
        confirmed = self._load_shared(now)
        for name, outbox in self._outboxes.items():
            load_state(self._target_path(name), outbox, now)
            outbox.track_repos = True
            outbox.budget = self._budget
            outbox.target_name = name
        return confirmed

    def begin_cycle(self) -> None:
        """Reload subscriptions. A new valid snapshot resumes stopped targets."""
        if not self._store.load():
            return
        resumed = len(self._stopped)
        self._stopped.clear()
        self._notified.clear()
        if resumed:
            log.info("targets_resumed count=%d reason=subscriptions_reloaded", resumed)

    def route(self, payload: Payload, now: float) -> None:
        repo = payload.get("repo")
        workspace = payload.get("workspace")
        names = matching_targets(
            self._store.list(),
            repo if isinstance(repo, str) else None,
            workspace if isinstance(workspace, str) else None,
        )
        if not names:
            self._note_unrouted(payload, now)
            return
        event_id = payload.get("event_id")
        for name in names:
            outbox = self._outboxes.get(name)
            if outbox is not None and outbox.enqueue(payload, now):
                log.info("event_routed target=%s event_id=%s", name, event_id)

    def drain(self, now: float) -> None:
        for name in sorted(self._outboxes):
            deliver: Deliver | None = None
            if name not in self._stopped:
                deliver = self._delivers.get(name)
            if self._outboxes[name].drain(deliver, now):
                continue
            self._stop(name, now)

    def save(self, confirmed: dict[str, str], now: float) -> None:
        fingerprint = self._shared_json(confirmed, 0.0)
        heartbeat = now - self._shared_write_at >= HEARTBEAT_SECONDS
        if fingerprint != self._shared_fp or heartbeat:
            try:
                atomic_write(self._state_path, self._shared_json(confirmed, now))
                self._shared_fp = fingerprint
                self._shared_write_at = now
            except OSError as exc:
                log.error("state_write_failed errno=%s", exc.errno)
        for name, outbox in self._outboxes.items():
            body = state_to_json(outbox, {}, 0.0)
            if body == self._target_fp.get(name) and not heartbeat:
                continue
            try:
                atomic_write(self._target_path(name), state_to_json(outbox, {}, now))
                self._target_fp[name] = body
            except OSError as exc:
                log.error("state_write_failed target=%s errno=%s", name, exc.errno)

    def _stop(self, name: str, now: float) -> None:
        if name in self._stopped:
            return
        self._stopped.add(name)
        log.error("target_stopped name=%s action=no_retry", name)
        self._notify(name, now)

    def _notify(self, name: str, now: float) -> None:
        ops = self._config.ops_target
        if ops is None or ops == name or ops in self._stopped or name in self._notified:
            return
        deliver = self._delivers.get(ops)
        if deliver is None:
            return
        self._notified.add(name)
        notice = build_stop_notice(
            host=self._config.host,
            schema=self._config.schema,
            now=now,
            target=name,
        )
        result = deliver(notice)
        log.info("stop_notice target=%s ops=%s result=%s", name, ops, result.value)
        if result is Delivery.STOP:
            self._stopped.add(ops)
            log.error("target_stopped name=%s action=no_retry", ops)

    def _note_unrouted(self, payload: Payload, now: float) -> None:
        day = observed_at(now)[:10]
        if day != self._unrouted_day:
            self._unrouted_day = day
            self._unrouted = {}
        repo = payload.get("repo")
        key = repo if isinstance(repo, str) and repo else "-"
        self._unrouted[key] = self._unrouted.get(key, 0) + 1
        log.info(
            "event_unrouted repo=%s event_id=%s day=%s count=%d",
            key,
            payload.get("event_id"),
            day,
            self._unrouted[key],
        )

    def _target_path(self, name: str) -> Path:
        return Path(self._config.state_dir) / "targets" / name / "state.json"

    def _shared_json(self, confirmed: dict[str, str], now: float) -> str:
        doc = {
            "version": _SHARED_VERSION,
            "saved_at": now,
            "confirmed": confirmed,
            "global_send_times": self._budget.send_times,
            "unrouted": {"day": self._unrouted_day, "counts": self._unrouted},
        }
        return json.dumps(doc, sort_keys=True, separators=(",", ":"))

    def _load_shared(self, now: float) -> dict[str, str] | None:
        try:
            parsed: object = json.loads(self._state_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            log.warning("state_corrupt action=cold_start")
            return None
        if not isinstance(parsed, dict) or parsed.get("version") != _SHARED_VERSION:
            log.warning("state_corrupt action=cold_start")
            return None
        if "outbox" in parsed and "global_send_times" not in parsed and not self._legacy_noted:
            log.info("legacy_outbox_not_migrated")
            self._legacy_noted = True
        times = parsed.get("global_send_times")
        if isinstance(times, list):
            self._budget.send_times = [
                float(item)
                for item in times
                if isinstance(item, int | float) and not isinstance(item, bool)
            ]
        self._budget.expire(now)
        self._load_unrouted(parsed.get("unrouted"), observed_at(now)[:10])
        saved_at = parsed.get("saved_at")
        confirmed = parsed.get("confirmed")
        fresh_time = (
            isinstance(saved_at, int | float)
            and not isinstance(saved_at, bool)
            and now - float(saved_at) <= DEDUP_TTL_SECONDS
        )
        if not fresh_time or not isinstance(confirmed, dict):
            log.info("state_stale action=baseline")
            return None
        return {str(key): str(value) for key, value in confirmed.items() if value in _STATES}

    def _load_unrouted(self, raw: object, today: str) -> None:
        if not isinstance(raw, dict):
            return
        day = raw.get("day")
        counts = raw.get("counts")
        if day != today or not isinstance(counts, dict):
            return
        self._unrouted_day = today
        self._unrouted = {
            str(key): value
            for key, value in counts.items()
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0
        }
