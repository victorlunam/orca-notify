"""Per-target delivery. Routing reads a SubscriptionStore; senders are injected.

This module does not parse TOML and does not open credential files. A later writer can
replace the store or the secret source without changing the loop here.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path

from orca_notify.config import Config, Target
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


def _target_identity(target: Target) -> tuple[str, str, str, int]:
    return (target.url, target.credential, target.auth, target.generation)

_STATES = frozenset({"working", "blocked", "waiting", "done"})
_SHARED_VERSION = 1
# After a POST timeout, skip that target so the next polls are not stuck behind it.
_TARGET_BACKOFF = (2.0, 10.0, 60.0)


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
        self._reported_to: set[tuple[str, str]] = set()
        self._credential_gaps: set[str] = set()
        self._pending_notices: set[str] = set()
        self._notice_after: dict[str, float] = {}
        self._notice_strikes: dict[str, int] = {}
        self._skip_until: dict[str, float] = {}
        self._timeout_strikes: dict[str, int] = {}
        self._identity: dict[str, tuple[str, str, str, int]] = {}
        # Optional. The enrollment service sets these; Stage 1 leaves them unset.
        self.on_stop: Callable[[str, float], None] | None = None
        self.on_delivered: Callable[[str, float], None] | None = None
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
            self._identity[target.name] = _target_identity(target)
            if self._delivers[target.name] is None:
                log.error("target_disabled name=%s reason=no_credential", target.name)
                self._credential_gaps.add(target.name)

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
        """Reload subscriptions. A routing change does not resume a stopped target."""
        self._store.load()

    def deliver_for(self, name: str) -> Deliver | None:
        """Current sender, or None when the target is stopped or has no credential."""
        if name in self._stopped:
            return None
        return self._delivers.get(name)

    def update_targets(
        self,
        targets: tuple[Target, ...],
        delivers: Mapping[str, Deliver | None],
        *,
        now: float | None = None,
    ) -> tuple[str, ...]:
        """Resume targets that are new or whose url, credential, auth, or generation changed.

        `now` restores a newly created outbox from disk. Callers that omit it keep the
        Stage 1 behavior: a new target starts with an empty outbox.
        """
        resumed: list[str] = []
        seen: set[str] = set()
        for target in targets:
            seen.add(target.name)
            identity = _target_identity(target)
            if target.name not in self._outboxes:
                outbox = Outbox(
                    host=self._config.host,
                    schema=self._config.schema,
                    track_repos=True,
                    budget=self._budget,
                    target_name=target.name,
                )
                self._outboxes[target.name] = outbox
                if now is not None:
                    load_state(self._target_path(target.name), outbox, now)
                    outbox.track_repos = True
                    outbox.budget = self._budget
                    outbox.target_name = target.name
            changed = self._identity.get(target.name) != identity
            self._identity[target.name] = identity
            self._delivers[target.name] = delivers.get(target.name)
            if self._delivers[target.name] is None:
                if target.name not in self._credential_gaps:
                    log.error("target_disabled name=%s reason=no_credential", target.name)
                self._credential_gaps.add(target.name)
            else:
                self._credential_gaps.discard(target.name)
            if not changed:
                continue
            self._stopped.discard(target.name)
            self._notified.discard(target.name)
            self._reported_to = {pair for pair in self._reported_to if pair[1] != target.name}
            self._pending_notices.discard(target.name)
            self._skip_until.pop(target.name, None)
            self._timeout_strikes.pop(target.name, None)
            self._notice_after.pop(target.name, None)
            self._notice_strikes.pop(target.name, None)
            resumed.append(target.name)
            log.info("target_resumed name=%s reason=config", target.name)
        self._config = replace(self._config, targets=tuple(targets))
        for name in list(self._identity):
            if name in seen:
                continue
            self._drop_target(name)
        return tuple(resumed)

    def _drop_target(self, name: str) -> None:
        outbox = self._outboxes.pop(name, None)
        dropped = 0 if outbox is None else len(outbox.items) + outbox.burst_count
        log.info("target_outbox_dropped name=%s count=%d", name, dropped)
        self._target_fp.pop(name, None)
        path = self._target_path(name)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log.error("state_write_failed target=%s errno=%s", name, exc.errno)
        self._identity.pop(name, None)
        self._delivers.pop(name, None)
        self._stopped.discard(name)
        self._notified.discard(name)
        self._reported_to = {pair for pair in self._reported_to if pair[1] != name}
        self._credential_gaps.discard(name)
        self._pending_notices.discard(name)
        self._notice_after.pop(name, None)
        self._notice_strikes.pop(name, None)
        self._skip_until.pop(name, None)
        self._timeout_strikes.pop(name, None)

    def apply_live(
        self,
        config: Config,
        delivers: Mapping[str, Deliver | None],
        now: float,
    ) -> tuple[str, ...]:
        """Apply targets, ops_target, and the global rate limit. Other fields stay as they were."""
        previous_ops = self._config.ops_target
        self._budget.limit = config.global_rate_limit
        resumed = self.update_targets(config.targets, delivers)
        self._config = replace(
            self._config,
            targets=config.targets,
            ops_target=config.ops_target,
            global_rate_limit=config.global_rate_limit,
        )
        if config.ops_target and config.ops_target != previous_ops:
            self._announce_stops(now)
        return resumed

    def _announce_stops(self, now: float) -> None:
        ops = self._config.ops_target
        if not ops:
            return
        for name in sorted(self._stopped):
            if name not in self._identity or (ops, name) in self._reported_to:
                continue
            self._notified.discard(name)
            self._notice_after.pop(name, None)
            self._notice_strikes.pop(name, None)
            self._notify(name, now)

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
        self._flush_notices(now)
        for name in sorted(self._outboxes):
            if self._skip_until.get(name, 0.0) > now:
                continue
            deliver: Deliver | None = None
            if name not in self._stopped:
                raw = self._delivers.get(name)
                if raw is not None:
                    deliver = self._watch_timeout(name, raw, now)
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
        if self.on_stop is not None:
            self.on_stop(name, now)
        self._notify(name, now)

    def _flush_notices(self, now: float) -> None:
        for name in list(self._credential_gaps | self._pending_notices):
            self._notify(name, now)

    def _watch_timeout(self, name: str, deliver: Deliver, now: float) -> Deliver:
        def wrapped(payload: Payload) -> Delivery:
            result = deliver(payload)
            if result is Delivery.TIMEOUT:
                strike = self._timeout_strikes.get(name, 0)
                delay = _TARGET_BACKOFF[min(strike, len(_TARGET_BACKOFF) - 1)]
                self._timeout_strikes[name] = strike + 1
                self._skip_until[name] = now + delay
                log.warning("target_backoff name=%s seconds=%s", name, delay)
            elif result is Delivery.DELIVERED:
                self._timeout_strikes.pop(name, None)
                self._skip_until.pop(name, None)
                if self.on_delivered is not None:
                    self.on_delivered(name, now)
            return result

        return wrapped

    def _notify(self, name: str, now: float) -> None:
        ops = self._config.ops_target
        if ops is None or ops == name or ops in self._stopped or name in self._notified:
            return
        if self._notice_after.get(name, 0.0) > now:
            return
        deliver = self._delivers.get(ops)
        if deliver is None:
            return
        notice = build_stop_notice(
            host=self._config.host,
            schema=self._config.schema,
            now=now,
            target=name,
        )
        result = deliver(notice)
        log.info("stop_notice target=%s ops=%s result=%s", name, ops, result.value)
        if result is Delivery.DELIVERED or result is Delivery.REJECTED:
            self._notified.add(name)
            if ops is not None:
                self._reported_to.add((ops, name))
            self._pending_notices.discard(name)
            self._credential_gaps.discard(name)
            self._notice_after.pop(name, None)
            self._notice_strikes.pop(name, None)
            return
        if result is Delivery.STOP:
            self._stopped.add(ops)
            log.error("target_stopped name=%s action=no_retry", ops)
            return
        self._pending_notices.add(name)
        strike = self._notice_strikes.get(name, 0)
        delay = _TARGET_BACKOFF[min(strike, len(_TARGET_BACKOFF) - 1)]
        self._notice_strikes[name] = strike + 1
        self._notice_after[name] = now + delay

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
