"""Main loop: poll -> detect -> enqueue -> drain -> persist."""

from __future__ import annotations

import contextlib
import hashlib
import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import replace
from pathlib import Path

from orca_notify.config import (
    Config,
    ConfigError,
    CredentialError,
    config_from_bytes,
    quiet_targets,
)
from orca_notify.enrollment import (
    EnrollmentServer,
    EnrollmentService,
    peek_active_names,
)
from orca_notify.fanout import Fanout
from orca_notify.outbox import (
    HEARTBEAT_SECONDS,
    Deliver,
    Outbox,
    atomic_write,
    load_state,
    state_to_json,
)
from orca_notify.payload import build_event_payload
from orca_notify.source import PollResult
from orca_notify.subscriptions import FileSubscriptionStore, SubscriptionStore
from orca_notify.transitions import TransitionDetector

log = logging.getLogger("orca_notify.daemon")

MAX_FAILED_POLLS = 5
EXIT_SOURCE_UNAVAILABLE = 3


class Daemon:
    def __init__(
        self,
        config: Config,
        *,
        poll: Callable[[], PollResult],
        deliver: Deliver | None,
        clock: Callable[[], float] = time.time,
        target_delivers: Mapping[str, Deliver | None] | None = None,
        subscription_store: SubscriptionStore | None = None,
        config_path: Path | None = None,
        env: Mapping[str, str] | None = None,
        deliver_factory: Callable[[Config], Mapping[str, Deliver | None]] | None = None,
    ) -> None:
        self._config = config
        self._poll = poll
        self._deliver = deliver
        self._clock = clock
        self._state_path = Path(config.state_dir) / "state.json"
        self._failed_polls = 0
        self._last_saved: str | None = None
        self._last_write_at = 0.0
        self._fanout: Fanout | None = None
        self._config_path = config_path
        self._env = dict(env or {})
        self._deliver_factory = deliver_factory
        self._config_digest: str | None = None
        self._restart_logged: dict[str, object] = {}
        self._subscriptions: SubscriptionStore | None = None
        self._enrollment: EnrollmentService | None = None
        self._listener: EnrollmentServer | None = None
        now = clock()
        if config.targets or config.enrollment_enabled:
            names = frozenset(target.name for target in config.targets)
            if config.enrollment_enabled:
                names = names | peek_active_names(config)
            notice = config.enrollment_notice_target if config.enrollment_enabled else None
            store = subscription_store or FileSubscriptionStore(
                config.subscriptions_path,
                names,
                quiet=quiet_targets(config, notice=notice),
            )
            self._subscriptions = store
            if config_path is not None:
                try:
                    self._config_digest = hashlib.sha256(config_path.read_bytes()).hexdigest()
                except OSError:
                    self._config_digest = None
            self._fanout = Fanout(config, target_delivers or {}, store)
            restored = self._fanout.restore(now)
            self.outbox = None
            if config.enrollment_enabled:
                self._enrollment = EnrollmentService(config, clock=clock)
                self._enrollment.attach(self._fanout, store, target_delivers or {})
                self._enrollment.reconcile(now)
        else:
            self.outbox = Outbox(host=config.host, schema=config.schema)
            restored = load_state(self._state_path, self.outbox, now)
            if deliver is None:
                log.error("sending_disabled reason=no_webhook_or_credential")
        self.detector = TransitionDetector(config.ignore, restored)

    @property
    def sending_enabled(self) -> bool:
        if self._fanout is not None:
            return self._fanout.sending_enabled
        return self._deliver is not None

    def tick(self) -> int | None:
        if self._fanout is not None:
            return self._tick_fanout()
        return self._tick_legacy()

    def _tick_legacy(self) -> int | None:
        """One cycle. Returns an exit code when the daemon must stop, else None."""
        result = self._poll()
        now = self._clock()
        if result.ok:
            self._failed_polls = 0
        else:
            self._failed_polls += 1
            if self._failed_polls >= MAX_FAILED_POLLS:
                log.error("source_unavailable failed_polls=%d", self._failed_polls)
                self.save(now)
                return EXIT_SOURCE_UNAVAILABLE
        outbox = self.outbox
        assert outbox is not None
        for event in self.detector.observe(result, int(now * 1000)):
            payload = build_event_payload(
                event, host=self._config.host, schema=self._config.schema, now=now
            )
            if outbox.enqueue(payload, now):
                log.info(
                    "event_queued kind=%s event_id=%s", event.event_kind, payload["event_id"]
                )
        if not outbox.drain(self._deliver, now):
            self._deliver = None
            log.error("sending_stopped action=keep_polling")
        self.save(now)
        return None

    def _tick_fanout(self) -> int | None:
        fanout = self._fanout
        if fanout is None:
            return EXIT_SOURCE_UNAVAILABLE
        result = self._poll()
        now = self._clock()
        if result.ok:
            self._failed_polls = 0
        else:
            self._failed_polls += 1
            if self._failed_polls >= MAX_FAILED_POLLS:
                log.error("source_unavailable failed_polls=%d", self._failed_polls)
                self.save(now)
                return EXIT_SOURCE_UNAVAILABLE
        with self._gate():
            self._reload_targets(now)
            fanout.begin_cycle()
            for event in self.detector.observe(result, int(now * 1000)):
                payload = build_event_payload(
                    event, host=self._config.host, schema=self._config.schema, now=now
                )
                fanout.route(payload, now)
            fanout.drain(now)
            if self._enrollment is not None:
                self._enrollment.expire(now)
            self.save(now)
        if self._enrollment is not None:
            self._enrollment.flush_notices(now)
        return None

    def _gate(self) -> contextlib.AbstractContextManager[object]:
        enrollment = self._enrollment
        if enrollment is None:
            return contextlib.nullcontext()
        return enrollment.gate()

    def _reload_targets(self, now: float) -> None:
        path = self._config_path
        fanout = self._fanout
        factory = self._deliver_factory
        if path is None or fanout is None or factory is None:
            return
        try:
            raw = path.read_bytes()
        except OSError as exc:
            log.error("config_reload_unreadable errno=%s", exc.errno)
            return
        digest = hashlib.sha256(raw).hexdigest()
        if digest == self._config_digest:
            return
        try:
            fresh = config_from_bytes(raw, self._env)
        except ConfigError as exc:
            log.error("config_reload_rejected reason=%s action=keep_targets", exc)
            self._config_digest = digest
            return
        self._config_digest = digest
        if not fresh.targets and self._enrollment is None:
            log.error("restart_required field=targets")
            return
        self._log_restart_required(fresh)
        enrollment = self._enrollment
        infra = factory(fresh)
        targets = fresh.targets
        delivers: Mapping[str, Deliver | None] = infra
        if enrollment is not None:
            enrollment.observe(fresh)
            enrollment.set_infra(infra)
            targets = enrollment.targets_for(fresh.targets)
            delivers = enrollment.delivers_for(infra)
        merged = replace(
            self._config,
            targets=targets,
            ops_target=fresh.ops_target,
            global_rate_limit=fresh.global_rate_limit,
        )
        fanout.apply_live(merged, delivers, now)
        self._config = replace(merged, targets=fresh.targets)
        names = frozenset(target.name for target in fresh.targets)
        if enrollment is not None:
            names = names | enrollment.active_names()
        subscriptions = self._subscriptions
        if isinstance(subscriptions, FileSubscriptionStore):
            notice = fresh.enrollment_notice_target if enrollment is not None else None
            subscriptions.quiet = quiet_targets(
                replace(self._config, enrollment_enabled=enrollment is not None),
                notice=notice,
            )
        if subscriptions is not None:
            subscriptions.set_targets(names)

    def _log_restart_required(self, fresh: Config) -> None:
        current = self._config
        checks: tuple[tuple[str, object, object], ...] = (
            ("webhook_url", current.webhook_url, fresh.webhook_url),
            ("list_cmd", current.list_cmd, fresh.list_cmd),
            ("host", current.host, fresh.host),
            (
                "poll_interval_seconds",
                current.poll_interval_seconds,
                fresh.poll_interval_seconds,
            ),
            (
                "ignore",
                tuple(item.pattern for item in current.ignore),
                tuple(item.pattern for item in fresh.ignore),
            ),
            ("state_dir", current.state_dir, fresh.state_dir),
            ("schema", current.schema, fresh.schema),
            ("secrets_dir", current.secrets_dir, fresh.secrets_dir),
            ("subscriptions_path", current.subscriptions_path, fresh.subscriptions_path),
            ("enrollment_enabled", current.enrollment_enabled, fresh.enrollment_enabled),
            ("enrollment_bind", current.enrollment_bind, fresh.enrollment_bind),
            ("enrollment_port", current.enrollment_port, fresh.enrollment_port),
            ("enrollment_tls_cert", current.enrollment_tls_cert, fresh.enrollment_tls_cert),
            ("enrollment_tls_key", current.enrollment_tls_key, fresh.enrollment_tls_key),
            (
                "enrollment_allow_plaintext",
                current.enrollment_allow_plaintext,
                fresh.enrollment_allow_plaintext,
            ),
            ("enrollment_credential", current.enrollment_credential, fresh.enrollment_credential),
            (
                "enrollment_ttl_seconds",
                current.enrollment_ttl_seconds,
                fresh.enrollment_ttl_seconds,
            ),
            (
                "enrollment_stop_ttl_seconds",
                current.enrollment_stop_ttl_seconds,
                fresh.enrollment_stop_ttl_seconds,
            ),
            ("enrollment_rate_limit", current.enrollment_rate_limit, fresh.enrollment_rate_limit),
            (
                "enrollment_rate_window_seconds",
                current.enrollment_rate_window_seconds,
                fresh.enrollment_rate_window_seconds,
            ),
            (
                "enrollment_notice_target",
                current.enrollment_notice_target,
                fresh.enrollment_notice_target,
            ),
            ("signature_header", current.signature_header, fresh.signature_header),
        )
        for name, before, after in checks:
            if before == after:
                self._restart_logged.pop(name, None)
                continue
            if self._restart_logged.get(name) == after:
                continue
            log.error("restart_required field=%s", name)
            self._restart_logged[name] = after

    def save(self, now: float) -> None:
        if self._fanout is not None:
            self._fanout.save(self.detector.confirmed_states(), now)
            return
        outbox = self.outbox
        if outbox is None:
            return
        confirmed = self.detector.confirmed_states()
        # saved_at is a liveness heartbeat: rewrite when content changed, or at least every
        # HEARTBEAT_SECONDS, so a long quiet period never makes the file look stale.
        fingerprint = state_to_json(outbox, confirmed, 0.0)
        if fingerprint == self._last_saved and now - self._last_write_at < HEARTBEAT_SECONDS:
            return
        try:
            atomic_write(self._state_path, state_to_json(outbox, confirmed, now))
            self._last_saved = fingerprint
            self._last_write_at = now
        except OSError as exc:
            log.error("state_write_failed errno=%s", exc.errno)

    def run(self, stop: threading.Event, *, once: bool = False) -> int:
        self._start_enrollment()
        try:
            while True:
                code = self.tick()
                if code is not None:
                    return code
                if once or stop.wait(self._config.poll_interval_seconds):
                    self.save(self._clock())
                    return 0
        finally:
            self._stop_enrollment()

    def _start_enrollment(self) -> None:
        service = self._enrollment
        if service is None or service.blocked:
            return
        try:
            service.load_fleet_key()
        except CredentialError as exc:
            log.error("enrollment_not_started reason=%s", str(exc).split()[0])
            return
        config = self._config
        if config.enrollment_tls_cert is None and not config.enrollment_allow_plaintext:
            log.error("enrollment_not_started reason=tls_required")
            return
        try:
            self._listener = EnrollmentServer(service, config)
            self._listener.start()
        except OSError as exc:
            log.error("enrollment_not_started errno=%s", exc.errno)
            self._listener = None

    def _stop_enrollment(self) -> None:
        listener = self._listener
        self._listener = None
        if listener is not None:
            listener.close()
