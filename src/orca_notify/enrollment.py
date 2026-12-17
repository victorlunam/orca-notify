"""Opt-in enrollment API. Writes the Stage 1 subscription store.

Off unless `enrollment_enabled` is set. Pending routes stay out of the subscription
file until `confirm`. The fan-out loop is unchanged: it still only calls the store.

A remote bot cannot read a file on this host. `register` and `rotate` therefore
return secrets once in the response and also write them to a mode-0600 file under
the state dir until confirm. The management token is stored only as a SHA-256.
The delivery secret used for signing lives in a mode-0600 credential file.
Audit lines and logs never include those values, the fleet key, or the test nonce.
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import logging
import os
import re
import secrets
import socket
import ssl
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

from orca_notify.config import (
    TARGET_NAME_RE,
    Config,
    CredentialError,
    Target,
    load_credential,
    validate_webhook_url,
)
from orca_notify.fanout import Fanout
from orca_notify.outbox import Deliver, Delivery, atomic_write
from orca_notify.payload import Payload, build_subscription_notice, observed_at
from orca_notify.secrets import open_secret_source
from orca_notify.sender import WebhookSender
from orca_notify.subscriptions import (
    Subscription,
    SubscriptionError,
    SubscriptionStore,
    encode_document,
    render_document,
    validate_document,
    validate_file,
)

log = logging.getLogger("orca_notify.enrollment")

_STATE_VERSION = 1
_MAX_BODY = 65536
_MAX_ENROLLED = 100
_MAX_NOTICE = 100
_NONCE_RE = re.compile(r"[0-9a-f]{32,128}")
_REMOTE_RE = re.compile(r"[A-Za-z0-9.:-]{1,64}")
_REASON_RE = re.compile(r"[a-z0-9_.=-]{1,80}")
_BACKOFF = (2.0, 10.0, 60.0)
_CHANGES = frozenset({"created", "updated", "removed", "rotated"})
_PATHS = frozenset({"/v1/register", "/v1/confirm", "/v1/test", "/v1/rotate", "/v1/subscriptions"})


class _SenderFactory(Protocol):
    def __call__(self, url: str, secret: str) -> Deliver: ...


@dataclass(frozen=True)
class EnrollmentResponse:
    """HTTP result. `__repr__` omits the body so a log of the object cannot leak secrets."""

    status: int
    body: dict[str, object]
    target: str | None = None
    result: str = "ok"
    retry_after: int | None = None

    def __repr__(self) -> str:
        return (
            f"EnrollmentResponse(status={self.status}, result={self.result}, target={self.target})"
        )


@dataclass
class _Rotation:
    expires_at: float
    generation: int
    nonce_hash: str | None = None


@dataclass
class _Record:
    url: str
    generation: int
    status: str
    token_hash: str
    expires_at: float
    subscriptions: tuple[Subscription, ...]
    nonce_hash: str | None = None
    rotation: _Rotation | None = None


@dataclass
class _Notice:
    target: str
    change: str
    after: float
    attempts: int = 0


@dataclass
class _State:
    missing: bool = False
    corrupt: bool = False
    records: dict[str, _Record] = field(default_factory=dict)
    stops: dict[str, float] = field(default_factory=dict)
    notices: list[_Notice] = field(default_factory=list)


@dataclass
class _Prepared:
    response: EnrollmentResponse | None
    target: str
    payload: Payload
    deliver: Deliver
    status: str


def enrollment_dir(config: Config) -> Path:
    return Path(config.state_dir) / "enrollment"


def peek_active_names(config: Config) -> frozenset[str]:
    """Active enrolled names, so the store accepts their rows. Empty when enrollment is off.

    A corrupt state file yields no extra names. The service then refuses to listen.
    """
    if not config.enrollment_enabled:
        return frozenset()
    loaded = _read_state(enrollment_dir(config) / "state.json")
    if loaded.corrupt:
        return frozenset()
    return frozenset(name for name, rec in loaded.records.items() if rec.status == "active")


def subscription_report(config: Config) -> tuple[str, int]:
    """Read-only lines for `subscriptions list`. No secrets, hashes, or nonces."""
    lines: list[str] = []
    code = 0
    records: dict[str, _Record] = {}
    stops: dict[str, float] = {}
    if config.enrollment_enabled:
        loaded = _read_state(enrollment_dir(config) / "state.json")
        if loaded.corrupt:
            lines.append("enrollment: rejected")
            code = 1
        elif loaded.missing:
            lines.append("enrollment: none")
        else:
            lines.append("enrollment: ok")
            records = loaded.records
            stops = loaded.stops
    else:
        lines.append("enrollment: disabled")
    allowed = {target.name for target in config.targets}
    allowed.update(name for name, rec in records.items() if rec.status == "active")
    file_status, entries = _read_subscription_file(config.subscriptions_path, frozenset(allowed))
    if file_status == "rejected":
        lines.append("subscriptions: rejected")
        code = 1
        entries = ()
    routes: dict[str, list[Subscription]] = {}
    for entry in entries:
        routes.setdefault(entry.target, []).append(entry)
    seen: set[str] = set()
    rows: list[str] = []
    for target in config.targets:
        seen.add(target.name)
        rec = records.get(target.name)
        subs = routes.get(target.name) or (rec.subscriptions if rec else ())
        rows.extend(
            _report_lines(
                target.name,
                subs,
                status=_display_status(target.name, rec, stops),
                auth=target.auth,
                source="config",
                url=target.url,
            )
        )
    for name in sorted(records):
        if name in seen:
            continue
        rec = records[name]
        subs = routes.get(name) or rec.subscriptions
        rows.extend(
            _report_lines(
                name,
                subs,
                status=_display_status(name, rec, stops),
                auth="hmac",
                source="enrolled",
                url=rec.url,
            )
        )
    lines.append(f"subscriptions: {len(rows)}")
    lines.extend(rows)
    return "\n".join(lines) + "\n", code


class EnrollmentService:
    """Enrollment state machine. Public methods take the lock; the test POST does not."""

    def __init__(
        self,
        config: Config,
        *,
        clock: Callable[[], float],
        sender_factory: _SenderFactory | None = None,
    ) -> None:
        self._config = config
        self._clock = clock
        self._sender_factory = sender_factory or self._default_sender
        self._lock = threading.RLock()
        self._dir = enrollment_dir(config)
        self._state_path = self._dir / "state.json"
        self._audit_path = self._dir / "audit.log"
        self._secret_dir = Path(config.state_dir) / "secrets"
        self._pending_dir = self._dir / "pending"
        self._once_dir = self._dir / "once"
        self._fanout: Fanout | None = None
        self._store: SubscriptionStore | None = None
        self._infra: dict[str, Deliver | None] = {}
        self._shadow_logged: set[str] = set()
        self._limiter = _RateLimit(
            config.enrollment_rate_limit, config.enrollment_rate_window_seconds
        )
        loaded = _read_state(self._state_path)
        self.blocked = loaded.corrupt
        if loaded.corrupt:
            log.error("enrollment_state_rejected action=listener_off")
        self._records = {} if loaded.corrupt else loaded.records
        self._stops = {} if loaded.corrupt else loaded.stops
        self._notices = [] if loaded.corrupt else loaded.notices

    def attach(
        self,
        fanout: Fanout,
        store: SubscriptionStore,
        infra: Mapping[str, Deliver | None],
    ) -> None:
        self._fanout = fanout
        self._store = store
        self._infra = dict(infra)
        fanout.on_stop = self.note_stop
        fanout.on_delivered = self.note_delivered

    def set_infra(self, infra: Mapping[str, Deliver | None]) -> None:
        with self._lock:
            self._infra = dict(infra)

    def gate(self) -> threading.RLock:
        return self._lock

    def observe(self, fresh: Config) -> None:
        """Apply the live target list and notice target from a config reload."""
        with self._lock:
            self._config = replace(
                self._config,
                targets=fresh.targets,
                ops_target=fresh.ops_target,
                global_rate_limit=fresh.global_rate_limit,
                enrollment_notice_target=fresh.enrollment_notice_target,
            )

    def targets_for(self, infra: tuple[Target, ...]) -> tuple[Target, ...]:
        names = {target.name for target in infra}
        extra: list[Target] = []
        for name, rec in self._records.items():
            if rec.status != "active" or name in names:
                continue
            extra.append(
                Target(
                    name=name,
                    url=rec.url,
                    credential=name,
                    auth="hmac",
                    generation=rec.generation,
                )
            )
        return infra + tuple(extra)

    def delivers_for(self, infra: Mapping[str, Deliver | None]) -> dict[str, Deliver | None]:
        names = {target.name for target in self._config.targets}
        delivers = dict(infra)
        for name, rec in self._records.items():
            if rec.status != "active" or name in names:
                continue
            delivers[name] = self._make_deliver(rec.url, self._secret_dir / name)
        return delivers

    def active_names(self) -> frozenset[str]:
        with self._lock:
            return frozenset(name for name, rec in self._records.items() if rec.status == "active")

    def load_fleet_key(self) -> str:
        source = open_secret_source(self._config.secrets_dir, self._config.credentials_dir)
        return source.load_secret(self._config.enrollment_credential)

    def reconcile(self, now: float) -> None:
        if self.blocked or self._store is None:
            return
        with self._lock:
            self._store.load()
            self.publish()
            self.sync_fanout(now)

    def note_stop(self, name: str, now: float) -> None:
        if not TARGET_NAME_RE.fullmatch(name):
            return
        with self._lock:
            if name in self._stops:
                return
            self._stops[name] = now
            self._save_state()

    def note_delivered(self, name: str, now: float) -> None:
        del now
        if not TARGET_NAME_RE.fullmatch(name):
            return
        with self._lock:
            if name not in self._stops:
                return
            self._stops.pop(name, None)
            self._save_state()

    def expire(self, now: float) -> None:
        with self._lock:
            for name, rec in list(self._records.items()):
                if rec.status == "pending" and rec.expires_at <= now:
                    self._discard_pending(name)
                    self._audit("expire", "removed", name, "local")
                elif rec.rotation is not None and rec.rotation.expires_at <= now:
                    self._discard_rotation(name)
                    self._audit("expire", "rotation_expired", name, "local")
            for name, stopped_at in list(self._stops.items()):
                if now - stopped_at < self._config.enrollment_stop_ttl_seconds:
                    continue
                if not self._has_routes(name):
                    self._stops.pop(name, None)
                    self._save_state()
                    continue
                if self._retire(name, now):
                    self._audit("expire", "stopped_ttl", name, "local")

    def flush_notices(self, now: float) -> None:
        with self._lock:
            due = [item for item in self._notices if item.after <= now]
            self._notices = [item for item in self._notices if item.after > now]
            notice_name = self._config.enrollment_notice_target
            deliver = self._notice_deliver() if notice_name else None
        if not due:
            return
        if not notice_name:
            with self._lock:
                for item in due:
                    self._audit("notice", "skipped", item.target, "local")
                self._save_state()
            return
        if deliver is None:
            with self._lock:
                self._notices = due + self._notices
                self._save_state()
            return
        retry: list[_Notice] = []
        for item in due:
            payload = build_subscription_notice(
                host=self._config.host,
                schema=self._config.schema,
                now=now,
                target=item.target,
                change=item.change,
            )
            try:
                result = deliver(payload)
            except Exception as exc:
                log.error("enrollment_notice_error type=%s", type(exc).__name__)
                result = Delivery.RETRY
            word = result.value
            self._audit("notice", word, item.target, "local")
            if result in (Delivery.DELIVERED, Delivery.REJECTED):
                continue
            item.attempts += 1
            if item.attempts >= 5 or result is Delivery.STOP:
                self._audit("notice", "dropped", item.target, "local")
                continue
            delay = _BACKOFF[min(item.attempts - 1, len(_BACKOFF) - 1)]
            retry.append(
                _Notice(item.target, item.change, now + delay, item.attempts)
            )
        with self._lock:
            self._notices = (retry + self._notices)[-_MAX_NOTICE:]
            self._save_state()

    def handle_http(
        self,
        *,
        method: str,
        path: str,
        authorization: str | None,
        body: bytes,
        remote: str,
    ) -> EnrollmentResponse:
        remote = remote if _REMOTE_RE.fullmatch(remote) else "-"
        path = urlsplit(path).path
        prepared: _Prepared | None = None
        with self._lock:
            if self.blocked:
                response = _error(503, "unavailable", result="unavailable")
                self._audit("listen", response.result, None, remote)
                return response
            if not self._limiter.allow(remote, self._clock()):
                response = EnrollmentResponse(
                    429,
                    {"error": "rate_limited"},
                    result="rate_limited",
                    retry_after=int(self._config.enrollment_rate_window_seconds),
                )
                self._audit(_action(method, path), response.result, None, remote)
                return response
            if path not in _PATHS:
                response = _error(404, "not_found", result="not_found")
                self._audit("unknown", response.result, None, remote)
                return response
            if path == "/v1/test" and method == "POST":
                prepared = self._prepare_test(authorization, body, remote)
                if prepared.response is not None:
                    return prepared.response
            else:
                response = self._dispatch(method, path, authorization, body, remote)
                self._audit(_action(method, path), response.result, response.target, remote)
                return response
        if prepared is None or prepared.response is not None:
            if prepared is None:
                return _error(500, "unavailable", result="error")
            return prepared.response
        try:
            result = prepared.deliver(prepared.payload)
            word = result.value
        except Exception as exc:
            log.error("enrollment_test_error type=%s", type(exc).__name__)
            word = "retry"
        with self._lock:
            self._audit("test", word, prepared.target, remote)
            status = self._public_status(prepared.target)
        return EnrollmentResponse(
            200,
            {"target": prepared.target, "status": status, "test_delivery": word},
            target=prepared.target,
            result=word,
        )

    def publish(self, *, drop: frozenset[str] = frozenset()) -> bool:
        """Project active enrollments into the subscription file. Keep the last good file."""
        store = self._store
        if store is None:
            return False
        proposed = self._proposed(drop)
        allowed = self._allowed(drop)
        try:
            validate_document(encode_document(proposed), allowed)
        except SubscriptionError as exc:
            log.error(
                "enrollment_publish_rejected reason=%s action=keep_last_good",
                _safe_reason(str(exc)),
            )
            return False
        if proposed == store.list() and allowed == self._store_targets(store):
            return True
        store.set_targets(allowed)
        try:
            atomic_write(self._config.subscriptions_path, render_document(proposed))
        except OSError as exc:
            log.error("enrollment_publish_failed errno=%s action=keep_last_good", exc.errno)
            return False
        store.load()
        return True

    def sync_fanout(self, now: float) -> None:
        fanout = self._fanout
        if fanout is None:
            return
        config_names = {target.name for target in self._config.targets}
        targets: list[Target] = list(self._config.targets)
        delivers: dict[str, Deliver | None] = dict(self._infra)
        for name, rec in self._records.items():
            if rec.status != "active":
                continue
            if name in config_names:
                if name not in self._shadow_logged:
                    log.warning("enrollment_shadowed_by_config name=%s", name)
                    self._shadow_logged.add(name)
                continue
            target = Target(
                name=name,
                url=rec.url,
                credential=name,
                auth="hmac",
                generation=rec.generation,
            )
            targets.append(target)
            delivers[name] = self._make_deliver(rec.url, self._secret_dir / name)
        fanout.update_targets(tuple(targets), delivers, now=now)

    def _dispatch(
        self,
        method: str,
        path: str,
        authorization: str | None,
        body: bytes,
        remote: str,
    ) -> EnrollmentResponse:
        del remote
        if path == "/v1/register" and method == "POST":
            return self._register(authorization, body)
        if path == "/v1/confirm" and method == "POST":
            return self._confirm(authorization, body)
        if path == "/v1/rotate" and method == "POST":
            return self._rotate(authorization, body)
        if path == "/v1/subscriptions" and method == "GET":
            return self._list(authorization)
        if path == "/v1/subscriptions" and method == "PUT":
            return self._update(authorization, body)
        if path == "/v1/subscriptions" and method == "DELETE":
            return self._remove(authorization, body)
        return _error(405, "method", result="method")

    def _register(self, authorization: str | None, body: bytes) -> EnrollmentResponse:
        if not self._fleet_ok(authorization):
            return _error(401, "unauthorized", result="unauthorized")
        parsed = _parse_object(body)
        if parsed is None:
            return _error(400, "invalid", result="invalid")
        if set(parsed) - {"target", "url", "subscriptions"}:
            return _error(400, "invalid", result="invalid", reason="unknown_key")
        name = _target_name(parsed.get("target"))
        if name is None:
            return _error(400, "invalid", result="invalid", reason="bad_target")
        if any(target.name == name for target in self._config.targets):
            return _error(409, "conflict", result="conflict", reason="infra_target", target=name)
        existing = self._records.get(name)
        if existing is not None and existing.status == "active":
            return _error(409, "conflict", result="conflict", reason="already_active", target=name)
        if existing is None and len(self._records) >= _MAX_ENROLLED:
            return _error(409, "conflict", result="conflict", reason="too_many", target=name)
        url = _routine_url(parsed.get("url"))
        if isinstance(url, EnrollmentResponse):
            return _tagged(url, name)
        subs = _parse_subs(name, parsed.get("subscriptions"))
        if isinstance(subs, EnrollmentResponse):
            return _tagged(subs, name)
        delivery = secrets.token_hex(32)
        token = secrets.token_hex(32)
        now = self._clock()
        try:
            _write_secret(self._secret_dir / name, delivery)
            _write_once(self._once_dir / name, delivery, token)
        except OSError as exc:
            log.error("enrollment_secret_failed errno=%s", exc.errno)
            return _error(500, "unavailable", result="unavailable", target=name)
        self._records[name] = _Record(
            url=url,
            generation=1 if existing is None else existing.generation,
            status="pending",
            token_hash=_digest(token),
            expires_at=now + self._config.enrollment_ttl_seconds,
            subscriptions=subs,
        )
        if not self._save_state():
            if existing is None:
                self._records.pop(name, None)
            else:
                self._records[name] = existing
            return _error(500, "unavailable", result="unavailable", target=name)
        return EnrollmentResponse(
            201,
            {
                "target": name,
                "status": "pending",
                "delivery_secret": delivery,
                "management_token": token,
                "test_delivery": "not_sent",
                "expires_at": int(self._records[name].expires_at),
            },
            target=name,
            result="created" if existing is None else "replaced",
        )

    def _confirm(self, authorization: str | None, body: bytes) -> EnrollmentResponse:
        found = self._authorized(authorization, body)
        if isinstance(found, EnrollmentResponse):
            return found
        name, rec, parsed = found
        if set(parsed) - {"target", "nonce"}:
            return _error(400, "invalid", result="invalid", reason="unknown_key", target=name)
        nonce = parsed.get("nonce")
        if not isinstance(nonce, str) or not _NONCE_RE.fullmatch(nonce):
            return _error(400, "invalid", result="invalid", reason="bad_nonce", target=name)
        now = self._clock()
        if rec.status == "pending":
            if rec.expires_at <= now:
                self._discard_pending(name)
                return _error(409, "conflict", result="expired", reason="expired", target=name)
            if not _hash_eq(nonce, rec.nonce_hash):
                return _error(400, "invalid", result="invalid", reason="bad_nonce", target=name)
            return self._activate(name, rec)
        if rec.rotation is None:
            return _error(409, "conflict", result="conflict", reason="not_pending", target=name)
        if rec.rotation.expires_at <= now:
            self._discard_rotation(name)
            return _error(409, "conflict", result="expired", reason="expired", target=name)
        if not _hash_eq(nonce, rec.rotation.nonce_hash):
            return _error(400, "invalid", result="invalid", reason="bad_nonce", target=name)
        return self._commit_rotation(name, rec, now)

    def _rotate(self, authorization: str | None, body: bytes) -> EnrollmentResponse:
        found = self._authorized(authorization, body)
        if isinstance(found, EnrollmentResponse):
            return found
        name, rec, parsed = found
        if set(parsed) - {"target"}:
            return _error(400, "invalid", result="invalid", reason="unknown_key", target=name)
        if rec.status != "active":
            return _error(409, "conflict", result="conflict", reason="not_active", target=name)
        delivery = secrets.token_hex(32)
        now = self._clock()
        try:
            _write_secret(self._pending_dir / name, delivery)
            _write_once(self._once_dir / name, delivery, None)
        except OSError as exc:
            log.error("enrollment_secret_failed errno=%s", exc.errno)
            return _error(500, "unavailable", result="unavailable", target=name)
        rec.rotation = _Rotation(
            expires_at=now + self._config.enrollment_ttl_seconds,
            generation=rec.generation + 1,
        )
        if not self._save_state():
            rec.rotation = None
            return _error(500, "unavailable", result="unavailable", target=name)
        return EnrollmentResponse(
            200,
            {
                "target": name,
                "status": "rotating",
                "delivery_secret": delivery,
                "test_delivery": "not_sent",
                "expires_at": int(rec.rotation.expires_at),
            },
            target=name,
            result="rotated",
        )

    def _list(self, authorization: str | None) -> EnrollmentResponse:
        token = _bearer(authorization)
        if token is None:
            return _error(401, "unauthorized", result="unauthorized")
        name = self._find_token(token)
        if name is None:
            return _error(401, "unauthorized", result="unauthorized")
        return EnrollmentResponse(200, self._view(name), target=name, result="ok")

    def _update(self, authorization: str | None, body: bytes) -> EnrollmentResponse:
        found = self._authorized(authorization, body)
        if isinstance(found, EnrollmentResponse):
            return found
        name, rec, parsed = found
        if set(parsed) - {"target", "subscriptions"}:
            return _error(400, "invalid", result="invalid", reason="unknown_key", target=name)
        subs = _parse_subs(name, parsed.get("subscriptions"))
        if isinstance(subs, EnrollmentResponse):
            return _tagged(subs, name)
        if subs == rec.subscriptions:
            return EnrollmentResponse(200, self._view(name), target=name, result="unchanged")
        previous = rec.subscriptions
        rec.subscriptions = subs
        if rec.status == "active":
            if not self._save_state() or not self.publish():
                rec.subscriptions = previous
                self._save_state()
                return _error(500, "unavailable", result="unavailable", target=name)
            self.sync_fanout(self._clock())
            self._queue_notice(name, "updated")
        elif not self._save_state():
            rec.subscriptions = previous
            return _error(500, "unavailable", result="unavailable", target=name)
        return EnrollmentResponse(200, self._view(name), target=name, result="updated")

    def _remove(self, authorization: str | None, body: bytes) -> EnrollmentResponse:
        found = self._authorized(authorization, body)
        if isinstance(found, EnrollmentResponse):
            return found
        name, rec, parsed = found
        if set(parsed) - {"target"}:
            return _error(400, "invalid", result="invalid", reason="unknown_key", target=name)
        if rec.status == "pending":
            self._discard_pending(name)
            return EnrollmentResponse(
                200, {"target": name, "status": "removed"}, target=name, result="removed"
            )
        if not self._retire(name, self._clock()):
            return _error(500, "unavailable", result="unavailable", target=name)
        return EnrollmentResponse(
            200, {"target": name, "status": "removed"}, target=name, result="removed"
        )

    def _prepare_test(
        self, authorization: str | None, body: bytes, remote: str
    ) -> _Prepared:
        found = self._authorized(authorization, body)
        if isinstance(found, EnrollmentResponse):
            self._audit("test", found.result, found.target, remote)
            return _Prepared(found, found.target or "-", {}, _unused, "pending")
        name, rec, parsed = found
        if set(parsed) - {"target"}:
            response = _error(400, "invalid", result="invalid", reason="unknown_key", target=name)
            self._audit("test", response.result, name, remote)
            return _Prepared(response, name, {}, _unused, rec.status)
        now = self._clock()
        if rec.status == "pending":
            if rec.expires_at <= now:
                self._discard_pending(name)
                response = _error(409, "conflict", result="expired", reason="expired", target=name)
                self._audit("test", response.result, name, remote)
                return _Prepared(response, name, {}, _unused, "pending")
            secret_path = self._secret_dir / name
            holder: _Record | _Rotation = rec
        elif rec.rotation is not None:
            if rec.rotation.expires_at <= now:
                self._discard_rotation(name)
                response = _error(409, "conflict", result="expired", reason="expired", target=name)
                self._audit("test", response.result, name, remote)
                return _Prepared(response, name, {}, _unused, "active")
            secret_path = self._pending_dir / name
            holder = rec.rotation
        else:
            response = _error(409, "conflict", result="conflict", reason="not_pending", target=name)
            self._audit("test", response.result, name, remote)
            return _Prepared(response, name, {}, _unused, rec.status)
        try:
            secret = load_credential(secret_path.parent, secret_path.name)
        except CredentialError as exc:
            log.error("enrollment_secret_unreadable reason=%s", str(exc).split()[0])
            response = _error(500, "unavailable", result="unavailable", target=name)
            self._audit("test", response.result, name, remote)
            return _Prepared(response, name, {}, _unused, rec.status)
        nonce = secrets.token_hex(32)
        holder.nonce_hash = _digest(nonce)
        if not self._save_state():
            response = _error(500, "unavailable", result="unavailable", target=name)
            self._audit("test", response.result, name, remote)
            return _Prepared(response, name, {}, _unused, rec.status)
        payload: Payload = {
            "schema": "factory.orca-enrollment/1",
            "event_kind": "test",
            "target": name,
            "nonce": nonce,
            "observedAt": observed_at(now),
        }
        deliver = self._sender_factory(rec.url, secret)
        return _Prepared(None, name, payload, deliver, self._public_status(name))

    def _activate(self, name: str, rec: _Record) -> EnrollmentResponse:
        nonce_hash = rec.nonce_hash
        expires_at = rec.expires_at
        rec.status = "active"
        rec.nonce_hash = None
        rec.expires_at = 0
        if not self._save_state() or not self.publish():
            rec.status = "pending"
            rec.nonce_hash = nonce_hash
            rec.expires_at = expires_at
            self._save_state()
            return _error(500, "unavailable", result="unavailable", target=name)
        self.sync_fanout(self._clock())
        _unlink(self._once_dir / name)
        self._queue_notice(name, "created")
        return EnrollmentResponse(200, self._view(name), target=name, result="confirmed")

    def _commit_rotation(self, name: str, rec: _Record, now: float) -> EnrollmentResponse:
        rotation = rec.rotation
        if rotation is None:
            return _error(409, "conflict", result="conflict", reason="not_pending", target=name)
        try:
            previous = load_credential(self._secret_dir, name)
            secret = load_credential(self._pending_dir, name)
            _write_secret(self._secret_dir / name, secret)
        except (CredentialError, OSError) as exc:
            reason = exc.errno if isinstance(exc, OSError) else str(exc).split()[0]
            log.error("enrollment_secret_failed reason=%s", _safe_reason(str(reason)))
            return _error(500, "unavailable", result="unavailable", target=name)
        previous_generation = rec.generation
        rec.generation = rotation.generation
        rec.rotation = None
        if not self._save_state():
            rec.generation = previous_generation
            rec.rotation = rotation
            try:
                _write_secret(self._secret_dir / name, previous)
            except OSError as exc:
                log.error("enrollment_secret_failed errno=%s", exc.errno)
            return _error(500, "unavailable", result="unavailable", target=name)
        self.sync_fanout(now)
        _unlink(self._pending_dir / name)
        _unlink(self._once_dir / name)
        self._queue_notice(name, "rotated")
        return EnrollmentResponse(200, self._view(name), target=name, result="confirmed")

    def _authorized(
        self, authorization: str | None, body: bytes
    ) -> tuple[str, _Record, dict[str, object]] | EnrollmentResponse:
        parsed = _parse_object(body)
        if parsed is None:
            return _error(400, "invalid", result="invalid")
        if "target" not in parsed or not isinstance(parsed.get("target"), str):
            return _error(400, "invalid", result="invalid", reason="bad_target")
        name = _target_name(parsed.get("target"))
        if name is None:
            return _error(400, "invalid", result="invalid", reason="bad_target")
        token = _bearer(authorization)
        if token is None:
            return _error(401, "unauthorized", result="unauthorized", target=name)
        owner = self._find_token(token)
        if owner is None:
            return _error(401, "unauthorized", result="unauthorized", target=name)
        if owner != name:
            return _error(
                403, "forbidden", result="forbidden", reason="target_mismatch", target=name
            )
        rec = self._records.get(name)
        if rec is None:
            return _error(401, "unauthorized", result="unauthorized", target=name)
        return name, rec, parsed

    def _find_token(self, token: str) -> str | None:
        if len(token) > 4096:
            return None
        try:
            digest = _digest(token)
        except UnicodeEncodeError:
            return None
        found: str | None = None
        for name, rec in self._records.items():
            if hmac.compare_digest(digest, rec.token_hash):
                found = name
        return found

    def _fleet_ok(self, authorization: str | None) -> bool:
        presented = _bearer(authorization)
        if presented is None or len(presented) > 4096:
            return False
        try:
            expected = self.load_fleet_key()
        except CredentialError as exc:
            log.error("enrollment_credential reason=%s", str(exc).split()[0])
            return False
        return hmac.compare_digest(presented, expected)

    def _discard_pending(self, name: str) -> None:
        self._records.pop(name, None)
        _unlink(self._secret_dir / name)
        _unlink(self._once_dir / name)
        _unlink(self._pending_dir / name)
        self._save_state()

    def _discard_rotation(self, name: str) -> None:
        rec = self._records.get(name)
        if rec is not None:
            rec.rotation = None
        _unlink(self._pending_dir / name)
        _unlink(self._once_dir / name)
        self._save_state()

    def _retire(self, name: str, now: float) -> bool:
        saved = self._records.get(name)
        self._records.pop(name, None)
        if not self.publish(drop=frozenset({name})):
            if saved is not None:
                self._records[name] = saved
            self._save_state()
            return False
        self._stops.pop(name, None)
        _unlink(self._secret_dir / name)
        _unlink(self._once_dir / name)
        _unlink(self._pending_dir / name)
        self._save_state()
        self.sync_fanout(now)
        if saved is None or saved.status == "active":
            self._queue_notice(name, "removed")
        return True

    def _has_routes(self, name: str) -> bool:
        if name in self._records:
            return True
        store = self._store
        if store is None:
            return False
        return any(entry.target == name for entry in store.list())

    def _queue_notice(self, target: str, change: str) -> None:
        if change not in _CHANGES:
            return
        self._notices.append(_Notice(target, change, self._clock()))
        if len(self._notices) > _MAX_NOTICE:
            self._notices = self._notices[-_MAX_NOTICE:]
        self._save_state()

    def _notice_deliver(self) -> Deliver | None:
        fanout = self._fanout
        name = self._config.enrollment_notice_target
        if fanout is None or not name:
            return None
        return fanout.deliver_for(name)

    def _proposed(self, drop: frozenset[str]) -> tuple[Subscription, ...]:
        record_names = set(self._records)
        current = () if self._store is None else self._store.list()
        infra = [
            entry
            for entry in current
            if entry.target not in record_names and entry.target not in drop
        ]
        enrolled: list[Subscription] = []
        for name, rec in self._records.items():
            if rec.status == "active" and name not in drop:
                enrolled.extend(rec.subscriptions)
        return tuple(infra) + tuple(enrolled)

    def _allowed(self, drop: frozenset[str]) -> frozenset[str]:
        names = {target.name for target in self._config.targets}
        names.update(
            name
            for name, rec in self._records.items()
            if rec.status == "active" and name not in drop
        )
        return frozenset(names)

    def _store_targets(self, store: SubscriptionStore) -> frozenset[str]:
        targets = getattr(store, "_targets", None)
        if isinstance(targets, frozenset):
            return targets
        return frozenset(entry.target for entry in store.list())

    def _view(self, name: str) -> dict[str, object]:
        rec = self._records[name]
        body: dict[str, object] = {
            "target": name,
            "status": self._public_status(name),
            "url": rec.url,
            "delivery": "stopped" if name in self._stops else "ok",
            "subscriptions": [_sub_row(entry) for entry in rec.subscriptions],
        }
        if rec.status == "pending":
            body["expires_at"] = int(rec.expires_at)
        elif rec.rotation is not None:
            body["expires_at"] = int(rec.rotation.expires_at)
        else:
            body["expires_at"] = None
        return body

    def _public_status(self, name: str) -> str:
        rec = self._records.get(name)
        if rec is None:
            return "removed"
        if rec.status == "pending":
            return "pending"
        if rec.rotation is not None:
            return "rotating"
        return "active"

    def _make_deliver(self, url: str, path: Path) -> Deliver | None:
        try:
            secret = load_credential(path.parent, path.name)
        except CredentialError as exc:
            log.error("target_disabled reason=%s", str(exc).split()[0])
            return None
        return self._sender_factory(url, secret)

    def _default_sender(self, url: str, secret: str) -> Deliver:
        return WebhookSender(
            url,
            secret,
            auth="hmac",
            signature_header=self._config.signature_header,
            clock=self._clock,
        )

    def _save_state(self) -> bool:
        payload = {
            "version": _STATE_VERSION,
            "targets": {
                name: _record_json(name, rec) for name, rec in sorted(self._records.items())
            },
            "stops": {name: self._stops[name] for name in sorted(self._stops)},
            "notices": [
                {
                    "target": item.target,
                    "change": item.change,
                    "after": item.after,
                    "attempts": item.attempts,
                }
                for item in self._notices
            ],
        }
        try:
            _private_dir(self._dir)
            atomic_write(
                self._state_path,
                json.dumps(payload, sort_keys=True, separators=(",", ":")),
            )
        except OSError as exc:
            log.error("enrollment_state_failed errno=%s", exc.errno)
            return False
        return True

    def _audit(self, action: str, result: str, target: str | None, remote: str) -> None:
        safe_target = target if target and TARGET_NAME_RE.fullmatch(target) else "-"
        safe_result = result if _REASON_RE.fullmatch(result) else "error"
        safe_action = action if _REASON_RE.fullmatch(action) else "unknown"
        line = (
            f"time={observed_at(self._clock())} action={safe_action} "
            f"result={safe_result} target={safe_target} remote={remote}\n"
        )
        log.info("enrollment %s", line.strip())
        try:
            _private_dir(self._dir)
            fd = os.open(
                self._audit_path,
                os.O_APPEND | os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
                0o600,
            )
        except OSError as exc:
            log.error("enrollment_audit_failed errno=%s", exc.errno)
            return
        try:
            os.chmod(fd, 0o600)
            os.write(fd, line.encode("ascii"))
        except OSError as exc:
            log.error("enrollment_audit_failed errno=%s", exc.errno)
        finally:
            os.close(fd)


class EnrollmentServer:
    """Tailnet-facing listener. Bind one interface address. Deploy it with TLS."""

    def __init__(self, service: EnrollmentService, config: Config) -> None:
        self._service = service
        self._config = config
        self._httpd: EnrollmentHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.url = ""

    def start(self) -> str:
        bind = self._config.enrollment_bind
        server = EnrollmentHTTPServer(
            (bind, self._config.enrollment_port),
            self._service,
            _address_family(bind),
        )
        if self._config.enrollment_tls_cert and self._config.enrollment_tls_key:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            context.load_cert_chain(
                self._config.enrollment_tls_cert, self._config.enrollment_tls_key
            )
            server.socket = context.wrap_socket(server.socket, server_side=True)
        self._httpd = server
        raw_host, port = server.server_address[:2]
        host = raw_host.decode("ascii") if isinstance(raw_host, bytes) else raw_host
        scheme = "https" if self._config.enrollment_tls_cert else "http"
        self.url = f"{scheme}://{host}:{port}"
        self._thread = threading.Thread(
            target=server.serve_forever, name="orca-notify-enrollment", daemon=True
        )
        self._thread.start()
        tls = "true" if self._config.enrollment_tls_cert else "false"
        log.info("enrollment_listening port=%s tls=%s", port, tls)
        return self.url

    def close(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self._httpd = None
        self._thread = None


class EnrollmentHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = False

    def __init__(
        self,
        server_address: tuple[str, int],
        service: EnrollmentService,
        family: socket.AddressFamily,
    ) -> None:
        self.service = service
        self.address_family = family
        super().__init__(server_address, EnrollmentHandler)


class EnrollmentHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: EnrollmentHTTPServer

    def log_message(self, fmt: str, *args: object) -> None:
        del fmt, args

    def do_GET(self) -> None:
        self._handle()

    def do_POST(self) -> None:
        self._handle()

    def do_PUT(self) -> None:
        self._handle()

    def do_DELETE(self) -> None:
        self._handle()

    def _handle(self) -> None:
        length = self._length()
        if length is None:
            return
        body = self.rfile.read(length) if length else b""
        remote = self.client_address[0] if self.client_address else "-"
        try:
            response = self.server.service.handle_http(
                method=self.command,
                path=self.path,
                authorization=self.headers.get("Authorization"),
                body=body,
                remote=remote,
            )
        except Exception as exc:
            log.error("enrollment_error type=%s", type(exc).__name__)
            response = _error(500, "unavailable", result="error")
        self._reply(response)

    def _length(self) -> int | None:
        raw = self.headers.get("Content-Length")
        if raw is None:
            return 0
        try:
            length = int(raw)
        except ValueError:
            self._reply(_error(400, "invalid", result="invalid"))
            return None
        if length < 0 or length > _MAX_BODY:
            self._reply(_error(413, "too_large", result="too_large"))
            return None
        return length

    def _reply(self, response: EnrollmentResponse) -> None:
        try:
            data = json.dumps(response.body, sort_keys=True, separators=(",", ":")).encode("ascii")
        except (UnicodeEncodeError, TypeError):
            data = b'{"error":"unavailable"}'
            response = _error(500, "unavailable", result="error")
        self.send_response(response.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if response.retry_after is not None:
            self.send_header("Retry-After", str(response.retry_after))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)
        self.close_connection = True


def _unused(_payload: Payload) -> Delivery:
    return Delivery.RETRY


def _address_family(bind: str) -> socket.AddressFamily:
    if ipaddress.ip_address(bind).version == 6:
        return socket.AF_INET6
    return socket.AF_INET


def _action(method: str, path: str) -> str:
    if path == "/v1/register":
        return "register"
    if path == "/v1/confirm":
        return "confirm"
    if path == "/v1/rotate":
        return "rotate"
    if path == "/v1/subscriptions":
        return "list" if method == "GET" else "update" if method == "PUT" else "remove"
    return "unknown"


def _error(
    status: int,
    error: str,
    *,
    result: str,
    reason: str | None = None,
    target: str | None = None,
) -> EnrollmentResponse:
    body: dict[str, object] = {"error": error}
    if reason is not None:
        body["reason"] = reason
    return EnrollmentResponse(status, body, target=target, result=result)


def _tagged(response: EnrollmentResponse, target: str) -> EnrollmentResponse:
    return EnrollmentResponse(response.status, response.body, target=target, result=response.result)


def _bearer(header: str | None) -> str | None:
    if header is None:
        return None
    scheme, sep, value = header.partition(" ")
    if scheme != "Bearer" or not sep or not value or " " in value:
        return None
    return value


def _parse_object(body: bytes) -> dict[str, object] | None:
    if not body:
        return None
    try:
        parsed: object = json.loads(body)
    except ValueError:
        return None
    if not isinstance(parsed, dict):
        return None
    return {str(key): value for key, value in parsed.items()}


def _target_name(value: object) -> str | None:
    if not isinstance(value, str) or not TARGET_NAME_RE.fullmatch(value):
        return None
    return value


def _routine_url(value: object) -> str | EnrollmentResponse:
    try:
        url = validate_webhook_url(value)
    except ValueError:
        return _error(400, "invalid", result="invalid", reason="bad_url")
    parts = urlsplit(url)
    if parts.query or parts.fragment:
        return _error(400, "invalid", result="invalid", reason="bad_url")
    return url


def _parse_subs(target: str, value: object) -> tuple[Subscription, ...] | EnrollmentResponse:
    if not isinstance(value, list) or not value:
        return _error(400, "invalid", result="invalid", reason="bad_subscriptions")
    rows: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, dict):
            return _error(400, "invalid", result="invalid", reason="bad_subscriptions")
        if set(item) - {"repo", "workspace"}:
            return _error(400, "invalid", result="invalid", reason="unknown_key")
        row: dict[str, str] = {"target": target}
        for key in ("repo", "workspace"):
            if key not in item:
                continue
            field_value = item[key]
            if not isinstance(field_value, str):
                return _error(400, "invalid", result="invalid", reason="bad_subscriptions")
            row[key] = field_value
        rows.append(row)
    try:
        return validate_document({"subscriptions": rows}, frozenset({target}))
    except SubscriptionError as exc:
        return _error(400, "invalid", result="invalid", reason=_safe_reason(str(exc)))


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("ascii")).hexdigest()


def _hash_eq(nonce: str, stored: str | None) -> bool:
    if stored is None:
        return False
    try:
        digest = _digest(nonce)
    except UnicodeEncodeError:
        return False
    return hmac.compare_digest(digest, stored)


def _record_json(name: str, rec: _Record) -> dict[str, object]:
    del name
    rotation: dict[str, object] | None = None
    if rec.rotation is not None:
        rotation = {
            "expires_at": rec.rotation.expires_at,
            "generation": rec.rotation.generation,
            "nonce_hash": rec.rotation.nonce_hash,
        }
    return {
        "url": rec.url,
        "generation": rec.generation,
        "status": rec.status,
        "token_hash": rec.token_hash,
        "nonce_hash": rec.nonce_hash,
        "expires_at": rec.expires_at,
        "subscriptions": [_stored_row(entry) for entry in rec.subscriptions],
        "rotation": rotation,
    }


def _stored_row(entry: Subscription) -> dict[str, str]:
    row: dict[str, str] = {}
    if entry.repo is not None:
        row["repo"] = entry.repo
    if entry.workspace is not None:
        row["workspace"] = entry.workspace
    return row


def _sub_row(entry: Subscription) -> dict[str, str]:
    return _stored_row(entry)


def _read_state(path: Path) -> _State:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return _State(missing=True)
    except OSError as exc:
        log.error("enrollment_state_unreadable errno=%s", exc.errno)
        return _State(corrupt=True)
    try:
        parsed: object = json.loads(text)
    except ValueError:
        return _State(corrupt=True)
    if not isinstance(parsed, dict) or parsed.get("version") != _STATE_VERSION:
        return _State(corrupt=True)
    records = _parse_records(parsed.get("targets"))
    stops = _parse_stops(parsed.get("stops"))
    notices = _parse_notices(parsed.get("notices"))
    if records is None or stops is None or notices is None:
        return _State(corrupt=True)
    return _State(records=records, stops=stops, notices=notices)


def _parse_records(value: object) -> dict[str, _Record] | None:
    if not isinstance(value, dict):
        return None
    records: dict[str, _Record] = {}
    for key, raw in value.items():
        name = str(key)
        if not TARGET_NAME_RE.fullmatch(name) or not isinstance(raw, dict):
            return None
        rec = _parse_record(name, raw)
        if rec is None:
            return None
        records[name] = rec
    return records


def _parse_record(name: str, raw: Mapping[str, object]) -> _Record | None:
    url = raw.get("url")
    status = raw.get("status")
    token_hash = raw.get("token_hash")
    generation = raw.get("generation")
    expires = raw.get("expires_at")
    if (
        not isinstance(url, str)
        or status not in {"pending", "active"}
        or not isinstance(token_hash, str)
        or len(token_hash) != 64
        or isinstance(generation, bool)
        or not isinstance(generation, int)
        or isinstance(expires, bool)
        or not isinstance(expires, int | float)
    ):
        return None
    try:
        validate_webhook_url(url)
    except ValueError:
        return None
    nonce = raw.get("nonce_hash")
    if nonce is not None and (not isinstance(nonce, str) or len(nonce) != 64):
        return None
    subs = _subs_from_json(name, raw.get("subscriptions"))
    rotation = _rotation_from_json(raw.get("rotation"))
    if subs is None or rotation is False:
        return None
    return _Record(
        url=url,
        generation=generation,
        status=str(status),
        token_hash=token_hash,
        expires_at=float(expires),
        subscriptions=subs,
        nonce_hash=nonce,
        rotation=rotation if isinstance(rotation, _Rotation) else None,
    )


def _rotation_from_json(value: object) -> _Rotation | bool | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        return False
    expires = value.get("expires_at")
    generation = value.get("generation")
    nonce = value.get("nonce_hash")
    if (
        isinstance(expires, bool)
        or not isinstance(expires, int | float)
        or isinstance(generation, bool)
        or not isinstance(generation, int)
    ):
        return False
    if nonce is not None and (not isinstance(nonce, str) or len(nonce) != 64):
        return False
    return _Rotation(expires_at=float(expires), generation=generation, nonce_hash=nonce)


def _subs_from_json(target: str, value: object) -> tuple[Subscription, ...] | None:
    if not isinstance(value, list):
        return None
    rows: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, dict):
            return None
        row: dict[str, str] = {"target": target}
        for key in ("repo", "workspace"):
            if key not in item:
                continue
            field_value = item[key]
            if not isinstance(field_value, str):
                return None
            row[key] = field_value
        rows.append(row)
    try:
        return validate_document({"subscriptions": rows}, frozenset({target}))
    except SubscriptionError:
        return None


def _parse_stops(value: object) -> dict[str, float] | None:
    if not isinstance(value, dict):
        return None
    stops: dict[str, float] = {}
    for key, raw in value.items():
        name = str(key)
        if (
            not TARGET_NAME_RE.fullmatch(name)
            or isinstance(raw, bool)
            or not isinstance(raw, int | float)
        ):
            return None
        stops[name] = float(raw)
    return stops


def _parse_notices(value: object) -> list[_Notice] | None:
    if not isinstance(value, list):
        return None
    notices: list[_Notice] = []
    for item in value:
        if not isinstance(item, dict):
            return None
        target = item.get("target")
        change = item.get("change")
        after = item.get("after")
        attempts = item.get("attempts", 0)
        if (
            not isinstance(target, str)
            or not TARGET_NAME_RE.fullmatch(target)
            or not isinstance(change, str)
            or change not in _CHANGES
            or isinstance(after, bool)
            or not isinstance(after, int | float)
            or isinstance(attempts, bool)
            or not isinstance(attempts, int)
        ):
            return None
        notices.append(_Notice(target, change, float(after), attempts))
    return notices


def _read_subscription_file(
    path: Path, targets: frozenset[str]
) -> tuple[str, tuple[Subscription, ...]]:
    try:
        return "ok", validate_file(path, targets)
    except SubscriptionError as exc:
        if str(exc) == "missing":
            return "missing", ()
        return "rejected", ()


def _display_status(name: str, rec: _Record | None, stops: Mapping[str, float]) -> str:
    if name in stops:
        return "stopped"
    if rec is None:
        return "active"
    if rec.status == "pending":
        return "pending"
    if rec.rotation is not None:
        return "rotating"
    return "active"


def _report_lines(
    target: str,
    subs: Sequence[Subscription],
    *,
    status: str,
    auth: str,
    source: str,
    url: str,
) -> list[str]:
    if not subs:
        return [
            _report_line(target, status, auth, source, "-", "-", url)
        ]
    return [
        _report_line(
            target,
            status,
            auth,
            source,
            entry.repo or "-",
            entry.workspace or "-",
            url,
        )
        for entry in subs
    ]


def _report_line(
    target: str, status: str, auth: str, source: str, repo: str, workspace: str, url: str
) -> str:
    return (
        f"target={target} status={status} auth={auth} source={source} "
        f"repo={repo} workspace={workspace} url={url}"
    )


def _write_secret(path: Path, secret: str) -> None:
    if not secret.isascii() or not 16 <= len(secret) <= 4096 or not secret.isalnum():
        raise OSError("secret format")
    _private_dir(path.parent)
    atomic_write(path, f"ORCA_NOTIFY_KEY={secret}\n")


def _write_once(path: Path, delivery: str, token: str | None) -> None:
    lines = [f"delivery_secret={delivery}\n"]
    if token is not None:
        lines.append(f"management_token={token}\n")
    _private_dir(path.parent)
    atomic_write(path, "".join(lines))


def _unlink(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError as exc:
        log.error("enrollment_unlink_failed errno=%s", exc.errno)


def _private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)


def _safe_reason(value: str) -> str:
    token = value.split()[0] if value else "invalid"
    if _REASON_RE.fullmatch(token):
        return token
    return "invalid"


class _RateLimit:
    def __init__(self, limit: int, window: float) -> None:
        self.limit = limit
        self.window = window
        self._hits: dict[str, list[float]] = {}

    def allow(self, key: str, now: float) -> bool:
        hits = [stamp for stamp in self._hits.get(key, []) if now - stamp < self.window]
        if len(hits) >= self.limit:
            self._hits[key] = hits
            return False
        hits.append(now)
        self._hits[key] = hits
        return True
