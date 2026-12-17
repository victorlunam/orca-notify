"""Stage 2 enrollment. Off by default; the listener never runs unless the config says so."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import stat
import subprocess
import sys
import threading
import urllib.error
import urllib.request
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

from orca_notify.config import Config, Target, load_credential
from orca_notify.daemon import Daemon
from orca_notify.enrollment import EnrollmentServer, EnrollmentService, subscription_report
from orca_notify.fanout import Fanout
from orca_notify.outbox import Delivery
from orca_notify.payload import ALLOWED_KEYS, Payload
from orca_notify.sender import WebhookSender, delivery_signature, make_opener
from orca_notify.subscriptions import FileSubscriptionStore
from tests.helpers import poll
from tests.test_sender import FakeHTTPS

ROOT = Path(__file__).parents[1]
FLEET = "f" * 32
WRONG = "w" * 32
BEARER_KEY = "b" * 32
NEW_FLEET = "n" * 32
URL = "https://hooks.example.com/team-a"


class Clock:
    def __init__(self) -> None:
        self.now = 1_700_000_000.0

    def __call__(self) -> float:
        return self.now


class Sink:
    def __init__(self) -> None:
        self.sent: list[Payload] = []

    def __call__(self, payload: Payload) -> Delivery:
        self.sent.append(payload)
        return Delivery.DELIVERED


class Recorder:
    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self.http = FakeHTTPS()

    def __call__(self, url: str, secret: str) -> WebhookSender:
        return WebhookSender(
            url,
            secret,
            auth="hmac",
            signature_header="X-Orca-Signature",
            clock=self.clock,
            opener=make_opener(self.http),
        )


@dataclass
class World:
    root: Path
    config: Config
    service: EnrollmentService
    fanout: Fanout
    store: FileSubscriptionStore
    ops: Sink
    clock: Clock
    hmac: Recorder
    bearer: FakeHTTPS
    subs: Path

    @property
    def state(self) -> Path:
        return self.config.state_dir


def write_key(directory: Path, name: str, value: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(f"ORCA_NOTIFY_KEY={value}\n", encoding="ascii")
    os.chmod(path, 0o600)


def field(body: dict[str, object], key: str) -> str:
    value = body[key]
    if not isinstance(value, str):
        raise AssertionError(key)
    return value


def call(
    service: EnrollmentService,
    method: str,
    path: str,
    body: dict[str, object] | None = None,
    *,
    token: str | None = None,
    remote: str = "127.0.0.1",
) -> object:
    raw = b"" if body is None else json.dumps(body).encode()
    auth = None if token is None else "Bearer " + token
    return service.handle_http(
        method=method, path=path, authorization=auth, body=raw, remote=remote
    )


def delivery_file(box: World, name: str = "team-a") -> Path:
    return box.state / "enrollment" / "secrets" / name


def world(
    tmp_path: Path,
    *,
    rate: int = 30,
    ttl: float = 3600,
    stop_ttl: float = 604800,
    fleet: str = FLEET,
    write_fleet: bool = True,
    fleet_in_secrets_dir: bool = False,
    shadow_credential: str = "shadow",
) -> World:
    root = tmp_path / "state"
    root.mkdir()
    creds = tmp_path / "creds"
    secrets_dir: Path | None = None
    if fleet_in_secrets_dir:
        secrets_dir = root / "secrets"
        write_key(secrets_dir, "enrollment", fleet)
        if shadow_credential != "enrollment":
            write_key(secrets_dir, shadow_credential, "d" * 32)
    elif write_fleet:
        write_key(creds, "enrollment", fleet)
    subs = root / "subscriptions.toml"
    subs.write_text('[[subscriptions]]\ntarget = "shadow"\nrepo = "*"\n', encoding="utf-8")
    clock = Clock()
    config = Config(
        webhook_url=None,
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=root,
        schema="factory.orca-event/1",
        credentials_dir=None if fleet_in_secrets_dir else creds,
        secrets_dir=secrets_dir,
        targets=(
            Target("shadow", "https://hooks.example.com/shadow", shadow_credential),
            Target("ops", "https://hooks.example.com/ops", "ops"),
        ),
        subscriptions_path=subs,
        ops_target="ops",
        enrollment_enabled=True,
        enrollment_allow_plaintext=True,
        enrollment_bind="127.0.0.1",
        enrollment_port=0,
        enrollment_notice_target="ops",
        enrollment_rate_limit=rate,
        enrollment_ttl_seconds=ttl,
        enrollment_stop_ttl_seconds=stop_ttl,
    )
    names = frozenset({"shadow", "ops"})
    store = FileSubscriptionStore(subs, names, quiet=frozenset({"ops"}))
    store.load()
    ops = Sink()
    bearer = FakeHTTPS()
    shadow = WebhookSender(
        "https://hooks.example.com/shadow",
        BEARER_KEY,
        opener=make_opener(bearer),
    )
    hmac = Recorder(clock)
    fanout = Fanout(config, {"shadow": shadow, "ops": ops}, store)
    fanout.restore(clock.now)
    service = EnrollmentService(config, clock=clock, sender_factory=hmac)
    service.attach(fanout, store, {"shadow": shadow, "ops": ops})
    service.reconcile(clock.now)
    return World(tmp_path, config, service, fanout, store, ops, clock, hmac, bearer, subs)


def assert_absent(text: str, *secrets: str) -> None:
    for secret in secrets:
        assert secret not in text


def signed_nonce(recorder: Recorder) -> str:
    for req in reversed(recorder.http.requests):
        assert isinstance(req.data, bytes)
        parsed: object = json.loads(req.data)
        if isinstance(parsed, dict) and parsed.get("event_kind") == "test":
            nonce = parsed.get("nonce")
            if isinstance(nonce, str):
                return nonce
    raise AssertionError("test event")


def finished() -> Payload:
    payload: Payload = {key: None for key in ALLOWED_KEYS}
    payload.update(
        {
            "schema": "factory.orca-event/1",
            "event_id": "evt-1",
            "host": "build-vm-1",
            "agent": "claude",
            "state": "done",
            "event_kind": "finished",
            "repo": "my-app",
            "workspace": "fix-login",
            "paneKey": "a",
            "orcaSessionId": "sess-a",
            "updatedAt": 1000,
            "observedAt": "2026-01-01T00:00:00Z",
        }
    )
    return payload


def register(box: World, name: str = "team-a", token: str | None = None) -> object:
    return call(
        box.service,
        "POST",
        "/v1/register",
        {
            "target": name,
            "url": f"https://hooks.example.com/{name}",
            "subscriptions": [{"repo": "my-app", "workspace": "fix-*"}],
        },
        token=FLEET if token is None else token,
    )


def response_of(value: object) -> tuple[int, dict[str, object]]:
    status = getattr(value, "status", None)
    body = getattr(value, "body", None)
    if not isinstance(status, int) or not isinstance(body, dict):
        raise AssertionError("response")
    return status, {str(key): item for key, item in body.items()}


def test_register_requires_fleet_key_and_is_rate_limited(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    box = world(tmp_path, rate=2)
    missing = response_of(register(box, token=""))
    wrong = response_of(
        call(box.service, "POST", "/v1/register", {"target": "team-a"}, token=WRONG)
    )
    limited = response_of(register(box, token=WRONG))
    assert missing[0] == 401 and wrong[0] == 401 and limited[0] == 429
    assert limited[1]["error"] == "rate_limited"
    audit = (box.state / "enrollment" / "audit.log").read_text(encoding="ascii")
    assert "result=unauthorized" in audit and "result=rate_limited" in audit
    assert_absent(audit + caplog.text, FLEET, WRONG)


def test_secrets_are_returned_once_and_stored_hashed(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    box = world(tmp_path)
    status, body = response_of(register(box))
    assert status == 201
    delivery = field(body, "delivery_secret")
    token = field(body, "management_token")
    assert body["test_delivery"] == "not_sent"
    assert body["status"] == "pending"
    state = (box.state / "enrollment" / "state.json").read_text(encoding="ascii")
    assert token not in state and delivery not in state
    assert hashlib.sha256(token.encode()).hexdigest() in state
    secret = delivery_file(box)
    assert stat.S_IMODE(secret.stat().st_mode) == 0o600
    assert stat.S_IMODE(secret.parent.stat().st_mode) == 0o700
    assert load_credential(secret.parent, "team-a") == delivery
    assert not (box.state / "enrollment" / "once").exists()
    assert not (box.state / "secrets" / "team-a").exists()
    stored = "\n".join(
        path.read_text(encoding="ascii")
        for path in (box.state / "enrollment").rglob("*")
        if path.is_file()
    )
    assert token not in stored and "management_token" not in stored
    listed = response_of(call(box.service, "GET", "/v1/subscriptions", token=token))
    assert listed[0] == 200
    assert "delivery_secret" not in listed[1] and "management_token" not in listed[1]
    assert not any(entry.target == "team-a" for entry in box.store.list())
    report, code = subscription_report(box.config)
    assert code == 0 and "status=pending" in report and "source=enrolled" in report
    assert_absent(report + caplog.text + state, delivery, token, FLEET)
    replaced = response_of(register(box))
    assert replaced[0] == 201 and replaced[1]["status"] == "pending"
    new_token = field(replaced[1], "management_token")
    assert response_of(call(box.service, "GET", "/v1/subscriptions", token=token))[0] == 401
    tested = response_of(
        call(box.service, "POST", "/v1/test", {"target": "team-a"}, token=new_token)
    )
    assert tested[0] == 200 and "nonce" not in tested[1]
    confirmed = response_of(
        call(
            box.service,
            "POST",
            "/v1/confirm",
            {"target": "team-a", "nonce": signed_nonce(box.hmac)},
            token=new_token,
        )
    )
    assert confirmed[0] == 200 and confirmed[1]["status"] == "active"
    assert not (box.state / "enrollment" / "once").exists()
    again = response_of(register(box))
    assert again[0] == 409 and again[1].get("reason") == "already_active"
    assert "delivery_secret" not in again[1] and "management_token" not in again[1]


def test_confirm_routes_hmac_and_keeps_bearer(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    box = world(tmp_path)
    _status, body = response_of(register(box))
    delivery = field(body, "delivery_secret")
    token = field(body, "management_token")
    tested = response_of(call(box.service, "POST", "/v1/test", {"target": "team-a"}, token=token))
    assert tested[1]["test_delivery"] == "delivered"
    signed = box.hmac.http.requests[0]
    assert isinstance(signed.data, bytes)
    raw = signed.data
    assert signed.headers["X-Orca-Signature"] == delivery_signature(
        delivery, raw, int(box.clock.now)
    )
    assert "Authorization" not in signed.headers
    confirmed = response_of(
        call(
            box.service,
            "POST",
            "/v1/confirm",
            {"target": "team-a", "nonce": signed_nonce(box.hmac)},
            token=token,
        )
    )
    assert confirmed[1]["status"] == "active"
    assert any(entry.target == "team-a" for entry in box.store.list())
    box.fanout.begin_cycle()
    box.fanout.route(finished(), box.clock.now)
    box.fanout.drain(box.clock.now)
    bearer = box.bearer.requests[0]
    assert bearer.get_header("Authorization") == "Bearer " + BEARER_KEY
    assert "X-Orca-Signature" not in bearer.headers
    event = box.hmac.http.requests[-1]
    assert isinstance(event.data, bytes)
    event_body = event.data
    assert b'"event_kind":"finished"' in event_body
    assert event.headers["X-Orca-Signature"] == delivery_signature(
        delivery, event_body, int(box.clock.now)
    )
    assert "Authorization" not in event.headers
    box.service.flush_notices(box.clock.now)
    assert box.ops.sent[0]["event_kind"] == "subscription_changed"
    assert box.ops.sent[0]["change"] == "created"
    assert_absent(json.dumps(box.ops.sent) + caplog.text, delivery, token)
    infra = response_of(register(box, name="ops"))
    assert infra[0] == 409 and infra[1].get("reason") == "infra_target"


def test_unconfirmed_enrollment_expires(tmp_path: Path) -> None:
    box = world(tmp_path, ttl=60)
    _status, body = response_of(register(box))
    token = field(body, "management_token")
    secret = delivery_file(box)
    assert secret.is_file()
    box.clock.now += 61
    box.service.expire(box.clock.now)
    assert not secret.exists()
    assert not (box.state / "enrollment" / "once" / "team-a").exists()
    assert response_of(call(box.service, "GET", "/v1/subscriptions", token=token))[0] == 401
    assert not any(entry.target == "team-a" for entry in box.store.list())


def test_invalid_update_keeps_the_subscription_file(tmp_path: Path) -> None:
    box = world(tmp_path)
    _status, body = response_of(register(box))
    token = field(body, "management_token")
    _activate(box, token)
    before = box.subs.read_bytes()
    bad = response_of(
        call(
            box.service,
            "PUT",
            "/v1/subscriptions",
            {"target": "team-a", "subscriptions": [{"repo": "my-app", "workspace": "a[b"}]},
            token=token,
        )
    )
    assert bad[0] == 400
    assert box.subs.read_bytes() == before
    assert any(entry.workspace == "fix-*" for entry in box.store.list())


def test_failed_replace_keeps_the_last_good_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    box = world(tmp_path)
    _status, body = response_of(register(box))
    token = field(body, "management_token")
    _activate(box, token)
    before = box.subs.read_bytes()
    real = os.replace

    def boom(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        if Path(dst) == box.subs:
            raise OSError(5, "io")
        real(src, dst)

    monkeypatch.setattr(os, "replace", boom)
    failed = response_of(
        call(
            box.service,
            "PUT",
            "/v1/subscriptions",
            {"target": "team-a", "subscriptions": [{"repo": "other-app"}]},
            token=token,
        )
    )
    assert failed[0] == 500
    assert box.subs.read_bytes() == before
    assert any(entry.repo == "my-app" for entry in box.store.list())


def test_rotation_keeps_the_old_secret_until_confirm(tmp_path: Path) -> None:
    box = world(tmp_path, ttl=60)
    _status, body = response_of(register(box))
    delivery = field(body, "delivery_secret")
    token = field(body, "management_token")
    _activate(box, token)
    secret = delivery_file(box)
    assert load_credential(secret.parent, "team-a") == delivery
    rotated = response_of(
        call(box.service, "POST", "/v1/rotate", {"target": "team-a"}, token=token)
    )
    assert rotated[0] == 200 and rotated[1]["test_delivery"] == "not_sent"
    pending_secret = field(rotated[1], "delivery_secret")
    assert load_credential(secret.parent, "team-a") == delivery
    assert load_credential(box.state / "enrollment" / "pending", "team-a") == pending_secret
    box.clock.now += 61
    box.service.expire(box.clock.now)
    assert not (box.state / "enrollment" / "pending" / "team-a").exists()
    assert load_credential(secret.parent, "team-a") == delivery
    assert any(entry.target == "team-a" for entry in box.store.list())
    again = response_of(call(box.service, "POST", "/v1/rotate", {"target": "team-a"}, token=token))
    new_secret = field(again[1], "delivery_secret")
    tested = response_of(call(box.service, "POST", "/v1/test", {"target": "team-a"}, token=token))
    assert tested[1]["test_delivery"] == "delivered"
    confirmed = response_of(
        call(
            box.service,
            "POST",
            "/v1/confirm",
            {"target": "team-a", "nonce": signed_nonce(box.hmac)},
            token=token,
        )
    )
    assert confirmed[1]["status"] == "active"
    assert load_credential(secret.parent, "team-a") == new_secret
    assert response_of(call(box.service, "GET", "/v1/subscriptions", token=token))[0] == 200
    box.service.flush_notices(box.clock.now)
    assert any(item.get("change") == "rotated" for item in box.ops.sent)


def test_fleet_key_rotation_keeps_active_subscriptions(tmp_path: Path) -> None:
    box = world(tmp_path)
    _status, body = response_of(register(box))
    delivery = field(body, "delivery_secret")
    token = field(body, "management_token")
    _activate(box, token)
    secret = (delivery_file(box)).read_bytes()
    creds = box.config.credentials_dir
    assert creds is not None
    write_key(creds, "enrollment", NEW_FLEET)
    assert response_of(register(box, token=FLEET))[0] == 401
    assert response_of(register(box, name="team-b", token=NEW_FLEET))[0] == 201
    listed = response_of(call(box.service, "GET", "/v1/subscriptions", token=token))
    assert listed[0] == 200 and listed[1]["status"] == "active"
    assert (delivery_file(box)).read_bytes() == secret
    assert delivery not in (box.state / "enrollment" / "state.json").read_text(encoding="ascii")
    assert any(entry.target == "team-a" for entry in box.store.list())


def test_register_leaves_credential_files_unchanged(tmp_path: Path) -> None:
    box = world(tmp_path, fleet_in_secrets_dir=True, shadow_credential="door-key")
    fleet_path = box.state / "secrets" / "enrollment"
    door_path = box.state / "secrets" / "door-key"
    fleet_bytes = fleet_path.read_bytes()
    door_bytes = door_path.read_bytes()
    fleet = response_of(register(box, name="enrollment"))
    door = response_of(register(box, name="door-key"))
    assert fleet[0] == 409 and fleet[1].get("reason") == "reserved_credential"
    assert door[0] == 409 and door[1].get("reason") == "reserved_credential"
    assert fleet_path.read_bytes() == fleet_bytes
    assert door_path.read_bytes() == door_bytes
    assert load_credential(fleet_path.parent, "enrollment") == FLEET
    created = response_of(register(box))
    assert created[0] == 201
    assert delivery_file(box).is_file()
    assert not (box.state / "secrets" / "team-a").exists()
    assert fleet_path.read_bytes() == fleet_bytes


def test_stop_ttl_keeps_infra_routes(tmp_path: Path) -> None:
    box = world(tmp_path, stop_ttl=100)
    _status, body = response_of(register(box))
    _activate(box, field(body, "management_token"))
    box.service.note_stop("shadow", box.clock.now)
    box.service.expire(box.clock.now + 100)
    assert any(entry.target == "shadow" and entry.repo == "*" for entry in box.store.list())
    assert 'target = "shadow"' in box.subs.read_text(encoding="utf-8")
    assert any(entry.target == "team-a" for entry in box.store.list())


def test_stopped_target_is_removed_after_the_ttl(tmp_path: Path) -> None:
    box = world(tmp_path, stop_ttl=100)
    _status, body = response_of(register(box))
    token = field(body, "management_token")
    _activate(box, token)
    box.service.flush_notices(box.clock.now)
    box.ops.sent.clear()
    box.service.note_stop("team-a", box.clock.now)
    box.service.expire(box.clock.now + 99)
    assert any(entry.target == "team-a" for entry in box.store.list())
    box.service.expire(box.clock.now + 100)
    assert not any(entry.target == "team-a" for entry in box.store.list())
    assert any(entry.target == "shadow" for entry in box.store.list())
    assert not (delivery_file(box)).exists()
    box.service.flush_notices(box.clock.now + 100)
    assert box.ops.sent[0]["change"] == "removed"
    assert response_of(call(box.service, "GET", "/v1/subscriptions", token=token))[0] == 401


def test_successful_delivery_clears_the_stop_clock(tmp_path: Path) -> None:
    box = world(tmp_path, stop_ttl=100)
    _status, body = response_of(register(box))
    _activate(box, field(body, "management_token"))
    box.service.note_stop("team-a", box.clock.now)
    box.service.note_delivered("team-a", box.clock.now)
    box.service.expire(box.clock.now + 1000)
    assert any(entry.target == "team-a" for entry in box.store.list())


def test_changed_subscription_notifies_the_operator(tmp_path: Path) -> None:
    box = world(tmp_path)
    _status, body = response_of(register(box))
    token = field(body, "management_token")
    _activate(box, token)
    box.service.flush_notices(box.clock.now)
    box.ops.sent.clear()
    updated = response_of(
        call(
            box.service,
            "PUT",
            "/v1/subscriptions",
            {"target": "team-a", "subscriptions": [{"repo": "other-app"}]},
            token=token,
        )
    )
    assert updated[0] == 200
    box.service.flush_notices(box.clock.now)
    assert box.ops.sent[0]["change"] == "updated"
    removed = response_of(
        call(box.service, "DELETE", "/v1/subscriptions", {"target": "team-a"}, token=token)
    )
    assert removed[0] == 200
    box.service.flush_notices(box.clock.now)
    assert box.ops.sent[-1]["change"] == "removed"
    assert not any(entry.target == "team-a" for entry in box.store.list())


def _activate(box: World, token: str) -> None:
    tested = response_of(call(box.service, "POST", "/v1/test", {"target": "team-a"}, token=token))
    assert tested[1]["test_delivery"] == "delivered"
    confirmed = response_of(
        call(
            box.service,
            "POST",
            "/v1/confirm",
            {"target": "team-a", "nonce": signed_nonce(box.hmac)},
            token=token,
        )
    )
    assert confirmed[1]["status"] == "active"


def test_listener_rejects_a_missing_key_and_hides_secrets(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    box = world(tmp_path)
    server = EnrollmentServer(box.service, box.config)
    server.start()
    try:
        status, body = _http(server.url, "/v1/register", {"target": "nope"})
        assert status == 401 and body["error"] == "unauthorized"
        status, body = _http(
            server.url,
            "/v1/register",
            {
                "target": "team-a",
                "url": URL,
                "subscriptions": [{"repo": "my-app"}],
            },
            token=FLEET,
        )
        assert status == 201
        delivery = field(body, "delivery_secret")
        token = field(body, "management_token")
        audit = (box.state / "enrollment" / "audit.log").read_text(encoding="ascii")
        assert_absent(audit + caplog.text, delivery, token, FLEET)
    finally:
        server.close()


def _http(
    url: str,
    path: str,
    body: dict[str, object] | None = None,
    *,
    token: str | None = None,
) -> tuple[int, dict[str, object]]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url + path, data=data, method="POST")
    if token is not None:
        req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read()
            status = int(resp.status)
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        status = exc.code
    parsed: object = json.loads(raw)
    if not isinstance(parsed, dict):
        raise AssertionError("json")
    return status, {str(key): value for key, value in parsed.items()}


def test_subscriptions_list_prints_no_secrets(tmp_path: Path) -> None:
    box = world(tmp_path)
    _status, body = response_of(register(box))
    delivery = field(body, "delivery_secret")
    token = field(body, "management_token")
    _activate(box, token)
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        "\n".join(
            [
                "enrollment_enabled = true",
                "enrollment_allow_plaintext = true",
                'host = "build-vm-1"',
                f'state_dir = "{box.state}"',
                f'subscriptions_path = "{box.subs}"',
                'ops_target = "ops"',
                '[[targets]]',
                'name = "shadow"',
                'url = "https://hooks.example.com/shadow"',
                'credential = "shadow"',
                '[[targets]]',
                'name = "ops"',
                'url = "https://hooks.example.com/ops"',
                'credential = "ops"',
            ]
        ),
        encoding="utf-8",
    )
    proc = subprocess.run(
        [sys.executable, "-m", "orca_notify", "subscriptions", "list", "--config", str(cfg)],
        capture_output=True,
        text=True,
        env={"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(ROOT / "src")},
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "enrollment: ok" in proc.stdout
    assert "target=team-a status=active auth=hmac source=enrolled" in proc.stdout
    assert "target=shadow status=active auth=bearer source=config" in proc.stdout
    assert_absent(proc.stdout + proc.stderr, delivery, token, FLEET)


def test_disabled_daemon_does_not_create_enrollment_state(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    state = tmp_path / "state"
    state.mkdir()
    subs = state / "subscriptions.toml"
    subs.write_text("subscriptions = []\n", encoding="utf-8")
    config = Config(
        webhook_url=None,
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=state,
        schema="factory.orca-event/1",
        credentials_dir=None,
        targets=(Target("team-a", URL, "team-a"),),
        subscriptions_path=subs,
    )
    daemon = Daemon(
        config, poll=lambda: poll(), deliver=None, target_delivers={"team-a": Sink()}
    )
    assert daemon.run(threading.Event(), once=True) == 0
    assert not (state / "enrollment").exists()
    assert "enrollment_listening" not in caplog.text


def test_listener_stays_down_without_tls_or_a_fleet_key(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    state = tmp_path / "state"
    state.mkdir()
    subs = state / "subscriptions.toml"
    subs.write_text("subscriptions = []\n", encoding="utf-8")
    creds = tmp_path / "creds"
    base = Config(
        webhook_url=None,
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=state,
        schema="factory.orca-event/1",
        credentials_dir=creds,
        subscriptions_path=subs,
        enrollment_enabled=True,
        enrollment_port=0,
    )
    missing = Daemon(base, poll=lambda: poll(), deliver=None, target_delivers={})
    assert missing.run(threading.Event(), once=True) == 0
    assert "enrollment_not_started reason=credential_missing" in caplog.text
    assert "enrollment_listening" not in caplog.text
    write_key(creds, "enrollment", FLEET)
    caplog.clear()
    tls = Daemon(base, poll=lambda: poll(), deliver=None, target_delivers={})
    assert tls.run(threading.Event(), once=True) == 0
    assert "enrollment_not_started reason=tls_required" in caplog.text
    caplog.clear()
    started = Daemon(
        replace(base, enrollment_allow_plaintext=True),
        poll=lambda: poll(),
        deliver=None,
        target_delivers={},
    )
    assert started.run(threading.Event(), once=True) == 0
    assert "enrollment_listening" in caplog.text
