"""Fan-out routing, caps, stop behavior, and the store seam."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from pathlib import Path

import pytest

from orca_notify.config import Config, Target, load_config
from orca_notify.daemon import Daemon
from orca_notify.fanout import Fanout
from orca_notify.outbox import RATE_LIMIT, Deliver, Delivery, GlobalBudget, Outbox
from orca_notify.payload import ALLOWED_KEYS, Payload
from orca_notify.subscriptions import Subscription
from tests.helpers import poll, row
from tests.test_daemon import Clock, Script, Sink, run_all

ROOT = Path(__file__).parents[1]


class MemoryStore:
    """Store double. The engine only calls load and list."""

    def __init__(self, entries: tuple[Subscription, ...]) -> None:
        self._entries = entries
        self._fresh = True
        self.loads = 0

    def load(self) -> bool:
        self.loads += 1
        if self._fresh:
            self._fresh = False
            return True
        return False

    def list(self) -> tuple[Subscription, ...]:
        return self._entries

    def validate(self, document: Mapping[str, object]) -> tuple[Subscription, ...]:
        raise AssertionError("the fan-out engine must not validate documents")

    def replace(self, entries: tuple[Subscription, ...]) -> None:
        self._entries = entries
        self._fresh = True


def _config(
    tmp_path: Path,
    *targets: Target,
    global_rate_limit: int = 200,
    ops_target: str | None = None,
) -> Config:
    return Config(
        webhook_url=None,
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=tmp_path,
        schema="factory.orca-event/1",
        credentials_dir=None,
        targets=targets,
        global_rate_limit=global_rate_limit,
        ops_target=ops_target,
    )


def _target(name: str) -> Target:
    return Target(name, f"https://hooks.example.com/{name}", name)


def _payload(repo: str = "my-app", workspace: str = "fix-login") -> Payload:
    body: Payload = {key: None for key in ALLOWED_KEYS}
    body.update(
        schema="factory.orca-event/1",
        event_id="0123456789abcdef",
        host="build-vm-1",
        event_kind="finished",
        state="done",
        repo=repo,
        workspace=workspace,
        observedAt="2025-12-11T15:31:04Z",
    )
    return body


def test_engine_source_does_not_parse_toml_or_open_credentials() -> None:
    text = (ROOT / "src" / "orca_notify" / "fanout.py").read_text(encoding="utf-8")
    assert "tomllib" not in text
    assert "CREDENTIALS_DIRECTORY" not in text
    assert "LoadCredential" not in text
    assert "subscriptions.toml" not in text


def test_shadow_and_specific_share_event_id_and_bytes(tmp_path: Path) -> None:
    store = MemoryStore((
        Subscription("team-a", "my-app"),
        Subscription("shadow", "*"),
    ))
    team, shadow = Sink(), Sink()
    fan = Fanout(
        _config(tmp_path, _target("team-a"), _target("shadow")),
        {"team-a": team, "shadow": shadow},
        store,
    )
    fan.begin_cycle()
    fan.route(_payload(), 100.0)
    fan.drain(100.0)
    assert team.sent == shadow.sent
    assert set(team.sent[0]) == set(ALLOWED_KEYS)
    assert "target" not in team.sent[0]
    assert team.sent[0]["event_id"] == shadow.sent[0]["event_id"] == "0123456789abcdef"


def test_unrouted_is_one_line_and_a_daily_count(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = MemoryStore((Subscription("team-a", "other-app"),))
    fan = Fanout(_config(tmp_path, _target("team-a")), {"team-a": Sink()}, store)
    fan.begin_cycle()
    caplog.set_level(logging.INFO)
    fan.route(_payload("my-app"), 1_765_467_064.0)
    fan.route(_payload("my-app"), 1_765_467_064.0)
    assert "event_unrouted repo=my-app" in caplog.text
    assert "count=2" in caplog.text
    assert "digest" not in caplog.text
    fan.save({}, 1_765_467_064.0)
    fan2 = Fanout(_config(tmp_path, _target("team-a")), {"team-a": Sink()}, store)
    fan2.restore(1_765_467_064.0)
    caplog.clear()
    fan2.route(_payload("my-app"), 1_765_467_065.0)
    assert "count=3" in caplog.text


def test_global_ceiling_bursts_per_target_with_repos(tmp_path: Path) -> None:
    store = MemoryStore((Subscription("team-a", "*"), Subscription("team-b", "*")))
    a, b = Sink(), Sink()
    fan = Fanout(
        _config(tmp_path, _target("team-a"), _target("team-b"), global_rate_limit=1),
        {"team-a": a, "team-b": b},
        store,
    )
    fan.begin_cycle()
    fan.route(_payload("my-app"), 1_000.0)
    fan.drain(1_000.0)
    assert [item["event_kind"] for item in a.sent] == ["finished"]
    assert [item["event_kind"] for item in b.sent] == ["burst"]
    assert b.sent[0]["repos"] == ["my-app"]
    assert b.sent[0]["repo"] == "my-app"
    assert b.sent[0]["event_id"] != a.sent[0]["event_id"]


def test_tracked_burst_lists_every_collapsed_repo() -> None:
    budget = GlobalBudget(1000)
    box = Outbox(
        host="h", schema="s", jitter=lambda _d: 0.0, track_repos=True, target_name="team-a",
        budget=budget,
    )
    for i in range(RATE_LIMIT + 2):
        payload = _payload("app-b" if i == RATE_LIMIT + 1 else "app-a")
        payload["event_id"] = f"{i:016x}"
        box.enqueue(payload, 0)
    sink = Sink()
    box.drain(sink, 0)
    bursts = [item for item in sink.sent if item["event_kind"] == "burst"]
    assert len(bursts) == 1
    assert bursts[0]["repos"] == ["app-a", "app-b"]
    assert bursts[0]["repo"] is None
    assert bursts[0]["count"] == 2


def test_stop_is_per_target_and_one_ops_notice(tmp_path: Path) -> None:
    subs = tmp_path / "subscriptions.toml"
    subs.write_text(
        '[[subscriptions]]\ntarget = "team-a"\nrepo = "*"\n'
        '[[subscriptions]]\ntarget = "team-b"\nrepo = "*"\n'
    )
    stopped, other, ops = Sink(Delivery.STOP), Sink(), Sink()
    cfg = _config(
        tmp_path, _target("team-a"), _target("team-b"), _target("ops"), ops_target="ops"
    )
    cfg = Config(
        webhook_url=None,
        list_cmd=cfg.list_cmd,
        host=cfg.host,
        poll_interval_seconds=5,
        ignore=(),
        state_dir=tmp_path,
        schema=cfg.schema,
        credentials_dir=None,
        targets=cfg.targets,
        subscriptions_path=subs,
        ops_target="ops",
    )
    working = poll(row("a", "working"), row("b", "working"))
    done_a = poll(row("a", "done", updated_at=2), row("b", "working"))
    done_b = poll(row("a", "done", updated_at=2), row("b", "done", updated_at=3))
    daemon = Daemon(
        cfg,
        poll=Script(working, done_a, done_a, done_b, done_b),
        deliver=None,
        target_delivers={"team-a": stopped, "team-b": other, "ops": ops},
        clock=Clock(),
    )
    assert run_all(daemon, 5) == [None] * 5
    assert len(stopped.sent) == 1
    assert [item["event_kind"] for item in other.sent] == ["finished", "finished"]
    assert [item["event_kind"] for item in ops.sent] == ["target_stopped"]
    assert ops.sent[0]["target"] == "team-a"
    assert daemon.sending_enabled


def test_subscription_reload_does_not_resume_a_stopped_target(tmp_path: Path) -> None:
    subs = tmp_path / "subscriptions.toml"
    subs.write_text('[[subscriptions]]\ntarget = "team-a"\nrepo = "*"\n')
    first = Sink(Delivery.STOP)
    cfg = Config(
        webhook_url=None,
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=tmp_path,
        schema="factory.orca-event/1",
        credentials_dir=None,
        targets=(_target("team-a"),),
        subscriptions_path=subs,
    )
    rows = [poll(row("a", "working"))]
    rows += [poll(row("a", "done", updated_at=2))] * 3
    daemon = Daemon(
        cfg, poll=Script(*rows), deliver=None, target_delivers={"team-a": first}, clock=Clock()
    )
    run_all(daemon, 3)
    assert len(first.sent) == 1
    st = subs.stat()
    subs.write_text(subs.read_text() + "# reload\n")
    os.utime(subs, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert subs.stat().st_mtime_ns == st.st_mtime_ns
    assert daemon._fanout is not None
    daemon.tick()
    assert len(first.sent) == 1


def test_fanout_state_is_per_target(tmp_path: Path) -> None:
    subs = tmp_path / "subscriptions.toml"
    subs.write_text('[[subscriptions]]\ntarget = "team-a"\nrepo = "*"\n')
    sink = Sink()
    cfg = Config(
        webhook_url=None,
        list_cmd=("orca-ide",),
        host="build-vm-1",
        poll_interval_seconds=5,
        ignore=(),
        state_dir=tmp_path,
        schema="factory.orca-event/1",
        credentials_dir=None,
        targets=(_target("team-a"),),
        subscriptions_path=subs,
    )
    rows = [poll(row("a", "working"))] + [poll(row("a", "done", updated_at=2))] * 2
    daemon = Daemon(
        cfg, poll=Script(*rows), deliver=None, target_delivers={"team-a": sink}, clock=Clock()
    )
    run_all(daemon, 3)
    target_state = json.loads((tmp_path / "targets" / "team-a" / "state.json").read_text())
    shared = json.loads((tmp_path / "state.json").read_text())
    assert "outbox" not in shared
    assert "global_send_times" in shared
    assert target_state["sent"]


def test_store_protocol_is_what_fanout_accepts(tmp_path: Path) -> None:
    store = MemoryStore((Subscription("team-a", "my-app"),))
    fan = Fanout(_config(tmp_path, _target("team-a")), {"team-a": Sink()}, store)
    fan.begin_cycle()
    fan.route(_payload("other"), 1.0)
    assert store.loads == 1


def test_only_changed_url_or_credential_resumes(tmp_path: Path) -> None:
    store = MemoryStore((Subscription("team-a", "*"), Subscription("team-b", "*")))
    stopped_a, stopped_b = Sink(Delivery.STOP), Sink(Delivery.STOP)
    fan = Fanout(
        _config(tmp_path, _target("team-a"), _target("team-b")),
        {"team-a": stopped_a, "team-b": stopped_b},
        store,
    )
    fan.begin_cycle()
    fan.route(_payload(), 0)
    fan.drain(0)
    assert len(stopped_a.sent) == 1 and len(stopped_b.sent) == 1
    idle_a, idle_b = Sink(), Sink()
    assert fan.update_targets(
        (_target("team-a"), _target("team-b")), {"team-a": idle_a, "team-b": idle_b}
    ) == ()
    fan.drain(1)
    assert idle_a.sent == [] and idle_b.sent == []
    live_a = Sink()
    changed = Target("team-a", "https://hooks.example.com/team-a-2", "team-a")
    assert fan.update_targets(
        (changed, _target("team-b")), {"team-a": live_a, "team-b": idle_b}
    ) == ("team-a",)
    fan.drain(2)
    assert [item["event_kind"] for item in live_a.sent] == ["finished"]
    assert idle_b.sent == []
    live_b = Sink()
    changed_b = Target("team-b", "https://hooks.example.com/team-b", "team-b-2")
    assert fan.update_targets(
        (changed, changed_b), {"team-a": live_a, "team-b": live_b}
    ) == ("team-b",)
    fan.drain(3)
    assert [item["event_id"] for item in live_b.sent] == ["0123456789abcdef"]
    added = Sink()
    new = Target("team-c", "https://hooks.example.com/team-c", "team-c")
    assert fan.update_targets(
        (changed, changed_b, new),
        {"team-a": live_a, "team-b": live_b, "team-c": added},
    ) == ("team-c",)
    store.replace((
        Subscription("team-a", "*"),
        Subscription("team-b", "*"),
        Subscription("team-c", "*"),
    ))
    fan.begin_cycle()
    second = _payload()
    second["event_id"] = "0000000000000002"
    fan.route(second, 4)
    fan.drain(4)
    assert [item["event_id"] for item in added.sent] == ["0000000000000002"]


def test_ops_notice_retries_until_the_post_succeeds(tmp_path: Path) -> None:
    store = MemoryStore((Subscription("team-a", "*"),))
    ops = Sink()
    ops.result = Delivery.RETRY
    fan = Fanout(
        _config(tmp_path, _target("team-a"), _target("ops"), ops_target="ops"),
        {"team-a": Sink(Delivery.STOP), "ops": ops},
        store,
    )
    fan.begin_cycle()
    fan.route(_payload(), 0)
    fan.drain(0)
    assert len(ops.sent) == 1
    assert ops.sent[0]["event_kind"] == "target_stopped"
    assert ops.sent[0]["target"] == "team-a"
    fan.drain(1)
    assert len(ops.sent) == 1
    ops.result = Delivery.DELIVERED
    fan.drain(2)
    assert len(ops.sent) == 2
    fan.drain(100)
    assert len(ops.sent) == 2


def test_missing_credential_sends_one_ops_notice(tmp_path: Path) -> None:
    store = MemoryStore((Subscription("team-a", "*"),))
    ops = Sink()
    fan = Fanout(
        _config(tmp_path, _target("team-a"), _target("ops"), ops_target="ops"),
        {"team-a": None, "ops": ops},
        store,
    )
    fan.begin_cycle()
    fan.drain(0)
    assert [item["target"] for item in ops.sent] == ["team-a"]
    fan.drain(10)
    assert len(ops.sent) == 1


def test_timeout_backoff_does_not_stall_the_other_target(tmp_path: Path) -> None:
    store = MemoryStore((Subscription("team-a", "*"), Subscription("team-b", "*")))
    calls: list[int] = []

    def hang(_payload_in: Payload) -> Delivery:
        calls.append(1)
        return Delivery.TIMEOUT

    other = Sink()
    fan = Fanout(
        _config(tmp_path, _target("team-a"), _target("team-b")),
        {"team-a": hang, "team-b": other},
        store,
    )
    fan._outboxes["team-a"].jitter = lambda _delay: 0.0
    fan._outboxes["team-b"].jitter = lambda _delay: 0.0
    fan.begin_cycle()
    for index in range(4):
        payload = _payload()
        payload["event_id"] = f"{index:016x}"
        fan.route(payload, 0)
    fan.drain(0)
    assert len(calls) == 1 and len(other.sent) == 4
    second = _payload()
    second["event_id"] = "00000000000000aa"
    fan.route(second, 1)
    fan.drain(1)
    assert len(calls) == 1
    assert other.sent[-1]["event_id"] == "00000000000000aa"
    fan.drain(2)
    assert len(calls) == 2
    fan.drain(11)
    assert len(calls) == 2
    fan.drain(12)
    assert len(calls) == 3
    fan.drain(71)
    assert len(calls) == 3
    fan.drain(72)
    assert len(calls) == 4


def test_config_reload_resumes_only_the_changed_target(tmp_path: Path) -> None:
    subs = tmp_path / "subscriptions.toml"
    subs.write_text(
        '[[subscriptions]]\ntarget = "team-a"\nrepo = "*"\n'
        '[[subscriptions]]\ntarget = "team-b"\nrepo = "*"\n'
    )
    config_path = tmp_path / "config.toml"
    body = "\n".join([
        f'state_dir = "{tmp_path}"',
        f'subscriptions_path = "{subs}"',
        "[[targets]]",
        'name = "team-a"',
        'url = "https://hooks.example.com/team-a"',
        'credential = "team-a"',
        "[[targets]]",
        'name = "team-b"',
        'url = "https://hooks.example.com/team-b"',
        'credential = "team-b"',
        "",
    ])
    config_path.write_text(body)
    holders: dict[str, Sink] = {"team-a": Sink(Delivery.STOP), "team-b": Sink()}

    def factory(fresh: Config) -> dict[str, Deliver | None]:
        return {target.name: holders[target.name] for target in fresh.targets}

    cfg = load_config(config_path, {})
    rows = [poll(row("a", "working"))] + [poll(row("a", "done", updated_at=2))] * 4
    daemon = Daemon(
        cfg,
        poll=Script(*rows),
        deliver=None,
        target_delivers=factory(cfg),
        config_path=config_path,
        env={},
        deliver_factory=factory,
        clock=Clock(),
    )
    run_all(daemon, 3)
    assert len(holders["team-a"].sent) == 1
    assert len(holders["team-b"].sent) == 1
    subs.write_text(subs.read_text() + "# reload\n")
    daemon.tick()
    assert len(holders["team-a"].sent) == 1
    live = Sink()
    holders["team-a"] = live
    config_path.write_text(body.replace("team-a\"\ncredential", "team-a-2\"\ncredential", 1))
    daemon.tick()
    assert [item["event_kind"] for item in live.sent] == ["finished"]
    assert len(holders["team-b"].sent) == 1
