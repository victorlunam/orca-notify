"""Config loading, env overrides, URL guard, credential loading (fail closed)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from orca_notify import config as cfg
from orca_notify.config import (
    DEFAULT_LIST_CMD,
    ConfigError,
    CredentialError,
    load_config,
    load_credential,
    validate_webhook_url,
)

GOOD_KEY = "k" * 32


def write(tmp_path: Path, text: str) -> Path:
    p = tmp_path / "config.toml"
    p.write_text(text)
    return p


def test_defaults_without_file(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cfg, "DEFAULT_CONFIG_PATH", Path("/nonexistent/config.toml"))
    c = load_config(None, {})
    assert c.list_cmd == tuple(DEFAULT_LIST_CMD.split())
    assert "orca-local" in c.list_cmd
    assert c.poll_interval_seconds == 5.0
    assert c.ignore == ()
    assert c.webhook_url is None
    assert c.schema == "factory.orca-event/1"
    assert c.targets == ()
    assert c.global_rate_limit == 200
    assert c.ops_target is None
    assert c.secrets_dir is None
    assert c.subscriptions_path == cfg.DEFAULT_SUBSCRIPTIONS_PATH
    assert c.host
    assert c.state_dir == Path("/var/lib/orca-notify")


def test_example_config_loads() -> None:
    example = Path(__file__).parents[1] / "systemd" / "config.toml.example"
    c = load_config(example, {})
    assert c.webhook_url == "https://hooks.example.com/webhook"


def test_toml_and_env_overrides(tmp_path: Path) -> None:
    path = write(tmp_path, "\n".join([
        'webhook_url = "https://hooks.example.com/webhook"',
        'list_cmd = ["orca-ide", "agent", "list", "--json"]',
        'host = "toml-host"',
        "poll_interval_seconds = 7",
        'ignore = ["^scratch-"]',
    ]))
    c = load_config(path, {})
    assert c.list_cmd == ("orca-ide", "agent", "list", "--json")
    assert c.host == "toml-host" and c.poll_interval_seconds == 7.0
    assert c.ignore[0].pattern == "^scratch-"
    env = {
        "ORCA_LIST_CMD": "sudo -n -u agent /usr/local/bin/orca-ide agent list --json",
        "ORCA_HOST": "env-host",
        "ORCA_WEBHOOK_URL": "https://other.example.com/hook",
        "STATE_DIRECTORY": "/var/lib/orca-notify:/var/lib/other",
        "CREDENTIALS_DIRECTORY": "/run/credentials/orca-notify.service",
    }
    c = load_config(path, env)
    assert c.list_cmd[:3] == ("sudo", "-n", "-u")
    assert c.host == "env-host"
    assert c.webhook_url == "https://other.example.com/hook"
    assert c.state_dir == Path("/var/lib/orca-notify")
    assert c.credentials_dir == Path("/run/credentials/orca-notify.service")


@pytest.mark.parametrize("text", [
    'webhook_url = "http://hooks.example.com/x"',
    'token = "abc"',
    "poll_interval_seconds = 0",
    "poll_interval_seconds = true",
    'ignore = ["("]',
    'ignore = "x"',
    'list_cmd = ""',
    "list_cmd = 3",
    'host = ""',
    "not toml",
])
def test_invalid_config_rejected(tmp_path: Path, text: str) -> None:
    with pytest.raises(ConfigError):
        load_config(write(tmp_path, text), {})


def test_targets_and_webhook_together_are_rejected(tmp_path: Path) -> None:
    text = "\n".join([
        'webhook_url = "https://hooks.example.com/webhook"',
        "[[targets]]",
        'name = "team-a"',
        'url = "https://hooks.example.com/team-a"',
        'credential = "team-a"',
    ])
    with pytest.raises(ConfigError, match="not both"):
        load_config(write(tmp_path, text), {})


def test_target_table_validation(tmp_path: Path) -> None:
    good = "\n".join([
        'ops_target = "team-a"',
        "[[targets]]",
        'name = "team-a"',
        'url = "https://hooks.example.com/team-a"',
        'credential = "team-a"',
    ])
    loaded = load_config(write(tmp_path, good), {})
    assert loaded.webhook_url is None
    assert loaded.targets[0].credential == "team-a"
    assert loaded.ops_target == "team-a"
    bad = [
        good.replace('name = "team-a"', 'name = "Team"', 1),
        good.replace('credential = "team-a"', 'credential = "nope/x"', 1),
        good.replace("https://hooks", "http://hooks", 1),
        good + '\ntoken = "abc"\n',
        good.replace('ops_target = "team-a"', 'ops_target = "missing"'),
    ]
    for text in bad:
        with pytest.raises(ConfigError):
            load_config(write(tmp_path, text), {})


def test_enrollment_defaults_off_and_rejects_unsafe_listener(tmp_path: Path) -> None:
    loaded = load_config(write(tmp_path, 'host = "build-vm-1"\n'), {})
    assert loaded.enrollment_enabled is False
    assert loaded.signature_header == "X-Orca-Signature"
    state = tmp_path / "state"
    subs = state / "subscriptions.toml"
    good = "\n".join([
        "enrollment_enabled = true",
        "enrollment_allow_plaintext = true",
        'enrollment_bind = "127.0.0.1"',
        f'state_dir = "{state}"',
        f'subscriptions_path = "{subs}"',
        'signature_header = "X-Orca-Signature"',
    ])
    assert load_config(write(tmp_path, good), {}).enrollment_enabled is True
    wildcard = "0.0.0." + "0"
    bad = [
        good + f'\nenrollment_bind = "{wildcard}"\n',
        good + '\nwebhook_url = "https://hooks.example.com/webhook"\n',
        "\n".join([
            "enrollment_enabled = true",
            'subscriptions_path = "/etc/orca-notify/subscriptions.toml"',
            f'state_dir = "{state}"',
        ]),
        good + '\nenrollment_tls_cert = "/tmp/cert.pem"\n',
        '[[targets]]\nname = "team-a"\nurl = "https://hooks.example.com/team-a"\n'
        'credential = "team-a"\nauth = "nope"\n',
    ]
    for text in bad:
        with pytest.raises(ConfigError):
            load_config(write(tmp_path, text), {})


def test_target_auth_defaults_to_bearer(tmp_path: Path) -> None:
    text = "\n".join([
        "[[targets]]",
        'name = "team-a"',
        'url = "https://hooks.example.com/team-a"',
        'credential = "team-a"',
        'auth = "hmac"',
    ])
    loaded = load_config(write(tmp_path, text), {})
    assert loaded.targets[0].auth == "hmac"
    assert loaded.targets[0].generation == 0
    plain = "\n".join(line for line in text.splitlines() if not line.startswith("auth"))
    assert load_config(write(tmp_path, plain), {}).targets[0].auth == "bearer"


def test_named_credential_file(tmp_path: Path) -> None:
    directory = cred(tmp_path, f"ORCA_NOTIFY_KEY={GOOD_KEY}")
    assert load_credential(directory, "webhook") == GOOD_KEY
    (directory / "team-a").write_text(f"ORCA_NOTIFY_KEY={GOOD_KEY}\n")
    os.chmod(directory / "team-a", 0o600)
    assert load_credential(directory, "team-a") == GOOD_KEY
    with pytest.raises(CredentialError, match="name"):
        load_credential(directory, "../webhook")


def test_missing_explicit_config_file() -> None:
    with pytest.raises(ConfigError):
        load_config(Path("/nonexistent/config.toml"), {})


@pytest.mark.parametrize("url", [
    "https://hooks.example.com/webhook",
    "https://hooks.example.com:8443/a/b?x=1",
])
def test_url_guard_accepts_https(url: str) -> None:
    assert validate_webhook_url(url) == url


@pytest.mark.parametrize("url", [
    "", None, 5, "http://hooks.example.com", "HTTP://x", "file:///etc/passwd", "ftp://x/y",
    "hooks.example.com/webhook", "https://", "https://a.example.com https://b.example.com",
    "https://a.example.com/https://b", "https://user:pw@hooks.example.com/",
    "https://hooks.example.com:99999/", "https://hooks.example.com/\n",
    ["https://x.example.com"],
])
def test_url_guard_rejects(url: object) -> None:
    with pytest.raises(ConfigError):
        validate_webhook_url(url)


def cred(tmp_path: Path, text: str, mode: int = 0o600) -> Path:
    path = tmp_path / "webhook"
    path.write_text(text)
    os.chmod(path, mode)
    return tmp_path


@pytest.mark.parametrize("text", [
    f"ORCA_NOTIFY_KEY={GOOD_KEY}\n",
    f"# comment\n\nORCA_NOTIFY_KEY={GOOD_KEY}",
    f'ORCA_NOTIFY_KEY="{GOOD_KEY}"\n',
])
def test_credential_ok(tmp_path: Path, text: str) -> None:
    assert load_credential(cred(tmp_path, text)) == GOOD_KEY


@pytest.mark.parametrize("text", [
    "", "\n", "ORCA_NOTIFY_KEY=\n", "ORCA_NOTIFY_KEY=short\n", f"OTHER={GOOD_KEY}\n",
    f"ORCA_NOTIFY_KEY={GOOD_KEY}\nORCA_NOTIFY_KEY={GOOD_KEY}\n", f"{GOOD_KEY}\n",
    f"ORCA_NOTIFY_KEY={GOOD_KEY} x\n",
])
def test_credential_invalid(tmp_path: Path, text: str) -> None:
    with pytest.raises(CredentialError) as info:
        load_credential(cred(tmp_path, text))
    assert GOOD_KEY not in str(info.value)


@pytest.mark.parametrize("mode", [0o644, 0o604, 0o620, 0o640, 0o666])
def test_credential_insecure_mode(tmp_path: Path, mode: int) -> None:
    with pytest.raises(CredentialError, match="insecure_mode"):
        load_credential(cred(tmp_path, f"ORCA_NOTIFY_KEY={GOOD_KEY}", mode))


def test_credential_group_read_allowed_only_with_acl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    d = cred(tmp_path, f"ORCA_NOTIFY_KEY={GOOD_KEY}", 0o440)
    monkeypatch.setattr(cfg, "_has_posix_acl", lambda fd: True)
    assert load_credential(d) == GOOD_KEY


def test_credential_missing(tmp_path: Path) -> None:
    with pytest.raises(CredentialError, match="credential_missing"):
        load_credential(tmp_path)
    with pytest.raises(CredentialError, match="credential_missing"):
        load_credential(None)


def test_credential_symlink_refused(tmp_path: Path) -> None:
    real = tmp_path / "real"
    real.write_text(f"ORCA_NOTIFY_KEY={GOOD_KEY}")
    os.chmod(real, 0o600)
    (tmp_path / "webhook").symlink_to(real)
    with pytest.raises(CredentialError):
        load_credential(tmp_path)
