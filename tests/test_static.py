"""Static gates: stdlib only, one network call site, no shell, no sensitive fields,
hardened unit, no CI workflows, and public-repo hygiene."""

from __future__ import annotations

import ast
import os
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
SRC = ROOT / "src" / "orca_notify"
SKIP_DIRS = {".git", ".venv", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"}


def src_files() -> list[Path]:
    return sorted(SRC.glob("*.py"))


def repo_files() -> list[Path]:
    out: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS and not d.endswith(".egg-info")]
        out.extend(Path(dirpath) / f for f in filenames)
    return out


def test_stdlib_only_imports() -> None:
    allowed = set(sys.stdlib_module_names) | {"orca_notify"}
    for path in src_files():
        for node in ast.walk(ast.parse(path.read_text())):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                names = [node.module]
            for name in names:
                assert name.split(".")[0] in allowed, f"{path.name}: {name}"


def test_single_network_call_site() -> None:
    importers = []
    open_calls = 0
    for path in src_files():
        text = path.read_text()
        if re.search(r"\burllib\.request\b|\bhttp\.client\b|\bsocket\.create_connection\b", text):
            importers.append(path.name)
        tree = ast.parse(text)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in ("urlopen", "open")
                and path.name == "sender.py"
            ):
                open_calls += 1
            if isinstance(node, ast.Name) and node.id == "urlopen":
                raise AssertionError("urlopen must not be used")
    assert importers == ["sender.py"]
    assert open_calls == 1


def test_no_shell_execution() -> None:
    for path in src_files():
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg == "shell":
                assert isinstance(node.value, ast.Constant) and node.value.value is False
            if isinstance(node, ast.Attribute) and node.attr in ("system", "popen"):
                raise AssertionError(f"{path.name}: os.{node.attr}")


def test_sensitive_field_names_never_appear_in_source() -> None:
    for path in src_files():
        text = path.read_text()
        for name in ("title", "lastAssistantMessage", "worktreeId"):
            assert not re.search(rf"['\"]{name}['\"]", text), f"{path.name}: {name}"


def test_systemd_unit_is_hardened() -> None:
    unit = (ROOT / "systemd" / "orca-notify.service").read_text()
    for line in (
        "User=orca-notify",
        "LoadCredential=webhook:/etc/orca-notify/webhook.env",
        "NoNewPrivileges=yes",
        "ProtectSystem=strict",
        "ProtectHome=yes",
        "PrivateTmp=yes",
        "StateDirectory=orca-notify",
        "StateDirectoryMode=0700",
        "Restart=on-failure",
    ):
        assert re.search(rf"^{re.escape(line)}$", unit, re.M), line
    assert re.search(r"^# Environment=\"ORCA_LIST_CMD=", unit, re.M)
    assert "Environment=PYTHONPATH=/opt/orca-notify/current/src" in unit
    assert (
        "ExecStart=/usr/bin/python3 -m orca_notify run --config /etc/orca-notify/config.toml"
        in unit
    )
    active = [line for line in unit.splitlines() if line.startswith("LoadCredential=")]
    assert active == ["LoadCredential=webhook:/etc/orca-notify/webhook.env"]


def test_no_ci_workflows() -> None:
    assert not (ROOT / ".github").exists()


def test_check_script_is_executable() -> None:
    assert os.access(ROOT / "scripts" / "check.sh", os.X_OK)


# Generic detectors only. Private names (hosts, tailnets, orgs, accounts) never live in this
# repo: list them, one literal per line, in a file outside the checkout and point
# ORCA_NOTIFY_HYGIENE_DENYLIST_FILE at it (default: ~/.config/orca-notify/hygiene-denylist).
# Character classes keep each pattern from matching its own source text.
DETECTORS: dict[str, re.Pattern[str]] = {
    "tailscale_cgnat_ip": re.compile(
        r"\b100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b"
    ),
    "tailnet_domain": re.compile(r"\.ts\.ne[t]\b", re.I),
    "agent_workspace_path": re.compile(r"/workspac[e]/"),
    "home_path": re.compile(r"/hom[e]/[A-Za-z0-9_.-]+"),
    "bearer_token": re.compile(r"Bearer\s+(?!<|\{)[A-Za-z0-9._~+/=-]{20,}"),
    "github_token": re.compile(r"\b(gh[pousr]_[A-Za-z0-9]{20,}|github_pa[t]_[A-Za-z0-9_]{20,})"),
    "api_key_sk": re.compile(r"\bsk-[A-Za-z0-9_-]{20,}"),
    "private_key_block": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KE[Y]-----"),
    "email": re.compile(
        r"[A-Za-z0-9._%+-]+@(?![A-Za-z0-9.-]*example\.(com|org|net)\b)"
        r"[A-Za-z0-9-]+\.[A-Za-z0-9.-]+"
    ),
}
DENYLIST_ENV = "ORCA_NOTIFY_HYGIENE_DENYLIST_FILE"
DEFAULT_DENYLIST = Path.home() / ".config" / "orca-notify" / "hygiene-denylist"


def _text_files() -> list[tuple[Path, str]]:
    out: list[tuple[Path, str]] = []
    for path in repo_files():
        try:
            out.append((path.relative_to(ROOT), path.read_text(encoding="utf-8")))
        except UnicodeDecodeError:
            continue
    return out


def test_hygiene_scan_includes_shell_scripts() -> None:
    scanned = {rel.as_posix() for rel, _text in _text_files()}
    shells = sorted((ROOT / "scripts").glob("*.sh"))
    assert [path.name for path in shells] == ["check.sh", "install.sh", "uninstall.sh"]
    for path in shells:
        assert path.relative_to(ROOT).as_posix() in scanned


def test_public_repo_hygiene_generic_detectors() -> None:
    problems = [
        f"{rel}: {name}"
        for rel, text in _text_files()
        for name, pattern in DETECTORS.items()
        if pattern.search(text)
    ]
    assert problems == []


def test_detectors_catch_what_they_claim() -> None:
    samples = {
        "tailscale_cgnat_ip": "10" + "0.64.0.1 and 10" + "0.127.255.254",
        "tailnet_domain": "host.tailnet.ts" + ".net",
        "agent_workspace_path": "/work" + "space/x",
        "home_path": "/ho" + "me/someone/.ssh",
        "bearer_token": "Authorization: Bearer " + "a" * 24,
        "github_token": "gh" + "p_" + "A" * 24,
        "api_key_sk": "s" + "k-" + "a" * 24,
        "private_key_block": "-----BEGIN RSA PRIVATE " + "KEY-----",
        "email": "someone@" + "company.test",
    }
    assert set(samples) == set(DETECTORS)
    for name, sample in samples.items():
        assert DETECTORS[name].search(sample), name
    for clean in ("10" + "0.63.0.1", "10" + "0.128.0.1", "a@example.com", "x@mail.example.org",
                  "Bearer <key>", "Bearer {key}"):
        assert not any(p.search(clean) for p in DETECTORS.values()), clean


def _denylist_path() -> Path | None:
    configured = os.environ.get(DENYLIST_ENV)
    path = Path(configured) if configured else DEFAULT_DENYLIST
    return path if path.is_file() else None


def test_public_repo_hygiene_external_denylist() -> None:
    path = _denylist_path()
    if path is None:
        pytest.skip(f"no external denylist ({DENYLIST_ENV} unset, no default file)")
    words = [w.strip().lower() for w in path.read_text().splitlines()]
    words = [w for w in words if w and not w.startswith("#")]
    problems = [
        f"{rel}: denylist entry #{index}"
        for rel, text in _text_files()
        for index, word in enumerate(words, 1)
        if word in text.lower() or word in str(rel).lower()
    ]
    assert problems == []


def test_denylist_mechanism_works(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    listing = tmp_path / "deny"
    listing.write_text("# comment\nsecret-literal\n")
    monkeypatch.setenv(DENYLIST_ENV, str(listing))
    assert _denylist_path() == listing
    monkeypatch.setenv(DENYLIST_ENV, str(tmp_path / "missing"))
    assert _denylist_path() is None
