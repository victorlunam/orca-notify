"""Installer scripts: syntax, help, root gate, and secret-handling constraints."""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
INSTALL = ROOT / "scripts" / "install.sh"
UNINSTALL = ROOT / "scripts" / "uninstall.sh"
SCRIPTS = (INSTALL, UNINSTALL)
_bash = shutil.which("bash")
if _bash is None:
    raise RuntimeError("bash is required")
BASH: str = _bash

INSTALL_FLAGS = (
    "--tag",
    "--repo",
    "--local-dir",
    "--webhook-url",
    "--env-name",
    "--host",
    "--orca-user",
    "--orca-address",
    "--pair",
    "--key-file",
    "--target-key",
    "--keep-config",
    "--no-start",
)


def _run(script: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [BASH, str(script), *args],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_scripts_are_executable_bash() -> None:
    for path in SCRIPTS:
        text = path.read_text(encoding="utf-8")
        mode = path.stat().st_mode
        assert text.startswith("#!/usr/bin/env bash\n"), path.name
        assert "\nset -euo pipefail\n" in text, path.name
        assert mode & stat.S_IXUSR, path.name
        proc = subprocess.run(
            [BASH, "-n", str(path)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr


def test_help_as_non_root() -> None:
    for path, flags in (
        (INSTALL, INSTALL_FLAGS),
        (UNINSTALL, ("--purge",)),
    ):
        proc = _run(path, "--help")
        assert proc.returncode == 0, proc.stderr
        assert proc.stderr == ""
        for flag in ("--help", "-h", *flags):
            assert flag in proc.stdout, f"{path.name} help missing {flag}"
        short = _run(path, "-h")
        assert short.returncode == 0 and flag in short.stdout


def test_non_root_without_help_fails() -> None:
    if os.geteuid() == 0:
        pytest.skip("this process is root")
    for path in SCRIPTS:
        proc = _run(path)
        assert proc.returncode != 0
        assert "root" in proc.stderr.lower()
        combined = proc.stdout + proc.stderr
        assert "ORCA_NOTIFY_KEY" not in combined


def test_scripts_do_not_touch_orca_serve_or_accept_key_flags() -> None:
    for path in SCRIPTS:
        text = path.read_text(encoding="utf-8")
        assert "orca-serve" not in text
        assert "--webhook-key" not in text
        assert re.search(r"--key(?!-file)\b", text) is None


@pytest.mark.parametrize("tag", [".", ".."])
def test_dot_only_tag_is_rejected(tag: str) -> None:
    proc = _run(INSTALL, "--tag", tag)
    assert proc.returncode != 0
    assert "only dots" in proc.stderr
    assert "root" not in proc.stderr.lower()


def test_target_key_name_is_rejected_before_root() -> None:
    proc = _run(INSTALL, "--target-key", "Team:/tmp/key")
    assert proc.returncode != 0
    assert "lowercase" in proc.stderr
    assert "root" not in proc.stderr.lower()


def test_normal_tag_is_not_treated_as_dots() -> None:
    if os.geteuid() == 0:
        pytest.skip("this process is root")
    proc = _run(INSTALL, "--tag", "v0.2.0")
    assert proc.returncode != 0
    assert "root" in proc.stderr.lower()
    assert "dots" not in proc.stderr


def test_install_hardening_controls() -> None:
    text = INSTALL.read_text(encoding="utf-8")
    assert r'[[ "$TAG" =~ ^\.+$ ]]' in text
    assert 'mv -T "$CURRENT_TMP" "${PREFIX}/current"' in text
    assert "restore_previous_install" in text
    assert '[[ -L "$PREFIX" || -L "$ETC" || -L "$STATE" ]]' in text
    assert 'mktemp -d -p /run orca-notify-pair.XXXXXX' in text
    assert '.bak.$$' in text
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "hidepid=2" in readme
    assert "--pairing-code" in readme
    assert "### Upgrades" in readme
    assert "--keep-config" in readme


def test_webhook_env_is_created_mode_0600_under_umask() -> None:
    text = INSTALL.read_text(encoding="utf-8")
    assert "umask 077" in text
    assert "0600" in text
    assert "webhook.env" in text
    assert "ORCA_NOTIFY_KEY=" in text
    assert "json.dumps" in text
    assert '"--environment"' in text
    assert "CREDENTIALS_DIRECTORY" in text
    assert "systemctl enable --now orca-notify.service" in text
    assert "/etc/orca-notify/credentials" in text
    assert "credentials.conf" in text
    assert "LoadCredential=" in text
    assert "fanout: ok" in text
