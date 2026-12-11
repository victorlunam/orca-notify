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
