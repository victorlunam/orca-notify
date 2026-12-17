"""CLI: selftest prints key names and counts only; dry-run prints allowlisted payloads."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from tests.helpers import SECRET_MESSAGE, SECRET_PATH, SECRET_TITLE, list_json, raw_agent

ROOT = Path(__file__).parents[1]


def run_cli(args: list[str], list_doc: str, tmp_path: Path) -> subprocess.CompletedProcess[str]:
    fixture = tmp_path / "agents.json"
    fixture.write_text(list_doc)
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(ROOT / "src"),
        "ORCA_LIST_CMD": f"{sys.executable} -c \"import sys; print(open(sys.argv[1]).read())\" "
        f"{fixture}",
        "ORCA_HOST": "build-vm-1",
        "ORCA_NOTIFY_STATE_DIR": str(tmp_path / "state"),
    }
    cfg = tmp_path / "config.toml"
    cfg.write_text('webhook_url = "https://hooks.example.com/webhook"\n')
    return subprocess.run(
        [sys.executable, "-m", "orca_notify", *args, "--config", str(cfg)],
        capture_output=True, text=True, env=env, timeout=30, check=False,
    )


def test_selftest_prints_counts_only(tmp_path: Path) -> None:
    doc = list_json(
        raw_agent("a", "done", repo="REPO-VALUE-XYZ"), raw_agent("b", "working"),
        raw_agent("c", "waiting"),
    )
    proc = run_cli(["selftest"], doc, tmp_path)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    out = proc.stdout
    assert "enrollment: disabled" in out
    assert "agents: 3" in out and "done=1 waiting=1 working=1" in out
    assert "schema_mismatch: 0" in out and "result: ok" in out
    assert "credential: not_checked" in out
    for value in ("REPO-VALUE-XYZ", "sess-a", "fix-login", "claude", SECRET_TITLE,
                  SECRET_MESSAGE, SECRET_PATH, "hooks.example.com", "title"):
        assert value not in out + proc.stderr


def test_selftest_fails_on_schema_drift(tmp_path: Path) -> None:
    proc = run_cli(["selftest"], list_json(raw_agent("a", "failed")), tmp_path)
    assert proc.returncode == 1
    assert "schema_mismatch: 1" in proc.stdout


def test_selftest_fails_when_source_fails(tmp_path: Path) -> None:
    proc = run_cli(["selftest"], "not json", tmp_path)
    assert proc.returncode == 1 and "list_cmd: failed (invalid_json)" in proc.stdout


def test_dry_run_once_baselines_silently(tmp_path: Path) -> None:
    proc = run_cli(["run", "--once", "--dry-run"], list_json(raw_agent("a", "done")), tmp_path)
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == ""
    state = json.loads((tmp_path / "state" / "state.json").read_text())
    assert state["confirmed"] == {"a": "done"}


def test_bad_config_exit_code(tmp_path: Path) -> None:
    cfg = tmp_path / "bad.toml"
    cfg.write_text('webhook_url = "http://insecure.example.com"\n')
    proc = subprocess.run(
        [sys.executable, "-m", "orca_notify", "--config", str(cfg)],
        capture_output=True, text=True, timeout=30, check=False,
        env={"PYTHONPATH": str(ROOT / "src"), "PATH": os.environ.get("PATH", "")},
    )
    assert proc.returncode == 2 and "config_error" in proc.stderr
