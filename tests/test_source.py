"""Parsing, schema drift, sensitive-field dropping and the list command runner."""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Callable
from typing import Any

import pytest

from orca_notify import source
from orca_notify.source import parse_agent_list, run_list_command
from tests.helpers import SECRET_MESSAGE, SECRET_PATH, SECRET_TITLE, list_json, raw_agent

SECRETS = (SECRET_TITLE, SECRET_MESSAGE, SECRET_PATH)


def test_parses_rows_and_drops_sensitive_fields(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    result = parse_agent_list(list_json(raw_agent("p1", "done", agent="cursor")))
    assert result.ok and not result.truncated
    r = result.rows["p1"]
    assert (r.state, r.agent, r.repo, r.workspace, r.session_id) == (
        "done", "cursor", "my-app", "fix-login", "sess-p1")
    assert r.updated_at == 1765467064000
    for secret in SECRETS:
        assert secret not in repr(result)
        assert secret not in caplog.text


def test_session_id_is_fallback_key() -> None:
    item = raw_agent("p1", "working")
    del item["paneKey"]
    result = parse_agent_list(list_json(item))
    assert list(result.rows) == ["sess-p1"]


def _drop_state(a: dict[str, Any]) -> None:
    a.pop("state")


def _bad_state(a: dict[str, Any]) -> None:
    a["state"] = "failed"


def _int_state(a: dict[str, Any]) -> None:
    a["state"] = 3


def _no_key(a: dict[str, Any]) -> None:
    a.pop("paneKey")
    a.pop("orcaSessionId")


@pytest.mark.parametrize("mutate", [_drop_state, _bad_state, _int_state, _no_key])
def test_schema_drift_skips_row_and_logs_names_only(
    mutate: Callable[[dict[str, Any]], None], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    bad = raw_agent("bad", "working", repo="REPO-VALUE-XYZ")
    mutate(bad)
    result = parse_agent_list(list_json(bad, raw_agent("ok", "working")))
    assert result.ok
    assert list(result.rows) == ["ok"]
    assert result.mismatches == 1
    assert "schema_mismatch" in caplog.text
    assert "REPO-VALUE-XYZ" not in caplog.text and "failed" not in caplog.text
    for secret in SECRETS:
        assert secret not in caplog.text
    for name in ("title", "lastAssistantMessage", "worktreeId"):
        assert name not in caplog.text


def test_non_object_rows_are_mismatches() -> None:
    result = parse_agent_list(json.dumps({"result": {"agents": ["x", 1]}}))
    assert result.ok and result.mismatches == 2 and not result.rows


@pytest.mark.parametrize("text", ["not json", "[]", '{"result": {}}',
                                  '{"result": {"agents": {}}}', '{"agents": []}'])
def test_bad_documents_are_failed_polls(text: str) -> None:
    assert not parse_agent_list(text).ok


def test_truncated_flag() -> None:
    assert parse_agent_list(list_json(raw_agent("a", "done"), truncated=True)).truncated
    assert not parse_agent_list(list_json(raw_agent("a", "done"), truncated=False)).truncated


def test_odd_value_types_are_coerced_or_nulled() -> None:
    item = raw_agent("a", "done", agent=None, repo={"x": 1}, hostId=7, updatedAt="2026-01-01")
    r = parse_agent_list(list_json(item)).rows["a"]
    assert r.agent is None and r.repo is None and r.host_id == "7"
    assert r.updated_at == "2026-01-01"


def test_field_counts_never_name_unknown_fields() -> None:
    result = parse_agent_list(list_json(raw_agent("a", "done")))
    assert result.field_counts["state"] == 1
    assert result.unknown_fields == 3
    assert "title" not in result.field_counts


def _py(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def test_run_list_command_success() -> None:
    doc = list_json(raw_agent("a", "working"))
    result = run_list_command(_py(f"print({doc!r})"))
    assert result.ok and list(result.rows) == ["a"]


def test_run_list_command_nonzero_exit_is_failed(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    code = f"import sys; sys.stderr.write({SECRET_MESSAGE!r}); sys.exit(4)"
    result = run_list_command(_py(code))
    assert not result.ok and result.error == "exit_status"
    assert SECRET_MESSAGE not in caplog.text


def test_run_list_command_invalid_json_is_failed() -> None:
    assert run_list_command(_py("print('nope')")).error == "invalid_json"


def test_run_list_command_missing_binary_is_failed() -> None:
    assert run_list_command(["/nonexistent/orca-ide", "agent"]).error == "exec_error"


def test_run_list_command_timeout_is_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(source, "LIST_TIMEOUT_SECONDS", 0.2)
    assert run_list_command(_py("import time; time.sleep(5)")).error == "timeout"


def test_run_list_command_uses_no_shell() -> None:
    # A shell would expand $HOME; without a shell it is passed through literally.
    code = (
        "import sys, json; print(json.dumps("
        "{'result': {'agents': [{'state': 'done', 'paneKey': sys.argv[1]}]}}))"
    )
    result = run_list_command([*_py(code), "$HOME"])
    assert list(result.rows) == ["$HOME"]
