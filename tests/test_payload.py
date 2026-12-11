"""Golden payload, strict allowlist, sanitization, event ids."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from orca_notify.payload import (
    ALLOWED_KEYS,
    BURST_EXTRA_KEYS,
    build_burst_payload,
    build_event_payload,
    compute_event_id,
    is_allowed_payload,
    observed_at,
    sanitize,
)
from orca_notify.transitions import Event
from tests.helpers import row

GOLDEN = Path(__file__).parent / "golden"
NOW = 1765467064.0  # fixed clock
CHARSET = re.compile(r"[A-Za-z0-9._:/@ -]*")


def _event(**kw: object) -> Event:
    r = row("pane-7", "done", updated_at=1765467064000, **kw)
    return Event("finished", "done", r, r.updated_at or 0)


def _check_strings(payload: dict[str, object]) -> None:
    for key, value in payload.items():
        if isinstance(value, str):
            assert len(value) <= 80, key
            assert CHARSET.fullmatch(value), key


def test_golden_event_payload() -> None:
    payload = build_event_payload(
        _event(), host="build-vm-1", schema="factory.orca-event/1", now=NOW
    )
    golden = json.loads((GOLDEN / "finished.json").read_text())
    assert payload == golden
    assert list(payload) == list(ALLOWED_KEYS)
    _check_strings(payload)


def test_golden_burst_payload() -> None:
    payload = build_burst_payload(
        12,
        ["needs_input", "finished", "finished"],
        host="build-vm-1",
        schema="factory.orca-event/1",
        now=NOW,
        window=5883556,
    )
    golden = json.loads((GOLDEN / "burst.json").read_text())
    assert payload == golden
    assert set(payload) == set(ALLOWED_KEYS) | set(BURST_EXTRA_KEYS)
    for key in ("agent", "state", "repo", "workspace", "paneKey", "orcaSessionId", "hostId"):
        assert payload[key] is None
    _check_strings(payload)


def test_exactly_thirteen_keys_and_no_forbidden_fields() -> None:
    payload = build_event_payload(_event(), host="h", schema="factory.orca-event/1", now=NOW)
    assert len(payload) == 13
    for banned in ("title", "lastAssistantMessage", "worktreeId", "kind"):
        assert banned not in payload
    assert is_allowed_payload(payload)
    assert not is_allowed_payload({**payload, "extra": 1})


def test_hostile_strings_are_sanitized() -> None:
    hostile = "feat/$(rm -rf ~);`x`\n<script>" + "x" * 200
    payload = build_event_payload(
        _event(repo=hostile, workspace="a+b\u00e9c", agent="cursor"),
        host="vm+1",
        schema="factory.orca-event/1",
        now=NOW,
    )
    _check_strings(payload)
    assert payload["repo"] == sanitize(hostile)
    assert len(str(payload["repo"])) == 80
    assert payload["workspace"] == "a_b_c"
    assert payload["host"] == "vm_1"


@pytest.mark.parametrize(("raw", "expected"), [("cursor", "cursor"), (None, "unknown"),
                                               ("codex", "codex"), ("antigravity", "antigravity")])
def test_agent_passthrough(raw: str | None, expected: str) -> None:
    payload = build_event_payload(
        _event(agent=raw), host="h", schema="factory.orca-event/1", now=NOW
    )
    assert payload["agent"] == expected


def test_missing_values_are_null() -> None:
    payload = build_event_payload(
        _event(repo=None, workspace=None, host_id=None, pane_key=None),
        host="h",
        schema="factory.orca-event/1",
        now=NOW,
    )
    assert payload["repo"] is None and payload["workspace"] is None
    assert payload["hostId"] is None and payload["paneKey"] is None


def test_observed_at_format_fits_charset() -> None:
    value = observed_at(NOW)
    assert value == "2025-12-11T15:31:04Z"
    assert CHARSET.fullmatch(value)
    assert "+" not in value


def test_event_id_is_16_hex_and_deterministic() -> None:
    a = compute_event_id("h", "k", "s", "finished", "done", 1)
    assert re.fullmatch(r"[0-9a-f]{16}", a)
    assert a == compute_event_id("h", "k", "s", "finished", "done", 1)
    assert a != compute_event_id("h", "k", "s", "finished", "done", 2)
    assert a != compute_event_id("h", "k", "s", "needs_input", "blocked", 1)
    assert compute_event_id("h", "k", None, "x", "y", 1) == compute_event_id(
        "h", "k", "", "x", "y", 1
    )
