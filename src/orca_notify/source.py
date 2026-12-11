"""Poll source: run the list command and parse `result.agents[]` into minimal rows.

Only allowlisted fields are copied out of each row. Free-text fields and paths reported
by Orca are never read into a variable, stored or logged.
"""

from __future__ import annotations

import json
import logging
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

log = logging.getLogger("orca_notify.source")

VALID_STATES = frozenset({"working", "blocked", "waiting", "done"})
LIST_TIMEOUT_SECONDS = 10.0
MAX_KEY_LEN = 512
# Field names that may be copied or reported by name. Anything else is counted, not named.
KNOWN_FIELDS = frozenset(
    {
        "orcaSessionId",
        "kind",
        "agent",
        "state",
        "workspace",
        "repo",
        "hostId",
        "paneKey",
        "updatedAt",
    }
)


@dataclass(frozen=True)
class AgentRow:
    key: str
    state: str
    agent: str | None
    repo: str | None
    workspace: str | None
    pane_key: str | None
    session_id: str | None
    host_id: str | None
    updated_at: int | str | None


@dataclass(frozen=True)
class PollResult:
    ok: bool
    rows: Mapping[str, AgentRow] = field(default_factory=dict)
    truncated: bool = False
    error: str | None = None
    mismatches: int = 0
    field_counts: Mapping[str, int] = field(default_factory=dict)
    unknown_fields: int = 0


def failed(error: str) -> PollResult:
    return PollResult(ok=False, error=error)


def _scalar(value: object) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, str):
        return value if value else None
    if isinstance(value, int | float):
        return str(value)
    return None


def _updated_at(value: object) -> int | str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and value:
        return value
    return None


def _field_names(item: Mapping[str, object]) -> str:
    known = sorted(k for k in item if k in KNOWN_FIELDS)
    other = sum(1 for k in item if k not in KNOWN_FIELDS)
    return f"keys={','.join(known) or '-'} other_keys={other}"


def parse_agent_list(text: str) -> PollResult:
    """Parse the JSON printed by the list command. Fail closed on shape drift."""
    try:
        doc: object = json.loads(text)
    except ValueError:
        log.warning("poll_failed reason=invalid_json")
        return failed("invalid_json")
    result = doc.get("result") if isinstance(doc, dict) else None
    agents = result.get("agents") if isinstance(result, dict) else None
    if not isinstance(result, dict) or not isinstance(agents, list):
        log.warning("schema_mismatch reason=no_result_agents")
        return failed("bad_shape")
    truncated = result.get("truncated") is True or (
        isinstance(doc, dict) and doc.get("truncated") is True
    )

    rows: dict[str, AgentRow] = {}
    mismatches = 0
    counts: dict[str, int] = {}
    unknown = 0
    for item in agents:
        if not isinstance(item, dict):
            mismatches += 1
            log.warning("schema_mismatch reason=row_not_object")
            continue
        for name in item:
            if name in KNOWN_FIELDS:
                counts[name] = counts.get(name, 0) + 1
            else:
                unknown += 1
        state = item.get("state")
        if not isinstance(state, str):
            mismatches += 1
            log.warning("schema_mismatch reason=missing_state %s", _field_names(item))
            continue
        if state not in VALID_STATES:
            mismatches += 1
            log.warning("schema_mismatch reason=unknown_state %s", _field_names(item))
            continue
        pane_key = _scalar(item.get("paneKey"))
        session_id = _scalar(item.get("orcaSessionId"))
        key = pane_key or session_id
        if key is None or len(key) > MAX_KEY_LEN:
            mismatches += 1
            log.warning("schema_mismatch reason=missing_key %s", _field_names(item))
            continue
        if key in rows:
            log.warning("duplicate_key")
            continue
        rows[key] = AgentRow(
            key=key,
            state=state,
            agent=_scalar(item.get("agent")),
            repo=_scalar(item.get("repo")),
            workspace=_scalar(item.get("workspace")),
            pane_key=pane_key,
            session_id=session_id,
            host_id=_scalar(item.get("hostId")),
            updated_at=_updated_at(item.get("updatedAt")),
        )
    return PollResult(
        ok=True,
        rows=rows,
        truncated=truncated,
        mismatches=mismatches,
        field_counts=counts,
        unknown_fields=unknown,
    )


def run_list_command(argv: Sequence[str]) -> PollResult:
    """Run the list command without a shell. stdout is parsed, stderr is discarded."""
    try:
        proc = subprocess.run(
            list(argv),
            shell=False,
            check=False,
            capture_output=True,
            stdin=subprocess.DEVNULL,
            timeout=LIST_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        log.warning("poll_failed reason=timeout")
        return failed("timeout")
    except OSError as exc:
        log.warning("poll_failed reason=exec_error errno=%s", exc.errno)
        return failed("exec_error")
    if proc.returncode != 0:
        log.warning("poll_failed reason=exit_status code=%d", proc.returncode)
        return failed("exit_status")
    return parse_agent_list(proc.stdout.decode("utf-8", errors="replace"))
