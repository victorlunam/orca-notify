"""Shared builders for tests. All values are fictional."""

from __future__ import annotations

import json
from typing import Any

from orca_notify.source import AgentRow, PollResult

SECRET_TITLE = "TITLE-SHOULD-NEVER-LEAK"
SECRET_MESSAGE = "MESSAGE-SHOULD-NEVER-LEAK"
SECRET_PATH = "/srv/PATH-SHOULD-NEVER-LEAK/wt"


def raw_agent(key: str, state: str, **extra: Any) -> dict[str, Any]:
    item: dict[str, Any] = {
        "orcaSessionId": f"sess-{key}",
        "kind": "terminal",
        "agent": "claude",
        "state": state,
        "worktreeId": SECRET_PATH,
        "workspace": "fix-login",
        "repo": "my-app",
        "hostId": "host-1",
        "paneKey": key,
        "title": SECRET_TITLE,
        "lastAssistantMessage": SECRET_MESSAGE,
        "updatedAt": 1765467064000,
    }
    item.update(extra)
    return item


def list_json(*agents: dict[str, Any], truncated: bool | None = None) -> str:
    result: dict[str, Any] = {"agents": list(agents)}
    if truncated is not None:
        result["truncated"] = truncated
    return json.dumps({"result": result})


def row(key: str, state: str, updated_at: int | str | None = 1000, **kw: Any) -> AgentRow:
    base: dict[str, Any] = {
        "key": key,
        "state": state,
        "agent": "claude",
        "repo": "my-app",
        "workspace": "fix-login",
        "pane_key": key,
        "session_id": f"sess-{key}",
        "host_id": "host-1",
        "updated_at": updated_at,
    }
    base.update(kw)
    return AgentRow(**base)


def poll(*rows: AgentRow, truncated: bool = False) -> PollResult:
    return PollResult(ok=True, rows={r.key: r for r in rows}, truncated=truncated)


FAILED = PollResult(ok=False, error="exit_status")
