"""Metadata-only webhook payload with a strict key allowlist."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime

from orca_notify.transitions import Event

ALLOWED_KEYS = (
    "schema",
    "event_id",
    "host",
    "hostId",
    "agent",
    "state",
    "event_kind",
    "repo",
    "workspace",
    "paneKey",
    "orcaSessionId",
    "updatedAt",
    "observedAt",
)
BURST_EXTRA_KEYS = ("count", "kinds")
EVENT_KINDS = frozenset({"finished", "needs_input", "ended_unexpectedly", "burst"})
PAYLOAD_STATES = frozenset({"done", "blocked", "waiting", "working"})
MAX_STRING = 80
_DISALLOWED = re.compile(r"[^A-Za-z0-9._:/@ -]")

Payload = dict[str, object]


def sanitize(value: str) -> str:
    """Cut to 80 characters and replace anything outside [A-Za-z0-9._:/@ -] with '_'."""
    return _DISALLOWED.sub("_", value[:MAX_STRING])


def sanitize_optional(value: str | None) -> str | None:
    return None if value is None else sanitize(value)


def observed_at(now: float) -> str:
    """UTC timestamp with a 'Z' suffix; every character fits the payload charset."""
    return datetime.fromtimestamp(now, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_event_id(
    host: str, key: str, session_id: str | None, event_kind: str, state: str, ref: int | str
) -> str:
    material = "|".join([host, key, session_id or "", event_kind, state, str(ref)])
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]


def build_event_payload(event: Event, *, host: str, schema: str, now: float) -> Payload:
    row = event.row
    safe_host = sanitize(host)
    updated: int | str | None = row.updated_at
    if isinstance(updated, str):
        updated = sanitize(updated)
    return {
        "schema": sanitize(schema),
        "event_id": compute_event_id(
            safe_host, row.key, row.session_id, event.event_kind, event.state, event.ref
        ),
        "host": safe_host,
        "hostId": sanitize_optional(row.host_id),
        "agent": sanitize(row.agent) if row.agent else "unknown",
        "state": event.state,
        "event_kind": event.event_kind,
        "repo": sanitize_optional(row.repo),
        "workspace": sanitize_optional(row.workspace),
        "paneKey": sanitize_optional(row.pane_key),
        "orcaSessionId": sanitize_optional(row.session_id),
        "updatedAt": updated,
        "observedAt": observed_at(now),
    }


def build_burst_payload(
    count: int,
    kinds: Iterable[str],
    *,
    host: str,
    schema: str,
    now: float,
    window: int,
    repos: Sequence[str] | None = None,
    burst_key: str = "burst",
) -> Payload:
    """Build a burst summary.

    `repos=None` and `burst_key="burst"` are the single-webhook shape (golden payload).
    Fan-out passes the collapsed repo labels and a per-target `burst_key` so two targets
    do not share a summary id.
    """
    safe_host = sanitize(host)
    payload: Payload = {key: None for key in ALLOWED_KEYS}
    payload.update(
        {
            "schema": sanitize(schema),
            "event_id": compute_event_id(safe_host, burst_key, None, "burst", "", window),
            "host": safe_host,
            "event_kind": "burst",
            "observedAt": observed_at(now),
            "count": count,
            "kinds": sorted({k for k in kinds if k in EVENT_KINDS}),
        }
    )
    if repos is not None:
        listed = sorted({sanitize(item) for item in repos if item})
        payload["repos"] = listed
        if len(listed) == 1 and listed[0] != "-":
            payload["repo"] = listed[0]
    return payload


def build_stop_notice(*, host: str, schema: str, now: float, target: str) -> Payload:
    """One ops notice. Not a subscriber event: the 13 keys, plus `target`.

    `event_kind` is `target_stopped`. Per-agent fields are null. Subscriber deliveries omit
    `target` so every target still gets identical bytes.
    """
    safe_host = sanitize(host)
    safe_target = sanitize(target)
    payload: Payload = {key: None for key in ALLOWED_KEYS}
    payload.update(
        {
            "schema": sanitize(schema),
            "event_id": compute_event_id(
                safe_host, "ops", None, "target_stopped", safe_target, observed_at(now)
            ),
            "host": safe_host,
            "event_kind": "target_stopped",
            "observedAt": observed_at(now),
            "target": safe_target,
        }
    )
    return payload


def build_subscription_notice(
    *, host: str, schema: str, now: float, target: str, change: str
) -> Payload:
    """Operator notice after a subscription change. Not a subscriber event.

    Same shape as the stop notice, plus `change` (`created`, `updated`, `removed`,
    or `rotated`). No secrets.
    """
    safe_host = sanitize(host)
    safe_target = sanitize(target)
    safe_change = sanitize(change)
    payload: Payload = {key: None for key in ALLOWED_KEYS}
    payload.update(
        {
            "schema": sanitize(schema),
            "event_id": compute_event_id(
                safe_host,
                "enrollment",
                None,
                "subscription_changed",
                safe_target,
                f"{safe_change}:{observed_at(now)}",
            ),
            "host": safe_host,
            "event_kind": "subscription_changed",
            "observedAt": observed_at(now),
            "target": safe_target,
            "change": safe_change,
        }
    )
    return payload


def is_allowed_payload(payload: object) -> bool:
    """Shape check used before sending anything restored from disk."""
    if not isinstance(payload, dict):
        return False
    keys = set(payload)
    if payload.get("event_kind") == "burst":
        allowed = set(ALLOWED_KEYS) | set(BURST_EXTRA_KEYS)
        if "repos" in keys:
            repos = payload.get("repos")
            if not isinstance(repos, list) or not all(isinstance(item, str) for item in repos):
                return False
            allowed.add("repos")
        return keys == allowed
    return keys == set(ALLOWED_KEYS)
