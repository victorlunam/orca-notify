"""Subscription schema and the store the fan-out engine reads.

Entries are only `target`, `repo`, and `workspace`. `FileSubscriptionStore` reads a TOML
file, reloads it when the bytes change, and keeps the last valid snapshot when a new
file is rejected. A later writer can persist that same document (for example under the
state dir) and the engine does not change: it only calls `load`, `list`, and, for a
check that must not install anything, `validate`.
"""

from __future__ import annotations

import fnmatch
import hashlib
import logging
import re
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from orca_notify.config import TARGET_NAME_RE

log = logging.getLogger("orca_notify.subscriptions")

SCHEMA_FIELDS = ("target", "repo", "workspace")
_ENTRY_FIELDS = frozenset(SCHEMA_FIELDS)
_MAX_ENTRIES = 1000
_MAX_PATTERN = 200
_REPO_RE = re.compile(r"[A-Za-z0-9._:/@ -]+")
_PATTERN_RE = re.compile(r"[A-Za-z0-9._:/@*?\[\] -]+")
_GLOB_META = re.compile(r"[?*\[]")


class SubscriptionError(ValueError):
    """The subscriptions document is invalid. The message is a reason code, not file text."""


@dataclass(frozen=True)
class Subscription:
    """One route. `repo` is an exact name or `*`. `workspace` is an optional glob.

    `repo is None` is a folder workspace: `workspace` is a path or path glob (it contains
    `/`) and the route matches events whose repo is null.
    """

    target: str
    repo: str | None = None
    workspace: str | None = None


class SubscriptionStore(Protocol):
    """What the fan-out engine needs. TOML and the state dir stay behind this.

    A future writer must persist this same schema (`target`, `repo`, `workspace`;
    `encode_document` produces it) with an atomic replace: write a temporary file in the
    destination directory, then rename it over the live file. A partial write is read as a
    truncated file, rejected, and the previous snapshot is kept.
    """

    def load(self) -> bool:
        """Install a new snapshot when the backing store changed and is valid.

        Return True when a new valid snapshot was installed. On invalid input, keep the
        previous snapshot and return False.
        """

    def list(self) -> tuple[Subscription, ...]:
        """Subscriptions from the last successful load."""

    def validate(self, document: Mapping[str, object]) -> tuple[Subscription, ...]:
        """Validate a document. Do not install it."""

    def set_targets(self, targets: frozenset[str]) -> bool:
        """Rebind the known target set and re-validate the current snapshot.

        Return True when a new valid snapshot was installed. On rejection, keep the
        previous snapshot.
        """


def render_document(entries: Sequence[Subscription]) -> str:
    """Canonical TOML for `encode_document`. An empty route list is `subscriptions = []`."""
    if not entries:
        return "subscriptions = []\n"
    lines: list[str] = []
    for entry in entries:
        lines.append("[[subscriptions]]")
        lines.append(f"target = {_toml_string(entry.target)}")
        if entry.repo is not None:
            lines.append(f"repo = {_toml_string(entry.repo)}")
        if entry.workspace is not None:
            lines.append(f"workspace = {_toml_string(entry.workspace)}")
        lines.append("")
    return "\n".join(lines)


def _toml_string(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def encode_document(entries: Sequence[Subscription]) -> dict[str, object]:
    """Encode entries as the stable document a writer can persist and `validate` again."""
    rows: list[dict[str, str]] = []
    for entry in entries:
        row: dict[str, str] = {"target": entry.target}
        if entry.repo is not None:
            row["repo"] = entry.repo
        if entry.workspace is not None:
            row["workspace"] = entry.workspace
        rows.append(row)
    return {"subscriptions": rows}


def _is_glob(pattern: str) -> bool:
    return _GLOB_META.search(pattern) is not None


def _compile_glob(pattern: str) -> re.Pattern[str]:
    if (
        not pattern
        or len(pattern) > _MAX_PATTERN
        or not _PATTERN_RE.fullmatch(pattern)
        or pattern.count("[") != pattern.count("]")
        or "[]" in pattern
    ):
        raise SubscriptionError("bad_glob")
    try:
        return re.compile(fnmatch.translate(pattern))
    except re.error as exc:
        raise SubscriptionError("bad_glob") from exc


def _parse_entry(raw: Mapping[str, object], targets: frozenset[str]) -> Subscription:
    if set(raw) - _ENTRY_FIELDS:
        raise SubscriptionError("unknown_key")
    target = raw.get("target")
    if not isinstance(target, str) or not TARGET_NAME_RE.fullmatch(target):
        raise SubscriptionError("bad_target")
    if target not in targets:
        raise SubscriptionError(f"unknown_target name={target}")
    repo: str | None = None
    workspace: str | None = None
    if "repo" in raw:
        value = raw.get("repo")
        if not isinstance(value, str) or not value:
            raise SubscriptionError("bad_repo")
        if value != "*" and (not _REPO_RE.fullmatch(value) or _is_glob(value)):
            raise SubscriptionError("bad_repo")
        repo = value
    if "workspace" in raw:
        value = raw.get("workspace")
        if not isinstance(value, str):
            raise SubscriptionError("bad_glob")
        _compile_glob(value)
        workspace = value
    if repo is None and (workspace is None or "/" not in workspace):
        if workspace is not None and _is_glob(workspace):
            raise SubscriptionError("workspace_glob_without_repo")
        raise SubscriptionError("workspace_without_repo")
    return Subscription(target=target, repo=repo, workspace=workspace)


def validate_document(
    document: Mapping[str, object], targets: frozenset[str]
) -> tuple[Subscription, ...]:
    """Reject the whole document on any bad entry. Does not log and does not install."""
    if not isinstance(document, Mapping):
        raise SubscriptionError("bad_shape")
    if set(document) - {"subscriptions"}:
        raise SubscriptionError("unknown_key")
    if "subscriptions" not in document:
        raise SubscriptionError("missing_subscriptions")
    rows = document["subscriptions"]
    if not isinstance(rows, list):
        raise SubscriptionError("bad_shape")
    if len(rows) > _MAX_ENTRIES:
        raise SubscriptionError("too_many")
    entries: list[Subscription] = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise SubscriptionError("bad_shape")
        entries.append(_parse_entry(row, targets))
    return tuple(entries)


def _parse_bytes(data: bytes, targets: frozenset[str]) -> tuple[Subscription, ...]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SubscriptionError("invalid_toml") from exc
    try:
        parsed: object = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise SubscriptionError("invalid_toml") from exc
    if not isinstance(parsed, dict):
        raise SubscriptionError("bad_shape")
    return validate_document(parsed, targets)


def validate_file(path: Path, targets: frozenset[str]) -> tuple[Subscription, ...]:
    """Read one TOML file and validate it. The reason code never includes file text."""
    try:
        data = path.read_bytes()
    except FileNotFoundError as exc:
        raise SubscriptionError("missing") from exc
    except OSError as exc:
        raise SubscriptionError("unreadable") from exc
    return _parse_bytes(data, targets)


def matching_targets(
    entries: Sequence[Subscription], repo: str | None, workspace: str | None
) -> tuple[str, ...]:
    """Targets whose subscription matches this event, in file order, once each.

    Repo equality and workspace globs are case-insensitive (`str.casefold`).
    """
    compiled: dict[str, re.Pattern[str]] = {}
    matched: list[str] = []
    for entry in entries:
        if entry.target in matched:
            continue
        if _matches(entry, repo, workspace, compiled):
            matched.append(entry.target)
    return tuple(matched)


def _glob(pattern: str, compiled: dict[str, re.Pattern[str]]) -> re.Pattern[str]:
    cached = compiled.get(pattern)
    if cached is None:
        cached = _compile_glob(pattern)
        compiled[pattern] = cached
    return cached


def _fold(value: str) -> str:
    return value.casefold()


def _matches(
    entry: Subscription,
    repo: str | None,
    workspace: str | None,
    compiled: dict[str, re.Pattern[str]],
) -> bool:
    repo_folded = None if repo is None else _fold(repo)
    workspace_folded = None if workspace is None else _fold(workspace)
    if entry.repo is None:
        if repo_folded is not None or entry.workspace is None or workspace_folded is None:
            return False
        return _glob(_fold(entry.workspace), compiled).match(workspace_folded) is not None
    if entry.repo == "*":
        if repo_folded is None:
            return False
    elif _fold(entry.repo) != repo_folded:
        return False
    if entry.workspace is None:
        return True
    if workspace_folded is None:
        return False
    return _glob(_fold(entry.workspace), compiled).match(workspace_folded) is not None


class FileSubscriptionStore:
    """TOML file backed store. Invalid reloads keep the last accepted snapshot.

    Change detection hashes the file bytes. mtime alone misses a rewrite that lands in
    the same timestamp tick, which is normal on filesystems with coarse granularity.
    """

    def __init__(
        self, path: Path, targets: frozenset[str], *, quiet: frozenset[str] = frozenset()
    ) -> None:
        self.path = path
        self._targets = targets
        self.quiet = quiet
        self._entries: tuple[Subscription, ...] = ()
        self._digest: str | None = None
        self._missing_logged = False
        self._unreadable_logged = False
        self._announced_removed: set[str] = set()

    def load(self) -> bool:
        try:
            data = self.path.read_bytes()
        except FileNotFoundError:
            if not self._missing_logged:
                log.error("subscriptions_missing action=keep_last_good")
                self._missing_logged = True
            return False
        except OSError as exc:
            if not self._unreadable_logged:
                log.error("subscriptions_unreadable errno=%s action=keep_last_good", exc.errno)
                self._unreadable_logged = True
            return False
        digest = hashlib.sha256(data).hexdigest()
        if digest == self._digest:
            self._missing_logged = False
            self._unreadable_logged = False
            return False
        try:
            entries = _parse_bytes(data, self._targets | self._announced_removed)
        except SubscriptionError as exc:
            log.error("subscriptions_rejected reason=%s action=keep_last_good", exc)
            self._digest = digest
            self._missing_logged = False
            self._unreadable_logged = False
            return False
        self._install(entries, digest)
        return True

    def list(self) -> tuple[Subscription, ...]:
        return self._entries

    def validate(self, document: Mapping[str, object]) -> tuple[Subscription, ...]:
        return validate_document(document, self._targets)

    def set_targets(self, targets: frozenset[str]) -> bool:
        """Switch the known targets. Routes to removed targets are dropped, not rejected."""
        if targets == self._targets:
            return False
        removed = self._targets - targets
        self._targets = targets
        self._digest = None
        try:
            data = self.path.read_bytes()
        except FileNotFoundError:
            self._forget_removed(removed)
            if not self._missing_logged:
                log.error("subscriptions_missing action=keep_last_good")
                self._missing_logged = True
            return False
        except OSError as exc:
            self._forget_removed(removed)
            if not self._unreadable_logged:
                log.error("subscriptions_unreadable errno=%s action=keep_last_good", exc.errno)
                self._unreadable_logged = True
            return False
        digest = hashlib.sha256(data).hexdigest()
        try:
            entries = _parse_bytes(data, self._targets | removed)
        except SubscriptionError as exc:
            log.error("subscriptions_rejected reason=%s action=keep_last_good", exc)
            self._digest = digest
            self._forget_removed(removed)
            return False
        self._forget_removed(removed)
        self._install(entries, digest)
        return True

    def _forget_removed(self, removed: frozenset[str]) -> None:
        if not removed:
            return
        gone = {entry.target for entry in self._entries if entry.target in removed}
        self._entries = tuple(entry for entry in self._entries if entry.target not in removed)
        self._announce_removed(gone)

    def _install(self, entries: tuple[Subscription, ...], digest: str) -> None:
        gone = {entry.target for entry in entries if entry.target not in self._targets}
        self._announce_removed(gone)
        self._entries = tuple(entry for entry in entries if entry.target in self._targets)
        self._digest = digest
        self._missing_logged = False
        self._unreadable_logged = False
        covered = {entry.target for entry in self._entries}
        for name in sorted(self._targets - covered - self.quiet):
            log.warning("target_without_subscriptions name=%s", name)

    def _announce_removed(self, names: set[str]) -> None:
        for name in sorted(names - self._announced_removed):
            log.warning("subscription_target_removed name=%s", name)
            self._announced_removed.add(name)
