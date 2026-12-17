"""Subscription schema, validation, and the file-backed store."""

from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest

from orca_notify.subscriptions import (
    SCHEMA_FIELDS,
    FileSubscriptionStore,
    Subscription,
    SubscriptionError,
    encode_document,
    matching_targets,
    validate_document,
    validate_file,
)

TARGETS = frozenset({"team-a", "team-b", "ops", "shadow"})
ROOT = Path(__file__).parents[1]


def test_example_file_round_trips() -> None:
    path = ROOT / "systemd" / "subscriptions.toml.example"
    entries = validate_file(path, TARGETS)
    document = encode_document(entries)
    again = validate_document(document, TARGETS)
    assert again == entries
    rows = document["subscriptions"]
    assert isinstance(rows, list)
    for row in rows:
        assert isinstance(row, dict)
        assert set(row) <= set(SCHEMA_FIELDS)
        assert "target" in row


def test_match_is_case_insensitive() -> None:
    entries = (
        Subscription("team-a", "My-App", "Fix-*"),
        Subscription("team-b", None, "Notes/*"),
    )
    assert matching_targets(entries, "my-app", "fix-login") == ("team-a",)
    assert matching_targets(entries, "MY-APP", "FIX-login") == ("team-a",)
    assert matching_targets(entries, None, "notes/Pad") == ("team-b",)


def test_match_repo_workspace_and_folder() -> None:
    entries = (
        Subscription("team-a", "my-app", "fix-*"),
        Subscription("team-a", "other-app"),
        Subscription("team-b", None, "notes/*"),
        Subscription("shadow", "*"),
    )
    assert matching_targets(entries, "my-app", "fix-login") == ("team-a", "shadow")
    assert matching_targets(entries, "my-app", "other") == ("shadow",)
    assert matching_targets(entries, "other-app", None) == ("team-a", "shadow")
    assert matching_targets(entries, None, "notes/pad") == ("team-b",)
    assert matching_targets(entries, "my-app", "notes/pad") == ("shadow",)


@pytest.mark.parametrize(
    "document",
    [
        {"subscriptions": [{"target": "nope", "repo": "my-app"}]},
        {"subscriptions": [{"target": "team-a", "workspace": "fix-*"}]},
        {"subscriptions": [{"target": "team-a", "workspace": "notes"}]},
        {"subscriptions": [{"target": "team-a", "workspace": "a/[b"}]},
        {"subscriptions": [{"target": "team-a", "repo": "app-*"}]},
        {"subscriptions": [{"target": "team-a", "repo": "my-app", "token": "x"}]},
        {"extra": []},
        "not-a-table",
    ],
)
def test_validate_rejects_the_whole_document(document: object) -> None:
    with pytest.raises(SubscriptionError):
        validate_document(document, TARGETS)  # type: ignore[arg-type]


def _rewrite_keeping_mtime(path: Path, text: str) -> None:
    """Rewrite without advancing mtime, as a coarse-timestamp filesystem would."""
    st = path.stat()
    path.write_text(text)
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert path.stat().st_mtime_ns == st.st_mtime_ns


def test_bad_reload_keeps_last_good(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = tmp_path / "subscriptions.toml"
    path.write_text('[[subscriptions]]\ntarget = "team-a"\nrepo = "my-app"\n')
    store = FileSubscriptionStore(path, TARGETS)
    assert store.load() is True
    assert store.list() == (Subscription("team-a", "my-app"),)
    _rewrite_keeping_mtime(path, '[[subscriptions]]\ntarget = "nope"\nrepo = "my-app"\n')
    caplog.set_level(logging.ERROR)
    assert store.load() is False
    assert store.list() == (Subscription("team-a", "my-app"),)
    assert "subscriptions_rejected" in caplog.text
    assert "keep_last_good" in caplog.text
    assert store.load() is False
    with pytest.raises(SubscriptionError, match="unknown_target"):
        store.validate({"subscriptions": [{"target": "nope", "repo": "my-app"}]})
    assert store.list() == (Subscription("team-a", "my-app"),)


def test_same_mtime_content_change_reloads(tmp_path: Path) -> None:
    path = tmp_path / "subscriptions.toml"
    original = '[[subscriptions]]\ntarget = "team-a"\nrepo = "my-app"\n'
    path.write_text(original)
    store = FileSubscriptionStore(path, TARGETS)
    assert store.load() is True
    _rewrite_keeping_mtime(path, original)
    assert store.load() is False
    _rewrite_keeping_mtime(path, '[[subscriptions]]\ntarget = "team-b"\nrepo = "my-app"\n')
    assert store.load() is True
    assert store.list() == (Subscription("team-b", "my-app"),)


def test_target_without_subscriptions_warns(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "subscriptions.toml"
    path.write_text('[[subscriptions]]\ntarget = "team-a"\nrepo = "*"\n')
    store = FileSubscriptionStore(
        path, frozenset({"team-a", "team-b", "ops"}), quiet=frozenset({"ops"})
    )
    caplog.set_level(logging.WARNING)
    assert store.load() is True
    assert "target_without_subscriptions name=team-b" in caplog.text
    assert "name=ops" not in caplog.text


def test_empty_comment_only_and_truncated_keep_last_good(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "subscriptions.toml"
    good = '[[subscriptions]]\ntarget = "team-a"\nrepo = "my-app"\n'
    path.write_text(good)
    store = FileSubscriptionStore(path, TARGETS)
    assert store.load() is True
    kept = (Subscription("team-a", "my-app"),)
    caplog.set_level(logging.ERROR)
    for text in ("", "# comment only\n", "[[subscriptions]\n"):
        caplog.clear()
        _rewrite_keeping_mtime(path, text)
        assert store.load() is False
        assert store.list() == kept
        assert "subscriptions_rejected" in caplog.text
        assert "keep_last_good" in caplog.text
    _rewrite_keeping_mtime(path, "subscriptions = []\n")
    assert store.load() is True
    assert store.list() == ()


def test_folder_workspace_is_accepted() -> None:
    entries = validate_document(
        {"subscriptions": [{"target": "team-b", "workspace": "notes/*"}]},
        TARGETS,
    )
    assert entries == (Subscription("team-b", None, "notes/*"),)
