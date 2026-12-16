"""SecretSource: systemd credentials directory and a state-dir directory."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from orca_notify.config import CredentialError
from orca_notify.secrets import DirectorySecretSource, open_secret_source

GOOD_KEY = "k" * 32


def _write(directory: Path, name: str, mode: int = 0o600) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(f"ORCA_NOTIFY_KEY={GOOD_KEY}\n")
    os.chmod(path, mode)


def test_default_source_is_the_credentials_directory(tmp_path: Path) -> None:
    _write(tmp_path, "webhook")
    source = open_secret_source(None, tmp_path)
    assert isinstance(source, DirectorySecretSource)
    assert source.origin == "credentials"
    assert source.load_secret("webhook") == GOOD_KEY


def test_secrets_dir_selects_the_state_source(tmp_path: Path) -> None:
    state = tmp_path / "secrets"
    creds = tmp_path / "credentials"
    _write(state, "team-a")
    _write(creds, "team-a", mode=0o600)
    (creds / "team-a").write_text("ORCA_NOTIFY_KEY=" + "z" * 32 + "\n")
    os.chmod(creds / "team-a", 0o600)
    source = open_secret_source(state, creds)
    assert isinstance(source, DirectorySecretSource)
    assert source.origin == "state"
    assert source.load_secret("team-a") == GOOD_KEY


def test_state_source_rejects_a_path_id_and_a_loose_file(tmp_path: Path) -> None:
    source = DirectorySecretSource(tmp_path, origin="state")
    with pytest.raises(CredentialError, match="name"):
        source.load_secret("../webhook")
    _write(tmp_path, "team-a", mode=0o644)
    with pytest.raises(CredentialError, match="insecure_mode"):
        source.load_secret("team-a")
