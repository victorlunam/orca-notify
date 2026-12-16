"""Per-target secrets. The fan-out engine never reads these files.

Today the process receives keys through systemd LoadCredential
(`$CREDENTIALS_DIRECTORY/<id>`). A later writer can drop the same files in a directory
under the state dir and select it with `secrets_dir`. Both use one `ORCA_NOTIFY_KEY=`
line, mode 0600, and the same id the target config names. Nothing secret is accepted
from TOML, argv, or log lines.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from orca_notify.config import load_credential


class SecretSource(Protocol):
    """Resolve a credential id to its bearer key. Raise CredentialError, never return it."""

    def load_secret(self, name: str) -> str: ...


class DirectorySecretSource:
    """Read `<directory>/<credential-id>`.

    `origin="credentials"` is the systemd directory. `origin="state"` is a directory a
    later writer owns (typically under the state dir). The file format is the same.
    """

    def __init__(self, directory: Path | None, *, origin: str) -> None:
        if origin not in {"credentials", "state"}:
            raise ValueError("secret source origin")
        self.origin = origin
        self._directory = directory

    def load_secret(self, name: str) -> str:
        return load_credential(self._directory, name)


def open_secret_source(secrets_dir: Path | None, credentials_dir: Path | None) -> SecretSource:
    """Default is the systemd credentials directory. `secrets_dir` selects the state-dir source."""
    if secrets_dir is not None:
        return DirectorySecretSource(secrets_dir, origin="state")
    return DirectorySecretSource(credentials_dir, origin="credentials")
