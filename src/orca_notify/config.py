"""Configuration: config.toml, environment overrides, URL guard and the webhook credential."""

from __future__ import annotations

import ipaddress
import os
import re
import shlex
import socket
import stat
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_CONFIG_PATH = Path("/etc/orca-notify/config.toml")
DEFAULT_SUBSCRIPTIONS_PATH = Path("/etc/orca-notify/subscriptions.toml")
DEFAULT_LIST_CMD = "orca-ide agent list --environment orca-local --json"
DEFAULT_SCHEMA = "factory.orca-event/1"
DEFAULT_STATE_DIR = Path("/var/lib/orca-notify")
DEFAULT_POLL_INTERVAL = 5.0
DEFAULT_GLOBAL_RATE_LIMIT = 200
DEFAULT_ENROLLMENT_PORT = 8790
DEFAULT_ENROLLMENT_BIND = "127.0.0.1"
DEFAULT_ENROLLMENT_CREDENTIAL = "enrollment"
DEFAULT_ENROLLMENT_TTL_SECONDS = 3600.0
DEFAULT_ENROLLMENT_STOP_TTL_SECONDS = 7 * 24 * 3600.0
DEFAULT_ENROLLMENT_RATE_LIMIT = 10
DEFAULT_ENROLLMENT_RATE_WINDOW_SECONDS = 60.0
DEFAULT_SIGNATURE_HEADER = "X-Orca-Signature"
MIN_POLL_INTERVAL = 1.0
MAX_POLL_INTERVAL = 300.0
MAX_GLOBAL_RATE_LIMIT = 100_000
MAX_ENROLLMENT_TTL_SECONDS = 30 * 24 * 3600.0
MAX_STOP_TTL_SECONDS = 365 * 24 * 3600.0
_HEADER_NAME_RE = re.compile(r"[A-Za-z0-9-]{1,64}")
_AUTH_MODES = frozenset({"bearer", "hmac"})

CREDENTIAL_NAME = "webhook"
CREDENTIAL_VAR = "ORCA_NOTIFY_KEY"
MAX_CREDENTIAL_BYTES = 8192
# Credential ids are also directory names under CREDENTIALS_DIRECTORY or secrets_dir.
TARGET_NAME_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
_KEY_RE = re.compile(r"[\x21-\x7e]{16,4096}")
_ALLOWED_TOML_KEYS = frozenset(
    {
        "webhook_url",
        "list_cmd",
        "host",
        "poll_interval_seconds",
        "ignore",
        "state_dir",
        "schema",
        "targets",
        "subscriptions_path",
        "global_rate_limit",
        "ops_target",
        "secrets_dir",
        "enrollment_enabled",
        "enrollment_bind",
        "enrollment_port",
        "enrollment_tls_cert",
        "enrollment_tls_key",
        "enrollment_allow_plaintext",
        "enrollment_credential",
        "enrollment_ttl_seconds",
        "enrollment_stop_ttl_seconds",
        "enrollment_rate_limit",
        "enrollment_rate_window_seconds",
        "enrollment_notice_target",
        "signature_header",
    }
)
_TARGET_KEYS = frozenset({"name", "url", "credential", "auth"})


class ConfigError(ValueError):
    """Invalid non-secret configuration."""


class CredentialError(RuntimeError):
    """The webhook credential is missing, unsafe or malformed. Messages never hold the value."""


@dataclass(frozen=True)
class Target:
    """One delivery endpoint. `credential` is an id, never the secret itself.

    `auth` is `bearer` (Stage 1: `Authorization: Bearer`) or `hmac` (Stripe-style
    signature). `generation` changes when an enrolled delivery secret is rotated
    so a stopped target resumes. Config files do not set `generation`.
    """

    name: str
    url: str
    credential: str
    auth: str = "bearer"
    generation: int = 0


@dataclass(frozen=True)
class Config:
    webhook_url: str | None
    list_cmd: tuple[str, ...]
    host: str
    poll_interval_seconds: float
    ignore: tuple[re.Pattern[str], ...]
    state_dir: Path
    schema: str
    credentials_dir: Path | None
    targets: tuple[Target, ...] = ()
    subscriptions_path: Path = DEFAULT_SUBSCRIPTIONS_PATH
    global_rate_limit: int = DEFAULT_GLOBAL_RATE_LIMIT
    ops_target: str | None = None
    # Unset: read $CREDENTIALS_DIRECTORY (systemd LoadCredential). Set: same file format
    # from this directory, so a later writer can drop per-target files under the state dir.
    secrets_dir: Path | None = None
    # Enrollment listener. Off by default: the daemon then behaves as Stage 1.
    enrollment_enabled: bool = False
    enrollment_bind: str = DEFAULT_ENROLLMENT_BIND
    enrollment_port: int = DEFAULT_ENROLLMENT_PORT
    enrollment_tls_cert: Path | None = None
    enrollment_tls_key: Path | None = None
    enrollment_allow_plaintext: bool = False
    enrollment_credential: str = DEFAULT_ENROLLMENT_CREDENTIAL
    enrollment_ttl_seconds: float = DEFAULT_ENROLLMENT_TTL_SECONDS
    enrollment_stop_ttl_seconds: float = DEFAULT_ENROLLMENT_STOP_TTL_SECONDS
    enrollment_rate_limit: int = DEFAULT_ENROLLMENT_RATE_LIMIT
    enrollment_rate_window_seconds: float = DEFAULT_ENROLLMENT_RATE_WINDOW_SECONDS
    enrollment_notice_target: str | None = None
    signature_header: str = DEFAULT_SIGNATURE_HEADER


def validate_webhook_url(url: object) -> str:
    """Accept exactly one absolute https:// URL; refuse anything else."""
    if not isinstance(url, str) or not url:
        raise ConfigError("webhook_url must be a non-empty string")
    if len(url) > 2048:
        raise ConfigError("webhook_url is too long")
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in url):
        raise ConfigError("webhook_url must be a single URL without whitespace")
    if url.count("://") != 1:
        raise ConfigError("webhook_url must hold exactly one URL")
    parts = urlsplit(url)
    if parts.scheme != "https":
        raise ConfigError("webhook_url must use https://")
    if not parts.hostname:
        raise ConfigError("webhook_url has no host")
    if parts.username is not None or parts.password is not None:
        raise ConfigError("webhook_url must not embed credentials")
    try:
        _ = parts.port
    except ValueError as exc:
        raise ConfigError("webhook_url has an invalid port") from exc
    return url


def _parse_list_cmd(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        argv = shlex.split(value)
    elif isinstance(value, list) and all(isinstance(v, str) for v in value):
        argv = [str(v) for v in value]
    else:
        raise ConfigError("list_cmd must be a string or a list of strings")
    if not argv or not argv[0]:
        raise ConfigError("list_cmd is empty")
    return tuple(argv)


def _parse_ignore(value: object) -> tuple[re.Pattern[str], ...]:
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ConfigError("ignore must be a list of regex strings")
    patterns: list[re.Pattern[str]] = []
    for index, raw in enumerate(value):
        try:
            patterns.append(re.compile(str(raw)))
        except re.error as exc:
            raise ConfigError(f"ignore[{index}] is not a valid regex") from exc
    return tuple(patterns)


def _parse_interval(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigError("poll_interval_seconds must be a number")
    interval = float(value)
    if not MIN_POLL_INTERVAL <= interval <= MAX_POLL_INTERVAL:
        raise ConfigError("poll_interval_seconds must be between 1 and 300")
    return interval


def _parse_target_name(label: str, value: object) -> str:
    if not isinstance(value, str) or not TARGET_NAME_RE.fullmatch(value):
        raise ConfigError(f"{label} must be a lowercase id")
    return value


def _parse_global_limit(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError("global_rate_limit must be an integer")
    if not 1 <= value <= MAX_GLOBAL_RATE_LIMIT:
        raise ConfigError("global_rate_limit must be between 1 and 100000")
    return value


def _parse_targets(value: object) -> tuple[Target, ...]:
    if not isinstance(value, list):
        raise ConfigError("targets must be an array of tables")
    seen: set[str] = set()
    targets: list[Target] = []
    for index, raw in enumerate(value):
        if not isinstance(raw, dict):
            raise ConfigError(f"targets[{index}] must be a table")
        unknown = sorted(set(raw) - _TARGET_KEYS)
        if unknown:
            raise ConfigError(f"targets[{index}] unknown keys: {', '.join(unknown)}")
        name = _parse_target_name(f"targets[{index}].name", raw.get("name"))
        if name in seen:
            raise ConfigError(f"duplicate target: {name}")
        seen.add(name)
        try:
            url = validate_webhook_url(raw.get("url"))
        except ConfigError as exc:
            raise ConfigError(f"targets[{index}].url: {exc}") from exc
        credential = _parse_target_name(
            f"targets[{index}].credential", raw.get("credential")
        )
        auth_raw = raw.get("auth", "bearer")
        if not isinstance(auth_raw, str) or auth_raw not in _AUTH_MODES:
            raise ConfigError(f"targets[{index}].auth must be bearer or hmac")
        targets.append(Target(name=name, url=url, credential=credential, auth=auth_raw))
    return tuple(targets)


def _parse_bool(name: str, value: object) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{name} must be a boolean")
    return value


def _parse_port(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError("enrollment_port must be an integer")
    if not 0 <= value <= 65535:
        raise ConfigError("enrollment_port must be between 0 and 65535")
    return value


def _parse_bind(value: object) -> str:
    text = _parse_str("enrollment_bind", value)
    try:
        addr = ipaddress.ip_address(text)
    except ValueError as exc:
        raise ConfigError("enrollment_bind must be one interface IP address") from exc
    if addr.is_unspecified:
        raise ConfigError("enrollment_bind must be one interface IP address")
    return text


def _parse_bounded(name: str, value: object, *, upper: float) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigError(f"{name} must be a number")
    number = float(value)
    if not 1 <= number <= upper:
        raise ConfigError(f"{name} is out of range")
    return number


def _parse_rate(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError("enrollment_rate_limit must be an integer")
    if not 1 <= value <= MAX_GLOBAL_RATE_LIMIT:
        raise ConfigError("enrollment_rate_limit must be between 1 and 100000")
    return value


def _parse_header(value: object) -> str:
    if not isinstance(value, str) or not _HEADER_NAME_RE.fullmatch(value):
        raise ConfigError("signature_header must be a short token")
    return value


def _optional_path(name: str, value: object) -> Path | None:
    if value is None:
        return None
    return Path(_parse_str(name, value))


def quiet_targets(config: Config, *, notice: str | None = None) -> frozenset[str]:
    """Targets that may have no subscriptions without a warning.

    The notice target is included only while enrollment is on, so a config that
    leaves enrollment off keeps the Stage 1 warning set.
    """
    names: set[str] = set()
    if config.ops_target:
        names.add(config.ops_target)
    if config.enrollment_enabled and notice:
        names.add(notice)
    return frozenset(names)


def _parse_str(name: str, value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{name} must be a non-empty string")
    return value.strip()


def read_toml(path: Path) -> dict[str, object]:
    try:
        with path.open("rb") as fh:
            data = tomllib.load(fh)
    except FileNotFoundError as exc:
        raise ConfigError("config file not found") from exc
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"config file is not valid TOML: {exc}") from exc
    return _check_mapping(data)


def config_from_bytes(data: bytes, env: Mapping[str, str]) -> Config:
    """Parse one already-read config document. Does not touch the filesystem."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ConfigError("config file is not valid TOML") from exc
    try:
        parsed: object = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"config file is not valid TOML: {exc}") from exc
    return _config_from_data(_check_mapping(parsed), env)


def _check_mapping(data: object) -> dict[str, object]:
    if not isinstance(data, dict):
        raise ConfigError("config file is not valid TOML")
    unknown = sorted(set(data) - _ALLOWED_TOML_KEYS)
    if unknown:
        raise ConfigError(f"unknown config keys: {', '.join(unknown)}")
    return dict(data)


def load_config(path: Path | None, env: Mapping[str, str]) -> Config:
    """Load config.toml (optional) and apply environment overrides."""
    data: dict[str, object] = {}
    if path is not None:
        data = read_toml(path)
    elif DEFAULT_CONFIG_PATH.is_file():
        data = read_toml(DEFAULT_CONFIG_PATH)
    return _config_from_data(data, env)


def _config_from_data(data: Mapping[str, object], env: Mapping[str, str]) -> Config:
    url_raw: object = env.get("ORCA_WEBHOOK_URL") or data.get("webhook_url")
    webhook_url = None if url_raw is None else validate_webhook_url(url_raw)
    targets = _parse_targets(data["targets"]) if "targets" in data else ()
    if targets and webhook_url is not None:
        raise ConfigError("set webhook_url or targets, not both")
    ops_raw = data.get("ops_target")
    ops_target = None if ops_raw is None else _parse_target_name("ops_target", ops_raw)
    if ops_target is not None and ops_target not in {item.name for item in targets}:
        raise ConfigError("ops_target does not match a target")
    secrets_raw = data.get("secrets_dir")
    secrets_dir = None if secrets_raw is None else Path(_parse_str("secrets_dir", secrets_raw))
    enrollment_enabled = _parse_bool(
        "enrollment_enabled", data.get("enrollment_enabled", False)
    )
    notice_raw = data.get("enrollment_notice_target")
    notice_target = (
        None
        if notice_raw is None
        else _parse_target_name("enrollment_notice_target", notice_raw)
    )
    tls_cert = _optional_path("enrollment_tls_cert", data.get("enrollment_tls_cert"))
    tls_key = _optional_path("enrollment_tls_key", data.get("enrollment_tls_key"))
    if (tls_cert is None) != (tls_key is None):
        raise ConfigError("enrollment_tls_cert and enrollment_tls_key must both be set")
    allow_plaintext = _parse_bool(
        "enrollment_allow_plaintext", data.get("enrollment_allow_plaintext", False)
    )
    state_raw: object
    if env.get("ORCA_NOTIFY_STATE_DIR"):
        state_raw = env["ORCA_NOTIFY_STATE_DIR"]
    elif env.get("STATE_DIRECTORY"):
        state_raw = env["STATE_DIRECTORY"].split(":")[0]
    else:
        state_raw = data.get("state_dir", str(DEFAULT_STATE_DIR))
    state_dir = Path(_parse_str("state_dir", state_raw))
    subscriptions_path = Path(
        _parse_str(
            "subscriptions_path",
            data.get("subscriptions_path", str(DEFAULT_SUBSCRIPTIONS_PATH)),
        )
    )
    if enrollment_enabled and webhook_url is not None:
        raise ConfigError("set enrollment_enabled or webhook_url, not both")
    if enrollment_enabled and not _is_inside(subscriptions_path, state_dir):
        raise ConfigError(
            "subscriptions_path must be inside state_dir when enrollment is enabled"
        )

    list_raw: object = env.get("ORCA_LIST_CMD") or data.get("list_cmd", DEFAULT_LIST_CMD)
    host_raw: object = env.get("ORCA_HOST") or data.get("host", socket.gethostname())
    creds = env.get("CREDENTIALS_DIRECTORY")
    return Config(
        webhook_url=webhook_url,
        list_cmd=_parse_list_cmd(list_raw),
        host=_parse_str("host", host_raw),
        poll_interval_seconds=_parse_interval(
            data.get("poll_interval_seconds", DEFAULT_POLL_INTERVAL)
        ),
        ignore=_parse_ignore(data.get("ignore", [])),
        state_dir=state_dir,
        schema=_parse_str("schema", data.get("schema", DEFAULT_SCHEMA)),
        credentials_dir=Path(creds) if creds else None,
        targets=targets,
        subscriptions_path=subscriptions_path,
        global_rate_limit=_parse_global_limit(
            data.get("global_rate_limit", DEFAULT_GLOBAL_RATE_LIMIT)
        ),
        ops_target=ops_target,
        secrets_dir=secrets_dir,
        enrollment_enabled=enrollment_enabled,
        enrollment_bind=_parse_bind(data.get("enrollment_bind", DEFAULT_ENROLLMENT_BIND)),
        enrollment_port=_parse_port(data.get("enrollment_port", DEFAULT_ENROLLMENT_PORT)),
        enrollment_tls_cert=tls_cert,
        enrollment_tls_key=tls_key,
        enrollment_allow_plaintext=allow_plaintext,
        enrollment_credential=_parse_target_name(
            "enrollment_credential",
            data.get("enrollment_credential", DEFAULT_ENROLLMENT_CREDENTIAL),
        ),
        enrollment_ttl_seconds=_parse_bounded(
            "enrollment_ttl_seconds",
            data.get("enrollment_ttl_seconds", DEFAULT_ENROLLMENT_TTL_SECONDS),
            upper=MAX_ENROLLMENT_TTL_SECONDS,
        ),
        enrollment_stop_ttl_seconds=_parse_bounded(
            "enrollment_stop_ttl_seconds",
            data.get("enrollment_stop_ttl_seconds", DEFAULT_ENROLLMENT_STOP_TTL_SECONDS),
            upper=MAX_STOP_TTL_SECONDS,
        ),
        enrollment_rate_limit=_parse_rate(
            data.get("enrollment_rate_limit", DEFAULT_ENROLLMENT_RATE_LIMIT)
        ),
        enrollment_rate_window_seconds=_parse_bounded(
            "enrollment_rate_window_seconds",
            data.get("enrollment_rate_window_seconds", DEFAULT_ENROLLMENT_RATE_WINDOW_SECONDS),
            upper=MAX_ENROLLMENT_TTL_SECONDS,
        ),
        enrollment_notice_target=notice_target,
        signature_header=_parse_header(data.get("signature_header", DEFAULT_SIGNATURE_HEADER)),
    )


def _is_inside(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True


def _has_posix_acl(fd: int) -> bool:
    """systemd grants the service user read access through a POSIX ACL; the mask then
    shows up as group bits in st_mode. Detect that case instead of failing on it."""
    getxattr = getattr(os, "getxattr", None)
    if getxattr is None:
        return False
    try:
        getxattr(fd, "system.posix_acl_access")
    except OSError:
        return False
    return True


def _check_mode(fd: int, st: os.stat_result) -> None:
    if not stat.S_ISREG(st.st_mode):
        raise CredentialError("credential_not_regular_file")
    if st.st_mode & 0o007:
        raise CredentialError(f"credential_insecure_mode mode={stat.S_IMODE(st.st_mode):04o}")
    if st.st_mode & 0o020 or (st.st_mode & 0o040 and not _has_posix_acl(fd)):
        raise CredentialError(f"credential_insecure_mode mode={stat.S_IMODE(st.st_mode):04o}")
    if st.st_uid not in (0, os.geteuid()):
        raise CredentialError("credential_bad_owner")


def parse_credential(data: bytes) -> str:
    try:
        text = data.decode("ascii")
    except UnicodeDecodeError as exc:
        raise CredentialError("credential_invalid reason=not_ascii") from exc
    found: str | None = None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, value = line.partition("=")
        if not sep or name.strip() != CREDENTIAL_VAR:
            raise CredentialError("credential_invalid reason=unexpected_line")
        if found is not None:
            raise CredentialError("credential_invalid reason=duplicate")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        found = value
    if not found:
        raise CredentialError("credential_invalid reason=empty")
    if not _KEY_RE.fullmatch(found) or "'" in found or '"' in found:
        raise CredentialError("credential_invalid reason=format")
    return found


def load_credential(credentials_dir: Path | None, name: str = CREDENTIAL_NAME) -> str:
    """Read `<dir>/<name>` (one line ORCA_NOTIFY_KEY=...). Fail closed.

    `name` defaults to `webhook`, the single-webhook credential id. Fan-out passes each
    target's credential id. The id is a filename, never a path.
    """
    if not TARGET_NAME_RE.fullmatch(name):
        raise CredentialError("credential_invalid reason=name")
    if credentials_dir is None:
        raise CredentialError("credential_missing reason=CREDENTIALS_DIRECTORY_unset")
    path = credentials_dir / name
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError as exc:
        raise CredentialError("credential_missing") from exc
    except OSError as exc:
        raise CredentialError(f"credential_unreadable errno={exc.errno}") from exc
    with os.fdopen(fd, "rb") as fh:
        _check_mode(fd, os.fstat(fd))
        data = fh.read(MAX_CREDENTIAL_BYTES + 1)
    if len(data) > MAX_CREDENTIAL_BYTES:
        raise CredentialError("credential_invalid reason=too_large")
    return parse_credential(data)
