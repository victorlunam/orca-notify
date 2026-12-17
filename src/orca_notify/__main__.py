"""CLI: `python -m orca_notify [run|selftest|subscriptions list]`."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
from pathlib import Path
from types import FrameType

from orca_notify import __version__
from orca_notify.config import (
    CREDENTIAL_NAME,
    DEFAULT_CONFIG_PATH,
    Config,
    ConfigError,
    CredentialError,
    load_config,
)
from orca_notify.daemon import Daemon
from orca_notify.enrollment import subscription_report
from orca_notify.outbox import Deliver, Delivery
from orca_notify.payload import Payload
from orca_notify.secrets import SecretSource, open_secret_source
from orca_notify.sender import WebhookSender
from orca_notify.source import run_list_command
from orca_notify.subscriptions import SubscriptionError, validate_file

log = logging.getLogger("orca_notify")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="orca-notify", description=__doc__)
    parser.add_argument(
        "command", nargs="?", default="run", choices=["run", "selftest", "subscriptions"]
    )
    parser.add_argument("action", nargs="?", default=None, choices=["list"])
    parser.add_argument("--config", type=Path, default=None, help="path to config.toml")
    parser.add_argument("--state-dir", type=Path, default=None, help="override state directory")
    parser.add_argument("--once", action="store_true", help="run a single poll cycle and exit")
    parser.add_argument(
        "--dry-run", action="store_true", help="print payloads to stdout instead of sending"
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    parser.add_argument("--version", action="version", version=f"orca-notify {__version__}")
    return parser


def _print_payload(payload: Payload) -> Delivery:
    print(json.dumps(payload, separators=(",", ":")), flush=True)
    return Delivery.DELIVERED


def _build_deliver(config: Config, dry_run: bool, source: SecretSource) -> Deliver | None:
    if dry_run:
        return _print_payload
    if config.webhook_url is None:
        log.error("webhook_url_missing action=no_sends")
        return None
    try:
        key = source.load_secret(CREDENTIAL_NAME)
    except CredentialError as exc:
        log.error("%s action=no_sends", exc)
        return None
    return WebhookSender(config.webhook_url, key)


def _build_target_delivers(
    config: Config, dry_run: bool, source: SecretSource
) -> dict[str, Deliver | None]:
    delivers: dict[str, Deliver | None] = {}
    for target in config.targets:
        if dry_run:
            delivers[target.name] = _print_payload
            continue
        try:
            delivers[target.name] = WebhookSender(
                target.url,
                source.load_secret(target.credential),
                auth=target.auth,
                signature_header=config.signature_header,
            )
        except CredentialError as exc:
            log.error("target_credential name=%s %s action=target_disabled", target.name, exc)
            delivers[target.name] = None
    return delivers


def selftest(config: Config) -> int:
    """Run the list command once and print only key names and counts, never values."""
    result = run_list_command(config.list_cmd)
    print(f"orca-notify {__version__} selftest")
    if not result.ok:
        print(f"list_cmd: failed ({result.error})")
        print("result: fail")
        return 1
    states: dict[str, int] = {}
    for row in result.rows.values():
        states[row.state] = states.get(row.state, 0) + 1
    print("list_cmd: ok")
    print(f"agents: {len(result.rows)}")
    print(f"truncated: {str(result.truncated).lower()}")
    print("states: " + (" ".join(f"{k}={v}" for k, v in sorted(states.items())) or "-"))
    fields = " ".join(f"{k}={v}" for k, v in sorted(result.field_counts.items()))
    print("fields: " + (fields or "-"))
    print(f"other_fields: {result.unknown_fields}")
    print(f"schema_mismatch: {result.mismatches}")
    source = open_secret_source(config.secrets_dir, config.credentials_dir)
    creds_ready = False
    fanout_ok = True
    if config.targets:
        print("webhook_url: not_used")
        print(f"targets: {len(config.targets)}")
        creds_ready = config.secrets_dir is not None or config.credentials_dir is not None
        cred_ok = True
        for target in config.targets:
            if not creds_ready:
                print(f"credential {target.name}: not_checked")
                cred_ok = False
                continue
            try:
                source.load_secret(target.credential)
                print(f"credential {target.name}: ok")
            except CredentialError as exc:
                print(f"credential {target.name}: {str(exc).split()[0]}")
                cred_ok = False
        subs_ok = _print_subscriptions(config)
        fanout_ok = creds_ready and cred_ok and subs_ok
        print(f"fanout: {'ok' if fanout_ok else 'not_checked' if not creds_ready else 'fail'}")
    elif config.enrollment_enabled:
        print("webhook_url: not_used")
    else:
        print(f"webhook_url: {'ok' if config.webhook_url else 'missing'}")
        _print_legacy_credential(config, source)
    enrollment_ok = _print_enrollment(config, source)
    ok = result.mismatches == 0
    print(f"result: {'ok' if ok else 'fail'}")
    if config.targets and creds_ready and not fanout_ok:
        return 1
    if config.enrollment_enabled and not enrollment_ok:
        return 1
    return 0 if ok else 1


def _print_enrollment(config: Config, source: SecretSource) -> bool:
    if not config.enrollment_enabled:
        print("enrollment: disabled")
        return True
    print("enrollment: enabled")
    try:
        source.load_secret(config.enrollment_credential)
    except CredentialError as exc:
        print(f"enrollment_credential: {str(exc).split()[0]}")
        return False
    print("enrollment_credential: ok")
    if config.enrollment_tls_cert is None and not config.enrollment_allow_plaintext:
        print("enrollment_tls: required")
        return False
    if config.enrollment_tls_cert is None:
        print("enrollment_tls: plaintext")
        return True
    print("enrollment_tls: configured")
    return True


def _print_legacy_credential(config: Config, source: SecretSource) -> None:
    if config.secrets_dir is None and config.credentials_dir is None:
        print("credential: not_checked (CREDENTIALS_DIRECTORY unset)")
        return
    try:
        source.load_secret(CREDENTIAL_NAME)
        print("credential: ok")
    except CredentialError as exc:
        print(f"credential: {str(exc).split()[0]}")


def _print_subscriptions(config: Config) -> bool:
    try:
        entries = validate_file(
            config.subscriptions_path, frozenset(target.name for target in config.targets)
        )
    except SubscriptionError as exc:
        print(f"subscriptions: {exc}")
        return False
    print(f"subscriptions: {len(entries)}")
    return True


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s %(message)s",
    )
    env = dict(os.environ)
    if args.state_dir is not None:
        env["ORCA_NOTIFY_STATE_DIR"] = str(args.state_dir)
    try:
        config = load_config(args.config, env)
    except ConfigError as exc:
        log.error("config_error %s", exc)
        return 2
    if args.command == "subscriptions":
        if args.action != "list":
            log.error("usage: orca-notify subscriptions list")
            return 2
        text, code = subscription_report(config)
        sys.stdout.write(text)
        return code
    if args.action is not None:
        log.error("usage: orca-notify subscriptions list")
        return 2
    if args.command == "selftest":
        return selftest(config)

    source = open_secret_source(config.secrets_dir, config.credentials_dir)
    stop = threading.Event()

    def _on_signal(signum: int, frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    if config.targets or config.enrollment_enabled:
        config_path = args.config
        if config_path is None and DEFAULT_CONFIG_PATH.is_file():
            config_path = DEFAULT_CONFIG_PATH

        def _targets_for(fresh: Config) -> dict[str, Deliver | None]:
            return _build_target_delivers(fresh, args.dry_run, source)

        daemon = Daemon(
            config,
            poll=lambda: run_list_command(config.list_cmd),
            deliver=None,
            target_delivers=_targets_for(config),
            config_path=config_path,
            env=env,
            deliver_factory=_targets_for,
        )
    else:
        daemon = Daemon(
            config,
            poll=lambda: run_list_command(config.list_cmd),
            deliver=_build_deliver(config, args.dry_run, source),
        )
    log.info("started version=%s interval=%s", __version__, config.poll_interval_seconds)
    return daemon.run(stop, once=args.once)


if __name__ == "__main__":
    sys.exit(main())
