"""CLI: `python -m orca_notify [run|selftest]`."""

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
from orca_notify.config import Config, ConfigError, CredentialError, load_config, load_credential
from orca_notify.daemon import Daemon
from orca_notify.outbox import Deliver, Delivery
from orca_notify.payload import Payload
from orca_notify.sender import WebhookSender
from orca_notify.source import run_list_command

log = logging.getLogger("orca_notify")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="orca-notify", description=__doc__)
    parser.add_argument("command", nargs="?", default="run", choices=["run", "selftest"])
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


def _build_deliver(config: Config, dry_run: bool) -> Deliver | None:
    if dry_run:
        return _print_payload
    if config.webhook_url is None:
        log.error("webhook_url_missing action=no_sends")
        return None
    try:
        key = load_credential(config.credentials_dir)
    except CredentialError as exc:
        log.error("%s action=no_sends", exc)
        return None
    return WebhookSender(config.webhook_url, key)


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
    print(f"webhook_url: {'ok' if config.webhook_url else 'missing'}")
    if config.credentials_dir is None:
        print("credential: not_checked (CREDENTIALS_DIRECTORY unset)")
    else:
        try:
            load_credential(config.credentials_dir)
            print("credential: ok")
        except CredentialError as exc:
            print(f"credential: {str(exc).split()[0]}")
    ok = result.mismatches == 0
    print(f"result: {'ok' if ok else 'fail'}")
    return 0 if ok else 1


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
    if args.command == "selftest":
        return selftest(config)

    stop = threading.Event()

    def _on_signal(signum: int, frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    daemon = Daemon(
        config,
        poll=lambda: run_list_command(config.list_cmd),
        deliver=_build_deliver(config, args.dry_run),
    )
    log.info("started version=%s interval=%s", __version__, config.poll_interval_seconds)
    return daemon.run(stop, once=args.once)


if __name__ == "__main__":
    sys.exit(main())
