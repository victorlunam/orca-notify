#!/usr/bin/env bash
# Remove orca-notify's unit, code, and configuration. Does not touch other services.
set -euo pipefail
set +x

PURGE=0
HELP=0

die() {
  echo "uninstall.sh: $*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage: uninstall.sh [options]

Remove orca-notify. Must be run as root except for --help.

Options:
  -h, --help   Show this help and exit
  --purge      Also remove /var/lib/orca-notify and the orca-notify system user

Stops and disables orca-notify.service, removes the unit and its drop-in
directory, /opt/orca-notify, and /etc/orca-notify (including webhook.env and
credentials/). State and the system user are kept unless --purge is set.

If this host was paired, revoke the device as the Orca user:
  orca-ide pair devices
  orca-ide pair revoke <device-id>
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      HELP=1
      shift
      ;;
    --purge)
      PURGE=1
      shift
      ;;
    *)
      die "unknown option: $1 (try --help)"
      ;;
  esac
done

if [[ "$HELP" -eq 1 ]]; then
  usage
  exit 0
fi

[[ "${EUID}" -eq 0 ]] || die "must be run as root (try sudo)"

systemctl disable --now orca-notify.service || true
rm -f /etc/systemd/system/orca-notify.service
rm -rf /etc/systemd/system/orca-notify.service.d
systemctl daemon-reload

rm -rf /opt/orca-notify
rm -rf /etc/orca-notify

if [[ "$PURGE" -eq 1 ]]; then
  rm -rf /var/lib/orca-notify
  userdel orca-notify || true
fi

cat <<'EOF'
orca-notify has been removed.
If this host was paired with an Orca server, revoke that device as the Orca user:
  orca-ide pair devices
  orca-ide pair revoke <device-id>
EOF
