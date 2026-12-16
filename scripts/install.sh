#!/usr/bin/env bash
# Install orca-notify under /opt/orca-notify and enable its systemd unit.
# The webhook key is never a command-line argument (it would show up in ps).
set -euo pipefail
set +x

TAG="${ORCA_NOTIFY_TAG:-v0.2.0}"
REPO="${ORCA_NOTIFY_REPO:-https://github.com/victorlunam/orca-notify.git}"
LOCAL_DIR=""
WEBHOOK_URL="${ORCA_NOTIFY_WEBHOOK_URL:-}"
ENV_NAME="${ORCA_NOTIFY_ENV_NAME:-orca-local}"
HOST="${ORCA_NOTIFY_HOST:-}"
ORCA_USER="${ORCA_NOTIFY_ORCA_USER:-}"
ORCA_ADDRESS="${ORCA_NOTIFY_ORCA_ADDRESS:-}"
PAIR=0
KEY_FILE=""
KEEP_CONFIG=0
NO_START=0
HELP=0
TARGET_KEY_NAMES=()
TARGET_KEY_PATHS=()

PREFIX=/opt/orca-notify
ETC=/etc/orca-notify
STATE=/var/lib/orca-notify
SERVICE_USER=orca-notify
CONFIG_PATH="${ETC}/config.toml"
KEY_PATH="${ETC}/webhook.env"
UNIT_DEST=/etc/systemd/system/orca-notify.service

STAGE=""
CRED_DIR=""
SECRET_FILE=""
CODE_DIR=""
DEST=""
BACKUP=""
CURRENT_TMP=""
PREVIOUS_CURRENT=""

die() {
  echo "install.sh: $*" >&2
  exit 1
}

swap_current() {
  local target="$1"
  CURRENT_TMP="${PREFIX}/.current.$$"
  ln -s "$target" "$CURRENT_TMP"
  mv -T "$CURRENT_TMP" "${PREFIX}/current"
  CURRENT_TMP=""
}

restore_previous_install() {
  local failed target
  if [[ -z "$BACKUP" || ! -e "$BACKUP" || -z "$DEST" ]]; then
    BACKUP=""
    return 0
  fi
  failed="${DEST}.failed.$$"
  if [[ -e "$DEST" ]]; then
    mv "$DEST" "$failed"
  fi
  mv "$BACKUP" "$DEST"
  BACKUP=""
  rm -rf "$failed"
  target="$DEST"
  if [[ -n "$PREVIOUS_CURRENT" ]]; then
    target="$PREVIOUS_CURRENT"
  fi
  swap_current "$target"
}

cleanup() {
  unset KEY || true
  if [[ -n "$BACKUP" ]]; then
    restore_previous_install || true
  fi
  if [[ -n "$CURRENT_TMP" ]]; then
    rm -f "$CURRENT_TMP"
  fi
  if [[ -n "$STAGE" && -d "$STAGE" ]]; then
    rm -rf "$STAGE"
  fi
  if [[ -n "$CRED_DIR" && -d "$CRED_DIR" ]]; then
    rm -rf "$CRED_DIR"
  fi
  if [[ -n "$SECRET_FILE" && -f "$SECRET_FILE" ]]; then
    rm -f "$SECRET_FILE"
  fi
  if [[ -n "$CODE_DIR" && -d "$CODE_DIR" ]]; then
    rm -rf "$CODE_DIR"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage: install.sh [options]

Install orca-notify for systemd. Must be run as root except for --help.

Options:
  -h, --help                  Show this help and exit
  --tag <ref>                 Git tag or branch to install
                              (env ORCA_NOTIFY_TAG, default v0.2.0)
  --repo <url>                Git repository URL
                              (env ORCA_NOTIFY_REPO)
  --local-dir <path>          Copy an existing checkout instead of cloning
  --webhook-url <https://...> Webhook URL (env ORCA_NOTIFY_WEBHOOK_URL)
  --env-name <name>           Orca environment name
                              (env ORCA_NOTIFY_ENV_NAME, default orca-local)
  --host <name>               Host label sent in events
                              (env ORCA_NOTIFY_HOST, default: short hostname)
  --orca-user <user>          Unix user that runs the Orca server (with --pair)
                              (env ORCA_NOTIFY_ORCA_USER)
  --orca-address <host:port>  Address for pairing (with --pair)
                              (env ORCA_NOTIFY_ORCA_ADDRESS)
  --pair                      Pair orca-notify with the Orca server
  --key-file <path>           Read the webhook key from a file
  --target-key <name:path>    Install one fan-out credential (repeatable).
                              name is a lowercase id such as team-a; path is a
                              file, not the key. Written mode 0600 under
                              /etc/orca-notify/credentials/<name>
  --keep-config               Keep an existing config.toml
  --no-start                  Do not enable or start the service

The webhook key is written to /etc/orca-notify/webhook.env (mode 0600).
Pass --key-file, or type the key at the silent prompt. An existing key file
is left unchanged when --key-file is omitted. The key is not a command-line flag.

Fan-out keys use the same rule: one root:root 0600 file per target, installed
with --target-key and loaded by systemd LoadCredential. The key never appears
in argv, config.toml, or the subscriptions file.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      HELP=1
      shift
      ;;
    --tag)
      [[ $# -ge 2 ]] || die "--tag requires a value"
      TAG="$2"
      shift 2
      ;;
    --repo)
      [[ $# -ge 2 ]] || die "--repo requires a value"
      REPO="$2"
      shift 2
      ;;
    --local-dir)
      [[ $# -ge 2 ]] || die "--local-dir requires a value"
      LOCAL_DIR="$2"
      shift 2
      ;;
    --webhook-url)
      [[ $# -ge 2 ]] || die "--webhook-url requires a value"
      WEBHOOK_URL="$2"
      shift 2
      ;;
    --env-name)
      [[ $# -ge 2 ]] || die "--env-name requires a value"
      ENV_NAME="$2"
      shift 2
      ;;
    --host)
      [[ $# -ge 2 ]] || die "--host requires a value"
      HOST="$2"
      shift 2
      ;;
    --orca-user)
      [[ $# -ge 2 ]] || die "--orca-user requires a value"
      ORCA_USER="$2"
      shift 2
      ;;
    --orca-address)
      [[ $# -ge 2 ]] || die "--orca-address requires a value"
      ORCA_ADDRESS="$2"
      shift 2
      ;;
    --pair)
      PAIR=1
      shift
      ;;
    --key-file)
      [[ $# -ge 2 ]] || die "--key-file requires a value"
      KEY_FILE="$2"
      shift 2
      ;;
    --target-key)
      [[ $# -ge 2 ]] || die "--target-key requires a value"
      spec="$2"
      [[ "$spec" == *:* && "$spec" != :* ]] || die "--target-key must be name:path"
      tname="${spec%%:*}"
      tpath="${spec#*:}"
      [[ "$tname" =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]] || die "--target-key name must be a lowercase id (for example team-a)"
      [[ -n "$tpath" && "$tpath" != *$'\n'* ]] || die "--target-key path is empty or invalid"
      if [[ ${#TARGET_KEY_NAMES[@]} -gt 0 ]]; then
        for existing in "${TARGET_KEY_NAMES[@]}"; do
          [[ "$existing" == "$tname" ]] && die "--target-key name repeated: ${tname}"
        done
      fi
      TARGET_KEY_NAMES+=("$tname")
      TARGET_KEY_PATHS+=("$tpath")
      shift 2
      ;;
    --keep-config)
      KEEP_CONFIG=1
      shift
      ;;
    --no-start)
      NO_START=1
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

[[ "$TAG" =~ ^[A-Za-z0-9._+-]+$ ]] || die "--tag must be a single path segment (letters, digits, . _ + -)"
[[ "$TAG" =~ ^\.+$ ]] && die "--tag must not be only dots"

[[ "${EUID}" -eq 0 ]] || die "must be run as root (try sudo)"

if [[ -z "$HOST" ]]; then
  HOST="$(hostname -s 2>/dev/null || hostname)"
fi

[[ -n "$ENV_NAME" && "$ENV_NAME" != *$'\n'* && "$ENV_NAME" != -* ]] || die "--env-name is empty or invalid"
[[ -n "$HOST" && "$HOST" != *$'\n'* ]] || die "--host is empty or invalid"
[[ -n "$REPO" && "$REPO" != *$'\n'* ]] || die "--repo is empty or invalid"

if [[ "$PAIR" -eq 1 ]]; then
  [[ -n "$ORCA_USER" && "$ORCA_USER" =~ ^[a-zA-Z_][a-zA-Z0-9._-]*$ ]] || die "--pair requires --orca-user"
  [[ -n "$ORCA_ADDRESS" && "$ORCA_ADDRESS" != *$'\n'* && "$ORCA_ADDRESS" != *" "* && "$ORCA_ADDRESS" == *:* ]] || die "--pair requires --orca-address host:port"
fi

command -v python3 >/dev/null 2>&1 || die "python3 is required"
/usr/bin/python3 - <<'PY' || die "python3 3.12 or newer is required (/usr/bin/python3)"
import sys
raise SystemExit(0 if sys.version_info >= (3, 12) else 1)
PY
command -v systemctl >/dev/null 2>&1 || die "systemctl is required"
command -v runuser >/dev/null 2>&1 || die "runuser is required"
if [[ -z "$LOCAL_DIR" ]]; then
  command -v git >/dev/null 2>&1 || die "git is required (or pass --local-dir)"
else
  [[ -d "$LOCAL_DIR" ]] || die "--local-dir is not a directory: ${LOCAL_DIR}"
  LOCAL_DIR="$(readlink -f "$LOCAL_DIR")"
  [[ -d "${LOCAL_DIR}/src/orca_notify" ]] || die "--local-dir does not contain src/orca_notify"
fi

if [[ -L "$PREFIX" || -L "$ETC" || -L "$STATE" ]]; then
  die "refusing to use a symlink for ${PREFIX}, ${ETC}, or ${STATE}"
fi

if ! id -u "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --home-dir "$STATE" --create-home --shell /usr/sbin/nologin "$SERVICE_USER"
fi
install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0700 "$STATE"
chown "$SERVICE_USER:$SERVICE_USER" "$STATE"
chmod 0700 "$STATE"

install -d -o root -g root -m 0755 "$PREFIX"
STAGE="$(mktemp -d "${PREFIX}/.stage.XXXXXX")"
if [[ -n "$LOCAL_DIR" ]]; then
  tar -C "$LOCAL_DIR" \
    --exclude .git \
    --exclude .venv \
    --exclude '__pycache__' \
    --exclude .pytest_cache \
    --exclude .mypy_cache \
    --exclude .ruff_cache \
    --exclude '*.env' \
    -cf - . | tar -C "$STAGE" -xf -
else
  git clone --depth 1 --branch "$TAG" "$REPO" "$STAGE"
  rm -rf "${STAGE}/.git"
fi
chown -R root:root "$STAGE"
chmod -R u+rwX,go+rX,go-w "$STAGE"

DEST="${PREFIX}/${TAG}"
if [[ -L "${PREFIX}/current" ]]; then
  PREVIOUS_CURRENT="$(readlink "${PREFIX}/current")"
fi
if [[ -e "$DEST" ]]; then
  BACKUP="${DEST}.bak.$$"
  mv "$DEST" "$BACKUP"
fi
if ! mv "$STAGE" "$DEST"; then
  if [[ -n "$BACKUP" && ! -e "$DEST" ]]; then
    mv "$BACKUP" "$DEST"
    BACKUP=""
  fi
  die "could not move the install tree into ${DEST}"
fi
STAGE=""
swap_current "$DEST"

install -d -o root -g root -m 0755 "$ETC"

write_config=1
if [[ -f "$CONFIG_PATH" && "$KEEP_CONFIG" -eq 1 ]]; then
  write_config=0
fi
if [[ "$write_config" -eq 1 ]]; then
  if [[ -z "$WEBHOOK_URL" ]]; then
    die "webhook URL is required (--webhook-url or ORCA_NOTIFY_WEBHOOK_URL), unless --keep-config and ${CONFIG_PATH} already exist"
  fi
  case "$WEBHOOK_URL" in
    https://*) ;;
    *) die "webhook URL must start with https://" ;;
  esac
  [[ "$WEBHOOK_URL" != *$'\n'* && "$WEBHOOK_URL" != *" "* ]] || die "webhook URL must be a single https URL"
  config_tmp="$(mktemp "${ETC}/.config.toml.XXXXXX")"
  WEBHOOK_URL="$WEBHOOK_URL" ORCA_NOTIFY_HOST_VALUE="$HOST" ORCA_NOTIFY_ENV_VALUE="$ENV_NAME" \
    /usr/bin/python3 - "$config_tmp" <<'PY'
import json
import os
import sys

path, = sys.argv[1:]
url = os.environ["WEBHOOK_URL"]
host = os.environ["ORCA_NOTIFY_HOST_VALUE"]
env_name = os.environ["ORCA_NOTIFY_ENV_VALUE"]
for label, value in (("webhook_url", url), ("host", host), ("env_name", env_name)):
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        sys.stderr.write(f"install.sh: {label} contains a control character\n")
        raise SystemExit(1)

def q(value: str) -> str:
    return json.dumps(value, ensure_ascii=True)

argv = ["orca-ide", "agent", "list", "--environment", env_name, "--json"]
body = "\n".join(
    [
        f"webhook_url = {q(url)}",
        f"host = {q(host)}",
        "list_cmd = [" + ", ".join(q(part) for part in argv) + "]",
        "",
    ]
)
with open(path, "w", encoding="utf-8") as fh:
    fh.write(body)
PY
  install -m 0644 -o root -g root "$config_tmp" "$CONFIG_PATH"
  rm -f "$config_tmp"
fi

read_key_file() {
  /usr/bin/python3 - "$1" <<'PY'
import sys
from pathlib import Path

path = Path(sys.argv[1])
try:
    data = path.read_bytes()
except OSError:
    sys.stderr.write("install.sh: cannot read --key-file\n")
    raise SystemExit(1)
if data.endswith(b"\n"):
    data = data[:-1]
if data.endswith(b"\r"):
    data = data[:-1]
try:
    text = data.decode("utf-8")
except UnicodeDecodeError:
    sys.stderr.write("install.sh: webhook key file is not valid text\n")
    raise SystemExit(1)
if "\x00" in text:
    sys.stderr.write("install.sh: webhook key file is empty or invalid\n")
    raise SystemExit(1)

def unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1]
    return value

if "\n" in text or text.startswith("ORCA_NOTIFY_KEY="):
    found = None
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not stripped.startswith("ORCA_NOTIFY_KEY="):
            sys.stderr.write("install.sh: webhook key file is empty or invalid\n")
            raise SystemExit(1)
        if found is not None:
            sys.stderr.write("install.sh: webhook key file is empty or invalid\n")
            raise SystemExit(1)
        found = unquote(stripped.split("=", 1)[1])
    value = found
else:
    value = text
if not value or "\n" in value or "\r" in value:
    sys.stderr.write("install.sh: webhook key file is empty or invalid\n")
    raise SystemExit(1)
sys.stdout.write(value)
PY
}

if [[ -n "$KEY_FILE" || ! -f "$KEY_PATH" ]]; then
  if [[ -n "$KEY_FILE" ]]; then
    [[ -f "$KEY_FILE" ]] || die "--key-file is not a regular file"
    KEY="$(read_key_file "$KEY_FILE")"
  else
    [[ -t 0 ]] || die "webhook key required: pass --key-file or run from a terminal"
    read -rs -p "Webhook key: " KEY
    printf '\n' >&2
  fi
  [[ -n "${KEY}" && "${KEY}" != *$'\n'* ]] || die "webhook key is empty"
  umask 077
  key_tmp="$(mktemp "${ETC}/.webhook.env.XXXXXX")"
  printf 'ORCA_NOTIFY_KEY=%s\n' "$KEY" >"$key_tmp"
  unset KEY
  chown root:root "$key_tmp"
  chmod 0600 "$key_tmp"
  mv -f "$key_tmp" "$KEY_PATH"
  umask 022
fi

install_target_key() {
  local name="$1" src="$2" dest key tmp
  [[ -f "$src" ]] || die "--target-key file is not a regular file"
  dest="${ETC}/credentials/${name}"
  install -d -o root -g root -m 0755 "${ETC}/credentials"
  key="$(read_key_file "$src")"
  umask 077
  tmp="$(mktemp "${ETC}/.cred.XXXXXX")"
  printf 'ORCA_NOTIFY_KEY=%s\n' "$key" >"$tmp"
  unset key
  chown root:root "$tmp"
  chmod 0600 "$tmp"
  mv -f "$tmp" "$dest"
  umask 022
}

write_credential_dropin() {
  local dir="${ETC}/credentials"
  local dropin_dir=/etc/systemd/system/orca-notify.service.d
  local tmp name found=0 cred_file
  [[ -d "$dir" ]] || return 0
  install -d -o root -g root -m 0755 "$dropin_dir"
  tmp="$(mktemp "${ETC}/.credentials.conf.XXXXXX")"
  {
    echo "# Generated by install.sh. One root:root 0600 file per target."
    echo "[Service]"
    for cred_file in "$dir"/*; do
      [[ -f "$cred_file" ]] || continue
      name="$(basename "$cred_file")"
      if [[ ! "$name" =~ ^[a-z0-9][a-z0-9-]{0,62}$ ]]; then
        echo "install.sh: credential file name is not a lowercase id" >&2
        exit 1
      fi
      printf 'LoadCredential=%s:%s/%s\n' "$name" "$dir" "$name"
      found=1
    done
    if [[ "$found" -eq 0 ]]; then
      echo "# No per-target credentials installed."
    fi
  } >"$tmp"
  install -m 0644 -o root -g root "$tmp" "${dropin_dir}/credentials.conf"
  rm -f "$tmp"
}

if [[ ${#TARGET_KEY_NAMES[@]} -gt 0 ]]; then
  for i in "${!TARGET_KEY_NAMES[@]}"; do
    install_target_key "${TARGET_KEY_NAMES[$i]}" "${TARGET_KEY_PATHS[$i]}"
  done
fi
if [[ -d "${ETC}/credentials" ]]; then
  write_credential_dropin
fi

UNIT_SRC="${PREFIX}/current/systemd/orca-notify.service"
[[ -f "$UNIT_SRC" ]] || die "unit file missing: ${UNIT_SRC}"
grep -q '^Environment=PYTHONPATH=/opt/orca-notify/current/src$' "$UNIT_SRC" \
  || die "unit PYTHONPATH is not /opt/orca-notify/current/src"
grep -q '^ExecStart=/usr/bin/python3 -m orca_notify run --config /etc/orca-notify/config.toml$' "$UNIT_SRC" \
  || die "unit ExecStart does not use /opt/orca-notify/current via python3 -m orca_notify"
install -m 0644 -o root -g root "$UNIT_SRC" "$UNIT_DEST"

run_as() {
  local user="$1"
  shift
  local home path
  home="$(getent passwd "$user" | awk -F: '{print $6}')"
  [[ -n "$home" ]] || die "user ${user} has no home directory"
  path="/usr/local/bin:${home}/.local/bin:${PATH}"
  runuser -u "$user" -- env HOME="$home" PATH="$path" USER="$user" LOGNAME="$user" "$@"
}

if [[ "$PAIR" -eq 1 ]]; then
  command -v runuser >/dev/null 2>&1 || die "runuser is required for --pair"
  id -u "$ORCA_USER" >/dev/null 2>&1 || die "--orca-user does not exist: ${ORCA_USER}"
  umask 077
  SECRET_FILE="$(mktemp)"
  chmod 0600 "$SECRET_FILE"
  pair_status=0
  run_as "$ORCA_USER" orca-ide pair --address "$ORCA_ADDRESS" >"$SECRET_FILE" 2>&1 || pair_status=$?
  if [[ "$pair_status" -ne 0 ]]; then
    rm -f "$SECRET_FILE"
    SECRET_FILE=""
    die "pairing failed: orca-ide pair exited ${pair_status}"
  fi
  # Prefer /run (mode 0700, not a world-writable sticky directory). Fall back to
  # mktemp's default directory only when /run is missing or not writable.
  if [[ -d /run && -w /run ]]; then
    CODE_DIR="$(mktemp -d -p /run orca-notify-pair.XXXXXX)"
  else
    CODE_DIR="$(mktemp -d)"
  fi
  chmod 0700 "$CODE_DIR"
  code_file="${CODE_DIR}/code"
  : >"$code_file"
  chmod 0600 "$code_file"
  if ! /usr/bin/python3 - "$SECRET_FILE" "$code_file" <<'PY'
import re
import sys
from pathlib import Path

src, dest = sys.argv[1:]
text = Path(src).read_text(encoding="utf-8", errors="replace")
match = re.search(r"orca://[^\s\"'`<>]+", text)
if not match:
    raise SystemExit(1)
Path(dest).write_text(match.group(0), encoding="utf-8")
PY
  then
    rm -f "$SECRET_FILE"
    rm -rf "$CODE_DIR"
    SECRET_FILE=""
    CODE_DIR=""
    die "pairing failed: orca-ide pair did not return a pairing link"
  fi
  rm -f "$SECRET_FILE"
  SECRET_FILE=""
  chown -R "$SERVICE_USER:$SERVICE_USER" "$CODE_DIR"
  chmod 0700 "$CODE_DIR"
  chmod 0600 "$code_file"
  add_log="$(mktemp)"
  chmod 0600 "$add_log"
  add_status=0
  # Discard command output: it can repeat the pairing link.
  run_as "$SERVICE_USER" /usr/bin/python3 - "$code_file" "$ENV_NAME" >"$add_log" 2>&1 <<'PY' || add_status=$?
import os
import sys

path, name = sys.argv[1:]
with open(path, encoding="utf-8") as fh:
    code = fh.read().strip()
os.remove(path)
if not code or any(ch in code for ch in "\n\r\x00"):
    raise SystemExit(1)
os.execvp(
    "orca-ide",
    ["orca-ide", "environment", "add", "--name", name, "--pairing-code", code],
)
PY
  rm -rf "$CODE_DIR"
  CODE_DIR=""
  rm -f "$add_log"
  if [[ "$add_status" -ne 0 ]]; then
    die "pairing failed: could not register environment ${ENV_NAME} for ${SERVICE_USER}"
  fi
  umask 022
fi

systemctl daemon-reload

umask 077
CRED_DIR="$(mktemp -d)"
chown "$SERVICE_USER:$SERVICE_USER" "$CRED_DIR"
chmod 0700 "$CRED_DIR"
if [[ -f "$KEY_PATH" ]]; then
  install -m 0600 -o "$SERVICE_USER" -g "$SERVICE_USER" "$KEY_PATH" "${CRED_DIR}/webhook"
fi
if [[ -d "${ETC}/credentials" ]]; then
  for cred_file in "${ETC}/credentials"/*; do
    [[ -f "$cred_file" ]] || continue
    install -m 0600 -o "$SERVICE_USER" -g "$SERVICE_USER" \
      "$cred_file" "${CRED_DIR}/$(basename "$cred_file")"
  done
fi
umask 022
selftest_log="$(mktemp)"
chmod 0600 "$selftest_log"
selftest_status=0
run_as "$SERVICE_USER" \
  env HOME="$STATE" \
  PYTHONPATH="${PREFIX}/current/src" \
  PYTHONUNBUFFERED=1 \
  CREDENTIALS_DIRECTORY="$CRED_DIR" \
  /usr/bin/python3 -m orca_notify selftest --config "$CONFIG_PATH" \
  >"$selftest_log" 2>&1 || selftest_status=$?
rm -rf "$CRED_DIR"
CRED_DIR=""
fanout=0
if grep -q '^\[\[targets\]\]' "$CONFIG_PATH"; then
  fanout=1
fi
if [[ "$fanout" -eq 1 ]]; then
  if [[ "$selftest_status" -ne 0 ]] || ! grep -qx 'fanout: ok' "$selftest_log"; then
    restore_previous_install
    echo "install.sh: selftest failed; the service was not started" >&2
    cat "$selftest_log" >&2
    rm -f "$selftest_log"
    exit 1
  fi
elif [[ "$selftest_status" -ne 0 ]] \
  || ! grep -qx 'credential: ok' "$selftest_log" \
  || ! grep -qx 'webhook_url: ok' "$selftest_log"; then
  restore_previous_install
  echo "install.sh: selftest failed; the service was not started" >&2
  cat "$selftest_log" >&2
  rm -f "$selftest_log"
  exit 1
fi
rm -f "$selftest_log"
if [[ -n "$BACKUP" ]]; then
  rm -rf "$BACKUP"
  BACKUP=""
fi
echo "install.sh: selftest ok"

if [[ "$NO_START" -eq 0 ]]; then
  already_active=0
  if systemctl is-active --quiet orca-notify.service; then
    already_active=1
  fi
  systemctl enable --now orca-notify.service
  if [[ "$already_active" -eq 1 ]]; then
    systemctl restart orca-notify.service
  fi
  echo "install.sh: orca-notify.service is $(systemctl is-active orca-notify.service)"
else
  echo "install.sh: service not started (--no-start)"
fi
