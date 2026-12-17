# orca-notify

A small systemd daemon that watches [Orca](https://github.com/stablyai/orca) agents and sends one
metadata-only webhook event when an agent **finishes**, **needs input**, or **ends unexpectedly**.

- Python 3.12+, standard library only (zero runtime dependencies).
- Polls `orca-ide agent list --json` every 5 s; no shell, no plugins, no agent-side hooks.
- Never sends or logs terminal text, titles, assistant messages or paths.
- Fails closed: bad config, missing key or unsafe key file permissions mean no sends.

## How it works

```
orca-ide agent list --json  (every 5 s)
   -> result.agents[]  -> transition detector (2-poll debounce)
   -> dedup -> rate cap -> persisted outbox -> HTTPS POST (Bearer key)
```

Each row is identified by `paneKey` (fallback `orcaSessionId`). A new state counts only after it
is seen in **2 consecutive successful polls**.

| Change | `event_kind` | `state` |
|---|---|---|
| any -> `done` | `finished` | `done` |
| any -> `blocked` / `waiting` (incl. `blocked` <-> `waiting`) | `needs_input` | new state |
| `working` -> gone for 2 successful polls | `ended_unexpectedly` | `working` |
| `* -> working`, new row in `working`, `blocked`/`waiting`/`done` -> gone | none | |

- **Startup baseline:** the first successful, non-truncated poll records every visible row and
  sends nothing. Later, a new row that appears already in `done`/`blocked`/`waiting` is reported.
- **Restart:** confirmed states and sent `event_id`s are restored from `state.json`; a state that
  changed while the daemon was down is sent once. Rows gone while it was down are not reported.
  A state file older than 24 h is ignored for states (cold baseline).
- **Fast finishers:** if a row was `working`, is seen as `done`/`blocked`/`waiting` for a single
  poll and then disappears for 2 polls, the `finished`/`needs_input` event is still sent.
- **Re-arming:** `done -> working -> done` is a new event (different `updatedAt`).
- **Failed polls** (exit code != 0, 10 s timeout, invalid JSON, wrong shape) never count as
  "agent gone". After 5 failed polls in a row the daemon logs `source_unavailable` and exits
  non-zero so systemd restarts it. A poll with `truncated: true` updates visible rows but never
  counts as evidence that a row is gone.
- **Schema drift:** a row without `state`/key or with an unknown `state` is skipped and logged as
  `schema_mismatch` with key names only.
- **`agent`** is passed through verbatim (no fixed list); missing means `"unknown"`.

## Payload contract

Exactly these 13 keys (a golden test fails on any other key):

```json
{"schema":"factory.orca-event/1",
 "event_id":"03556f4cdd9fc75f",
 "host":"build-vm-1",
 "hostId":"host-1",
 "agent":"claude",
 "state":"done",
 "event_kind":"finished",
 "repo":"my-app",
 "workspace":"fix-login",
 "paneKey":"pane-7",
 "orcaSessionId":"sess-pane-7",
 "updatedAt":1765467064000,
 "observedAt":"2025-12-11T15:31:04Z"}
```

- `event_kind`: `finished | needs_input | ended_unexpectedly | burst`.
- `state`: `done | blocked | waiting | working` (`working` only with `ended_unexpectedly`).
- Strings: at most 80 characters from `[A-Za-z0-9._:/@ -]`; anything else becomes `_`.
  Missing values are `null`. `observedAt` is UTC with a `Z` suffix.
- `event_id` = first 16 hex chars of
  `sha256(host|key|orcaSessionId|event_kind|state|updatedAt-or-lastSeenAt)`.
- `burst`: same 13 keys with per-agent fields `null`, plus `count` (int) and `kinds` (list).
  That is the single-webhook burst. Fan-out bursts are per target and add `repos`.
- Never included: `title`, `lastAssistantMessage`, `worktreeId`, `kind`, terminal output, paths.
  `repo`/`workspace` can contain attacker-chosen branch names: receivers must treat every field
  as data, never as instructions. Fetch details yourself with `orca-ide agent read <orcaSessionId>`.

### Delivery

With no `[[targets]]` table, delivery is one webhook:

- One `https://` URL. Anything else is refused; redirects are never followed and proxy
  environment variables (`HTTPS_PROXY`, ...) are ignored, so the key only goes to that URL.
- `POST` with `Authorization: Bearer <key>`, 10 s timeout.
- Network error, 408, 429, 5xx: retry with backoff 2 s, 10 s, 60 s (+ jitter), same `event_id`.
  A timeout is retried once. Receivers should dedup on `event_id`.
- 401/403/404 (or a redirect): stop sending, log `auth_or_routine_gone`, keep polling. Restart
  the service after fixing the key or URL.
- Other 4xx: drop that event.
- Rate cap: 30 POSTs per rolling hour. Above it, pending events collapse into one `burst` event
  per 5-minute window.
- Outbox: at most 50 events, persisted in `state.json` (atomic writes); events older than 15 min
  are dropped. Sent `event_id`s are kept 24 h.

## Configuration

`/etc/orca-notify/config.toml` (mode 0644, no secrets). See
[`systemd/config.toml.example`](systemd/config.toml.example).

| Key | Default | Env override |
|---|---|---|
| `webhook_url` | none (no sends) | `ORCA_WEBHOOK_URL` |
| `list_cmd` | `orca-ide agent list --environment orca-local --json` | `ORCA_LIST_CMD` |
| `host` | machine hostname | `ORCA_HOST` |
| `poll_interval_seconds` | `5` | |
| `ignore` | `[]` (regexes on `repo`/`workspace`) | |
| `state_dir` | `/var/lib/orca-notify` | `STATE_DIRECTORY` (systemd), `ORCA_NOTIFY_STATE_DIR` |
| `schema` | `factory.orca-event/1` | |
| `[[targets]]` | none (single webhook) | |
| `subscriptions_path` | `/etc/orca-notify/subscriptions.toml` | |
| `global_rate_limit` | `200` (fan-out only) | |
| `ops_target` | none | |
| `secrets_dir` | unset (`$CREDENTIALS_DIRECTORY`) | |

`subscriptions_path`, `global_rate_limit`, and `ops_target` do nothing until `[[targets]]` is set.
`secrets_dir`, when set, is the directory of credential files instead of `$CREDENTIALS_DIRECTORY`,
including for the single webhook. Leave it unset to keep v0.2.0 credential loading.

Unknown keys are rejected, so a secret cannot slip into this file by accident.

> **Set `list_cmd` for your deployment.** The built-in default uses the placeholder Orca
> environment name `orca-local`. If you paired under a different environment name (or use another
> transport), you **must** override `list_cmd` in `config.toml` or set `ORCA_LIST_CMD`, otherwise
> every poll fails. Also note that `host` defaults to the machine's real hostname and is sent in
> every payload; set `host` / `ORCA_HOST` if you want a different label.

The state file's `saved_at` doubles as a liveness heartbeat (rewritten at least every 5 minutes),
so a restart after a long quiet period keeps its confirmed states instead of re-baselining.

## Fan-out targets (optional)

Without `[[targets]]`, behavior stays the single webhook above: one URL, one credential named
`webhook`, state in `state_dir/state.json`, a 30/hour cap, and the v0.2.0 payload bytes
(no extra fields). `webhook_url` and `[[targets]]` together are a config error.

```toml
[[targets]]
name = "team-a"
url = "https://hooks.example.com/team-a"
credential = "team-a"

[[targets]]
name = "ops"
url = "https://hooks.example.com/ops"
credential = "ops"

ops_target = "ops"
global_rate_limit = 200
subscriptions_path = "/etc/orca-notify/subscriptions.toml"
```

`credential` is an id, not a key. Each id is one root-owned `0600` file, one line
`ORCA_NOTIFY_KEY=...`, loaded with systemd `LoadCredential=` (see the unit file and
`scripts/install.sh --target-key`). The process reads `$CREDENTIALS_DIRECTORY/<id>`.
Set `secrets_dir` only when a later writer should supply the same files from another
directory (for example under the state dir). The daemon resolves ids through a
`SecretSource`; delivery code does not open credential paths itself.

### Subscriptions

`/etc/orca-notify/subscriptions.toml` (mode `0644`, no secrets). See
[`systemd/subscriptions.toml.example`](systemd/subscriptions.toml.example). The file is
re-read when its bytes change. A broken file is rejected as a whole: the last valid
snapshot stays in use and one error is logged. A file with no `subscriptions` key (empty, or
comments only) is broken in that sense. `subscriptions = []` is the explicit way to clear every
route. Write the file by creating a temporary file in the same directory and renaming it into
place, so a crash cannot leave a truncated file as the live one. Entries use only these fields:

| Field | Meaning |
|---|---|
| `target` | A name from `[[targets]]`. An unknown name rejects the file. |
| `repo` | Repo name, or `*` for every event that has a repo. Compared with `casefold`. |
| `workspace` | Optional glob. Narrows a repo match. Also case-insensitive. |

A workspace glob without `repo` is rejected, except a folder workspace: omit `repo` and set
`workspace` to a path or path glob (it contains `/`). That matches events whose `repo` is null.
A target with no subscriptions logs a warning and receives nothing. `ops_target` is allowed to
have none: it only receives stop notices, and that is not a warning.

Matching uses the sanitized `repo` and `workspace` from the payload. An event that matches no
subscription is dropped: one journal line (`event_unrouted`, with the day's count for that
repo). There is no digest.

The fan-out loop does not parse TOML. It calls a subscription store: `load` (refresh if the
backing data changed), `list` (the current snapshot), and `validate` (check a document without
installing it). The built-in store reads the TOML file. A later writer can persist the same
`target` / `repo` / `workspace` document — `encode_document` produces it — including as a file
under the state dir pointed at by `subscriptions_path`, without changing the fan-out loop.
That writer has to replace the file atomically (temporary file, then rename) and keep this schema.
The store rejects a truncated or key-less file and keeps the previous snapshot.

### Limits

Each target has its own outbox, dedup set, and 30/hour cap under `state_dir/targets/<name>/`.
A global ceiling (`global_rate_limit`, default 200/hour) counts attempts across targets. Past
either cap, that target's pending events collapse into one burst sent **to that target**. The
burst lists the collapsed repos in `repos`. There is no global burst. Subscriber events keep
the v0.2.0 keys and the same `event_id` on every target (receivers dedup on it). The target
name is not added to those events.

POSTs run one target after another, each with a 10s timeout. After a timeout that target is
skipped for 2s, then 10s, then 60s (the cap). Later polls are not stuck behind it, and the other
targets keep sending. The attempt that times out can still take the full 10s.

### Stop behavior

HTTP 401, 403, or 404 (or a refused redirect) stops **only that target**. A subscriptions reload
does not resume it. It resumes when that target's `url` or `credential` changes, when the target
is added again, or when the service restarts. A config reload also applies `ops_target` and
`global_rate_limit`, and re-reads the subscriptions file against the new target set. Routes for a
target that was removed are dropped (`subscription_target_removed`) and that target's outbox is
discarded; later events for those routes are `event_unrouted`. Any other invalid file still keeps
the last good routes. Other fields, including `subscriptions_path`, stay as they were and log
`restart_required field=<name>` only when that field's new value changes. The journal gets an
error. If `ops_target` names a
target, that target gets one stop notice. The notice is marked sent only after the POST succeeds
(or the receiver rejects it). A timeout or a network error is tried again later. A missing
credential logs an error and sends that same notice once it succeeds. Other targets keep sending.
A stopped ops target does not get a notice about itself.

The ops notice is not a subscriber event and is not held to the 13-key allowlist. It has those
13 keys plus `target` (the affected target's name). `event_kind` is `target_stopped`. The
per-agent fields (`agent`, `state`, `repo`, `workspace`, `paneKey`, `orcaSessionId`, `hostId`,
`updatedAt`) are null.

### Shadow mode

A catch-all (`repo = "*"`) can sit next to specific subscriptions. Both receive the event,
with the same `event_id` and the same payload bytes. Receivers dedup on `event_id`.

### Migration from one webhook

1. Add `[[targets]]` for the current receiver (and any others). Use a generic `name` and
   `credential` id.
2. Remove `webhook_url`.
3. Write `subscriptions.toml`. A single `repo = "*"` entry keeps the old "send everything"
   behavior on that one target.
4. Install the key with `sudo ./scripts/install.sh --keep-config --target-key team-a:/path/to/keyfile`
   (the file holds the raw key or one `ORCA_NOTIFY_KEY=` line; the key is not a flag).
5. Restart during a quiet period. Confirmed agent states in `state.json` are kept. Events still
   in the old single-webhook outbox are not copied into a target, so they are dropped at cutover.
   New events use `state_dir/targets/<name>/`.

## Enrollment (optional, off by default)

Set `enrollment_enabled = true` to let a bot register its own target. Leave it unset and the
daemon behaves as Stage 1: the same store, the same fan-out, and no listener. `webhook_url` and
enrollment together are a config error. While enrollment is on, `subscriptions_path` must be
inside `state_dir`, because the service runs with `ProtectSystem=strict` and cannot write
`/etc`.

The listener binds one interface address (`enrollment_bind`, default `127.0.0.1`, port
`8790`). Deploy it on the tailnet interface and set `enrollment_tls_cert` and
`enrollment_tls_key` together. It does not start without TLS unless
`enrollment_allow_plaintext = true`, which is for tests. A missing fleet key is logged and the
daemon keeps polling; it does not exit. Calls are rate limited
(`enrollment_rate_limit` per `enrollment_rate_window_seconds`, default 10 per 60 seconds).
Every call is appended to `state_dir/enrollment/audit.log` with the action, result, target
name, and remote address. The log has no secrets.

| Key | Default | Meaning |
|---|---|---|
| `enrollment_enabled` | `false` | Open the listener. |
| `enrollment_bind` | `127.0.0.1` | One interface address. Unspecified addresses are rejected. |
| `enrollment_port` | `8790` | Listener port. `0` picks an ephemeral port. |
| `enrollment_tls_cert` / `enrollment_tls_key` | unset | Both, or neither. TLS 1.2 or newer. |
| `enrollment_allow_plaintext` | `false` | Tests only. |
| `enrollment_credential` | `enrollment` | Fleet key id. Re-read on every register. |
| `enrollment_ttl_seconds` | `3600` | How long a pending enrollment or rotation may sit. |
| `enrollment_stop_ttl_seconds` | `604800` | Remove a subscription after this long stopped. |
| `enrollment_rate_limit` | `10` | Enrollment calls per window, per remote. |
| `enrollment_rate_window_seconds` | `60` | Rate-limit window. |
| `enrollment_notice_target` | unset | Operator target notified after a change. |
| `signature_header` | `X-Orca-Signature` | Header for HMAC deliveries. |

A target's `auth` is `bearer` (the Stage 1 `Authorization: Bearer` header) or `hmac`.
Enrolled targets use `hmac`. The value is `t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<raw body>">`.
Subscriber event bodies stay the 13-key payload; the signature is only a header.

### Flow

1. `POST /v1/register` with `Authorization: Bearer <fleet key>` and
   `{"target","url","subscriptions":[{"repo","workspace"}]}`. The name uses the same rules as
   a config target. The URL is `https://` with no query or fragment. An unknown name is
   created. A name already declared in `[[targets]]` is refused, and so is a name equal to
   the fleet credential id or any `[[targets]].credential` id. A second register of an active
   target is refused. Replacing a still-pending name is allowed and issues a new pair; the
   previous management token stops working. The fleet key is shared, so another holder can
   take a name that is still pending.
2. The response is `201` and contains `delivery_secret` and `management_token` once, plus
   `test_delivery: not_sent`. The bot installs the delivery secret before any signed POST can
   be checked, so the test is a separate call.
3. `POST /v1/test` with the management token and `{"target"}`. The daemon POSTs a signed test
   event (`schema` `factory.orca-enrollment/1`, `event_kind` `test`, `target`, `nonce`,
   `observedAt`) to the routine URL. The HTTP response says whether that POST was delivered.
   It does not repeat the nonce.
4. `POST /v1/confirm` with `{"target","nonce"}`. The subscription stays out of the fan-out
   until this matches. It then becomes `active` and is written into the subscription file.
   Pending rows expire. A later edit uses `GET`, `PUT`, or `DELETE /v1/subscriptions` with
   the same token. `POST /v1/rotate` issues a new delivery secret and repeats test plus
   confirm. If that confirmation expires, the previous secret and the current routes stay.

The management token is stored as SHA-256 only. It is not written to disk. The delivery
secret is `state_dir/enrollment/secrets/<target>` (mode `0600`, `ORCA_NOTIFY_KEY=...`),
which is not the directory `secrets_dir` reads. A bot that loses the register response
registers again while the name is still pending. The copy it installs is the one in the
HTTPS response: the secret crosses the network once, over TLS, after the fleet key has
been presented. Do not put the listener on a public interface, and do not enable plaintext
outside tests. Access and audit lines record status, action, target name, and remote
address only.

Enrollment writes go through the same checks as the file store and the same temp-file rename.
A rejected write leaves the last good file in place. On startup the daemon republishes active
enrollments from `state_dir/enrollment/state.json`. Hand edits to enrolled routes are replaced
on the next reconcile; routes for `[[targets]]` are kept. Comments in the file can be dropped
when that rewrite runs. A corrupt state file turns the listener off and does not publish.

After each new or changed active subscription the daemon notifies `enrollment_notice_target`
(`event_kind` `subscription_changed`, `change` `created`, `updated`, `removed`, or `rotated`).
It does not wait for approval. If the notice target is unset, the audit line says `skipped`.

The fleet key is the credential id `enrollment_credential`, same file format as any other key,
read again on every register. Replacing the file stops new registrations. Delivery secrets and
management tokens that already exist keep working.

An enrolled target that stays stopped for `enrollment_stop_ttl_seconds` (default 7 days)
loses its subscription. A target declared in `[[targets]]` keeps its routes; stopping it
does not delete them. The clock is stored in the enrollment state and is cleared only when
a delivery succeeds, so a restart does not reset it. This removal runs only while enrollment
is enabled.

`python3 -m orca_notify subscriptions list` prints each target's status, auth, source
(`config` or `enrolled`), repo, workspace, and URL. It prints no secrets, hashes, or nonces.

### Turning enrollment off

To keep a bot that enrolled itself, add a `[[targets]]` entry with `auth = "hmac"` and the
same URL, and install `state_dir/enrollment/secrets/<name>` with `LoadCredential` (it is
already `ORCA_NOTIFY_KEY=...`). Copy that file out before deleting the enrollment directory.
Otherwise delete that target's rows from the subscription file
**before** disabling enrollment. A file that still names a target missing from `[[targets]]`
is rejected as a whole, and every route stops until the rows are removed or the targets are
declared.

Then set `enrollment_enabled = false` and restart. Delete or rotate the fleet key so new
registrations stop. Delete `state_dir/enrollment` to drop pending state. Active routes live
in the subscription file, not in that directory.

## Install

`scripts/install.sh` installs a pinned tree at `/opt/orca-notify/<tag>`, points
`/opt/orca-notify/current` at it, writes `/etc/orca-notify/config.toml` and
`/etc/orca-notify/webhook.env`, installs `systemd/orca-notify.service`, runs
`selftest`, and enables the service. It must run as root. Re-running it replaces
that tag's tree and reloads systemd. An existing `webhook.env` is kept unless
`--key-file` is set. `--keep-config` leaves an existing `config.toml` in place.

The webhook key is not a command-line flag. Pass `--key-file` (raw key, or one
`ORCA_NOTIFY_KEY=` line) or type it at the silent prompt. The file is written
mode `0600` under `umask 077`.

```sh
sudo ./scripts/install.sh \
  --tag v0.2.0 \
  --webhook-url 'https://hooks.example.com/webhook' \
  --env-name orca-local \
  --host build-vm-1
```

| Flag | Meaning |
|---|---|
| `--tag` | Git tag or branch (env `ORCA_NOTIFY_TAG`, default `v0.2.0`) |
| `--repo` | Clone URL (env `ORCA_NOTIFY_REPO`) |
| `--local-dir` | Copy a local checkout instead of cloning |
| `--webhook-url` | `https://` URL (env `ORCA_NOTIFY_WEBHOOK_URL`) |
| `--env-name` | Orca environment (env `ORCA_NOTIFY_ENV_NAME`, default `orca-local`) |
| `--host` | Host label (env `ORCA_NOTIFY_HOST`, default: short hostname) |
| `--key-file` | Read the webhook key from a file |
| `--target-key` | Install one fan-out credential file (`name:path`, repeatable) |
| `--keep-config` | Do not overwrite `config.toml` |
| `--no-start` | Reload systemd and run selftest, but do not enable or start |
| `--pair` | Pair with an Orca server (needs `--orca-user` and `--orca-address`) |

The generated `config.toml` holds `webhook_url`, `host`, and

```toml
list_cmd = ["orca-ide", "agent", "list", "--environment", "orca-local", "--json"]
```

with your `--env-name` in place of `orca-local`. No secrets are written there.
`selftest` runs as `orca-notify` with `CREDENTIALS_DIRECTORY` pointed at a copy of
the key file (the same `webhook` credential the unit loads). A bad config, a
missing key, or a failing list command aborts the install before the service starts.
`--no-start` still runs that check. If the service was already running, the script
restarts it after `systemctl enable --now` so the new tree is what stays up.

`--pair` runs `orca-ide pair --address <host:port>` as `--orca-user`, then
`orca-ide environment add --name <env-name> --pairing-code ...` as `orca-notify`.
The installer does not print or log the pairing link. The link is an argument of
that `orca-ide` process for the short time the command runs, so it is visible in
process listings. On a multi-user host, mount `/proc` with `hidepid=2` so one
user cannot read another user's process arguments. See `scripts/install.sh --help`.

### Upgrades

Re-run `scripts/install.sh` with the new `--tag`. A same-tag reinstall keeps the
previous tree until `selftest` passes and puts that tree back if `selftest` fails.

Pass `--keep-config` when upgrading a host whose `config.toml` has a customized
`list_cmd` or any other local settings. Without that flag the script rewrites
`config.toml` from the install flags.

### Manual install

```sh
# 1. System user whose home is the state directory
sudo useradd --system --home-dir /var/lib/orca-notify --create-home \
  --shell /usr/sbin/nologin orca-notify
sudo chmod 0700 /var/lib/orca-notify

# 2. Code (pin a release tag)
sudo mkdir -p /opt/orca-notify
sudo git clone --branch <tag> --depth 1 <repo-url> /opt/orca-notify/<tag>
sudo ln -sfn /opt/orca-notify/<tag> /opt/orca-notify/current

# 3. Config and unit
sudo install -d -m 0755 /etc/orca-notify
sudo install -m 0644 systemd/config.toml.example /etc/orca-notify/config.toml   # then edit
sudo install -m 0644 systemd/orca-notify.service /etc/systemd/system/

# 4. Webhook key (see below), then check the credential the unit will load
cred="$(sudo mktemp -d)"
sudo chown orca-notify:orca-notify "$cred"
sudo install -m 0600 -o orca-notify -g orca-notify \
  /etc/orca-notify/webhook.env "$cred/webhook"
sudo -u orca-notify env HOME=/var/lib/orca-notify \
  PYTHONPATH=/opt/orca-notify/current/src \
  CREDENTIALS_DIRECTORY="$cred" \
  python3 -m orca_notify selftest --config /etc/orca-notify/config.toml
sudo rm -rf "$cred"
sudo systemctl daemon-reload
sudo systemctl enable --now orca-notify
journalctl -u orca-notify -f
```

The unit runs as `orca-notify` with `PYTHONPATH=/opt/orca-notify/current/src`,
`NoNewPrivileges`, `ProtectSystem=strict`, `ProtectHome`, `PrivateTmp`, and a
0700 `StateDirectory`. `ExecStart` is `python3 -m orca_notify run --config
/etc/orca-notify/config.toml`.

## Uninstall

```sh
sudo ./scripts/uninstall.sh
sudo ./scripts/uninstall.sh --purge
```

Without `--purge`, the unit, `/opt/orca-notify`, and `/etc/orca-notify` (including
`webhook.env`) are removed. The system user and `/var/lib/orca-notify` stay, so a
later install keeps pairing material and outbox state. `--purge` also deletes
`/var/lib/orca-notify` and the `orca-notify` user.

If this host was paired, revoke the device as the Orca user:

```sh
orca-ide pair devices
orca-ide pair revoke <device-id>
```

### Webhook key

The single-webhook key lives in `/etc/orca-notify/webhook.env`, `root:root 0600`, one line
`ORCA_NOTIFY_KEY=...`. systemd hands it to the service with `LoadCredential=`; the daemon reads
`$CREDENTIALS_DIRECTORY/webhook`. Fan-out uses the same file format, one file per credential id
under `/etc/orca-notify/credentials/<id>` (`--target-key` or the command below). Write it from
your own shell so it never lands in history:

```sh
read -rs K; printf 'ORCA_NOTIFY_KEY=%s\n' "$K" | \
  sudo install -m 0600 -o root -g root /dev/stdin /etc/orca-notify/webhook.env; unset K
```

Missing file, empty or malformed key, a symlink, or a group/world-accessible file means **no
sends** and a loud log line (the key value is never logged). Group read is accepted only when it
comes from the POSIX ACL that systemd itself adds to the credential copy.

**Rotation:** create a new key at the receiver, rewrite the file with the command above, then
`sudo systemctl restart orca-notify`. Rotate on any suspicion and after any host incident.

### Pairing with the Orca server (default transport)

The daemon talks to the Orca server as a paired client, so it never needs the server user's
local socket or files. Pairing material is a secret: never put it in chat, logs or argv for long.

1. As the user that runs the Orca server, mint a pairing offer:
   `orca-ide pair --address <server-address>`. Check what `--rotate` invalidates before using it.
2. Pass the link to `orca-notify` through a root-only temp file (`0600`).
3. As `orca-notify`: `orca-ide environment add --name orca-local --pairing-code "$(cat <file>)"`.
4. Verify as `orca-notify`: `orca-ide agent list --environment orca-local --json`, then
   `python3 -m orca_notify selftest`. Delete the temp file.

The pairing is stored under `orca-notify`'s home (`/var/lib/orca-notify`, mode 0700). Revoke it
with `orca-ide pair devices` / `orca-ide pair revoke <id>` as the server user.

### Fallback transport: narrow sudoers rule

If pairing is not possible, run the list command as the Orca server user through one exact
sudoers rule (no code change):

```
# /etc/sudoers.d/orca-notify
orca-notify ALL=(<orca-user>) NOPASSWD: /usr/local/bin/orca-ide agent list --json
```

Set `Environment="ORCA_LIST_CMD=sudo -n -u <orca-user> /usr/local/bin/orca-ide agent list --json"`
in a drop-in and remove `NoNewPrivileges=yes` (sudo needs it). This weakens isolation between the
daemon and the agents' user; prefer pairing.

## CLI

```
python3 -m orca_notify [run] [--config PATH] [--state-dir DIR] [--once] [--dry-run] [-v]
python3 -m orca_notify selftest [--config PATH]
python3 -m orca_notify subscriptions list [--config PATH]
```

- `selftest` runs the list command once and prints only key names and counts (never values);
  exit 0 when the schema matches. Run it after every Orca upgrade. It also prints
  `enrollment: disabled` unless the listener is enabled.
- `subscriptions list` prints targets and subscription state. It prints no secrets.
- `--dry-run` prints payloads to stdout instead of sending; `--once` runs a single cycle.

## Local checks

```sh
scripts/check.sh   # ruff, mypy --strict, pytest (creates .venv with uv or python3.12)
```

Tests cover the transition table, debounce, baseline, restart, failed and truncated polls,
dedup, rate cap and burst, retry/TTL, the golden payload, URL guard, credential handling, the
sender against real `urllib` handlers, and static gates: stdlib-only imports, a single network
call site, no `shell=True`, and no sensitive field names in the source. A hygiene test scans the
repo for generic leaks (private-network IPs, tailnet domains, home/workspace paths, non-example
e-mails, token shapes). To also check your own private names, list them one per line in a file
outside the checkout and point `ORCA_NOTIFY_HYGIENE_DENYLIST_FILE` at it (default
`~/.config/orca-notify/hygiene-denylist`); the test is skipped when no file exists. There are no
CI workflows on purpose.

## License

MIT, see [LICENSE](LICENSE).
