# Changelog

## 0.4.0 (unreleased)

Optional enrollment listener. It is off unless `enrollment_enabled = true`. With it off, delivery
stays the v0.3.0 fan-out (or the single webhook when there are no `[[targets]]`).

- `POST /v1/register` takes a fleet enrollment key and may create a target. The daemon writes that
  target's delivery secret as a root `0600` `ORCA_NOTIFY_KEY=` file under
  `state_dir/enrollment/secrets/`, separate from `secrets_dir`. The management token is stored
  only as a SHA-256 and is returned once in the HTTPS response. A name equal to the fleet
  credential id or any target credential id is refused.
- The subscription stays pending until the bot installs the delivery secret, `POST /v1/test`
  receives a signed test event, and `POST /v1/confirm` repeats that nonce with the management
  token. Unconfirmed enrollments expire. The same test and confirm repeat on delivery-secret
  rotation; if that confirmation expires, the previous secret and routes stay.
- Each POST to an enrolled target is signed `t=<unix>,v1=<hex HMAC-SHA256 of "<t>.<body>">`.
  The header defaults to `X-Orca-Signature` and is configurable. `auth = "bearer"` is unchanged.
- With the management token a bot can list, change, and remove its own subscriptions and rotate
  its delivery secret. Enrollment writes use the same validation as the file store and the same
  temp-file rename. An invalid write keeps the last good snapshot.
- Every enrollment call is audited without secrets, and calls are rate limited. After each new
  or changed subscription the daemon notifies `enrollment_notice_target`. It does not wait for
  approval. An enrolled target that has been stopped for `enrollment_stop_ttl_seconds`
  (default 7 days) loses its subscription. Targets declared in `[[targets]]` keep their routes.
  That removal runs only while enrollment is enabled. The fleet key is
  re-read on every register; rotating it blocks new registrations and leaves existing secrets
  and tokens valid.
- `orca-notify subscriptions list` prints targets and subscription state and no secrets.
- While enrollment is on, `subscriptions_path` must be inside `state_dir`. The listener binds
  one interface address (default `127.0.0.1:8790`) and starts only with TLS, or with
  `enrollment_allow_plaintext` for tests.

## 0.3.0 (unreleased)

Optional per-subscriber delivery. With no `[[targets]]` table, delivery stays the v0.2.0
single webhook: same payloads, state file, rate cap, and credential id `webhook`.

- `[[targets]]` plus a subscriptions file (`target`, `repo`, `workspace`). The fan-out loop
  reads a store (`load`, `list`, `validate`); the built-in store is the TOML file, reloaded
  when its contents change (a content hash, so a same-tick rewrite is not missed). An invalid
  file is kept out and the last valid snapshot stays.
- Each target has its own 30/hour cap, outbox, and dedup state under `state_dir/targets/<name>/`.
  A global ceiling (default 200/hour) collapses overflow into a per-target burst that lists the
  repos. Unmatched events are dropped with one journal line and a daily count by repo.
- HTTP 401/403/404 stops only that target. A subscriptions reload does not resume it; a changed
  `url` or `credential`, or adding the target again, does. The ops notice is sent once the POST
  succeeds. A missing credential sends that notice too. Repo and workspace matching is
  case-insensitive. An empty or comment-only subscriptions file is rejected. After a timeout a
  target is skipped for a growing interval (capped at 60s) so it does not stall the others.
  A config reload updates the known targets, `ops_target`, and `global_rate_limit`. Other fields
  log `restart_required` and keep the running value. A new or changed ops target is told about
  targets that are already stopped. Removing a target drops its routes and outbox instead of
  rejecting the subscriptions file. `restart_required` is logged again only when that field's
  value changes. A resumed target is reported to ops again if it later stops.
- One root `0600` credential file per target via systemd `LoadCredential`. `SecretSource`
  resolves the id; `secrets_dir` can point that at a directory a later writer owns. No secrets
  in TOML, argv, or logs.

## 0.2.0

Single-webhook daemon. That path is what runs when `[[targets]]` is not set.
