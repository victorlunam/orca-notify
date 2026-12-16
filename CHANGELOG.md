# Changelog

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
