# Changelog

## v0.5.3 — 2026-12-14

Packaging-only release. No CLI behavior changes from v0.5.2.

- Renamed the npm package to `@wusende/buslet`; the registry rejects unscoped
  `buslet` as too similar to the existing `buble` package.
- `scripts/npm-pack.sh` can pull release assets through a mirror with
  `BUSLET_RELEASE_BASE` when `github.com` is unreachable, and documents the
  scoped package name in its staged-package check.

## v0.5.2 — 2026-12-14

First crates.io / npm release. No CLI behavior changes from v0.5.1.

- Added `cargo install buslet` and `npm install -g @wusende/buslet` packaging.
- Added a tag-driven release workflow: Linux x64/arm64 and macOS x64/arm64
  binaries, GitHub Release assets, crates.io and npm trusted publishing.
- Added `docs/publishing.md` and the agent skill at `skills/buslet/SKILL.md`.

## v0.5.1 — 2026-12-14

First public release. Includes security hardening from the pre-release audit.

- `runner kill <dispatch>` now stops only that dispatch; it used to iterate the
  whole live snapshot and kill every runner in the database.
- Reject runner PIDs/PGIDs below 2 and avoid integer casts that could turn a
  corrupt imported PID into `1` (`kill(-1, SIGKILL)` signals every process the
  user can reach).
- `import` drops `runner_pid`/`runner_pgid` for live dispatches; `task abort`
  only affects the current active dispatch, so an old attempt cannot fail a
  newer one.
- A dispatch has a single runner slot: two concurrent `task exec` calls can no
  longer spawn two runners for the same dispatch.
- Do not chmod a pre-existing database parent directory (previously
  `--db ./bus.db` could turn the current project directory into `0700`).
- Human output escapes control characters in task titles, notes, runner logs
  and terminal sequences (CSI/OSC/DCS), not just message bodies.
- The opencode runner no longer receives the task title as `--title`; title and
  spec stay in the stdin prompt and out of `/proc/<pid>/cmdline`.
- Lease reaping no longer requeues a dispatch when the kill was skipped because
  the caller is inside the runner's own process group.

## v0.5.0 — 2026-12-14

Internal pre-release; not published. Superseded by v0.5.1 (it contains the
P0 runner-kill and PID-validation bugs listed above).

A local SQLite message and task bus for multiple coding-agent CLIs. No daemon,
no network, no server: most commands open the database, run one transaction,
and exit.

- Messages: `send` / `inbox` / `ack` / `reply` / `release` / `touch`, with
  at-least-once claims, leases, retry/dead-letter handling and idempotent
  dedupe keys.
- Broadcast and groups: `@all`, `@group:<name>`, per-recipient messages.
- Request/reply: `request` / `await`, with a timeout that leaves the request
  queued and does not kill anything.
- Tasks: `task create/list/show/claim/run/exec/await/result/log/heartbeat/
  retry/assign/done/fail/release/cancel`, attempt-scoped dispatch IDs, stale
  dispatch fencing, and persisted runner/cwd/lease/timeout settings.
- Runner supervision: background `opencode` / `claude` / `codex` runners via
  `setsid`, process-group termination on cancel/fail/lease expiry, soft
  deadlines (mark `overdue`) and optional hard timeouts (SIGTERM, then
  SIGKILL), live `runner list` / `runner kill`.
- Operations: `status` / `log` / `who` / `watch` / `gc` / `export` / `import` /
  `backup` / `doctor`.
- Stable `--json` output, documented exit codes, schema v7 with migrations from
  v1 through v6.
- 4 unit tests and 65 integration tests covering concurrent claims, lease
  recovery, task dispatch/heartbeat/retry/run/await/timeout, broadcast,
  request/reply, export/import and schema migrations.
