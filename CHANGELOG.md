# Changelog

## v0.7.0 — 2026-12-27

- Added executions: batches of tasks and messages. `bus execution create`
  starts one; `task create`, `send` and `request` take `--execution <id>`;
  and `bus execution show` (the latest batch, or `<id>`) lists every agent
  with its status, the task it is on, its last output or message, and when
  that was. Statuses are `running`, `overdue`, `lost` (dispatched but the
  runner is gone), `queued`, `done`, `failed` and `idle`. `bus execution
  list`, `task list --execution` and `log --execution` narrow to a batch;
  replies and messages sent with `--task` join the batch on their own.
- Schema v8 migrates v7 databases the next time `bus init` runs. The
  migration is one-way: back up first with `bus backup`. Binaries older than
  v0.7.0 refuse a v8 database with `SCHEMA_TOO_NEW`.
- The supervisor buslet starts for a runner no longer writes its own
  `executed <dispatch>` line into the task log, so the log ends with the
  runner's output.
- `task show`, `task list` and `task await` now decide `alive` /
  `runner_alive` the same way as `runner list`. On macOS, which has no
  `/proc`, they reported `false` for a running runner, so a coordinator could
  mistake a live task for a dead one.
- A runner whose dispatch could not be recorded after launch is now released
  back to the queue. The task used to stay `dispatched` with no runner until
  its lease expired.
- `bus gc` now also prunes runner logs: logs of finished tasks older than
  `--logs-older-than-days` (default 30), and every log of a task it deleted.
  Finished tasks are kept unless `--tasks-older-than-days N` is given, because
  deleting a task frees its `--dedupe-key` for reuse.

## v0.6.2 — 2026-12-23

- `task list --compact --json` now also drops the latest dispatch's `result`
  and `note` (a copy of the task result and failure reason). Compact listings
  kept the full payload through `dispatch.result`, so a page of finished tasks
  was still hundreds of kilobytes.
- Added `bus task await --require-started`: fails immediately with
  `NOT_STARTED` (exit 1) when an awaited task has never been dispatched,
  instead of waiting out the timeout window. Use it after `task create --run`;
  leave it off when queued tasks are picked up by another worker (`task
  claim`, `--runner none`). The default behaviour is unchanged.
- `bus task list --active` lists only in-flight tasks (`ready` or
  `dispatched`), so finished tasks from earlier runs stay out of the way.
  `--state` can now be repeated to match several states.
- Added `bus task list --since <window>` (`30s`, `5m`, `2h`, `3d`; a bare
  number is seconds) to list only tasks created inside the window. It
  combines with `--active`, `--state` and `--agent`.
- Added `install.sh` (modelled on cnav's): one-line install of the prebuilt
  `bus` from GitHub Releases into `~/.local/bin`, sha256-verified and
  smoke-tested before it replaces an existing install, then `bus init` and
  `bus skill install`. Supports `--prefix`, `--version`, `--no-skill`,
  `--uninstall [--purge]` and the `BUSLET_RELEASE_BASE` mirror prefix. The
  documented mirror example is now `https://gh-proxy.com` (`ghfast.top` no
  longer resolves).

## v0.6.1 — 2026-12-15

- Added `bus skill`, `bus skill install` and `bus skill uninstall`: the
  installed binary embeds `skills/buslet/SKILL.md`, installs/removes it under
  `~/.agents/skills/buslet`, and links/unlinks existing Claude Code / Codex /
  opencode skill directories. Real directories that were not created by
  install are left untouched.
- Added `scripts/install-skill.sh` for source checkouts and documented quick
  skill install in both READMEs.

## v0.6.0 — 2026-12-14

- `task create` now queues by default; pass `--run` to launch a runner
  immediately (`--no-run` is kept as a compatibility flag). Human output now
  prints the task ID and a `bus task run <id>` hint.
- Human-readable `inbox`, `log`, `watch` and `task show` output now includes
  message ULIDs, so messages can be acked/replied to without `--json`.
- `status --agent <name>` filters pending/claimed detail to one agent.
- `release` on an already-acked message returns `ALREADY_ACKED` (exit 1)
  instead of silently succeeding.
- Request/await timeout errors now consistently report `retryable:false`.
  `task result` no longer prints the same output tail twice in human output.
- The first message in a fresh database no longer warns about an unknown
  recipient; later messages to an agent with no history still warn.
- Docs/examples: removed the unusable `--model example/model` placeholder and
  documented the default queue behavior and `--run`.
- Runner launches (`task create --run`, `task run`, `task retry --run`,
  `task exec`) now require `--trusted`: task title/spec is an untrusted prompt
  sent to an auto-approving runner, so execution is refused by default.
- Hard-timeout reaper now waits for `--hard-timeout` + `--timeout-grace` + the
  2 s SIGTERM grace window, matching the runner supervisor instead of killing
  as soon as `--hard-timeout` elapses.
- `status`, `task list` and `runner list` are now pure reads; expired dispatches
  are reaped explicitly with the new `bus reap` command (write paths such as
  `task claim`/`task run` still reap before claiming).
- Runner process discovery validates the canonical `bus` executable, the exact
  internal argv shape, zombie/dead process state, and process start time vs
  dispatch creation time; persisted PID/PGID liveness rejects zombies and
  reused pre-dispatch PIDs. `runner kill` reports post-kill liveness.
- `watch` live mode prints a waiting hint to stderr (`watching for new messages
  after seq N`) and `watch --once` on an empty inbox prints `no messages`;
  `--since 0` includes history.
- `task await --timeout` now accepts up to 86400 s instead of 600 s.
- `task_fail` accepts result-sized reasons (up to 64 KiB), so a long runner
  output tail no longer leaves a timed-out task stuck in `dispatched`.
- SQLite busy timeout can be tuned with `BUS_BUSY_TIMEOUT_MS` (default 5000,
  max 60000).
- Added `bus task log <id> --follow` (`-f`) to print the initial tail and
  stream appended runner output until the task reaches a terminal state
  (human output; not combinable with `--json`).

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
