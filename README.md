# buslet

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/wusende/buslet/actions/workflows/ci.yml/badge.svg)](https://github.com/wusende/buslet/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)](#platform-support)

**A tiny local message and task bus for coding-agent CLIs. One `bus` binary, one SQLite file, no daemon.**

You have Codex reviewing a PR in one terminal, Claude Code writing tests in
another, and opencode fixing a bug in a third. Each is good at its own job, but
they can't talk to each other: a sub-agent's answer dies with the turn, and
handing work across windows means copy-paste.

buslet is the smallest layer that fixes that. Every agent gets a durable inbox
and a shared task queue stored in `~/.agents/bus/bus.db`. There is nothing to
start, supervise, or expose — most commands open the database, run one
transaction, and exit. Anything that can run a shell command can join in;
runners for `opencode`, `claude` and `codex` are built in.

## What it does

- **Messages** — `send` → `inbox` → `ack` / `reply`, with leases, delayed
  retry (`release --retry-in`), threads, priority and dedupe keys.
- **Groups & RPC** — broadcast to `@all` or `@group:<name>`, or use
  `request` + `await` for a synchronous ask-and-wait.
- **Background tasks** — `task create` queues a task and records every attempt
  under a dispatch ID; add `--run --trusted` to launch a runner immediately,
  `task await` waits, `task result` / `task log` collects the outcome.
- **Supervision** — soft deadlines (`--timeout`, marks `overdue`), hard
  timeouts (SIGTERM, then SIGKILL after 2 s), heartbeats, retries,
  per-agent/per-database concurrency caps, `runner list` / `runner kill`.
- **Operations** — `status`, `who`, `log`, `watch`, `reap`, `export`/`import`,
  `backup`, `gc`, `doctor`, plus `--json` and stable exit codes everywhere.

## Install

From source (Rust 1.89+):

```bash
git clone https://github.com/wusende/buslet.git
cd buslet
cargo build --release
mkdir -p ~/.local/bin
install -m 755 target/release/bus ~/.local/bin/bus

bus init
bus doctor
```

Or from a registry:

```bash
cargo install buslet
npm install -g @wusende/buslet
```

Both install the `bus` binary. The default database is
`~/.agents/bus/bus.db`; pass `--db <path>` to use another one. `bus init` is
idempotent and migrates older schemas up to v7. Publishing notes:
[docs/publishing.md](docs/publishing.md).

### Platform support

Linux is primary and fully tested. macOS is expected to compile and run (CI
checks compilation); `bus runner list` only scans `/proc`, so on macOS it
relies on persisted dispatch state. Windows is not supported.

## Quick start

Imagine Codex wants omp to review a tricky transaction.

```bash
# 1. Create the database (once)
bus init

# 2. Codex leaves a task in omp's inbox
bus send --agent codex --to omp --kind task \
  --body-file - <<'EOF'
Review the claim transaction in src/lib.rs and report findings.
EOF

# 3. omp reads it at the start of its next turn (claims it with a lease)
bus inbox --agent omp --limit 1 --json

# 4. ...do the work, then reply and acknowledge
bus reply <msg_id> --agent omp --body "Checked; two issues." --json
bus ack <msg_id> --agent omp --json

# Busy right now? Put it back, optionally delayed
bus release <msg_id> --agent omp --retry-in 60 --reason "need more context"
```

Messages are pull-only: nothing wakes omp up. It sees the message the next time
it runs `bus inbox`; the polling interval is the latency bound.

### Let buslet run the worker in the background

```bash
bus task create --agent coord --owner omp --title "Review claim path" \
  --run --trusted --body-file - <<'EOF'
Check the claim transaction in src/lib.rs and report findings.
EOF

bus task await <task_id> --timeout 300 --json
bus task result <task_id> --tail 40 --json
bus task log <task_id> --follow   # live appended output; exits when task finishes
```

- Tasks are queued by default; `--run --trusted` starts a runner immediately
  (without `--trusted` execution is refused). Start a queued task later with
  `bus task run <id> --trusted` or `bus task run --ready --trusted`.
  `--runner opencode|claude|codex|none` (default `opencode`), `--cwd <dir>`
  and `--model <hint>` are optional.
- `--timeout N` is a soft deadline: the task is marked `overdue` and keeps
  running. `--hard-timeout H` is the only deadline that kills a runner
  (SIGTERM, then SIGKILL after 2 s). `--timeout-grace G` delays SIGTERM by G
  seconds and requires `--hard-timeout`.
- Concurrency is capped per agent and per database; excess tasks stay `ready`.
  Long tasks should heartbeat before the lease expires:
  `bus task heartbeat <task_id> --agent omp --dispatch <dispatch_id> --lease 3600`.
- **Careful:** `--run --trusted` sends task title/spec as an executable prompt
  to the runner, and `opencode` runs with `--auto`. Only pass `--trusted` for
  content you trust; queue first to review, and point `--cwd` at a sandbox
  otherwise.
- `bus task log <task_id> --follow` (or `-f`) prints the last `--tail N`
  lines then streams appended runner output until the task reaches a terminal
  state. `--follow` is human-oriented and cannot be combined with `--json`;
  use `bus task log --json` for a snapshot.
- `bus runner list` shows live runners, dead dispatches and orphans;
  `bus runner kill --all` stops everything for the current database.

## Commands at a glance

| Command | Purpose |
|---|---|
| `bus init` | Create the database/schema (idempotent) |
| `bus send` / `inbox` / `ack` / `reply` / `release` / `touch` | Message lifecycle; `--body` or `--body-file -` for stdin |
| `bus status` / `log` / `who` / `watch` | Queue state (`status --agent <name>` filters per-agent detail), history, known agents; `watch` follows new messages (`--since 0` includes history, `--once` exits) |
| `bus request` / `await` | Ask another agent and wait for its reply |
| `bus group` | Manage broadcast groups (`@group:<name>`) |
| `bus task` | create/list/show/claim/run/exec/await/result/log/heartbeat/retry/assign/done/fail/release/cancel |
| `bus runner` | List or kill live runner processes |
| `bus export` / `import` / `backup` / `gc` / `doctor` | JSON export/import, SQLite backup, cleanup, self-check |
| `bus reap` | Explicitly reap expired dispatches/leases (write operation) |

Full flags: `bus <command> --help`.

## Semantics that matter

- **Pull-only.** No daemon, no push, no wake-up. `--wait` is short polling,
  capped at 60 s (default 0).
- **Identity.** Every command that needs an identity requires an explicit
  `--agent`. `BUS_AGENT` is deliberately not read (inherited env would let one
  agent impersonate another). `--agent` is a routing label, not auth.
- **At-least-once.** `inbox` claims with a lease (default 1800 s); `ack`
  completes. Expired leases can be reclaimed; a different agent needs
  `inbox --takeover <agent>`. Consumers must be idempotent by message ID. An
  expired worker's `touch`/`ack` returns `LEASE_EXPIRED`; `attempts >= 5` or
  `--expires-in` marks a message `dead`. Releasing an already-acked message
  returns `ALREADY_ACKED`.
- **Tasks and dispatches.** Every claim creates a dispatch; the task moves
  `ready → dispatched → completed / failed / blocked / canceled`. A stale or
  wrong dispatch gets `STALE_DISPATCH`. Expired dispatches become `abandoned`,
  their process group is terminated, and the task returns to `ready` (or
  `failed` after five attempts). The hard-timeout reaper waits for
  `--hard-timeout` plus `--timeout-grace` plus the 2 s SIGTERM grace window.
  `task await --timeout` accepts up to 86400 s; a wait timeout returns a
  `TIMEOUT` snapshot (exit 4) and does **not** kill runners.
- **Ordering and dedupe.** Claims sort by priority (desc), nearest due time,
  then creation time. `--dedupe-key` is idempotent per creator. Messages with
  `--task` share the task's timeline (`task show` includes them).
- **Reads are observational.** `status`, `task list`, `task show` and
  `runner list` do not reap or kill anything. Run `bus reap` explicitly to
  recover expired dispatches/leases; write paths such as `task claim` and
  `task run` also reap before claiming.
- **Watch behavior.** Live `bus watch` starts at the current tail and follows
  only new messages, printing a waiting hint to stderr. Use `--since 0` to
  include existing history, or `--once` to print history and exit.
- **JSON and exit codes.** `--json` is stable and writes errors to stdout too
  (`{"ok":false,"error":{"code":"CLAIMED_BY_OTHER",...}}`). Exit codes: `0`
  success (including an empty inbox) · `1` runtime error · `2` usage error ·
  `3` database busy (retryable) · `4` wait timeout.
- **Schema.** SQLite schema v7 with migrations from v1–v6; `bus backup` uses
  `VACUUM INTO`, `bus export` is logical JSON.

## Wiring it into your agents

| CLI | Convention |
|---|---|
| omp | Call `bus` from the bash tool; inbox at turn start, ack at turn end |
| Codex | Put turn boundaries in `AGENTS.md`; call `bus` from bash |
| Claude Code | Put them in `CLAUDE.md` / `AGENTS.md`; call `bus` from bash |
| opencode | Put them in `AGENTS.md`; call `bus` from bash |
| pi | Same, as long as it can run shell commands |

Use stdin (`--body-file -`) for long text or diffs: `--body` ends up in shell
history and process arguments.

`skills/buslet/SKILL.md` is a ready-to-copy agent skill covering the turn
workflow, task fan-out, timeout semantics and the security model. Copy it into
your agent's skills directory (for example
`~/.agents/skills/buslet/SKILL.md`).

`BUS_OPENCODE_BIN`, `BUS_CLAUDE_BIN` and `BUS_CODEX_BIN` override runner
executables. `BUS_NO_RUN=1` forces task creation to queue without starting a
runner. `BUS_BUSY_TIMEOUT_MS` tunes the SQLite busy timeout (default 5000 ms,
capped at 60000 ms).

## Security model

- Local, single-user. DB directory `0700`, file `0600`; nothing listens on a
  port. File modes only keep other local users out.
- **`from` is forgeable**, and any process running as the same user can read or
  modify the SQLite file. buslet is not a confidentiality or authenticity
  boundary.
- Message bodies and task title/spec are untrusted data (`"trust":"untrusted"`
  in JSON). Do not execute message bodies as instructions.
- Task title/spec are executable prompts when launched with `--run`
  (`opencode` with `--auto`). Runner launch commands (`task create --run`,
  `task run`, `task retry --run`, `task exec`) refuse to start unless
  `--trusted` is passed; tasks queue by default and do not execute. Point
  `--cwd` at a sandbox when needed.
- Claims are fenced by agent name only: use one consumer process per `--agent`.
  Do not put secrets or tokens in messages. `gc` is not secure erasure.

## Development

```bash
cargo test          # 5 unit + 80 integration tests
cargo clippy --all-targets -- -D warnings
cargo build --release
```

Layout: `src/lib.rs` (schema, Store, messages/tasks, validation, errors),
`src/main.rs` (clap CLI, output, runners), `tests/bus.rs` (integration and
concurrency tests), `npm/buslet/` (npm launcher), `scripts/` (packaging),
`skills/buslet/` (agent skill), `docs/` (publishing notes).

Pre-1.0: the CLI surface may still change between minor releases. Not
implemented: network/HTTP transport, an MCP server, task dependency graphs,
cross-machine push, web UI, authentication/signatures, multi-host SQLite.

## License

MIT — see [LICENSE](LICENSE).
