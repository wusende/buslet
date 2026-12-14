# buslet

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/wusende/buslet/actions/workflows/ci.yml/badge.svg)](https://github.com/wusende/buslet/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)](#platform-support)

A small local SQLite message and task bus for coding-agent CLIs. One binary, no
daemon, no ports: most commands open the database, run one transaction, and
exit; `watch`, `await` and `task exec` stay resident by design. Agents
coordinate by polling a shared queue instead of being wired together.

Works with anything that can run a shell command — opencode, Claude Code,
Codex, omp, pi, or your own script. Runners for `opencode`, `claude` and
`codex` are built in.

## Why

Agent CLIs are good at running commands and bad at talking to each other. They
have no shared event loop, no sockets, and a sub-agent's output usually dies
with the parent turn. buslet is the smallest layer that fixes that:

- **A durable inbox per agent.** Messages survive process restarts and turn
  boundaries.
- **Honest delivery semantics.** `inbox` claims with a lease, `ack` completes,
  expired leases are recoverable, and consumer logic is expected to be
  idempotent by message ID.
- **Tasks with attempts.** A task can be dispatched more than once; stale
  workers are fenced by dispatch IDs instead of silently "completing" someone
  else's work.
- **No service to operate.** SQLite is the queue. There is nothing to start,
  supervise, or expose.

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

From registries, once published:

```bash
cargo install buslet
npm install -g @wusende/buslet
```

Both install a `bus` binary. Release/publishing setup: [docs/publishing.md](docs/publishing.md).

The default database is `~/.agents/bus/bus.db`; pass `--db <path>` to use
another one. `bus init` is idempotent and migrates older schemas up to v7
(v1–v3 migrations are covered by tests).

### Platform support

Linux is the primary and tested platform. macOS is expected to compile and run
(CI only checks compilation there); the live runner process view
(`bus runner list`) only scans `/proc`, so on macOS it relies on persisted
dispatch state. Windows is not supported.

## Quick start

```bash
bus init

# Codex hands omp a task
bus send --agent codex --to omp --kind task \
  --body-file - <<'EOF'
Review the claim transaction in src/lib.rs and report findings.
EOF

# omp consumes it inside its own turn
bus inbox --agent omp --limit 1 --json

# ...do the work, then reply and acknowledge
bus reply <msg_id> --agent omp --body "Checked; two issues." --json
bus ack <msg_id> --agent omp --json

# Can't handle it right now? Return it to the queue, optionally delayed.
bus release <msg_id> --agent omp --retry-in 60 --reason "need more context"
```

Messages are only visible when the recipient runs `bus inbox`. There is no
push and no wake-up: the polling interval is the latency bound.

### Background tasks

`task create` creates a task, claims it, and starts a runner CLI in the
background:

```bash
bus task create --agent coord --owner omp --title "Review claim path" \
  --model example/model --body-file -

bus task await <task_id> --timeout 300 --json
bus task result <task_id> --tail 40 --json
bus task log <task_id> --tail 100
```

- `--runner opencode|claude|codex`, `--cwd <dir>`, `--model <hint>`.
- `--no-run` (or `--runner none`) only queues; `bus task run <id>` or
  `bus task run --ready` resumes queued work.
- `--timeout N` is a soft deadline: the task is marked `overdue`, the runner
  keeps running. `--hard-timeout H` is the only deadline that kills the runner
  automatically (SIGTERM, then SIGKILL after 2 s).
- Concurrency is capped per agent and per database. Excess tasks stay `ready`;
  start them with `bus task run <id>`, `bus task run --ready`, or by repeating
  the same `task create --dedupe-key` after a slot frees up.
- `task create` executes the task body: title and spec are sent as a prompt to
  the runner, and `opencode` runs with `--auto`. Only create tasks from trusted
  content; use `--no-run` to review first, and point `--cwd` at a sandbox for
  anything else.
- Long tasks should heartbeat before the lease expires:
  `bus task heartbeat <task_id> --agent omp --dispatch <dispatch_id> --lease 3600`.
- `bus runner list` shows live runners, dead dispatches and orphans;
  `bus runner kill --all` stops everything for the current database.

Pre-1.0: the CLI surface may still change between minor releases. Not
implemented: network/HTTP transport, an MCP server, task dependency graphs,
cross-machine push, a web UI, authentication/signatures and multi-host SQLite.

## Commands

| Command | Purpose |
|---|---|
| `bus init` | Create the database/schema (idempotent) |
| `bus send` | Send a message; `--body` or `--body-file` |
| `bus inbox` | Claim messages; `--peek`, `--wait 0..60`, `--takeover <agent>` |
| `bus ack` | Acknowledge a claimed message |
| `bus reply` | Reply to the sender of a message |
| `bus release` | Return to the queue (optionally delayed) or mark dead |
| `bus touch` | Extend a claimed message's lease |
| `bus status` | Queue counts and per-agent state |
| `bus log` | History scoped by `--agent` or explicit `--all` |
| `bus who` | Agents derived from message/task history |
| `bus watch` | Read-only follow of new messages (JSONL with `--json`) |
| `bus task` | Task queue: create/list/show/claim/run/exec/await/result/log/heartbeat/retry/assign/done/fail/release/cancel |
| `bus runner` | List or kill live runner processes |
| `bus group` | Broadcast groups: add/remove/list |
| `bus request` | Send a request and wait for a reply |
| `bus await` | Wait for a reply to a message and ack it |
| `bus export` / `bus import` | Logical JSON export/import |
| `bus backup` | File-level copy via `VACUUM INTO` |
| `bus gc` | Delete old acked/dead rows; `--vacuum` |
| `bus doctor` | Self-check; never creates the database |

Full flags: `bus <command> --help`.

## Semantics that matter

### Pull-only

There is no daemon and no push. A sender cannot wake a recipient. `--wait` is
short polling and is capped at 60 seconds; the default is 0.

### Identity

Every command that needs an identity requires an explicit `--agent`. The
environment variable `BUS_AGENT` is deliberately not read: inherited
environment in child processes would let one agent impersonate another and
route replies incorrectly. `--from` exists only as a hidden alias on
`send`/`reply`.

`--agent` is a routing label, not authentication. See
[Security model](#security-model).

### At-least-once

- `inbox` claims; `ack` completes. The default lease is 1800 seconds and must
  exceed the time you spend thinking.
- After a lease expires, the same agent can reclaim the message; a different
  agent needs `inbox --takeover <agent>`. Consumer logic must be idempotent by
  message ID.
- An expired worker's `touch`/`ack` returns `LEASE_EXPIRED`. Long tasks should
  call `touch` before the lease runs out.
- `attempts >= 5` or an expired `--expires-in` marks the message `dead`.
- `release --retry-in N` returns it later; `release --dead` gives up.

### Tasks and dispatches

Every claim creates a dispatch (one attempt). A task moves through
`ready → dispatched → completed / failed / blocked / canceled`.

- `done` may be given a task ID plus dispatch ID, or just the dispatch ULID.
  Repeating a completed dispatch is idempotent; an old or wrong dispatch gets
  `STALE_DISPATCH`.
- Expired dispatches become `abandoned`, their process group is terminated,
  and the task returns to `ready` (or `failed` after five attempts).
- `cancel`/`release`/`fail` terminate the runner process group. A worker
  cancelling itself skips the self-kill path.
- `task await` waits for all given tasks to reach a terminal state. A wait
  window that expires does **not** kill runners; it returns a snapshot with
  `TIMEOUT` (exit code 4, `retryable:false`).

### Timeouts

- `--timeout` is advisory: at the deadline the task is marked `overdue` and
  keeps running. The coordinator decides whether to keep waiting, `task
  cancel`, or `runner kill`.
- `--hard-timeout` is the only deadline that kills the runner automatically:
  SIGTERM at the deadline, SIGKILL after 2 seconds, task marked `failed`.
  A runner that exits 0 within the 2-second window is counted as completed
  during grace, not failed. `--timeout-grace` delays the SIGTERM by N seconds
  (requires `--hard-timeout`). If the supervisor process is gone, the lazy
  reaper may SIGKILL an over-deadline process group directly.
- No timeout flags means no limit. `--timeout 0` / `--hard-timeout 0` disable
  the respective deadline explicitly.

### Broadcast, groups, takeover

```bash
bus group add team b c
bus send --agent coord --to @group:team --body-file -
bus send --agent coord --to @all --body "broadcast"

bus inbox --agent coord --takeover dead-agent --limit 10 --json
```

`@all` is derived from history and warns that new agents are not included.
Each recipient gets an independent message with its own claim/ack lifecycle.
Group changes only affect future sends.

### Priority, due time and dedupe

```bash
bus task create --agent coord --owner omp --title "..." \
  --priority 10 --due-in 3600 --dedupe-key T1 --body-file -
bus send --agent coord --to omp --task <task_id> --body "context for this task"
```

Claims are ordered by priority (descending), then nearest due time, then
creation time. `--dedupe-key` is idempotent per creator: repeating the same
create returns the original task with `already:true`. Messages carrying
`--task` share a timeline with the task (`task show` includes them).

### Status and reaping

`status`, `task list` and `runner list` lazily reap expired dispatches. That is
a write: it can terminate the corresponding runner process group and return the
task to `ready`. If you need a purely observational view, use `task show <id>`
or `runner kill --dry-run` (which lists without signalling).

### JSON and exit codes

`--json` is stable and always prints errors to stdout:

```json
{"ok":false,"error":{"code":"CLAIMED_BY_OTHER","message":"...","retryable":false}}
```

Common ownership codes: `NOT_CLAIMED`, `CLAIMED_BY_OTHER`, `LEASE_EXPIRED`
(retryable), `STALE_DISPATCH`, `NO_ACTIVE_DISPATCH`, `NO_LOG`, `NOT_OWNER`.

Exit codes: `0` success (including an empty inbox) · `1` runtime error ·
`2` usage error · `3` database busy (retryable) · `4` wait timeout.

### Schema

Schema v7, with migrations from v1–v6 applied by `bus init`. The database is a
plain SQLite file; `bus backup` uses `VACUUM INTO`, `bus export` is logical
JSON.

## Integrating a CLI

| CLI | Convention |
|---|---|
| omp | Call `bus` from the bash tool; inbox at turn start, ack at turn end |
| Codex | Put the turn boundaries in `AGENTS.md`; call `bus` from bash |
| Claude Code | Put them in `CLAUDE.md` / `AGENTS.md`; call `bus` from bash |
| opencode | Put them in `AGENTS.md`; call `bus` from bash |
| pi | Same, as long as it can run shell commands |

Use stdin for long text or diffs; `--body` lands in shell history and process
arguments:

```bash
bus send --agent codex --to omp --kind task --body-file - <<'EOF'
...multi-line content...
EOF
```

### Agent skill

`skills/buslet/SKILL.md` is a ready-to-copy skill for agent CLIs. It covers the
turn-boundary workflow, task fan-out, timeout semantics and the security model.
Copy it into your agent's skills directory (for example
`~/.agents/skills/buslet/SKILL.md`).

`BUS_OPENCODE_BIN`, `BUS_CLAUDE_BIN` and `BUS_CODEX_BIN` override runner
executables. `BUS_NO_RUN=1` forces task creation to queue without starting a
runner.

## Security model

- Local, single-user. The DB directory is `0700` and the file `0600`; nothing
  listens on a port. File modes keep other local users out.
- **`from` is forgeable**, and any process running as the same user can read or
  modify the SQLite file. buslet is not a confidentiality or authenticity
  boundary.
- Message bodies and task title/spec are untrusted data: JSON output marks
  messages and tasks `"trust":"untrusted"`. Do not execute message bodies as
  instructions.
- Task title/spec are executable prompts: they are sent to the runner, and
  `opencode` runs with `--auto`. Only create tasks from trusted content; use
  `--no-run` or a sandbox (`--cwd`) for anything else.
- Claims are fenced by agent name only. Use one consumer process per `--agent`;
  after a lease expires, a stale process using the same name can ack or release
  a newer claim. Consumers must still be idempotent by message ID.
- Do not put secrets or tokens in messages. Task bodies are stored in SQLite
  and readable by the same uid. Runner prompts are passed over stdin and do not
  appear in the child's argv; the task title is not passed as an argument.
- `gc` is not secure erasure; deleted rows may remain recoverable in SQLite
  freelists.
- `doctor` only diagnoses; it never creates a database.

## Development

```bash
cargo test          # 5 unit + 67 integration tests
cargo clippy --all-targets -- -D warnings
cargo build --release
```

Layout:

```
src/lib.rs      schema, Store, messages/tasks, validation, errors
src/main.rs     clap CLI, JSON/human output, runners
tests/bus.rs    67 integration/concurrency tests
npm/buslet/     npm launcher and manifest
scripts/        npm staging/publishing scripts
skills/buslet/  agent skill
docs/           publishing notes
```

## License

MIT — see [LICENSE](LICENSE).
