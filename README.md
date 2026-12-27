# buslet

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/wusende/buslet/actions/workflows/ci.yml/badge.svg)](https://github.com/wusende/buslet/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)](#platform-support)

**A local message and task bus for coding-agent CLIs: one `bus` binary, one SQLite file, no daemon, no ports.**

Codex, Claude Code and opencode each run in their own terminal, but can't pass
work to each other. buslet gives every agent a durable inbox and a shared task
queue in `~/.agents/bus/bus.db`. Anything that can run a shell command can join;
runners for `opencode`, `claude` and `codex` are built in.

## What it does

- **Messages** — `send` → `inbox` → `ack` / `reply`; leases, retry,
  `request`/`await`, `@all`, groups, threads, priority and dedupe keys.
- **Background tasks** — `task create`; `--run --trusted` launches a runner,
  `task await` waits, `task result` / `task log --follow` shows results and live
  output. Tasks are queued by default.
- **Supervision** — soft/hard timeouts, heartbeats, retries, per-agent and
  per-database concurrency caps, `task cancel`, `runner list` / `runner kill`.
- **Executions** — `execution create` opens a batch; `task create` and `send`
  take `--execution <id>`. `execution show` gives one line per agent in the
  latest batch: its state, the task it is on, its last output and when that was.
- **Operations** — `status`, `log`, `who`, `watch`, `reap`, `export`/`import`,
  `backup`, `gc`, `doctor`; every command supports `--json` and stable exit codes.

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash
```

Installs to `~/.local/bin/bus` (prebuilt Linux/macOS `x86_64`/`aarch64`, checksum
verified) and runs `bus init` plus `bus skill install`. Use `--prefix DIR`,
`--version vX.Y.Z` or `--no-skill` to customize; `./install.sh` inside a checkout
builds locally.

Other ways:

```bash
cargo install buslet
# or: npm install -g @wusende/buslet
# or from a checkout: cargo install --path .

bus init
```

Uninstall (removes the binary and the agent skill; the database and logs are
kept unless you add `--purge`):

```bash
curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash -s -- --uninstall
```

If GitHub is unreachable, use a GitHub mirror. `curl` honors standard `HTTPS_PROXY`
settings; or use `gh-proxy.com` directly:

```bash
curl -fsSL https://gh-proxy.com/https://raw.githubusercontent.com/wusende/buslet/main/install.sh \
  | BUSLET_RELEASE_BASE=https://gh-proxy.com bash
```

The mirror must serve both raw files and release downloads; checksum verification
still runs.

Default DB: `~/.agents/bus/bus.db` (`--db <path>` to override). Linux and
macOS are tested in CI; Windows is not supported. Runner process discovery
(orphan runners, `cwd`) reads `/proc` and works on Linux only.
Publishing notes: [docs/publishing.md](docs/publishing.md).

## Quick start

### Send a message to another agent

```bash
bus send --agent codex --to omp --kind task --body-file - <<'EOF'
Review the claim transaction in src/lib.rs and report findings.
EOF

# omp claims it in its own turn, does the work, replies and acks
bus inbox --agent omp --limit 1 --json
bus reply <msg_id> --agent omp --body "Checked; two issues." --json
bus ack <msg_id> --agent omp --json
```

Messages are pull-only: nothing wakes omp; it sees the message the next time it
runs `bus inbox`.

### Run a worker in the background

```bash
bus task create --agent coord --owner omp --title "Review claim path" \
  --run --trusted --body-file - <<'EOF'
Check the claim transaction in src/lib.rs and report findings.
EOF

bus task log <task_id> --follow   # live output; exits when the task finishes
bus task await <task_id> --timeout 300 --require-started --json
bus task result <task_id> --json
```

- `--run --trusted` starts the runner (`--runner opencode|claude|codex`,
  `--cwd <dir>`, `--model <hint>` are optional). Without `--trusted`, execution
  is refused; start queued tasks later with `bus task run <id> --trusted`.
- `--timeout N` is a soft deadline (`overdue` only); `--hard-timeout H` kills
  the runner (SIGTERM, then SIGKILL after 2 s); `--timeout-grace G` delays
  SIGTERM and requires `--hard-timeout`.
- `task await` waits inside `--timeout` (a window only; it never kills the
  runner). `--require-started` fails immediately with `NOT_STARTED` when a
  task was queued but never started; leave it off if other workers claim
  queued tasks (`task claim`, `--runner none`).
- `task list` shows every state, newest first. Narrow it with `--active`
  (ready or dispatched), `--since 2h` (created in the last `30s`, `5m`, `2h`,
  `3d` or N seconds), a repeatable `--state`, or `--agent`; filters combine.
- Long tasks: `bus task heartbeat <task_id> --agent omp --dispatch <dispatch_id> --lease 3600`.

### Watch a whole batch

```bash
EXEC=$(bus execution create --json --agent coord --title "Audit: uncommitted changes" \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["execution"]["id"])')
bus task create --agent coord --owner reviewer-1 --execution "$EXEC" \
  --title "Review src/lib.rs" --run --trusted

bus execution show        # the latest batch; pass <id> for another one
bus execution list        # recent batches, one line each
```

`execution show` prints one line per agent with a status, the task it is on,
the last line of its runner log or its last message, and how long ago that was:

| Status | Meaning |
|---|---|
| `running` | A task is dispatched and its runner is alive |
| `overdue` | `running`, and past its soft `--timeout` |
| `lost` | Dispatched, but the runner is gone (wait for the lease or cancel) |
| `queued` | Has a task waiting to be claimed, nothing running |
| `done` | All of its tasks completed |
| `failed` | A task failed, was blocked or canceled; nothing running |
| `idle` | Only received messages in this batch, has no task |

Replies, and messages sent with `--task <id>`, join the batch of the message
or task without `--execution`. `task list --execution <id>` and
`log --execution <id>` narrow to one batch.

## Key rules

- **Pull-only:** no daemon, no push, no wake-up; polling interval is the latency.
- **Explicit identity:** every command needs `--agent`; `BUS_AGENT` is not read.
  `--agent` is a routing label, not authentication.
- **At-least-once:** `inbox` claims with a lease (default 1800 s), `ack`
  completes. Consumers must be idempotent by message ID; expired leases can be
  reclaimed, and `inbox --takeover <agent>` takes over another agent's queue.
- **Tasks use dispatches:** every claim is a dispatch; stale workers are fenced
  with `STALE_DISPATCH`; expired dispatches are abandoned and their process
  group is terminated.
- **Reads don't mutate:** `status`, `task list`, `task show` and `runner list`
  are observational. Run `bus reap` to recover expired dispatches/leases.
- **Watch vs log:** `bus watch` follows new messages (`--since 0` includes
  history, `--once` exits); `bus task log <id> --follow` follows runner output.
- **Retention:** `bus gc` removes acked/dead messages older than 30 days and
  runner logs of finished tasks older than 30 days (`--dry-run` to count).
  Finished tasks stay unless you pass `--tasks-older-than-days N`; a deleted
  task frees its `--dedupe-key`, so the same key can create a task again.

## Security

- Local, single-user: DB dir `0700`, file `0600`, nothing listens on a port.
  Same-uid processes can read/write the SQLite file; `from`/`--agent` are
  forgeable. buslet is not a confidentiality or authenticity boundary.
- Message bodies and task title/spec are untrusted data. When you pass
  `--run --trusted`, title/spec is sent to the runner as an executable prompt
  (`opencode` runs with `--auto`). Only trust content you created; use `--cwd`
  as a sandbox. Don't put secrets or tokens in messages.
- Use one consumer process per `--agent`. `gc` is not secure erasure.

## Use from agent CLIs

Call `bus` from the agent's bash tool: `inbox` at turn start, `ack` at turn end.

Install the agent skill (turn boundaries, task fan-out, timeout semantics and
security model):

```bash
bus skill install         # works from the installed cargo/npm binary
bus skill uninstall       # remove the skill and its symlinks
bus skill                 # print the bundled SKILL.md
# source checkout alternative:
scripts/install-skill.sh
```

If your CLI does not scan `~/.agents/skills`, symlink it into that CLI's skills
directory, e.g. `ln -sfn ~/.agents/skills/buslet ~/.claude/skills/buslet` (also
`~/.codex/skills/buslet` and `~/.config/opencode/skills/buslet`). Start a new
session to load it.

`BUS_OPENCODE_BIN`, `BUS_CLAUDE_BIN`, `BUS_CODEX_BIN` override runner binaries;
`BUS_NO_RUN=1` forces queue-only task creation; `BUS_BUSY_TIMEOUT_MS` tunes the
SQLite busy timeout (default 5000 ms).

## Development

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo build --release
```

Full flags: `bus <command> --help`. Pre-1.0: the CLI may change between minor
releases. Not implemented: network/HTTP transport, MCP server, task dependency
graphs, cross-machine push, web UI, authentication/signatures, multi-host SQLite.

MIT — see [LICENSE](LICENSE).
