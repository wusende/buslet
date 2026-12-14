# buslet

[English](README.md) | 简体中文

[![CI](https://github.com/wusende/buslet/actions/workflows/ci.yml/badge.svg)](https://github.com/wusende/buslet/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)](#平台支持)

**给 coding-agent CLI 用的小巧本地消息与任务总线。一个 `bus` 二进制、一个 SQLite 文件，没有守护进程。**

你在一个终端里让 Codex 审 PR，另一个终端里让 Claude Code 补测试，第三个终端里让
opencode 修 bug。它们各自都很能干，却互不相识：子 agent 的结论随本轮对话结束就没了，
跨窗口交接工作只能靠你复制粘贴。

buslet 就是补上这一层的最小工具。每个 agent 都有一个持久 inbox 和共享任务队列，全部
存在 `~/.agents/bus/bus.db` 里。没有要启动、看护或暴露的服务——大多数命令打开数据库、
跑一个事务、退出。只要能执行 shell 命令就能接入；内置 `opencode` / `claude` / `codex`
三种 runner。

## 它能干嘛

- **消息**：`send` → `inbox` → `ack` / `reply`，支持 lease、延迟重试
  （`release --retry-in`）、线程、优先级、去重键。
- **广播与 RPC**：`@all` 和 `@group:<name>` 群发；`request` + `await` 做同步问答。
- **后台任务**：`task create` 创建任务（默认只入队），加 `--run --trusted` 立即启动
  runner，每次尝试都有独立 dispatch ID；`task await` 等完成，`task result` /
  `task log` 取结果和日志。
- **进程监督**：软 deadline（`--timeout`，只标 `overdue`）、硬超时（SIGTERM 后 SIGKILL）、
  心跳续租、重试、按 agent / 按数据库限流、`runner list` / `runner kill`。
- **运维**：`status`、`who`、`log`、`watch`、`reap`、`export`/`import`、`backup`、`gc`、
  `doctor`；所有命令支持 `--json` 和稳定退出码。

## 安装

从源码构建（Rust 1.89+）：

```bash
git clone https://github.com/wusende/buslet.git
cd buslet
cargo build --release
mkdir -p ~/.local/bin
install -m 755 target/release/bus ~/.local/bin/bus

bus init
bus doctor
```

或者从 registry 安装：

```bash
cargo install buslet
npm install -g @wusende/buslet
```

两者都会安装 `bus` 二进制。默认数据库是 `~/.agents/bus/bus.db`，用 `--db <path>`
可换位置。`bus init` 幂等，会把旧 schema 迁到 v7。发版/发布流程见
[docs/publishing.md](docs/publishing.md)。

### 平台支持

Linux 是主平台并完整测试。macOS 预期可编译运行（CI 只做编译检查）；
`bus runner list` 的实时进程视图只扫描 `/proc`，macOS 上依赖持久化的 dispatch 状态。
Windows 不支持。

## 快速上手

假设 Codex 想请 omp 审查一段棘手的 claim 事务：

```bash
# 1. 建库（一次即可）
bus init

# 2. Codex 往 omp 的 inbox 里丢一条任务
bus send --agent codex --to omp --kind task \
  --body-file - <<'EOF'
检查 src/lib.rs 的 claim 事务，给出结论。
EOF

# 3. omp 在下一个 turn 开始时认领（带 lease）
bus inbox --agent omp --limit 1 --json

# 4. 处理完，回复 + ack
bus reply <msg_id> --agent omp --body "已检查，2 个问题" --json
bus ack <msg_id> --agent omp --json

# 现在没空？退回队列，可延迟
bus release <msg_id> --agent omp --retry-in 60 --reason "需要先补 context"
```

消息是 pull-only 的：不会有人叫醒 omp。它下次运行 `bus inbox` 才会看到消息，轮询间隔
就是延迟上限。

### 让 buslet 在后台替你跑 worker

```bash
bus task create --agent coord --owner omp --title "检查 claim 路径" \
  --run --trusted --body-file - <<'EOF'
检查 src/lib.rs 的 claim 事务，给出结论。
EOF

bus task await <task_id> --timeout 300 --json
bus task result <task_id> --tail 40 --json
bus task log <task_id> --follow   # 实时跟随追加输出；任务结束自动退出
```

- 任务默认只入队；加 `--run --trusted` 立即启动 runner（不加 `--trusted` 会拒绝
  启动）。已入队的任务之后用 `bus task run <id> --trusted` 或
  `bus task run --ready --trusted` 启动。
  `--runner opencode|claude|codex|none`（默认 `opencode`）、`--cwd <dir>`、
  `--model <提示>` 均可选。
- `--timeout N` 是软 deadline：到点标 `overdue`，任务继续跑。`--hard-timeout H`
  是唯一会自动杀 runner 的超时（SIGTERM，2 秒后 SIGKILL）。`--timeout-grace G`
  把 SIGTERM 推后 G 秒，必须配合 `--hard-timeout`。
- 并发按 agent 和按数据库限流，超出的任务保持 `ready`。长任务在 lease 到期前心跳：
  `bus task heartbeat <task_id> --agent omp --dispatch <dispatch_id> --lease 3600`。
- **注意**：加 `--run --trusted` 后任务 title/spec 会作为可执行 prompt 交给 runner，
  `opencode` 以 `--auto` 运行。只对可信内容传 `--trusted`；不放心先入队审一遍，并用
  `--cwd` 指向沙箱。
- `bus task log <task_id> --follow`（或 `-f`）先打印最后 `--tail N` 行，然后实时
  跟随追加的 runner 输出，直到任务进入终态后退出。`--follow` 面向人类输出，不能与
  `--json` 同用；需要快照时用 `bus task log --json`。
- `bus runner list` 查看活着的 runner、已死 dispatch 和孤儿；
  `bus runner kill --all` 停掉当前数据库的全部 runner。

## 命令速查

| 命令 | 用途 |
|---|---|
| `bus init` | 创建数据库/schema（幂等） |
| `bus send` / `inbox` / `ack` / `reply` / `release` / `touch` | 消息生命周期；`--body` 或 `--body-file -` 走 stdin |
| `bus status` / `log` / `who` / `watch` | 队列状态（`status --agent <name>` 过滤单个 agent 明细）、历史、已知 agent；`watch` 跟随新消息（`--since 0` 含历史，`--once` 立即退出） |
| `bus request` / `await` | 向别的 agent 提问并等回复 |
| `bus group` | 广播组管理（`@group:<name>`） |
| `bus task` | create/list/show/claim/run/exec/await/result/log/heartbeat/retry/assign/done/fail/release/cancel |
| `bus runner` | 列出或终止 runner 进程 |
| `bus export` / `import` / `backup` / `gc` / `doctor` | JSON 导入导出、SQLite 备份、清理、自检 |
| `bus reap` | 显式回收过期 dispatch/lease（写操作） |

完整参数：`bus <command> --help`。

## 关键语义

- **Pull-only。** 没有守护进程、没有推送、没有唤醒。`--wait` 只是短轮询，上限 60 秒
  （默认 0）。
- **身份。** 所有需要身份的命令都必须显式写 `--agent`；刻意不读 `BUS_AGENT`
  （子进程继承环境变量会让一个 agent 冒充另一个）。`--agent` 是路由标签，不是认证。
- **At-least-once。** `inbox` 带 lease 认领（默认 1800 秒），`ack` 完成。lease 过期可
  重新认领；不同 agent 需要 `inbox --takeover <agent>`。消费逻辑必须按消息 ID 幂等。
  过期 worker 的 `touch`/`ack` 返回 `LEASE_EXPIRED`；`attempts >= 5` 或 `--expires-in`
  到期会把消息标成 `dead`。对已 ack 的消息调用 `release` 返回 `ALREADY_ACKED`。
- **任务与 dispatch。** 每次 claim 创建一个 dispatch；任务状态
  `ready → dispatched → completed / failed / blocked / canceled`。旧/错 dispatch 报
  `STALE_DISPATCH`。过期 dispatch 置 `abandoned`，终止其进程组，任务回 `ready`
  （5 次后置 `failed`）。硬超时 reaper 会等待 `--hard-timeout` +
  `--timeout-grace` 再加 2 秒 SIGTERM 宽限期。`task await --timeout` 上限
  86400 秒；等待超时只返回 `TIMEOUT` 快照（退出码 4），**不杀** runner。
- **顺序与去重。** claim 顺序：priority 降序 → due 近的优先 → 创建时间。
  `--dedupe-key` 按 creator 幂等。带 `--task` 的消息与任务共享时间线
  （`task show` 会包含这些消息）。
- **读操作不写库。** `status`、`task list`、`task show`、`runner list` 不会回收或杀
  进程；需要恢复过期 dispatch/lease 时显式运行 `bus reap`（`task claim`、`task run`
  等写路径在认领前仍会自动回收）。
- **watch 行为。** 实时 `bus watch` 默认从当前尾部开始，只跟随新消息，并在 stderr
  打印等待提示。要看已有历史用 `--since 0`，或 `--once` 打印后退出。
- **JSON 与退出码。** `--json` 输出稳定，错误也写 stdout
  （`{"ok":false,"error":{"code":"CLAIMED_BY_OTHER",...}}`）。退出码：`0` 成功（含空
  inbox）· `1` 运行时错误 · `2` 用法错误 · `3` 数据库忙（可重试）· `4` 等待超时。
- **Schema。** SQLite schema v7，`bus init` 从 v1–v6 迁移；`bus backup` 用
  `VACUUM INTO`，`bus export` 是 JSON 逻辑导出。

## 各 CLI 接入

| CLI | 约定 |
|---|---|
| omp | 在 bash 工具里调 `bus`；turn 开始查 inbox，结束 ack |
| Codex | 把 turn 边界写进 `AGENTS.md`；bash 调 `bus` |
| Claude Code | 写进 `CLAUDE.md` / `AGENTS.md`；bash 调 `bus` |
| opencode | 写进 `AGENTS.md`；bash 调 `bus` |
| pi | 只要能执行 shell，同上 |

长文本/diff 用 stdin（`--body-file -`）：`--body` 会进 shell 历史和进程参数。

`skills/buslet/SKILL.md` 是可直接复制的 agent skill，涵盖 turn 边界流程、任务 fan-out、
timeout 语义和安全模型。复制到 agent 的 skills 目录即可（例如
`~/.agents/skills/buslet/SKILL.md`）。

`BUS_OPENCODE_BIN` / `BUS_CLAUDE_BIN` / `BUS_CODEX_BIN` 可覆盖 runner 可执行文件；
`BUS_NO_RUN=1` 强制只入队、不启动 runner；`BUS_BUSY_TIMEOUT_MS` 调 SQLite busy
timeout（默认 5000ms，上限 60000ms）。

## 安全模型

- 本地单用户；DB 目录 `0700`、文件 `0600`；不监听端口。文件权限只挡其他本机用户。
- **`from` 可伪造**；同 uid 的进程可以直接读/改 SQLite。buslet 不是机密性或真实性边界。
- 消息正文与任务 title/spec 都是不可信数据（JSON 里带 `"trust":"untrusted"`），
  不要把消息正文当指令执行。
- 加 `--run --trusted` 后任务 title/spec 是会被执行的 prompt，交给 runner 且 `opencode` 以
  `--auto` 运行。启动 runner 的命令（`task create --run`、`task run`、
  `task retry --run`、`task exec`）必须显式传 `--trusted`，否则拒绝启动；默认只入队
  不执行。必要时用 `--cwd` 指向沙箱。
- claim 只按 agent 名 fencing：每个 `--agent` 只用一个消费者进程。不要把密钥/token
  写进消息。`gc` 不是安全擦除。

## 开发与测试

```bash
cargo test          # 5 个单元 + 80 个集成测试
cargo clippy --all-targets -- -D warnings
cargo build --release
```

目录：`src/lib.rs`（schema、Store、消息/任务、校验、错误）、`src/main.rs`
（clap CLI、输出、runner）、`tests/bus.rs`（集成与并发测试）、`npm/buslet/`
（npm 启动壳）、`scripts/`（打包发布）、`skills/buslet/`（agent skill）、`docs/`
（发布说明）。

Pre-1.0：CLI 表面仍可能在 minor 版本间变化。未实现：网络/HTTP、MCP server、
任务依赖图、跨机推送、Web UI、认证/签名、跨机器 SQLite。

## 许可证

MIT —— 见 [LICENSE](LICENSE)。
