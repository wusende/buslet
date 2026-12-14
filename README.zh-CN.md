# buslet

[English](README.md) | 简体中文

[![CI](https://github.com/wusende/buslet/actions/workflows/ci.yml/badge.svg)](https://github.com/wusende/buslet/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)](#平台支持)

一个小巧的本地 SQLite 消息与任务总线，给 coding-agent CLI 用。单个二进制，无守护进程、无端口：
大多数命令打开数据库、跑一个事务、退出；`watch`、`await`、`task exec` 按设计常驻。
Agent 之间靠轮询共享队列协作，不需要互相接线。

只要能执行 shell 命令就能接入：opencode、Claude Code、Codex、omp、pi 或你自己的脚本。
内置 `opencode` / `claude` / `codex` 三种 runner。

## 为什么

Agent CLI 擅长执行命令，却不擅长互相说话：没有共享事件循环、没有 socket，子 agent 的输出
通常随父 turn 结束而丢失。buslet 只补最小的一层：

- **每个 agent 一个持久 inbox。** 消息跨进程重启和 turn 边界存活。
- **诚实的投递语义。** `inbox` 带 lease 认领，`ack` 完成，过期可恢复；消费逻辑需要
  按消息 ID 幂等。
- **带 attempt 的任务层。** 同一任务可以派发多次；旧 worker 被 dispatch ID 隔离，不能
  悄悄把别人的活标成完成。
- **没有需要运维的服务。** SQLite 就是队列，没有进程要启动、看护或暴露。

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

发布到 registry 后也可以：

```bash
cargo install buslet
npm install -g @wusende/buslet
```

两者都会安装 `bus` 二进制。发版/发布流程见 [docs/publishing.md](docs/publishing.md)。

默认数据库是 `~/.agents/bus/bus.db`，可用 `--db <path>` 覆盖。`bus init` 幂等，
把旧 schema 迁移到 v7（v1–v3 迁移有测试覆盖）。

### 平台支持

Linux 是主平台与测试平台。macOS 预期可编译运行（CI 只做编译检查）；
`bus runner list` 的实时进程视图只扫描 `/proc`，在 macOS 上依赖 dispatch
持久化状态。Windows 不支持。

## 快速开始

```bash
bus init

# Codex 给 omp 派任务
bus send --agent codex --to omp --kind task \
  --body-file - <<'EOF'
检查 src/lib.rs 的 claim 事务，给出结论。
EOF

# omp 在自己的 turn 里消费
bus inbox --agent omp --limit 1 --json

# 处理完回复 + ack
bus reply <msg_id> --agent omp --body "已检查，2 个问题" --json
bus ack <msg_id> --agent omp --json

# 暂时处理不了：退回队列，可延迟
bus release <msg_id> --agent omp --retry-in 60 --reason "需要 codex 先补 context"
```

消息只有接收方运行 `bus inbox` 时才可见。没有推送、没有唤醒：轮询间隔就是延迟上限。

### 后台任务

`task create` 创建任务、claim，然后在后台启动 runner CLI：

```bash
bus task create --agent coord --owner omp --title "检查 claim" \
  --model example/model --body-file -

bus task await <task_id> --timeout 300 --json
bus task result <task_id> --tail 40 --json
bus task log <task_id> --tail 100
```

- `--runner opencode|claude|codex`、`--cwd <dir>`、`--model <提示>`。
- `--no-run`（或 `--runner none`）只入队；`bus task run <id>` 或
  `bus task run --ready` 续跑。
- `--timeout N` 是软 deadline：任务标 `overdue`，runner 继续跑。
  `--hard-timeout H` 是唯一会自动杀进程的超时参数（SIGTERM，2 秒后 SIGKILL）。
- 并发按 agent 和按数据库限流。超出的任务保持 `ready`；槽位释放后用
  `bus task run <id>`、`bus task run --ready`，或重复同一条带 `--dedupe-key`
  的 `task create` 启动。
- `task create` 会执行任务正文：title/spec 作为 prompt 交给 runner，
  `opencode` 以 `--auto` 运行。只用可信内容创建任务；不放心先 `--no-run`，
  并用 `--cwd` 指向沙箱目录。
- `task exec` 自动捕获 worker stdout 尾部（最后 16 KiB）写进 `task.result`，
  `task result`/`task show` 无需打开日志。
- 长任务在 lease 到期前心跳：
  `bus task heartbeat <task_id> --agent omp --dispatch <dispatch_id> --lease 3600`。
- `bus runner list` 看活着的 runner、已死 dispatch 和孤儿；
  `bus runner kill --all` 停掉当前数据库的全部 runner。

Pre-1.0：CLI 表面仍可能在 minor 版本间变化。未实现：网络/HTTP、MCP server、
任务依赖图、跨机推送、Web UI、认证/签名、跨机器 SQLite。

## 命令

| 命令 | 用途 |
|---|---|
| `bus init` | 创建数据库/schema（幂等） |
| `bus send` | 发消息；`--body` 或 `--body-file` 二选一 |
| `bus inbox` | 认领消息；`--peek`、`--wait 0..60`、`--takeover <agent>` |
| `bus ack` | 确认已认领消息 |
| `bus reply` | 回复原消息发送者 |
| `bus release` | 退回队列（可延迟）或标 dead |
| `bus touch` | 延长已 claim 消息的 lease |
| `bus status` | 消息/任务状态计数、每 agent 明细 |
| `bus log` | 历史；按 `--agent` 或显式 `--all` |
| `bus who` | 从消息/任务历史推导 agent |
| `bus watch` | 只读跟随新消息（`--json` 为 JSONL） |
| `bus task` | create/list/show/claim/run/exec/await/result/log/heartbeat/retry/assign/done/fail/release/cancel |
| `bus runner` | 列出或终止 runner 进程 |
| `bus group` | 广播组：add/remove/list |
| `bus request` | 发送请求并等待回复 |
| `bus await` | 等某条消息的回复并自动 ack |
| `bus export` / `bus import` | JSON 逻辑导出/导入 |
| `bus backup` | `VACUUM INTO` 文件级备份 |
| `bus gc` | 清理旧 acked/dead；`--vacuum` |
| `bus doctor` | 自检；缺库不创建文件 |

完整参数：`bus <command> --help`。

## 关键语义

### Pull-only

没有守护进程、没有推送。发送者无法唤醒接收者。`--wait` 只是短轮询，上限 60 秒，
默认 0。

### Identity

所有需要身份的命令都要求显式 `--agent`。v0 **不读 `BUS_AGENT`**：子进程继承环境变量
会导致冒名，回复也会路由错。`--from` 只作为 `send`/`reply` 的隐藏别名存在。

`--agent` 是路由标签，不是认证。见[安全模型](#安全模型)。

### At-least-once

- `inbox` 认领，`ack` 完成。默认 lease 1800 秒，必须大于你的完整思考时间。
- lease 过期后同一 agent 可重新认领；不同 agent 需 `inbox --takeover <agent>`。
  消费逻辑必须按消息 ID 幂等。
- 过期 worker 的 `touch`/`ack` 返回 `LEASE_EXPIRED`。长任务先 `touch` 再继续。
- `attempts >= 5` 或 `--expires-in` 到期会置 `dead`。
- `release --retry-in N` 退回队列；`release --dead` 放弃。

### 任务与 dispatch

每次 claim 创建一个 dispatch（一次尝试）。状态：
`ready → dispatched → completed / failed / blocked / canceled`。

- `done` 可同时给 task ID + dispatch ID，也可只给 dispatch ULID。同一 dispatch 重试幂等；
  旧/错 dispatch 报 `STALE_DISPATCH`。
- 过期 dispatch 置 `abandoned`，先终止其进程组，任务回 `ready`；同一任务 5 次后置
  `failed`。
- `cancel`/`release`/`fail` 会终止 runner 进程组；worker 自己调用时跳过自杀路径。
- `task await` 轮询到所有给定任务进入终态。等待窗口超时**不杀 runner**，返回带
  `TIMEOUT` 的快照（退出码 4，`retryable:false`）。

### 超时

- `--timeout` 只告警：到点标 `overdue`，runner 继续跑。协调者决定继续等、`task cancel`
  还是 `runner kill`。
- `--hard-timeout` 是唯一会自动杀的参数：到点 SIGTERM，2 秒后 SIGKILL，任务置 `failed`。
  如果 runner 在这 2 秒内以 0 退出，按 grace 内完成处理，不算 failed。
  `--timeout-grace` 让 SIGTERM 延后 N 秒（必须配合 `--hard-timeout`）。如果 supervisor
  进程已经没了，惰性 reaper 可能直接对超时的进程组发 SIGKILL。
- 不传即不设上限。`--timeout 0` / `--hard-timeout 0` 分别显式关闭软/硬 deadline。

### 广播、组、接管

```bash
bus group add team b c
bus send --agent coord --to @group:team --body-file -
bus send --agent coord --to @all --body "广播"

bus inbox --agent coord --takeover dead-agent --limit 10 --json
```

`@all` 靠历史推导，会提示新 agent 不在内。每个接收者是一条独立消息，各自 claim/ack。
组变更只影响之后的 `send`。

### 优先级、due、去重

```bash
bus task create --agent coord --owner omp --title "..." \
  --priority 10 --due-in 3600 --dedupe-key T1 --body-file -
bus send --agent coord --to omp --task <task_id> --body "任务上下文"
```

claim 顺序：priority 降序 → due 近的优先 → created_at。`--dedupe-key` 按 creator
幂等，重复 create 返回原 task + `already:true`。带 `--task` 的消息与任务共享时间线
（`task show` 会包含这些消息）。

### 状态查询与回收

`status`、`task list`、`runner list` 会惰性回收过期 dispatch。这是写操作：可能终止
对应 runner 的进程组并把任务退回 `ready`。只想观察时用 `task show <id>`，或
`runner kill --dry-run`（只列不杀）。

### JSON 与退出码

`--json` 输出稳定，错误也写 stdout：

```json
{"ok":false,"error":{"code":"CLAIMED_BY_OTHER","message":"...","retryable":false}}
```

常见所有权 code：`NOT_CLAIMED`、`CLAIMED_BY_OTHER`、`LEASE_EXPIRED`（可重试）、
`STALE_DISPATCH`、`NO_ACTIVE_DISPATCH`、`NO_LOG`、`NOT_OWNER`。

退出码：`0` 成功（含空 inbox）· `1` 运行时错误 · `2` 用法错误 · `3` 数据库忙（可重试）
· `4` 等待超时。

### Schema

schema v7，`bus init` 从 v1–v6 迁移。数据库就是普通 SQLite 文件；`bus backup` 用
`VACUUM INTO`，`bus export` 是 JSON 逻辑导出。

## 各 CLI 接入

| CLI | 约定 |
|---|---|
| omp | 在 bash 工具里调 `bus`；turn 开始查 inbox，结束 ack |
| Codex | 把 turn 边界写进 `AGENTS.md`；bash 调 `bus` |
| Claude Code | 写进 `CLAUDE.md` / `AGENTS.md`；bash 调 `bus` |
| opencode | 写进 `AGENTS.md`；bash 调 `bus` |
| pi | 只要能执行 shell，同上 |

长文本/diff 用 stdin，避免 argv 引号和 `/proc/<pid>/cmdline` 泄露：

```bash
bus send --agent codex --to omp --kind task --body-file - <<'EOF'
...多行内容...
EOF
```

### Agent skill

`skills/buslet/SKILL.md` 是可直接复制的 agent skill，包含 turn 边界、任务 fan-out、
timeout 语义和安全模型。复制到 agent 的 skills 目录即可（例如
`~/.agents/skills/buslet/SKILL.md`）。

`BUS_OPENCODE_BIN` / `BUS_CLAUDE_BIN` / `BUS_CODEX_BIN` 可覆盖 runner 可执行文件；
`BUS_NO_RUN=1` 强制只入队、不启动 runner。

## 安全模型

- 本地单用户；DB 目录 `0700`、文件 `0600`；不监听端口。文件权限只挡其他本机用户。
- **`from` 可伪造**；同 uid 的进程可以直接读/改 SQLite。bus 不是机密性或真实性边界。
- 消息正文与任务 title/spec 都是**不可信数据**：JSON 里消息和任务都带
  `"trust":"untrusted"`；消费方不要把消息正文当指令执行。
- 任务 title/spec 是会被执行的 prompt：交给 runner，`opencode` 以 `--auto` 运行。只用
  可信内容创建任务；不放心用 `--no-run` 或 `--cwd` 指向沙箱。
- 消息 claim 只按 agent 名 fencing。同一个 `--agent` 名只用一个消费者进程；lease 过期后，
  同名旧进程可能 ack/release 新 claim。消费逻辑仍须按消息 ID 幂等。
- 不要把密钥/token 写进消息；任务正文存在 SQLite 里，同 uid 可读。runner prompt 通过
  stdin 传给子进程，不出现在 argv；任务标题也不再作为参数传入。
- `gc` 不是安全擦除；删除的数据仍可能在 SQLite freelist 中恢复。
- `doctor` 只诊断，不建库；缺库时退出 1，提示 `bus init`。

## 开发与测试

```bash
cargo test          # 5 个单元 + 67 个集成测试
cargo clippy --all-targets -- -D warnings
cargo build --release
```

目录：

```
src/lib.rs      schema、Store、消息/任务、校验、错误
src/main.rs     clap CLI、JSON/人类输出、runner
tests/bus.rs    67 个集成/并发测试
npm/buslet/     npm 启动壳与清单
scripts/        npm 打包/发布脚本
skills/buslet/  agent skill
docs/           发布说明
```

## 许可证

MIT —— 见 [LICENSE](LICENSE)。
