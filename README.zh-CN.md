# buslet

[English](README.md) | 简体中文

[![CI](https://github.com/wusende/buslet/actions/workflows/ci.yml/badge.svg)](https://github.com/wusende/buslet/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Platforms](https://img.shields.io/badge/platforms-linux%20%7C%20macos-lightgrey)](#平台支持)

**给 coding-agent CLI 用的本地消息与任务总线：一个 `bus` 二进制、一个 SQLite 文件，无守护进程、无端口。**

Codex、Claude Code、opencode 各在各自终端里跑，却没法互相交接工作。
buslet 给每个 agent 一个持久 inbox 和共享任务队列，全部存在 `~/.agents/bus/bus.db`。
只要能执行 shell 命令就能接入；内置 `opencode` / `claude` / `codex` 三种 runner。

## 能干嘛

- **消息**：`send` → `inbox` → `ack` / `reply`；支持 lease、重试、`request`/`await`、
  `@all`、群组、线程、优先级、去重键。
- **后台任务**：`task create`；`--run --trusted` 启动 runner，`task await` 等完成，
  `task result` / `task log --follow` 看结果和实时输出。默认只入队。
- **进程监督**：软/硬超时、心跳、重试、按 agent/数据库并发限制、`task cancel`、
  `runner list` / `runner kill`。
- **运维**：`status`、`log`、`who`、`watch`、`reap`、`export`/`import`、`backup`、
  `gc`、`doctor`；所有命令支持 `--json` 和稳定退出码。

## 安装

```bash
curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash
```

安装到 `~/.local/bin/bus`（预编译的 Linux/macOS `x86_64`/`aarch64`，校验 sha256），并自动执行
`bus init` 和 `bus skill install`。可用 `--prefix DIR`、`--version vX.Y.Z`、`--no-skill` 定制；
在源码目录里直接运行 `./install.sh` 会本地构建。

其他方式：

```bash
cargo install buslet
# 或: npm install -g @wusende/buslet
# 或源码目录里: cargo install --path .

bus init
```

卸载（移除二进制和 agent skill；不加 `--purge` 时保留数据库和日志）：

```bash
curl -fsSL https://raw.githubusercontent.com/wusende/buslet/main/install.sh | bash -s -- --uninstall
```

GitHub 连不上时可以用 GitHub 镜像站。`curl` 遵循标准的 `HTTPS_PROXY` 设置；也可以直接走
`gh-proxy.com`：

```bash
curl -fsSL https://gh-proxy.com/https://raw.githubusercontent.com/wusende/buslet/main/install.sh \
  | BUSLET_RELEASE_BASE=https://gh-proxy.com bash
```

镜像站必须同时能取 raw 文件和 release 下载；校验和仍然会验证。

默认数据库 `~/.agents/bus/bus.db`（`--db <path>` 可覆盖）。Linux 是主测试平台；
macOS 可编译运行；Windows 不支持。发布说明：[docs/publishing.md](docs/publishing.md)。

## 快速开始

### 给另一个 agent 发消息

```bash
bus send --agent codex --to omp --kind task --body-file - <<'EOF'
检查 src/lib.rs 的 claim 事务，给出结论。
EOF

# omp 在自己的 turn 里认领、处理、回复并 ack
bus inbox --agent omp --limit 1 --json
bus reply <msg_id> --agent omp --body "已检查，2 个问题" --json
bus ack <msg_id> --agent omp --json
```

消息是 pull-only 的：不会有人叫醒 omp，它下次运行 `bus inbox` 才会看到。

### 让 buslet 在后台跑 worker

```bash
bus task create --agent coord --owner omp --title "检查 claim 路径" \
  --run --trusted --body-file - <<'EOF'
检查 src/lib.rs 的 claim 事务，给出结论。
EOF

bus task log <task_id> --follow   # 实时看输出，任务结束自动退出
bus task await <task_id> --timeout 300 --require-started --json
bus task result <task_id> --json
```

- `--run --trusted` 启动 runner（`--runner opencode|claude|codex`、`--cwd <dir>`、
  `--model <提示>` 可选）。不加 `--trusted` 会拒绝执行；已入队任务之后用
  `bus task run <id> --trusted` 启动。
- `--timeout N` 是软 deadline（只标 `overdue`）；`--hard-timeout H` 才会终止
  runner（SIGTERM，2 秒后 SIGKILL）；`--timeout-grace G` 延后 SIGTERM，需配合
  `--hard-timeout`。
- `task await` 只在 `--timeout` 窗口内等待（只是窗口，不杀 runner）。加
  `--require-started` 后，任务只入队、从未启动时立即报 `NOT_STARTED`；由其他
  worker 领取队列任务（`task claim`、`--runner none`）时不要加。
- `task list` 默认列出全部状态、最新在前。用 `--active`（ready + dispatched）、
  `--since 2h`（最近 `30s`/`5m`/`2h`/`3d` 或纯数字秒内创建）、可重复的 `--state`
  或 `--agent` 缩小范围；过滤条件可以叠加。
- 长任务心跳：`bus task heartbeat <task_id> --agent omp --dispatch <dispatch_id> --lease 3600`。

## 关键规则

- **Pull-only**：无守护进程、无推送、无唤醒；轮询间隔就是延迟上限。
- **显式身份**：所有命令都要写 `--agent`；不读 `BUS_AGENT`。`--agent` 只是路由
  标签，不是认证。
- **至少一次投递**：`inbox` 带 lease 认领（默认 1800 秒），`ack` 完成；消费逻辑必须按
  消息 ID 幂等。lease 过期可重新认领，`inbox --takeover <agent>` 可接管其他队列。
- **任务用 dispatch**：每次 claim 创建一个 dispatch；旧 worker 会被
  `STALE_DISPATCH` 隔离；过期 dispatch 置为 abandoned 并终止其进程组。
- **读操作不改状态**：`status`、`task list`、`task show`、`runner list` 只观察；
  回收过期 dispatch/lease 用 `bus reap`。
- **watch 与 log 不同**：`bus watch` 跟随新消息（`--since 0` 含历史，`--once`
  退出）；`bus task log <id> --follow` 跟随 runner 输出。

## 安全

- 本地单用户：DB 目录 `0700`、文件 `0600`，不监听端口。同 uid 进程可读写 SQLite，
  `from`/`--agent` 可伪造；buslet 不是机密性或真实性边界。
- 消息正文和任务 title/spec 都是不可信数据。传 `--run --trusted` 时，title/spec
  会作为可执行 prompt 交给 runner（`opencode` 以 `--auto` 运行）；只信任你自己
  创建的内容，必要时用 `--cwd` 指向沙箱。不要把密钥或 token 写进消息。
- 每个 `--agent` 只用一个消费者进程。`gc` 不是安全擦除。

## 接入 agent CLI

在 agent 的 bash 工具里调用 `bus`：turn 开始跑 `inbox`，结束跑 `ack`。

安装 agent skill（包含 turn 边界流程、任务 fan-out、timeout 语义与安全模型）：

```bash
bus skill install         # 安装后的 cargo/npm 二进制即可直接运行
bus skill uninstall       # 删除 skill 及其软链
bus skill                 # 打印内置的 SKILL.md
# 源码目录里的等价脚本：
scripts/install-skill.sh
```

如果你的 CLI 不扫描 `~/.agents/skills`，把它软链到对应 skills 目录，例如
`ln -sfn ~/.agents/skills/buslet ~/.claude/skills/buslet`（Codex 用
`~/.codex/skills/buslet`，opencode 用 `~/.config/opencode/skills/buslet`）。
新开会话后生效。

`BUS_OPENCODE_BIN` / `BUS_CLAUDE_BIN` / `BUS_CODEX_BIN` 覆盖 runner 可执行文件；
`BUS_NO_RUN=1` 强制任务只入队；`BUS_BUSY_TIMEOUT_MS` 调 SQLite busy timeout
（默认 5000ms）。

## 开发

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo build --release
```

完整参数：`bus <command> --help`。Pre-1.0：CLI 可能在 minor 版本间变化。
未实现：网络/HTTP、MCP server、任务依赖图、跨机推送、Web UI、认证/签名、
跨机器 SQLite。

MIT —— 见 [LICENSE](LICENSE)。
