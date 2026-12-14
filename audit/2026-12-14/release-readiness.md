# buslet v0.5.1 发布前审计

- 日期：2026-12-14
- 对象：`<repo>`，`buslet 0.5.1` / schema v7
- 仓库：`wusende/buslet`。旧的 `wusende/agent-bus` 与含 P0 的 v0.5.0 tag 已删除，
  当前仓库从干净的 v0.5.1 历史开始。
- 范围：开源发布就绪（正确性、并发、进程生命周期、安全边界、文档一致性、打包与许可）
- 结论：**v0.5.0 不可用；v0.5.1 在修复下列 P0/P1 后可以发布。** 两路独立审计 + 协调者复核，
  共发现 2 个 P0、多个 P1。所有 P0 已修复并有回归测试；P1 已修或明确写入限制。

## 方法

- 两路独立只读审计：一路看 `src/lib.rs` 的事务/lease/进程生命周期/导入导出，一路看
  CLI/README/打包/隐私；协调者复核关键路径并落修复。
- `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`
  （5 个单元 + 67 个集成测试）、`cargo build --release`。
- 用 release 二进制在临时库上跑端到端 smoke：消息 `send → inbox → reply → ack`、
  任务 `create → await → result`（stub runner）、`doctor`。
- 对全部待提交文件做密钥/隐私扫描：私钥、GitHub token、`sk-*`、`ks_*`、
  绝对家目录路径、ANSI 控制字符。
- 对照 `bus --help` / 子命令 help 与 README（英文主文档 + 中文镜像），核对默认值、
  退出码、JSON 字段与测试数量。
- 检查许可与依赖：项目 MIT；依赖均为 MIT/Apache-2.0 系宽松许可。

## P0（阻断，已修复）

| ID | 问题 | 证据 | 修复 |
|---|---|---|---|
| P0-1 | `runner kill <dispatch>` 没有按 dispatch 过滤：先把整个 live snapshot 取出来，循环杀掉所有 runner；指定一个 dispatch 等于执行 `--all`。 | 旧 `src/main.rs` 的 `runner kill` 分支；用两个 stub runner 可复现两个都被杀。 | 指定 `<dispatch>` 时把 rows 收窄到单行；新增 `runner_kill_with_dispatch_only_stops_that_runner`，验证另一个任务仍为 `dispatched`。 |
| P0-2 | `runner_pgid` 未校验：`pgid=1` 会执行 `kill(-1, SIGKILL)`；`i64 as u32` 截断可把 `2^32+1` 变成 1；`import` 原样恢复 live PID，reaper/`runner kill` 可误杀同 uid 的任意进程组。 | `terminate_process_group` 旧条件 `pgid > 0`；`kill_runner`/`signal_group` 只拒绝 0；审计中已在隔离库实际触发 `kill(-1)` 并终止会话。 | `terminate_process_group`/`signal_group`/`kill_runner`/`group_or_pid_alive` 统一拒绝 PID/PGID `<= 1`；所有 PID 转换用 `try_from` 并过滤非法值；`import` 丢弃 live dispatch 的 PID；新增 `process_group_pid_one_is_rejected`、`import_drops_pids_of_live_dispatches`。 |

## P1（已修复或明示）

| ID | 问题 | 处理 |
|---|---|---|
| P1-1 | 同一 dispatch 可被两个 `task exec` 同时执行，产生双 runner/孤儿。 | 新增 `Store::claim_runner_slot`：`UPDATE ... WHERE state='dispatched' AND (runner_pid IS NULL OR runner_pid=self)`，第一个进程胜出；spawn 后写回真实 PID。 |
| P1-2 | spawn 成功后 `set_dispatch_runner` 失败被忽略；stdin 写入失败直接返回，留下未记录的 runner。 | 两处 `set_dispatch_runner` 都处理错误：失败时 `kill_runner` 子进程并标记任务失败；stdin 写失败同样清理。 |
| P1-3 | reaper 在自己的进程组里跳过 kill，却仍然 abandon + requeue，导致旧 runner 双跑。 | `terminate_process_group` 返回是否已安全清理；self-pgrp/EPERM 时 reaper 不回收，保持 `dispatched`，等进程退出后再处理。 |
| P1-4 | `ensure_parent` 无条件 chmod 已存在的父目录：`--db ./bus.db` 会把当前项目目录变成 0700。 | 只对本次创建的目录 `chmod 0700`；已存在目录不动。 |
| P1-5 | 旧/已 abandon 的 dispatch 仍可把新 attempt 的任务标 failed。 | `task_abort_dispatch` 只在该 dispatch 仍是任务当前 `dispatched` dispatch 时生效；旧 dispatch 返回 `None`。 |
| P1-6 | 任务标题、note、runner log 未做终端转义；ANSI 清理只处理 CSI，漏 OSC/DCS。 | `strip_ansi` 覆盖 CSI/OSC/DCS/SOS/PM/APC 并丢弃 C0；`task list/show/watch/log`、`runner list` 的人类输出统一 `escape_control`；新增标题 ESC/OSC 回归测试。 |
| P1-7 | README 声称并发超限任务会在槽位释放后自动启动，实际没有后台调度器。 | 文档改为：用 `task run <id>`、`task run --ready`，或重复同 dedupe-key 的 `task create`。 |
| P1-8 | `opencode` runner 把任务标题作为 `--title` 放进 argv，与“prompt 只走 stdin”不符。 | 删除 `--title` 参数；标题和 spec 只通过 stdin prompt 传递。 |
| P1-9 | `status` / `task list` / `runner list` 会惰性回收过期 dispatch 并可能杀 runner，文档未说明。 | README 新增“Status and reaping”节，明确这是写操作；需要纯观察时用 `task show`。 |
| P1-10 | 消息 claim 只按 agent 名 fencing；同名旧进程可 ack/release 新 claim。 | 协议层暂不改；在 README 安全模型与 `SECURITY.md` 明确“一个 agent 名一个消费者进程”，消费逻辑按消息 ID 幂等。 |

## P2（已修复或记录）

- 删除未使用的 `anyhow` 依赖。
- `--body -j` 不再误触发 JSON 输出：使用 clap 解析后的 `json` 字段。
- `doctor` 人类输出不再打印 `Option` 调试格式。
- 安装说明补 `mkdir -p ~/.local/bin`。
- README 明确 `task create` 会把 title/spec 交给 runner，`opencode` 以 `--auto` 运行；只接受可信内容。
- 澄清 hard timeout 的例外：SIGTERM 后 2 秒内以 0 退出算 grace 内完成。
- 历史审计文档中的本机绝对路径替换为 `<repo>`；带 ANSI 的终端流水账移至
  `audit/local/` 并加入 `.gitignore`。

## 已验证的核心约束

- **消息**：`inbox` 的 claim 在 `BEGIN IMMEDIATE` 中完成；并发线程/进程 claim 测试通过；
  `ack` 仅限认领者；`reply` 按 `(reply_to, from_agent)` 幂等；lease 过期可回收，
  `attempts >= 5` 置 dead。
- **任务**：dispatch 与 task 状态机分离；旧 dispatch 的 `done` 报 `STALE_DISPATCH`；
  lease 回收先终止旧进程组；`task await` 超时不杀 runner；硬超时/取消/失败会清理进程组。
- **输入**：agent 名、ULID、body/meta 大小、lease/limit/priority 均有边界校验；
  人类输出对 body/title/note/log 控制字符做可见转义，JSON 原样。
- **文件**：新建 DB 目录 `0700`、文件 `0600`；拒绝 symlink DB；`doctor` 不建库。
- **网络面**：不监听端口、不发网络请求；runner 仅通过子进程 stdin 接收 prompt。

## 发布检查清单

- [x] 源码、测试、Cargo.lock 入库；`target/`、`bin/bus`、`*.db` 忽略
- [x] `LICENSE`（MIT，2026 wusende）、`SECURITY.md`、`CHANGELOG.md`
- [x] 英文 `README.md` + 中文 `README.zh-CN.md`
- [x] CI：ubuntu 测试、macOS 编译检查、fmt/clippy/release build
- [x] 无密钥、无本机绝对路径、无 ANSI 脏数据进入提交
- [x] P0/P1 修复 + 回归测试（5 unit + 67 integration）
- [x] 推送 `v0.5.1`；`v0.5.0` 含 P0，CHANGELOG 已标注为内部预发布、不可用
- [x] GitHub Actions：Linux 测试、macOS 编译检查、fmt/clippy/release build 全绿
- [ ] GitHub Release：当前 GitHub API token 无 releases 写权限（403），需在网页创建或换有 `contents: write` 的凭证

## 残留风险（非阻断）

- 本地单用户信任模型：`--agent`/`from` 可伪造，同 uid 可读改 DB；这是设计边界，
  已在 README 与 `SECURITY.md` 写明。
- PID 复用误杀窗口：清理前 PGID 可能被同 uid 的无关进程复用。当前用 `<=1` 与
  `try_from` 消除了最危险的路径，但没有持久化 `/proc/<pid>/stat` starttime；
  共享主机上建议短 lease、一个用户一个 DB。
- 消息 claim 只按 agent 名 fencing（P1-10）；同名多消费者仍是已知限制。
- 从其他主机恢复原始 SQLite 备份时，历史 live dispatch 的 PID 仍可能残留；
  跨机迁移优先用 `export`/`import`（已丢弃 live PID）。
- macOS 可编译运行，但 `runner list` 没有 `/proc` 实时进程扫描，只依赖持久化状态。
- v1–v6 迁移代码存在，但测试只覆盖 v1/v2/v3；README 不应承诺未测试的版本组合。
