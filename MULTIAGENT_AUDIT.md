# buslet 多 agent 编排 / 使用审计（dogfood）

- 日期：2026-12-09
- 对象：`<repo>`，`bus 0.3.0`（schema v4）
- **说明**：本文是 v0.3 的审计快照；列出的 P0/P1 已在 v0.5.0 / schema v7 修复，见文末「修复状态」。
- 方式：用 bus 自己的任务调度器启动 3 个独立 opencode worker（不同模型），分别审计「编排 UX」「消息层」「可靠性」；协调者用 bus 的消息层收发 start/done 通知，并做第一手编排。
- 约束：仓库只读、未改任何源码/文档；默认库 `~/.agents/bus/bus.db` 未写入；所有实验在 `/tmp/opencode/buslet-audit/` 下。
- 原始报告：`audit/2026-12-09/auditor-{orch,msg,core}.md`

---

## TL;DR

| 维度 | 结论 | 等级 |
|---|---|---|
| 消息层（send / inbox / ack / reply / request / await / group） | 基本顺畅；幂等、错误契约、lease 诚实化都实测生效 | B |
| 任务编排层（task create / runner / 恢复 / 结果 / 取消） | **不顺畅**；五条编排主路径缺命令 | D |
| 可靠性（崩溃 / 并发 / 心跳 / 重派） | **有条件可用**；存在重复执行窗口 | C |
| 本次 dogfood 本身 | 成功：3 个真实 worker 并发跑完，5–12 分钟/个 | — |

**一句话**：核心消息与 claim 事务底座扎实，`task create` 的自动 runner 能作为 fan-out 起点；但「续跑、等结果、取结果、发现死 runner、真正取消」都没有顺手的命令，协调者必须自己 `task claim + setsid task exec`、`cat` 日志、`ps/kill` 兜底。**当前适合有人盯着的会话内协作，不适合无人值守的多 worker 长任务编排。**

---

## 本次 dogfood 时间线

| 时间（本地） | 事件 |
|---|---|
| 21:05:22 | smoke 任务 `01M9DEH5SCVEHTTQWMY3P3SN9V`，4 秒完成，验证 runner 链路 |
| 21:07:02 | 连续创建 3 个审计任务（不同模型、不同 owner） |
| 21:12:45 | `auditor-core` 完成（5m43s） |
| 21:14:09 | `auditor-msg` 完成（7m07s） |
| 21:18:31 | `auditor-orch` 完成（11m29s） |
| — | 3 个 worker 都通过 bus 发来了 `started` / `done` 状态消息；协调者 `inbox` + `ack` 正常 |

任务明细：

| 角色 | 模型 | task / dispatch | 用时 | 结论等级 |
|---|---|---|---|---|
| auditor-orch | `opencode-go/deepseek-v4.1-flash` | `01M9DEM83DSFPJNDC2WW6P6716` / `01M9DEM83EXSVPJP9GR8JAKKHH` | 11m29s | 不顺畅 |
| auditor-msg | `opencode-go/glm-5.3-flash` | `01M9DEM83P6QJA5GCRM5CXZ2B2` / `01M9DEM83QM5NDMYSW4E78N4Y5` | 7m07s | 基本顺畅 |
| auditor-core | `opencode-go/gpt-6-luna` | `01M9DEM83WV173YW25V77Z2QAP` / `01M9DEM83YR8MQFRRZG783BBGG` | 5m43s | 有条件可用 |

**dogfood 的直接结论**：`task create`（默认 `--runner opencode`）确实能一条命令拉起真实 worker，3 个并发、不同模型、不同任务都能跑完；`runner list` 能看到 pid/模型/日志；消息通知闭环可用。问题全部集中在**任务生命周期的后半段**。

---

## P0：阻断日常编排

### P0-1. `ready` 任务没有续跑入口：并发上限和 `task retry` 之后会永久停住

实际复现（stub runner，不烧模型）：

```bash
# 槽位已满时创建任务：保持 ready
$ bus task create ... --max-running 2 --dedupe-key conc-3 --json
{"ok":true,"task":{"state":"ready"},
 "run":{"started":false,"reason":"concurrency_limit",
        "error":"agent w1 has 2 active runners (max 2)"}}

# 槽位空出后，按 README「稍后重试 create 即可」重跑同一条命令
$ bus task create ... --max-running 2 --dedupe-key conc-3 --json
{"already":true,"ok":true,
 "run":{"started":false,"reason":"already_exists"}}
# 任务仍是 ready，没有任何 runner 被启动

# 失败任务 retry：只改状态，不启动
$ bus task retry <failed_task> --agent coord --json
{"ok":true,"state":"ready"}

$ bus task --help
# create list show claim exec heartbeat retry assign done fail release cancel
# 没有 run / start / resume
```

**为什么痛**：并发上限本应是「排队」，实际是「死信」。`--no-run`、`--runner none`、`concurrency_limit`、`task retry`、`task release --retry` 五条路径都会留下 `ready`，但没有服务会消费它；唯一的续跑方式是协调者知道内部组合：

```bash
bus task claim --agent w1 --limit 1 --lease 60 --json
setsid bus --db ... task exec <dispatch> --agent w1 --runner opencode \
  --cwd ... --lease 60 --log logs/manual.log >logs/manual.log 2>&1 &
```

这是 white-box 操作，不是编排 API。且 README 明确说「稍后重试 create 即可」，与实测相反。

**建议**：增加 `task run <id>` / `task start --state ready --all`；`task retry --run`；`task create` 在 `concurrency_limit` 时把任务登记为「等待槽位」，槽位释放时自动续跑（或至少提供 `task run --queued`）。把 `run.reason` / `last_error` 持久化进 task，`task show` 可见。

### P0-2. worker 的答案不在 bus 里，也没有 `task log/result/await`

实际输出：

```bash
$ bus task show <done_task> --json | jq -r .task.result
runner=opencode exit=0 log=logs/01M9DENPH9K7FN590MXSK0EEMR.log

$ cat logs/01M9DENPH9K7FN590MXSK0EEMR.log
STUB ANSWER: the full worker answer is here, line 1
STUB ANSWER line 2
executed 01M9DENPHA5DZQYG4DWPPBXZ34      # ← bus 自己追加的
```

- `result` 只有「退出码 + 日志路径」，worker 的完整答案在 ANSI 混杂的日志里；失败时也只有 `runner=opencode exited 1 log=...`。
- 命令面没有 `task log <id> --tail`、`task result <id>`、`task await <id...>`；`log --task` 也不是 runner 日志。
- runner 的 prompt 只有 title + spec（`src/main.rs:1965`），**不包含 task id / dispatch id**，worker 想主动 `task done --result` 也不知道 id。
- 本次审计的 3 个 worker 是按协调者约定把报告写到文件，协调者再 `cat`；bus 自身不提供这个收尾能力。

**为什么痛**：编排 5 个 worker 的核心动作就是「等它们完成 + 收答案」。现在协调者要轮询 `task list/show`，再逐个读文件/日志，还要从日志里剥掉 bus 的尾行；如果 worker 输出 JSON，尾行会直接破坏解析。

**建议**：`task exec` 自动捕获 stdout 尾部（例如最后 4 KiB）写入 `tasks.result`；增加 `task log <id> --tail N`、`task result <id>`、`task await <id...> --timeout`；把 task/dispatch id 注入 prompt 或环境变量；bus 自己的 `executed <dispatch>`/错误行与 worker stdout 分开。

### P0-3. 进程生命周期不可控：`cancel` 不杀、kill -9 留孤儿、lease 重派会双跑

**3a. `task cancel` 成功但 runner 继续跑，且从所有视图消失**（实测）：

```bash
$ bus task create ... --owner w4 --title cancel-me --body "SLEEP" --json
{"run":{"pid":109705,"started":true,...}}
$ bus task cancel <task> --agent coord --json
{"ok":true,"state":"canceled"}

$ ps -p 109705
109705 ... <repo>/bin/bus ... task exec ... --agent w4 ...
$ bus runner list --json
[]                              # 被取消的任务不在列表里
$ bus runner kill --all --dry-run --json
{"count":0,...}                 # 也扫不到
```

取消返回成功，实际 worker 还在烧 token，而且 `runner list` / `runner kill --all` 都看不到它，只能 `ps/kill` 手工处理。协调者在另一个 scratch 库独立复现：`task cancel` 后 pid `112147` 仍存活，`runner list` 返回 `[]`，`runner kill --all --dry-run` 返回 `count:0`。

**3b. `kill -9 bus task exec` 会留下孤儿子 CLI**（auditor-core 实测）：

- `setsid` 后子 CLI 不随 supervisor 退出；heartbeat 只在 supervisor 线程里，随 supervisor 死亡而停止。
- lease 到期后任一 `task claim` 把旧 dispatch 标 `abandoned` 并创建新 dispatch，但旧 CLI 仍在执行同一任务 → 重复执行。
- `runner list` 只扫描 `bus task exec` 进程，孤儿不在其中；`runner kill --all` 无法清理。

**3c. heartbeat 遇到一次 `BUSY` 就永久退出**（auditor-core 实测）：

```text
bus: heartbeat failed for dispatch 01M9DETM0KP6JXW8F6G2ZHR55B: database busy
# 随后 task claim 得到新 dispatch；原 stub CLI 仍存活
```

`src/main.rs:2146-2165`：心跳线程任一错误仅打印后 `break`；子 CLI 继续跑，lease 到期后被重派。默认 30 分钟 lease 只是把窗口推迟。

**为什么痛**：对不可幂等或高成本任务，双跑就是事故；而产品提供的 cancel/kill 恰恰在此时失效。

**建议**：
- `task cancel` / `task release` 改状态前先对 dispatch 的进程组发 `SIGTERM`，grace 后 `SIGKILL`；再置 `abandoned/canceled`。
- `runner list` / `runner kill` 扫描所有本 DB 的 `bus task exec`，不按 task state 过滤；增加 `--orphans`。
- 持久化 runner 的 PID/PGID/启动标识；supervisor 死亡时可靠终止子进程；重派前确认旧进程已停（fencing）。
- heartbeat 对 `BUSY` 做有界退避重试；持续失败时停止子 CLI 或明确 fencing，而不是只停心跳。

### P0-4. 没有任务级活性视图和超时：崩溃/卡死任务会挂到 lease 结束

实测：

```bash
$ kill -KILL -<pgid>            # stub runner 整个进程组
$ bus task show <task> --json
{"task":{"state":"dispatched"},"dispatches":[{"state":"dispatched","lease_until":"..."}]}
# lease 还有约 30 分钟
$ bus task claim --agent w11 --limit 1 --json
{"claims":[]}                   # lease 未过期，claim 不到
$ bus status --json
{"counts":{"acked":0,"claimed":0,"dead":0,"pending":0},...}
# status 只有消息计数，看不到任何 task
$ bus runner kill <dispatch> --json
{"error":{"code":"NOT_FOUND",...}}
$ bus runner list --json
[{"task_id":"...","alive":false,"pid":null,"state":"dispatched"}]
```

- `task list/show` 不显示 `alive` / lease 剩余；崩溃任务和正常运行看起来一样。
- `status`/`who` 是纯消息视图；没有 `status --tasks`。
- lease 只在「下一次 `task claim`」时顺带回收；没人 claim 就挂满 30 分钟。
- 没有 `--timeout` / 最大运行时长；子 CLI 卡死时心跳会一直成功，任务永远不会因 lease 过期被回收，槽位被永久占用。

**为什么痛**：协调者看一眼 `status` 以为系统空闲，实际有 worker 已经死了或卡住；30 分钟内无法自动恢复，5 个 worker 里坏一个就少一个槽位。

**建议**：`task list/show` 增加 `alive`、`lease_expired`、`seconds_to_lease`；`status` 增加 task 各状态计数和 `dispatched_without_process`；`task list/status` 触发惰性 reap；`task create/exec` 增加 `--timeout`/`--max-runtime`，超时杀进程组并置 failed/timeout；`runner kill` 对「dispatched 但进程已死」给出可行动结果。

---

## P1：明显摩擦（按影响排序）

1. **`task list` 默认 20 条静默截断，无 `total`/`next`**。auditor-orch 的库里实际 34 条，默认只返回 20，最早的 `batch-01` 不在结果里；没有 `has_more` 提示。搭配 P0-1/P0-4，最老的卡住任务正好被藏起来。建议返回 `total`/`next_cursor`，支持 `--all`/分页，或让 `status` 给出按 state/owner 的计数。
2. **`task list --json` 每行都带完整 `spec`，没有 compact 模式**。协调者实测 4 条任务（3 条长 spec）的 `task list --json` 为 14,010 字节；20 条长任务会到百 KB 级。建议默认省略 spec（或 `--compact`），`task show` 再取全文。
3. **`task release <task-id>` / `task fail <task-id>` 不带 `--dispatch` 时报 `NOT_FOUND`**，但 help 写的是「Task ULID or dispatch ULID」。恢复时最自然的输入是 `task list` 里的 task id，结果以为任务被删了。建议先按 task id 找 active dispatch；task 存在但无 active dispatch 时报 `TASK_STATE`/`NO_ACTIVE_DISPATCH`。
4. **`run.log` / `result` 的日志路径可能是相对路径**。`--db scratch-orch.db` 时得到 `logs/<id>.log`；换个 cwd 就 `cat` 不到。建议一律存 canonical 绝对路径，或只暴露 `task log <id>`。
5. **`reply` 成功输出没有 `to_agent`**。auditor-msg 实测把 `pong` 回复到了错误的第三者收件箱，发送方 JSON 只有 `{id,seq,thread_id}`，无从发现。建议输出 `to_agent`，或发送前打印 `will reply to: <agent>`。
6. **`log --thread <root_id>` 不包含根消息**。根消息 `thread_id` 为 NULL，按 thread 过滤只返回回复，新接手的 agent 还原对话永远缺第一句；实测还会出现 `count:0`。建议谓词改为 `id = <id> OR thread_id = <id>`。
7. **`@all` / `@group` 靠历史推导，新 agent 收不到广播且无警告**。auditor-msg 实测 `c1` 全程在场但不在 `@all` 列表；`group add` 之后才被计入。建议广播结果带 `skipped_unknown`，README 把「新 agent 先 `group add` 或被点名一次」写进 onboarding。
8. **`TIMEOUT` / `LEASE_EXPIRED` 标 `retryable:false`，但正确动作就是重试**。agent 代码普遍把 `retryable:false` 当放弃信号。建议置 true，或在 message 里写「re-await / re-claim」；`LEASE_EXPIRED` 附 `now_claimed_by`。
9. **`status` 的 claimed 只有总数**，看不出谁握着、握了多久。建议 `status` 增加 `claimed_by_agent: {agent: [count, oldest_lease_until]}`，或 `who` 的 claimed 附最老 lease。
10. **未知组 / 空组报 exit 1 `INVALID`**，按项目自己的退出码契约应是 exit 2（usage）。影响小，但自动重试会多打几轮。
11. **跨 agent 无队列共享/接管**。不同 agent 名永远认领不到对方的 inbox，`release` 也报 `NOT_OWNER`；某 agent 崩溃后其消息队列只能等人回来。README 的「另一 consumer 可以重新认领」实际指「同一 agent 的新一次 claim」，措辞误导。建议提供 `inbox --takeover <agent>` / `release --as` 或共享队列语义（本地单用户模型下无安全障碍）。
12. **prompt 通过 argv 传给子 CLI，`ps` 可见**。协调者实测 `ps -o cmd -p <opencode>` 能看到完整 task spec；即使用 `--body-file -` 创建任务，runner 仍把 prompt 作为 `opencode` 的命令行参数（`src/main.rs:1980-1992`）。如果任务正文含代码/内部信息，会泄露给同 uid 进程。建议通过 stdin 或临时文件传递 prompt。
13. **`runner list` 不带 task title**，只有 task_id；要回答「这个 runner 在干什么」需 N+1 次 `task show`。建议补 title/owner。
14. **文档/help 与实测不一致 4 处**（auditor-orch 汇总）：并发上限「稍后重试 create」、进程退出后 runner 是否还在列表、`task release/fail <task-id>` 的单参数、`--runner nonsense --no-run` 不在入库前校验。建议逐条修正文档或实现。

---

## 做得好的地方

1. **claim / dispatch 事务底座扎实**。4 个进程并发 `inbox` 消费 24 条消息：`claimed=24, unique=24, exactly_once=true`；`cargo test` 4 unit + 51 integration 全绿，`clippy --all-targets -- -D warnings` 无警告（auditor-core 实测）。
2. **并发上限是原子的**。`--max-running 2 --max-total 4` 连发 4 条，恰好 2 条 `started:true`、2 条 `ready`；返回 `run.limits` 和 `reason:"concurrency_limit"`，没有超发。
3. **`runner list` 是真实 `/proc` 视图**，返回 pid/alive/runner/cwd/log/lease/dispatch/task；`runner kill` 对 live runner 会落 `failed`，避免 lease 到期后继续烧钱。
4. **lease 诚实化修复生效**。过期后 `touch`/`ack`/`task heartbeat`/`task done` 返回 `LEASE_EXPIRED`，不再静默续约；`NOT_CLAIMED` / `CLAIMED_BY_OTHER` / `LEASE_EXPIRED` 三码可区分。
5. **JSON / 退出码 / 幂等稳定**。成功 0、运行时 1、用法 2、忙 3、超时 4；`--json` 错误也可解析；`--dedupe-key` 在消息和 task 两侧都实测幂等。
6. **`request` / `await` 边界修好了**。超时后回复迟到再 `await` 能拿到；回复被自己先 `inbox` 手动 ack 后 `await` 也返回（历史 N9 修复生效）。
7. **`inbox --wait` 真长轮询**，实测 3 秒请求阻塞 3.24 秒；`watch --once --since 0` 可回放；人类输出对控制字符转义、正文截断、`--body-file -` 多行都正常。

---

## 如果只改 3 处

1. **任务续跑 API**：`task run/start <id>`（复用 `task exec` 的 setsid + 心跳 + 日志路径），`task retry --run`，并让并发上限释放时自动续跑登记的 ready 任务。没有这个，`--max-running` 和失败恢复都是死信。
2. **结果与等待**：`task await <id...> --timeout` + `task result <id>` + `task log <id> --tail N`；自动捕获 stdout 尾部写进 `result`；把 task/dispatch id 注入 prompt。没有这个，协调者永远在轮询 + `cat` 文件。
3. **进程生命周期**：`cancel`/`release` 先杀进程组再改状态；持久化 PGID/orphan reaper；heartbeat 对 `BUSY` 退避重试。没有这个，取消和崩溃恢复会留下双跑窗口。

这三处落地后，再补 P0-4 的活性视图（`alive`/`lease_remaining`/`status --tasks`），才谈得上「无人值守编排」。

---

## 现在的适用建议

- **可以放心用**：有人盯着的会话内并行 fan-out（3–5 个 worker）；worker 自己把完整报告写文件，协调者轮询 `task list` + `task show` + `cat` 日志；任务可幂等/可重跑。
- **暂不建议**：无人值守、长时间、高成本或不可幂等的任务；尤其不要依赖 `task cancel` 止损，也不要在没有外部看门狗时使用默认自动 runner。
- **5 个 agent 长期在线协作**：消息层还缺推送/唤醒、在线状态、共享队列/接管（详见 `auditor-msg.md` 第 4 节）。现状 workaround 是每个 agent 跑 `inbox --wait 60` 循环 + 周期 `kind:status` 心跳。

---

## 附：复现与证据

启动本次 3 个 worker 的核心命令（协调者实际执行）：

```bash
bus --db /tmp/opencode/buslet-audit/bus.db task create \
  --agent coord --owner auditor-orch \
  --title "审计：多agent编排是否顺手（编排者视角）" \
  --model opencode-go/deepseek-v4.1-flash \
  --cwd <repo> \
  --body-file /tmp/opencode/buslet-audit/prompts/auditor-orch.md --json
# auditor-msg / auditor-core 同构，模型分别为 glm-5.3-flash / gpt-6-luna
```

- 原始报告（完整摩擦点、命令输出、修复建议）：
  - `audit/2026-12-09/auditor-orch.md`（编排 UX，18 KB）
  - `audit/2026-12-09/auditor-msg.md`（消息层，13 KB）
  - `audit/2026-12-09/auditor-core.md`（可靠性，9 KB）
- 审计数据库：`/tmp/opencode/buslet-audit/bus.db`（独立库，未碰默认库）
- 任务日志：`/tmp/opencode/buslet-audit/logs/<task_id>.log`
- 仓库源码/文档未被修改；默认库 `~/.agents/bus/bus.db` 审计前后均为空（0 条消息/任务）。

---

## 修复状态（2026-12-09，v0.5.0 / schema v7）

审计列出的 P0/P1 已全部处理，`cargo test`（4 unit + 64 integration）与 `cargo clippy --all-targets -- -D warnings` 均通过。

### P0

- **续跑**：新增 `task run <id>` / `task run --ready` / `task retry --run`；并发上限释放后，用同样的 `--dedupe-key` 重试 `task create` 会启动原 ready 任务。任务持久化 runner/cwd/lease/timeout、`last_run_reason`、`last_error`。
- **结果与等待**：新增 `task await <id...> --timeout`、`task result <id>`、`task log <id> --tail`；`task exec` 捕获 worker stdout 尾部（16 KiB、去 ANSI）写进 `tasks.result`；prompt 注入 task/dispatch id。
- **进程生命周期**：`task cancel` / `task release` / CLI `task fail` 终止 runner 进程组；runner 独立 `setsid` 并持久化 PID/PGID/log；lease 回收前先杀旧进程组；heartbeat 对 `BUSY` 重试，连续失败/lease 失效时停止子 CLI；`runner list` 覆盖 orphan 和 dead process，`runner kill` 可用持久化 PGID 清理孤儿。
- **活性与超时**：`task list/show` 增加 `alive`、`lease_remaining_secs`、`log_path`；`status` 增加 `task_counts`、`claimed_by_agent`、`dispatched_without_process`；`task create/exec/run` 支持 `--timeout` + `--timeout-grace`（软超时，默认 N/2 且 5..=120 秒，grace 内完成不算超时）；超时杀进程组并置 failed；`task list`/`status` 惰性回收过期 dispatch；`runner kill` 对被取消/已死任务不再返回 `NOT_FOUND`。

### P1

- `task list` 增加 `total` / `offset` / `has_more` / `next_offset`，`--compact` 省略 spec/result/last_error/meta；`task show` 的 `dispatch` 改为最近一次 dispatch（含已完成/失败）。
- `task release/fail <task-id>` 可解析 active dispatch；无 active 时返回 `NO_ACTIVE_DISPATCH`（不是 `NOT_FOUND`）。
- 日志路径统一 canonical 绝对路径。
- `reply` JSON 增加 `to_agent`；`log --thread` 包含根消息。
- `inbox --takeover <agent>` 接管死 agent 队列；`reply`/`ack`/`release` 可继续操作。
- `@all` 返回 history 警告；未知/空组改为 `USAGE`（exit 2）；README 写明组变更不召回已发广播。
- `TIMEOUT` / `LEASE_EXPIRED` 标记 `retryable:true`；`status.claimed_by_agent` 带 count + oldest lease。
- runner prompt 改为 stdin 传递，子进程 argv 不再包含任务正文（新增回归测试）。
- `task create` 无论是否 `--no-run` 都校验 runner 名。
- schema v7 迁移（v1/v2/v3/v4/v5/v6 自动升级），导入接受旧 schema 的导出。

### 回归测试

新增覆盖：`task run` + `await` + `result` + prompt stdin、cancel/fail/timeout 杀 runner、并发上限释放后 retry create 续跑、`inbox --takeover` + `reply.to_agent` + thread root、task list 分页/compact、status task counts、@all warning、unknown group exit 2、timeout retryable。

### 文件

- `src/lib.rs`：schema v5、任务状态/续跑/结果/接管/错误语义。
- `src/main.rs`：新命令、runner 生命周期、进程组、结果捕获、分页/compact、status 增强。
- `tests/bus.rs`：64 个集成/并发测试。
- `README.md`：v0.4 命令与语义更新。
- `Cargo.toml` / `Cargo.lock`：0.4.0。
