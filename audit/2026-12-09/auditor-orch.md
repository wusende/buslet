# buslet 多 agent 编排审计（编排者视角）

- 审计员：`auditor-orch`
- 对象：`<repo>`，已安装 `bus 0.3.0`（schema v4）
- 方式：只读源码 + 只操作临时库 `/tmp/opencode/buslet-audit/scratch-orch.db`；自动执行用自写 stub（`BUS_OPENCODE_BIN=/tmp/opencode/buslet-audit/fake-opencode-orch.sh`），未创建真实模型 runner，未触碰 `~/.agents/bus/bus.db`（只按任务要求向协调者发 start/done 状态消息）。
- 历史评审（`README.md` / `REVIEW.md` / `OPENCODE_REVIEW.md` / `OPENCODE_UX_REVIEW.md`）已列的问题只在下文确认「修复是否生效」时提及，不重复计入新摩擦点。

---

## 1. 结论

**不顺畅（消息层顺畅，任务编排层不顺畅）。**

一句话：`create → 自动跑 → list/show → runner list` 的一次性 fan-out 能走通，并发上限也守得住；但**「续跑一个 ready 任务」「拿 worker 的答案」「发现 worker 死了」「真正取消一个正在跑的任务」这四条编排主路径都没有顺手的命令**——协调者必须自己 `task claim` + 手动 `setsid bus task exec`、自己 `cat` 日志、自己比对 `runner list` 的 `alive`、甚至用 `ps/kill` 兜底。任务一多、时间一长，就会被静默截断和 30 分钟的 lease 拖住。

等级：**不顺畅**。

---

## 2. 按严重度排序的摩擦点

### P0-1. `task cancel` 不杀 runner；被取消的进程随后从 `runner list` 和 `runner kill --all` 里同时消失

实际命令与输出：

```bash
$ bus --db scratch-orch.db task create --agent coord --owner w4 --title cancel-me --body "SLEEP cancel" --json
{... "run":{"pid":109705,"started":true,...}}

$ bus --db scratch-orch.db task cancel 01M9DETK38C5A0KX0D77CNGBNF --agent coord --json
{"already":false,"dispatch_id":"...","id":"01M9DETK38C5A0KX0D77CNGBNF","ok":true,"state":"canceled"}

$ ps -o pid,pgid,stat,cmd -p 109705
109705 109705 Ssl <repo>/bin/bus ... task exec ... --agent w4 ...

$ bus --db scratch-orch.db runner list --json
# 被取消的任务不在列表里（列表只取 state='dispatched'）

$ bus --db scratch-orch.db runner kill --all --dry-run --json
{"count":1,"dry_run":true,...}   # 只列出另一个 w1 runner，109705 不在内
```

**为什么编排者会痛**：`cancel` 返回 `ok:true,state:canceled`，看起来已经止损，实际 worker 进程还在跑并继续烧 token；更糟的是它从所有 bus 视图里消失，`runner kill --all` 也扫不到，只能靠 `ps`/`kill` 手工处理。取消是编排里最常见的纠偏动作，这里却是唯一一个「成功即失控」的路径。被取消的 `bus task exec` 最终退出时还会在日志里写 `task state: canceled`，bus 不留下任何可查询的结果。

**建议**：`task cancel` / `task release` 在改状态前先对 dispatch 的进程组发 `SIGTERM`（grace 后 `SIGKILL`），再置 `abandoned`；`runner list`/`runner kill` 扫描所有本 DB 的 `bus task exec`，不要按 task state 过滤；增加 `runner list --orphans`。

---

### P0-2. 没有任何命令能启动/续跑一个 `ready` 任务；并发上限和 `task retry` 之后任务会永久停在 ready

实际命令与输出：

```bash
$ bus --db scratch-orch.db task create ... --owner w1 --max-running 2 --max-total 4 --dedupe-key conc-3 --json
{"ok":true,"task":{"state":"ready"},"run":{"error":"agent w1 has 2 active runners (max 2)",
 "limits":{"per_agent":2,"total":4},"reason":"concurrency_limit","started":false}}

# 槽位空出后，按 README「稍后重试 create 即可」重跑同一条命令：
{"already":true,"ok":true,"run":{"reason":"already_exists","started":false},...}
# 不带 dedupe 重跑则会创建一条重复任务，原来那条 ready 仍不动

$ bus --db scratch-orch.db task retry <failed_task> --agent coord --json
{"already":false,"id":"...","ok":true,"state":"ready"}     # 只改状态，不启动 runner

$ bus task --help
# create list show claim exec heartbeat retry assign done fail release cancel
# 没有 run / start / resume
```

实际续跑只能走：

```bash
bus task claim --agent w1 --limit 1 --lease 60 --json
setsid bus --db ... task exec <dispatch> --agent w1 --runner opencode \
  --cwd ... --lease 60 --log logs/manual.log >logs/manual.log 2>&1 &
```

**为什么编排者会痛**：并发上限本来是「排队」，实际变成「死信」：`run.reason` 只在 `task create` 的一次性响应里，`task show` 的 task 字段里没有 `run`/`reason`/`last_error`（实测 ready 任务的 keys 只有 created_at/created_by/…/state/title 等），协调者过一会儿再看，无法区分「故意 `--no-run`」「并发被挡」「失败后 retry」。唯一的续跑方式需要协调者知道内部 `claim` + `exec` 组合，还要自己重建 runner/cwd/lease/log 并 `setsid` 放到后台；这不是编排 API，是 white-box 操作。

**建议**：增加 `task run <id>` / `task start --state ready --all`；`task create` 在并发受限时可选等待槽位或自动续跑；把 `run.reason`/`last_error` 持久化到 task 并在 `task show` 返回；`task retry` 可选 `--run`。

---

### P0-3. worker 的答案不在 bus 里：`result` 只有退出码 + 日志路径，没有 `task log/result/await`，日志还混着 bus 自己的输出

实际命令与输出：

```bash
$ bus --db scratch-orch.db task show 01M9DENPH9K7FN590MXSK0EEMR --json | jq -r .task.result
runner=opencode exit=0 log=logs/01M9DENPH9K7FN590MXSK0EEMR.log

$ cat logs/01M9DENPH9K7FN590MXSK0EEMR.log
STUB-BEGIN argv=run --standalone --auto ...
STUB ANSWER: the full worker answer is here, line 1
STUB ANSWER line 2
STUB-BEGIN-END
executed 01M9DENPHA5DZQYG4DWPPBXZ34        # ← bus 自己追加的
```

失败时也只有：

```bash
$ bus task show <failed> --json | jq -r .task.result
runner=opencode exited 1 log=logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log
$ tail -2 logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log
STUB failing on purpose
bus: invalid input: runner=opencode exited 1 log=logs/...
```

命令面里没有结果读取命令：

```bash
$ bus task --help          # create/list/show/claim/exec/heartbeat/retry/assign/done/fail/release/cancel
$ bus log --task <task_id> --json
{"error":{"code":"USAGE","message":"usage: log requires --agent <name>, --all, or --thread <ulid>"}}
```

另外，runner 的 prompt 只包含 title + spec（`src/main.rs:1965 task_prompt`），**不包含 task id / dispatch id**；worker 即使想用 `bus task done --result` 回传结构化结果也无从知道 id。它按 prompt 要求写到 stdout 的「concise summary」被 `bus task exec` 丢弃，只落进日志文件。

**为什么编排者会痛**：这就是「编排 5 个 worker」最核心的收尾动作。实测跑 5 个任务后，协调者需要做 5 次文件读取（task list 只能给路径），还要从混有 `executed <dispatch>` 和 `bus: ...` 的日志里剥出 worker 输出；如果 worker 输出是 JSON，bus 的尾行会直接破坏解析。没有 `task await`，只能轮询 `task list`/`task show`，轮询间隔就是完成延迟。失败原因也只能翻日志。bus 作为「消息总线」把最重要的消息留在了总线之外。

**建议**：`task exec` 自动捕获 stdout 尾部（如最后 4 KiB）写入 `tasks.result`，或支持 `--result-file`；增加 `task log <id> --tail N`、`task result <id>`、`task await <id...> --timeout`；把 task/dispatch id 注入 runner prompt（或环境变量），让 worker 能主动 `task done --result`；日志里给 bus 自己的行加独立标记/分离 stderr。

---

### P0-4. 没有 task 级活性视图：worker 崩溃后任务会以 `dispatched` 挂到 lease 结束（默认 30 分钟），`status` 完全看不到任务

实际命令与输出：

```bash
# stub runner 启动后直接 SIGKILL 整个进程组
$ kill -KILL -110106

$ bus --db scratch-orch.db task show 01M9DF14MK0CVSZB0BNZAQ3QFV --json
state dispatched
dispatches: [('dispatched', '2026-12-09T13:41:24.053Z')]    # lease 还有约 30 分钟

$ bus --db scratch-orch.db task claim --agent w11 --limit 1 --json
{"claims":[...]}    # 因为 lease 未过期，这条崩溃任务 claim 不到

$ bus --db scratch-orch.db runner kill 01M9DF14MK3WGQ88VVKEBTKJ7T --json
{"error":{"code":"NOT_FOUND","message":"not found: 01M9DF14MK3WGQ88VVKEBTKJ7T","retryable":false}}

$ bus --db scratch-orch.db status --json
{"counts":{"acked":0,"claimed":0,"dead":0,"pending":0},"db":"scratch-orch.db",
 "ok":true,"oldest_pending_at":null,"pending_by_agent":{},"schema_version":4}
```

`runner list` 能看出异常，但要求协调者自己做 join：

```bash
$ bus runner list --json
[{"task_id":"01M9DF14MK0CVSZB0BNZAQ3QFV","alive":false,"pid":null,"state":"dispatched"}]
```

**为什么编排者会痛**：最常用的 `task list` 只显示 `dispatched`，和正常任务一模一样；`status`/`who` 是纯消息视图（`status` 的 counts 只有 acked/claimed/dead/pending，没有 task），协调者看一眼以为系统空闲；`runner kill` 对死进程返回 `NOT_FOUND`，按文档去清理反而失败。lease 过期也只在下一次 `task claim` 时顺带 reap（`lib.rs:2536`），没有后台/惰性 reaper；如果没人 claim，任务能挂满 30 分钟。要恢复只能手动 `task fail <task> --dispatch <d>` 或 `task release <task> --dispatch <d> --retry`。

**建议**：`task list/show` 增加 `alive`、`lease_expired`、`seconds_to_lease`；`task list`/`status` 触发惰性 reap（或在 `task exec` 退出时落库、配合 watchdog）；`runner kill` 对「dispatched 但进程已死」返回可行动结果（或直接置 failed）；`status` 增加 task 各状态计数和 `dispatched_without_process` 计数。

---

### P1-5. `task list` 默认 20 条静默截断，无 `total`/`next`；老任务（包括卡住的 ready）会从全局视图消失

实际命令与输出：

```bash
$ bus --db scratch-orch.db task list --json | jq '.count, (.tasks|length)'
20
20                       # 库里实际 34 条
$ bus --db scratch-orch.db task list --limit 1000 --json | jq .count
34
$ bus --db scratch-orch.db task list --json | jq -r '.tasks[].title' | grep -c batch-01
0                        # 最早的 batch-01 不在默认 20 条里
```

返回里没有 `total`、`next`、`has_more`，`count` 就是本页条数。排序是最新在前，所以默认视图恰好把最老的、最可能卡住的任务藏起来。

**为什么编排者会痛**：5 个 worker 每天跑十几条任务，几天后就超过 20；「一次 `task list` 看全局」不再成立，而且没有任何信号提示「还有 14 条没显示」。配合 P0-2（ready 无法续跑）和 P0-4（崩溃任务挂着），最老的异常任务正好被截断掉。

**建议**：返回 `total`/`next_cursor`；支持 `--all` 或 `--page`；`status`/`who` 增加按 state/owner 的任务计数；默认排序或 `--since` 让协调者能稳定拉增量。

---

### P1-6. 恢复命令 `task release <task-id>` / `task fail <task-id>` 不带 `--dispatch` 时返回 `NOT_FOUND`（help 却写「Task ULID or dispatch ULID」）

实际命令与输出：

```bash
$ bus --db scratch-orch.db task release 01M9DF14MK0CVSZB0BNZAQ3QFV --agent w11 --retry --json
{"error":{"code":"NOT_FOUND","message":"not found: 01M9DF14MK0CVSZB0BNZAQ3QFV","retryable":false}}

$ bus --db scratch-orch.db task fail 01M9DEQF31TGK7Y0FEW1MC4R43 --agent w1 --reason x --json
{"error":{"code":"NOT_FOUND","message":"not found: 01M9DEQF31TGK7Y0FEW1MC4R43","retryable":false}}

$ bus --db scratch-orch.db task release 01M9DF14MK0CVSZB0BNZAQ3QFV --agent w11 \
    --dispatch 01M9DF14MK3WGQ88VVKEBTKJ7T --retry --json
{"already":false,"dispatch_id":"01M9DF14MK3WGQ88VVKEBTKJ7T","id":"01M9DF14MK0CVSZB0BNZAQ3QFV",
 "ok":true,"state":"ready"}
```

`task release --help` 写的是 `<ID>  Task ULID or dispatch ULID`，`--dispatch` 标注「optional when <ID> is a dispatch ULID」；实现里 `resolve_task_dispatch`（`src/main.rs:2331`）在没给 `--dispatch` 时无条件把位置参数当 dispatch 查 task，所以给 task id 必然 `NOT_FOUND`。

**为什么编排者会痛**：恢复时最自然的输入就是 `task list` 里的 task id，结果报「not found」，会让人以为任务被删了；实际任务存在，只差一个 dispatch id。多一轮排查，且错误码不可行动。历史评审已修过「dispatch 单参数」，但 task 单参数这条没有兑现。

**建议**：没给 `--dispatch` 时先按 task id 找该 task 的 active dispatch，找不到再按 dispatch id 解析；若 task 存在但无 active dispatch，报 `TASK_STATE`/`NO_ACTIVE_DISPATCH` 并提示下一步，而不是 `NOT_FOUND`。

---

### P1-7. `run.log` / `result` 里的日志路径可能是相对路径，换一个 cwd 就取不到唯一的答案指针

实际命令与输出：

```bash
$ cd /tmp/opencode/buslet-audit
$ bus --db scratch-orch.db task create --agent coord --owner w1 --title t2 --body "FAIL now" --json
{... "run":{"log":"logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log",...}}
$ bus task show 01M9DEPTCZJMDCBKXGF5MP81JZ --json | jq -r .task.result
runner=opencode exited 1 log=logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log

$ cd /tmp
$ cat logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log
cat: logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log: No such file or directory
$ ls /tmp/opencode/buslet-audit/logs/01M9DEPTCZJMDCBKXGF5MP81JZ.log
# 文件存在
```

**为什么编排者会痛**：日志路径是 `task show` 里唯一的结果入口；协调者换目录（比如从项目目录跑到 `/tmp` 跑审计脚本）就失联。路径风格还取决于 `--db` 写法：绝对 DB 得到绝对日志，相对 DB 得到相对日志，`runner list` 里同样是相对路径。对无人值守的轮询脚本，这是一类「结果静默丢失」。

**建议**：`run.log`/`result`/`runner list` 一律存 canonical 绝对路径；更好的做法是只暴露 `task log <id>`，由 bus 解析路径。

---

### P1-8. 文档/help 与实测有 4 处不一致，按文档写的恢复逻辑会踩空

| 文档承诺 | 实测 |
|---|---|
| README：「达到上限时…稍后重试 create 即可」 | 带 `--dedupe-key` 重试返回 `already:true` / `reason:"already_exists"` / `started:false`，不启动；不带 key 则创建重复任务，原 ready 仍不动（P0-2） |
| README：「进程退出后该 runner 不再出现在列表」 | 进程死后、任务仍 `dispatched` 时，`runner list` 仍返回该条，`alive:false,pid:null`（行为本身更好，但文档相反，P0-4） |
| `task release --help`：「Task ULID or dispatch ULID」 | 只给 task ULID 报 `NOT_FOUND`，必须 `--dispatch`（P1-6） |
| README：「`--runner` 可选 opencode\|claude\|codex」 | `task create --runner nonsense --no-run` 返回 `ok:true,state:ready` 并落库；直到真正 exec 才报 `unknown runner` |

**为什么编排者会痛**：编排脚本通常按 README/`--help` 写重试与恢复分支；上面任意一条都会让脚本走进「明明成功/明明存在」的错误分支，且错误码不指向真实原因。

**建议**：把「ready 任务不会自动跑」「死 runner 仍在列表」「release/fail 的 task-id 需要 --dispatch」「--runner 在 --no-run 下不校验」写清或改实现；`task create` 在入库前校验 runner 名（即使 `--no-run`）。

---

## 3. 做得好的地方（具体到命令）

1. **并发上限是原子的，且信息透明**：`task create --max-running 2 --max-total 4` 连发 4 条，恰好 2 条 `started:true`、2 条 `ready`，返回 `run.limits.per_agent/total` 与 `reason:"concurrency_limit"`，没有超发。`runner list` 同时只显示 2 个 live 进程。计数在 claim 的 `BEGIN IMMEDIATE` 里做，可信。
2. **`runner list` 是真实的 /proc 视图**：返回 `pid/alive/runner/cwd/log/lease_until/dispatch_id/task_id`，能把 `task list` 的 dispatch 和活进程对上；`runner kill --all --dry-run` 先列后杀，实测对 live runner 有效。
3. **`runner kill` 对 live runner 会落终态**：杀掉后任务变 `failed`，`result="killed by bus runner kill"`，避免 lease 到期后被自动重试继续烧钱。这条语义比很多任务队列都干净。
4. **lease 诚实化确实生效**：`task claim --lease 10` 睡 12 秒后，`task done` / `task heartbeat` 都返回 `LEASE_EXPIRED`（exit 1），不再是历史评审里的静默续约；同时 `task exec` 内部按 `lease/2` 自动心跳，长任务不会误丢 lease。
5. **JSON/退出码/幂等稳定**：`task list/show/status/runner list` 及错误路径全部 `--json` 输出可解析、stderr 0 字节；成功 0、运行时 1、用法 2；`--dedupe-key` 重复 create 返回原任务 + `already:true`；`task done <dispatch>` 单参数可用，同一 dispatch 重试幂等。

---

## 4. 每天用它编排 5 个 worker，最缺的 3 个能力

1. **任务级 runner 生命周期管理**：`task run/start <id>`（或槽位释放自动续跑）、`task reap`/`task list --stale`（自动发现并处理死 runner）、以及「`cancel` 即杀进程组」的原子取消。没有这三件，并发上限和失败恢复都会把任务变成需要人工 `claim+exec`/`ps+kill` 的死信。
2. **结果与等待**：`task await <id...> --timeout`、`task result <id>`、`task log <id> --tail`，并把 worker stdout（至少尾部）落进 `result`；把 task/dispatch id 注入 prompt，让 worker 能主动回传结构化结果。否则「5 个 worker 的答案」永远在 5 个文件里，协调者只能轮询 + `cat`。
3. **批次 / fan-out / fan-in 原语**：batch id 或 parent task、任务依赖/barrier（等 5 个都完成再汇总）、带 `total/next` 的分页聚合视图，以及 `status --tasks` 按 state/owner/agent 的计数。现在只有 `task list --agent` 和标题前缀，5 个 worker 的「哪几条是一组、还差几条、谁卡住了」全靠协调者自己记账。

---

*附：审计期间所有 scratch 库操作均在 `/tmp/opencode/buslet-audit/scratch-orch.db`；自动 runner 全部为 stub，未产生模型调用；仓库文件只读未改。*
