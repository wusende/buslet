# 多 agent 场景下的 runner 超时方案评审（可靠性/安全视角）

评审员：`reviewer-reliability`（独立只读审计）
对象：`<repo>` v0.4.1（schema v6）
日期：2026-12-09
关键代码：`src/main.rs::run_task_with_runner`（L2927–3155）、`start_task_runner`（L2602–2726）、`signal_group`/`kill_runner`（L3333–3381）、`resolve_timeout_grace`（L2439）；`src/lib.rs::terminate_process_group`（L419）、`reap_expired_in_tx`（L2896）、`try_task_claim`（L3015）、`task_heartbeat`（L3181）、`task_fail_inner`/`task_release`/`task_cancel`（L3470–3700）。

---

## 结论

**当前「软超时 N + grace G → SIGTERM → 2s → SIGKILL」是四个候选模型中最适合多 agent 并行的方案，应保留；但它有两个真实缺口：① 超时只在 supervisor 进程内存里执行，supervisor 死掉后超时承诺失效；② 软超时触发时没有任何持久化标记，编排者/`task list` 完全看不见「已逾期、将在 G 秒后被杀」。** 建议保留该模型，把 deadline 和 overdue 状态持久化到 dispatch 行，让任意一次惰性 reap（`try_task_claim` 已经在做的事）兜底执行——即用「持久化 deadline + 统一 reaper」把 timeout、heartbeat-give-up、lease 回收三条杀死路径收敛成一条。

---

## 候选模型

### A. 软超时 + grace（当前实现）

时序：N 秒到 → 仅 `eprintln` 日志（`main.rs:3084`）→ 再等 G 秒（`timeout_grace`，默认 `clamp(N/2, 5, 120)`）→ 对进程组 SIGTERM → 固定 2 秒 → SIGKILL → `timed_out=true` → `task_fail`。G=0 时到点直接 SIGTERM（仍保留 2 秒 TERM→KILL 窗口）；N=0 不超时。

- **信号与孙进程**：runner `setsid` 独立成组（`main.rs:2988`、`2685`），agent CLI 是其子进程且同组，`kill(-pgid)` 能覆盖整棵进程树；PGID 持久化在 dispatch（`set_dispatch_runner`），supervisor 死后 `runner kill` / reaper 仍能按 PGID 清孤儿。
- **grace 内完成不算超时**：grace 用 `timeout_stop_rx.recv_timeout(G)` 计时，主线程 `child.wait()` 返回后 `stop_tx.send(())` 会打断 grace（`main.rs:3106`、`3087–3094`），"刚好 61 秒完成"的任务正常 `completed`。这是软超时对非幂等任务的核心价值。
- **与 heartbeat/lease 交互**：timeout 是绝对墙钟上限，不受 heartbeat 续 lease 影响——heartbeat 正常时 lease 永不过期，timeout 成为唯一终止路径；heartbeat 放弃时（连续 10 次失败或致命错误）supervisor 自己 TERM→2s→KILL 子进程（`main.rs:3061–3069`），与 timeout 线程重复发信号无害。
- **与 cancel/release/fail 交互**：三者都会先 `terminate_process_group`（SIGKILL，无 TERM 阶段；`lib.rs:3528`、`3588`、`3677` 附近）再改状态；`terminate_process_group` 有 `getpgrp()==pgid` 自杀保护（`lib.rs:425`），防止 runner 对自己的 dispatch 调 `task_fail --kill` 时杀掉自己所在的组。
- **双跑风险**：主窗口不在 timeout 本身，而在 lease 回收：`reap_expired_in_tx` 在 claim 事务内 SIGKILL 旧组后立即把任务置回 `ready`（`lib.rs:2916–2944`）。kill 是 best-effort（返回值被丢弃），若 SIGKILL 失败（如 EPERM、pgid 已被复用），任务仍被重派 → **旧 CLI 未死、新 dispatch 已启动的真双跑**。窗口小但存在。
- **非幂等任务/外部副作用**：SIGTERM 阶段给了 agent CLI 自行收尾的机会（配合 agent 侧的 shutdown 钩子），比硬杀好；但 reaper 的 lease 过期路径是**无警告 SIGKILL**，一个只是心跳暂时写不进 DB（SQLite busy、重试 10 次×1s 用尽）但还活着的 agent 会被当场杀死在写操作中间。
- **可恢复性**：置 `failed`，`task retry` 可从 failed→ready 重新入队；dispatch 计数到 `MAX_ATTEMPTS=5` 后由 release/reap 拒绝重派，但人工 `task retry` 不受该上限约束（`lib.rs:3266`），留了人工接管口子。日志 tail 已写入 `result`，事后可审计。

### B. 纯硬超时（到点直接 SIGTERM/SIGKILL，无 grace）

- 优点：语义最简单，上界确定（N+2s），无"逾期还占着并发槽"的问题。
- 缺点：没有"差一点就完成"的保护。对 code-review 这类产出物在最终一次写入里的任务，硬杀意味着整轮 LLM 工作全部丢弃；对非幂等任务，死在半路的副作用无法收尾。SIGTERM 阶段被跳过（若直接 KILL）则连 flush 机会都没有。
- 与 heartbeat/lease 的关系不变，双跑风险与 A 相同（都来自 reaper）。
- 可恢复性与 A 相同（failed + retry），但每次失败的沉没成本更高。
- **适合作为 N+G 的退化形式（G=0），不值得作为独立模型**——当前实现已经用 `--timeout-grace 0` 覆盖了它。

### C. 空闲/无输出超时（idle timeout，基于 log mtime 或输出水位）

- 优点：抓"卡死但心跳还在"的场景最快——LLM CLI 死锁、等待根本不会来的输入时，heartbeat 依然成功，lease 永不过期，A 模型要等到 N 才杀，C 可以在几分钟内识别。
- 缺点（致命）：LLM agent 的正常工作形态就是**长时间无 stdout**（思考、长工具调用、输出缓冲）。任何按 mtime 判 idle 的实现都会大量误杀正常任务。作为**唯一**模型不可用；作为可选项（默认关）叠加在 A 之上才有价值。
- 与 cancel/lease 交互、双跑风险与 A 相同（它只是提前触发同一条杀死路径）。
- 可恢复性与 A 相同，但误杀率直接推高 retry 消耗。

### D. 不自动杀，只标 overdue

- 优点：对非幂等/高成本任务最安全——绝不留下"杀一半"的副作用，人工始终有接管权（`task show` 看到 overdue → 决定 kill 还是等）。
- 缺点（结构性，致命）：
  1. **"不杀"在当前架构里做不到**：lease 过期 reaper 依然会 SIGKILL 进程组并重派（`lib.rs:2916`）。要真不杀，就得让 heartbeat 把 lease 无限续下去——于是死 agent 永久占住 `max_agent`/`max_total` 并发槽，多 agent 编队会**集体饿死**（livelock），这比双跑更糟。
  2. **解除占用必须靠人工**：无人值守的多 agent review（本次评审自身就是这种场景）会因一个卡死 agent 阻塞整批任务。
  3. overdue 标记若不改状态，`try_task_claim` 的 `state='ready'` 查询永远看不到它，任务生命周期无法自动推进。
- 结论：只适合作为**可见性层**（overdue 标记），不适合作为**执行层**模型。

---

## 对比表

| 维度 | A. 软超时+grace（当前） | B. 硬超时 | C. 空闲超时 | D. 只标 overdue 不杀 |
|---|---|---|---|---|
| SIGTERM/SIGKILL 时序 | N → G → TERM → 2s → KILL | N → TERM/KILL 立即 | idle 达标 → 同 A | 从不主动杀（但 lease reaper 仍会杀） |
| 子/孙进程能否终止 | 能（setsid 同组 + 持久化 PGID） | 同 A | 同 A | 依赖 lease reaper，且 kill 失败无感知 |
| grace 内完成被尊重 | ✅（stop_rx 打断 grace） | ❌ | ❌（idle 判定即杀） | ✅（永不杀） |
| 与 heartbeat/lease 交互 | timeout 为绝对上限，不受续约影响 | 同 A | 同 A | heartbeat 必须无限续约 → 并发槽被永久占用 |
| 双跑风险 | 低（窗口仅在 reaper kill 失败时） | 同 A | 同 A | 最低（不重派），但以活锁为代价 |
| 非幂等任务副作用 | TERM 阶段可收尾；reaper 路径无 TERM | 最差 | 误杀推高副作用次数 | 最安全，但放任死 agent |
| 失败可恢复 | failed + retry + 人工接管（retry 不受 MAX_ATTEMPTS 限） | 同 A | 同 A，误杀消耗 retry | 人工主导，无自动恢复 |
| 无人值守可用性 | ✅ | ✅ | ⚠️ 误杀率高 | ❌（会饿死整个编队） |
| 实现复杂度 | 已实现，低 | 极低 | 中（需输出水位判定） | 低，但需重设计并发计数 |

**推荐：只保留 A，且以 A 的增强形态（A'：持久化 deadline + overdue 标记 + 统一 reaper 兜底执行）作为唯一模型。** B 已被 `G=0` 覆盖；C 只配做默认关闭的可选叠加；D 只配做 A' 里的可见性状态。理由：多 agent 并行的两大事故模式是"双跑"和"编队饿死"，A' 是唯一同时压制两者的模型——timeout 保证槽位必然释放，grace + TERM 保护非幂等收尾，持久化 deadline 保证 supervisor 死亡后承诺仍然兑现。

---

## 当前实现的改进项（P0/P1）

### P0-1. 软超时触发时持久化 overdue 标记（可见性缺口）

`main.rs:3084` 到点只 `eprintln`，dispatch/task 表里没有任何变化。README L173 宣称"N 秒时只标记 overdue"，**代码与文档不符**。编排者轮询 `task list/show`（有 `alive`、`lease_remaining_secs`，唯独没有 overdue）无法感知"将在 G 秒内被杀"。
**改法**：timeout 线程到点时在 DB 写 `dispatches.note='soft timeout reached, kill in Gs'` + `tasks.last_run_reason='overdue'`（一次带 `WHERE state='dispatched' AND agent=?` 的 update，失败仅告警不阻塞杀进程），并让 `task list/show/await` 暴露 `overdue=true`。这同时是 D 模型价值的那一半，成本极低。

### P0-2. lease reaper 的杀死路径升级：TERM→grace→KILL，且 kill 失败不重派（双跑缺口）

`reap_expired_in_tx`（`lib.rs:2918`）对"进程可能还活着"的组直接 SIGKILL——一个只是心跳暂时写不进 DB 的活 agent 会被杀死在写操作中间，且没有任何收尾机会。更严重的是 `terminate_process_group` 丢弃 kill 结果（`lib.rs:417` 注释自认 best-effort），kill 失败后任务**仍然**被置回 `ready` 重派 → 真·双跑。
**改法**：① 对存活 pgid 先 SIGTERM，等 2–5s 再 SIGKILL（可直接复用 `kill_runner` 的循环逻辑）；② `terminate_process_group` 返回 bool，reaper 在 kill 未确认成功时**不要**重派，改置 `blocked`（note='lease expired, kill unconfirmed; manual takeover'）——宁可人工介入也不双跑。非幂等任务下这是正确的不对称取舍。

### P1-3. 超时信号序列可配 + SIGINT-first

`signal_group(child_pid, SIGTERM)` 硬编码（`main.rs:3097`）。主流 agent CLI（claude/codex/opencode）对 SIGINT 有优雅收尾路径，SIGTERM 不一定有。建议 `--timeout-signal`（默认 SIGINT，回退 SIGTERM→SIGKILL 序列不变）。同时把固定 2 秒 TERM→KILL 窗口与 `kill_runner` 的探测式等待（`main.rs:3368–3374`，50ms 轮询）统一——两处 grace 语义不一致是同一个概念写了两遍。

### P1-4. 超时承诺与 supervisor 解耦：deadline 持久化 + reaper 兜底（watchdog 与 heartbeat 统一）

当前 timeout 只活在 supervisor 进程的线程里：supervisor 被 OOM-kill/误杀后，agent 没人管，唯一兜底是 lease reaper——而 lease 靠 heartbeat 续约，heartbeat 线程死了（就是 supervisor 死的场景）lease 过期后 reaper 才介入，且走的是 P0-2 指出的无 TERM 硬杀路径。另外 spawn 到 `set_dispatch_runner` 之间有一小段 pgid 为 NULL 的窗口，reaper 对它失明。
**改法**：把 `timeout_deadline`（created_at + N + G）写进 dispatch 行；`reap_expired_in_tx` 增加"deadline 已到且仍有 dispatched dispatch"的检查，由任意一次 `try_task_claim` 惰性执行与 supervisor 相同的 TERM→grace→KILL 序列。这样 timeout、heartbeat-give-up、lease 过期三条杀死路径收敛为同一套信号策略，supervisor 死活不再影响超时承诺。附带修 pgid NULL 窗口（spawn 失败回滚已做，spawn 成功到持久化之间的窗口缩到毫秒级即可接受）。

（可选 P2：`--idle-timeout` 基于 log mtime，默认关闭，仅作为 hang 的快速检测叠加在 A 之上；不建议默认启用，误杀率见候选 C。）

---

## 默认建议（多 agent 并行 code-review 场景）

- **timeout N = 1500–1800s（25–30 分钟）**：覆盖大多数 review agent 的实际耗时，且保持 `N < lease(默认 1800)`，让 timeout 成为主终止路径、lease reaper 只做兜底。
- **grace G = 120s**（`N≥240` 时默认值 `clamp(N/2,5,120)` 已自动给出）：review 的产出集中在最后写报告阶段，120s 足够 agent 收尾；不要再放宽，否则并发槽占用时间失控。
- **lease = 默认 1800s 不动**：heartbeat 每 900s 续约，正常情况下 lease 永不到期；确保心跳实现健壮（当前 10 次×1s 重试对 SQLite busy 略紧，可放宽到 30s 总窗口）。
- **并发**：`max_agent ≤ 2`（同一 agent 的 review 任务串行或浅并行，避免同一 CLI/模型配额自相践踏），`max_total ≤ 4`（受 SQLite 单写者与机器负载约束；bus 用 Immediate 事务，写竞争会放大 busy）。
- **无人值守**：只读/幂等任务（code review、文档审查）**允许**无人值守，软超时自动 failed + 自动重试即可；**写操作/非幂等任务不允许**——要么 attended 运行，要么接受 P0-2 修完之前 reaper 硬杀带来的副作用风险，并人工处理 `blocked`。
- **重试**：timeout 引起的 failed 不要无脑自动 retry（同一 prompt 大概率再超时一次，白烧一轮 LLM 配额）；自动重试限 `MAX_ATTEMPTS` 已有的 5 次上限，且第二次失败后建议转人工看 log tail（已写入 `result`，够定位）。

---

## 一句话结论

**保留「软超时 + grace」这一种模型就够：它已经兼顾了槽位释放、双跑抑制和非幂等收尾，当前最值得做的不是换模型，而是把超时承诺从 supervisor 进程的内存搬进数据库（持久化 deadline + overdue 标记 + reaper 统一执行 TERM→grace→KILL，kill 不确认就不重派）——这样 supervisor 死了承诺依然成立，双跑窗口被彻底关死。**
