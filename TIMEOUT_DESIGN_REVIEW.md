# 多 agent timeout 方案评审：哪种更合理

- 日期：2026-12-09
- 对象：`buslet` v0.4.1 / schema v6 的 runner timeout（评审后已更新到 v0.5.0，见文末「最终实现」）
- 方式：用 `bus task create` 启动 3 个独立评审 agent，分别从**成本**、**可靠性**、**编排/UX** 三个视角出方案；协调者汇总。
- 原始报告：`audit/timeout-2026-12-09/reviewer-{cost,reliability,ux}.md`
- 参与 agent：
  - `reviewer-cost`（deepseek-v4.1-flash，成本/浪费）
  - `reviewer-reliability`（glm-5.3-flash，可靠性/安全）
  - `reviewer-ux`（gpt-6-luna，编排/UX）
- 3 个任务均以 `--timeout 900 --timeout-grace 120` 启动，全部正常完成。

---

## 结论

**推荐保留「软超时 + 有界 grace」作为默认模型（当前方向正确），但把它增强为 A'：持久化 deadline/overdue、统一 reaper、可见的 timeout phase。**

不推荐把纯硬超时设为默认。理由不是“软超时更优雅”，而是成本上的硬不等式：

> 误杀一次 attempt 的损失 ≈ 一整次 `C`，而且通常还要再付一次 `C` 重跑；
> grace 多等几十秒的损失是有界的 `G × 单位时间成本`，通常只是 `C` 的零头。
>
> **有界的小过冲，优于确定性的整轮重跑。**

三个评审的分歧与共识：

| 视角 | 首选 | 核心理由 |
|---|---|---|
| 成本 | **软超时 + grace** | 硬超时把“61 秒能交付”变成“60 秒清零 + 重跑”，在并行长尾下误杀率更高 |
| 可靠性 | **软超时 + grace（增强版 A'）** | `G=0` 已覆盖硬超时；grace+TERM 保护非幂等收尾；需要持久化 deadline/overdue 和统一 reaper |
| 编排/UX | **硬超时** | 一个数字对应一个最晚结束时间；当前软超时有两个时长且 overdue 不可见，认知成本高 |

**裁决**：采用成本/可靠性两票的 A'，同时吸收 UX 的诉求——把 A' 的 deadline 变得**可见、可计算、可单参数理解**；想硬超时的用户用 `--timeout-grace 0` 或后续的 `--on-deadline kill`，但不设为默认。

---

## 三种方案的对比

| 维度 | 硬超时 | 软超时 + grace（当前） | 软超时 + grace（A' 增强） |
|---|---|---|---|
| 参数心智 | 1 个：N | 2 个：N + G + 2s | 1 个主 deadline + 可见的 deadline/phase |
| 61s@60s | 60s 杀，整轮重跑 | 60s 只告警，61s 正常完成 | 同左 |
| 误杀成本 | 高（并行长尾必杀） | 低 | 低 |
| 卡死成本上界 | N+2s | N+G+2s | N+G+2s，且 supervisor 死后仍可兜底 |
| 并行适配 | 差（32 路里总有几个长尾） | 好 | 好 |
| 任务状态可见 | 到点 failed，简单 | 当前只有日志，不可查询 | `deadline_at` / `overdue` / `phase` 可见 |
| 实现复杂度 | 最低 | 已实现 | 中等（需持久化 deadline + reaper） |

---

## 当前实现已经解决的部分

- `--timeout N` 到点**不立即杀**，只写 `soft timeout` 日志。
- 默认 grace = `clamp(N/10, 15, 120)`；`--timeout 60` 默认给 30 秒，61 秒能完成。
- grace 内完成 → `completed`，不会因为“刚好超一点”被判失败。
- grace 到期 → SIGTERM → 2 秒 → SIGKILL；任务置 `failed`，result 记录 `timeout=Ns grace=Gs`。
- runner 独立 `setsid`，进程组 PGID 持久化；cancel/release/fail/lease 回收都能清进程组。
- 这些已经解决了用户最初担心的“60 秒设置、61 秒完成、钱白花”。

## 当前实现仍有的缺口（按优先级）

### P0-1. 软超时没有持久化，编排者看不见

到点时只写 runner log，`task list/show` 里任务仍是普通 `dispatched`，没有 `overdue`、`deadline_at`、`grace_remaining`。协调者无法判断“它会在 30 秒后被杀”，只能翻日志。UX 评审指出的核心问题就在这里。

**建议**：dispatch 持久化 `deadline_at`、`overdue_since`、`timeout_phase`；`task list/show/await` 和 `runner list` 暴露；增加 `task list --overdue` / 按剩余时间排序。

### P0-2. supervisor 死掉后，timeout 承诺失效

timeout 线程活在 `bus task exec` 进程里。如果 supervisor 被 OOM/误杀，runner 子进程继续跑，不再有 wall-clock 上限；唯一兜底是 lease，而 lease 回收是惰性的（`task list/status` 才触发），且默认 lease 1800s 可能比 deadline 更晚。

**建议**：把 `deadline_at` 写进 dispatch；`reap_expired_in_tx` 增加“deadline 已到”检查，由任意一次 `try_task_claim` / `task list` / `status` 惰性执行同一套 TERM→grace→KILL。这样 supervisor 死活不影响超时承诺。

### P0-3. grace 到期后 SIGTERM 成功、任务实际 completed，却写成 timeout + 返回错误

当前 `timed_out` 在发 SIGTERM 前就置 true；如果 runner 在 2 秒内正常退出 0：

- 任务 `state=completed`；
- 但 `bus task exec` 返回错误；
- result 前缀仍写 `timeout=Ns`。

下游编排器若按“result 含 timeout / exec 退出码”判断失败，可能再建一个任务，白付第二次钱。这是成本评审发现的实际 bug。

**建议**：进程 0 退出即按 `completed` 处理；result 用 `timeout=Ns (completed during grace)` 之类的警告前缀，不判失败；只有进程非 0/被杀才 `failed`。

### P0-4. SIGKILL 无条件发送

grace 到期后 `sleep(2)` 直接对 PGID 发 SIGKILL，没有先检查进程组是否还活着。极端情况下 PGID 被复用，可能误杀别的 runner。

**建议**：SIGKILL 前先 `group_or_pid_alive` 检查。

### P1-1. grace 默认值偏大（短任务）

当前 `N/2`：60s → 30s（50% 过冲），10s → 5s（50%）。成本评审建议 `clamp(N/10, 15, 120)`：

| N | 当前 G | 建议 G |
|---:|---:|---:|
| 60s | 30s | 15s |
| 600s | 120s | 60s |
| 1800s | 120s | 120s |

15 秒仍足以覆盖 61s 场景；长任务保持 120s 上限。

### P1-2. `task await` 的 TIMEOUT 语义容易导致重复建任务

`task await --timeout` 超时返回 `retryable:true`，但 runner 还在跑、还在计费。编排器把 `retryable:true` 当“重试”信号时，可能新建一个同样的任务，造成并行双跑。

**建议**：await 超时的 JSON 增加 `runner_alive` / `task_state` / `remaining_secs`，并把语义明确为“等待窗口超时，不是任务失败”；`retryable` 改为 false，或新增独立的 `wait_timed_out`。

### P1-3. 参数命名与 `0` 的双重语义

`--timeout 0` = 永不超时，`--timeout-grace 0` = 立即 SIGTERM，两个相邻参数用同一个 0 表示相反方向。配置模板很容易配错（一个烧整夜，一个秒杀）。

**建议**：
- 保留兼容：`--timeout` / `--timeout-grace`；
- 新增 `--no-deadline` 显式关闭；
- 想硬超时的用户用 `--timeout N --timeout-grace 0`，或新增 `--on-deadline kill|warn`（默认 warn）；
- 文档把 `N+G+2s` 写成明确的硬上限。

### P2. 可选的 idle/stall 检测

三个评审都认为**不应作为默认唯一模型**：LLM 的正常工作形态就是长时间无 stdout（thinking、长工具调用、缓冲），按无输出杀会误杀高价值推理。可以作为默认关闭的 `--stall-timeout`，只做告警/人工判断。

---

## 推荐的 A' 规格

```text
--timeout N            软 deadline，默认无；N=0 或 --no-deadline 关闭
--timeout-grace G      到 N 后等待 G 秒；默认 clamp(N/10, 15, 120)
--on-deadline warn|kill  默认 warn（软）；kill 等价于 G=0 的硬模式
--stall-timeout S      可选，默认关闭，只告警不杀
```

执行：

1. `t = N`：持久化 `overdue=true` / `deadline_at=N`，日志/事件；不杀。
2. `t = N + G`：SIGTERM；2 秒后若仍存活再 SIGKILL；任务 `failed(timeout)`。
3. 进程在 grace 内 0 退出：`completed`，result 标记 `completed during grace`，不判失败。
4. supervisor 死：dispatch 里的 `deadline_at` 由 reaper 兜底执行同样序列。
5. `task list/show/runner list` 展示 `deadline_at`、`overdue`、`grace_remaining_secs`、`phase`。

## 面向 review 任务的默认建议

| 期望时长 | `--timeout` | `--timeout-grace` | 硬上限约 |
|---|---:|---:|---:|
| 1 分钟 | 90s | 15s | 107s |
| 10 分钟 | 600s | 60s | 662s |
| 30 分钟 | 1800s | 120s | 1922s |

多 agent 并行 review：
- 并发先收紧（例如 `--max-total 8`），单个 timeout 不是成本控制的第一杠杆。
- 不要用 60s 这种贴着真实耗时的值；review 类建议至少 600s。
- timeout 失败不要自动无脑重试；同一 prompt 很可能再次超时，先看 result/log tail。
- `task await` 与 runner timeout 分开：await 只控制协调者等多久，不杀 worker。

---

## 一句话给用户

**如果目标是“多 agent 并行出方案/评审、尽量不白花钱”，软超时 + grace 比硬超时更合理；当前方向对，但要把 deadline/overdue 做成可见、可持久化、supervisor 死了也能兜底的 A'。纯硬超时留给明确需要单数字上限的场景，用 `--timeout-grace 0` 即可。**


---

## 评审后立即修复（v0.4.2）

- **P0-3 fixed**：grace 到期发 SIGTERM 后，如果进程在 2 秒内以 0 退出，按 `completed` 处理；result 写 `completed during grace`，不再同时出现「state=completed + result 含 timeout + exec 返回错误」。
- **P0-4 fixed**：SIGTERM 后的 SIGKILL 先检查进程组是否仍存活，避免 PGID 复用误杀。
- **P1-1 applied**：默认 grace 从 `clamp(N/2, 5, 120)` 改为 `clamp(N/10, 15, 120)`；60s timeout 默认 15s grace，61s 完成仍不会被杀。
- 仍待实现：A' 的持久化 `deadline_at`/`overdue`/`phase`、supervisor 死亡后的 deadline reaper、`task await` 超时语义、显式 `--no-deadline`/`--on-deadline`。这些是可见性与兜底层的增强，不改变「默认软超时 + grace」的模型选择。


---

## 最终实现（v0.5.0，schema v7）

用户最终选择 **overdue-first**：超时默认只返回/标记，由调度者决定，不自动杀。

已实现：

- `--timeout N`：**软 deadline**。到 N 秒只把任务标成 `overdue`、写 `last_run_reason=overdue`，runner 继续跑，不杀。
- `--hard-timeout H`：**唯一自动终止入口**。到 H 秒 SIGTERM；2 秒后仍存活 SIGKILL；任务 `failed`。
- `--timeout-grace G`：只能配合 `--hard-timeout`；在 H 之后先等 G 秒再 SIGTERM。总硬上限约 `H+G+2s`。
- `--timeout 0` / `--hard-timeout 0` 显式关闭；只给 `--timeout-grace` 是用法错误。
- `schema v7` 持久化 `hard_timeout_secs`（task + dispatch）。
- `task list/show/await` 增加 `overdue`、`overdue_secs`、`deadline_at`、`hard_deadline_at`、`timeout_phase`、`runner_alive`。
- `task await --timeout` 超时**不杀 runner**，返回当前任务快照，`TIMEOUT.retryable=false`。
- `task list`/`status`/`task claim` 的 reaper 会在 hard deadline 到期时兜底终止（supervisor 死亡也能生效）；软 deadline 只标记 overdue。
- SIGTERM 后 2 秒内以 0 退出按 `completed during grace` 处理，不判失败；SIGKILL 前检查进程组是否仍存活。
- 回归：4 unit + 64 integration 全绿，clippy `-D warnings` 通过。

仍需注意：软 deadline 不杀意味着**无人值守时必须显式设置 `--hard-timeout`**，否则一个卡死但 heartbeat 正常的 runner 会一直占用槽位；`task await` 只控制等待窗口，不等同于任务失败。
