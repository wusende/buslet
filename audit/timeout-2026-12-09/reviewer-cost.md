# timeout 方案评审（成本 / 浪费视角）

评审员：`reviewer-cost`
对象：`<repo>` v0.4.1（schema v6）
范围：只读审计。核心代码 `src/main.rs:run_task_with_runner`（约 2930–3160）、`start_task_runner`（约 2600–2740）、`default_timeout_grace`（2431）；`src/lib.rs:reap_expired_in_tx`（2896）、`task_retry`（3240）。
成本单位：下文用 `C` 表示「一次完整 attempt 的模型花费」。所有结论只依赖比例关系，不依赖具体单价。

---

## 结论

**保留「软超时 + 有界 grace」作为唯一模型，但要改默认值和命名。**

理由只有一条，而且它是成本上的硬不等式：

> 误杀一次 attempt 的代价是 `≈ C`（整段 token 全废），并且通常还要再付一次 `C` 重跑；
> 而 grace 期多烧的代价上限是 `G 秒 × 单位时间成本`，对 1 分钟档任务是「几十秒的 flash 档 token」，绝对值远小于 `C`。

也就是说，**假杀（false kill）的期望损失比迟杀（bounded overshoot）高一个数量级**。硬超时把「61 秒能交付」直接变成「60 秒清零 + 重跑」，是把确定性成本换成不确定性成本，方向错了。

但当前实现有三个真正的成本漏洞，与「软/硬」之争无关：

1. **默认没有 timeout**：`--timeout` 不传就是无限跑，成本保护是 opt-in 的。
2. **grace 默认 `N/2`**：1 分钟档给出 30 秒 grace（50% 过冲），10 分钟档被 clamp 到 120 秒（20%），30 分钟档 120 秒（6.7%）。比例制在短任务上过松、长任务上其实够用，属于「该严的地方松、该松的地方刚好」。
3. **超时执行器寄生在 supervisor 里**：`bus task exec` 被杀/崩溃后，runner 子进程没有任何 deadline，只剩 lease 兜底，而 lease 回收是**惰性**的（要有人调 `task list/status`），且失败会自动重排最多 5 次。这是唯一可能「无限烧钱」的路径。

---

## 候选模型

### 模型 A：软超时 + grace（当前实现，建议保留）

**语义**

- `t = N`：写一行日志（`soft timeout Ns reached; allowing Gs grace`），**不发信号**，任务状态不变（仍是 `dispatched`）。
- `t = N + G`：对 runner 进程组发 SIGTERM；`+2s` 无条件 SIGKILL；`timed_out=true`，任务置 `failed`，result 前缀 `runner=... timeout=Ns grace=Gs log=...`。
- `G=0`：到 N 直接 SIGTERM（+2s SIGKILL），等价于硬超时。
- `N=0` 或未传：不创建 timeout 线程，永不超时。
- grace 内自然结束：正常 `completed`，**不判超时**（README 第 184 行承诺的行为，代码属实：`stop_tx` 使 timeout 线程的 `recv_timeout` 返回 Ok/Disconnected，`matches!(Err(Timeout))` 为假，线程直接退出，不杀）。

**「61 秒能完成、timeout=60」**

- 60s 打日志，61s 正常退出 → `completed`，浪费 = 0（只多一行日志，不算 token）。
- 若 61 秒时还在跑，最多再等 30 秒（默认 G）；如果它在 75 秒完成，仍然 `completed`。相当于**用最多 30 秒的潜在过冲，买下 30 秒的误杀豁免**。

**卡死 / 空转的烧钱风险**

- 有上界：硬上限 `N+G+2s`，最坏多烧 `G+2` 秒。默认 1 分钟档最坏 92s，10 分钟档 722s，30 分钟档 1922s。
- 无 idle 检测：一个「不输出但一直在思考/循环」的进程会一路烧到 N+G，你无法区分「长静默推理」和「死循环」。

**可预测性**：高。给定 `N,G` 就能算出硬上限，编排层可以据此设 `task await --timeout`。
**实现复杂度**：已实现，含 `resolve_timeout_grace` 的用法校验、持久化到 task/dispatch、`runner list` 暴露 `timeout_secs/timeout_grace_secs`。
**多 agent 并行适配**：好。每个 dispatch 独立计时，不依赖全局状态；32 路并发时不会互相影响。

---

### 模型 B：硬超时（到点即杀）

**语义**：`t = N` 立刻 SIGTERM，2 秒后 SIGKILL，`failed`。没有警告窗口。
**「61 秒能完成」**：最差。60 秒清零，`C` 全废；重跑再付 `C`，一次交付实际花 `≈2C`。而且重跑大概率还是踩线（同样的 prompt、同样的模型、同样的抖动），形成「每次都在 60 秒被杀」的稳定烧钱循环——这是最坏的一种：**你付了钱，还永远拿不到结果**。
**卡死风险**：上界最小（`N+2s`），但只比 A 少 `G` 秒，收益很小。
**可预测性**：最高。
**复杂度**：比 A 低（不需要 stop channel 协调）。
**并行适配**：好，但需要给每个任务留足 p99 余量，否则并行度越高、抖动越大、误杀率越高——**并行场景下硬超时的成本反而是最差的**，因为 32 路并发里总有几个落在长尾。
**成本判断**：不推荐作为唯一模型。它把「模型推理时间方差」这种不可控因素，直接翻译成「重跑账单」。

---

### 模型 C：空闲 / 无输出超时（idle timeout）

**语义**：连续 `I` 秒没有 stdout/stderr 新增才杀；有输出就续命。可选叠加 wall-clock 硬上限。
**「61 秒能完成」**：只要它在输出（工具调用、流式 token），完全不受影响，误杀率最低。
**卡死风险**：对「死循环但一直打印」无效（比如反复重试同一个失败的 tool call，日志很热闹）；对「静默挂死」最有效，能在 `I` 秒内止损，比 A 快得多。
**可预测性**：中。`I` 的语义依赖 runner 的输出节奏；opencode 流式输出通常没问题，但**长 thinking 块 / 大文件读取 / 单次长 tool call 可以静默数分钟**，`I` 设小了就是精准误杀高价值推理。
**复杂度**：中高。要 hook 子进程输出（当前 stdout 直接 `Stdio::from(file)` 交给内核，没有经过 bus 的管道），需要改成 tee/pipe + 读线程 + 原子时间戳；还要区分 stdout/stderr 与「工具输出」。
**并行适配**：中。多个 runner 的心跳/输出节奏不同，`I` 只能取最保守值，否则误杀率随并发上升。
**成本判断**：**适合做「告警/降级」信号，不适合单独做杀进程的唯一依据**。它的假杀代价同样是 `C`，而假杀来源（静默推理）恰好是 review 类任务里最贵的部分。

---

### 模型 D：不自动杀，只标 overdue + 告警

**语义**：`t = N` 置 `overdue`（或仅 JSON 字段 `overdue:true` / `overdue_secs`），写日志、发消息/飞书，进程继续；由人或编排层决定 kill/cancel。
**「61 秒能完成」**：零误杀，最省心的成本模型。
**卡死风险**：**无上界**。`N=0` 那套「无限跑」就是它的极端形态。在 32 路并发 + 夜间无人值守的场景下，一个死循环能烧掉整晚预算。当前实现里已有这个洞：不传 `--timeout` 时就是这样，且 `runner list` 只能告诉你「还活着」，不能告诉你「已经烧了 40 分钟」。
**可预测性**：状态可预测（一定能查到 overdue），成本不可预测。
**复杂度**：最低（只加字段和展示）。
**并行适配**：差——并行越多，需要人盯的面越多，实际上没人盯。
**成本判断**：只能作为 A 的补充信号（提前告警），不能作为超时策略本身。

---

### 模型 E（补充）：预算 / token 上限

**语义**：按累计输出 token 或 runner 上报的 usage 设上限，超了 graceful stop。
**「61 秒能完成」**：完全不相关，按钱而不是按时间，理论上最贴近成本。
**问题**：bus 拿不到 usage——runner 是外部 CLI，stdout 是自由文本，没有结构化 usage；opencode/claude 的 usage 在各自会话里，bus 不解析。要做就得改 runner 协议，超出本次范围。
**结论**：方向正确，当前不可行；先做 wall-clock，等 runner 能回传 usage 再说。

---

## 对比表

| 维度 | A 软超时+grace（当前） | B 硬超时 | C 空闲/无输出 | D 只标 overdue |
|---|---|---|---|---|
| 警告点 | N（仅日志） | 无 | 无（连续 I 秒无输出即杀） | N（日志+消息） |
| SIGTERM | N+G | N | I | 不杀 |
| SIGKILL | +2s | +2s | +2s | 不杀 |
| 任务状态 | grace 内完成 `completed`；否则 `failed` | 到点 `failed` | 到点 `failed` | 保持 `dispatched`，加 `overdue` |
| 61s@60s 的浪费 | **0**（61s 正常完成） | 100% `C` + 重跑 `≈2C` | 0（若在输出） | 0 |
| 卡死烧钱上界 | `N+G+2s`（默认 92s / 722s / 1922s） | `N+2s` | `I+2s`（对静默挂死最省；对「吵着死循环」无效） | **无上界** |
| 误杀风险 | 低（有 G 缓冲） | 高（长尾必杀） | 中高（静默推理） | 无 |
| 可预测性 | 高 | 最高 | 中 | 低（成本侧） |
| 实现复杂度 | 已实现 | 低 | 中高（要接管输出管道） | 最低 |
| 多 agent 并行适配 | 好 | 中（并发越高长尾误杀越多） | 中 | 差（靠人盯） |
| 成本本质 | 用有界过冲换零误杀 | 用重跑换确定性 | 用误杀换快速止损 | 把风险外推给人 |

**如果只能保留一种：A。**
它不是「最省钱」的模型（D 最省，因为没有强制成本），而是**单位交付成本最低**的模型：`E[成本/交付] = C × E[attempts] + C_overshoot`。A 的 `E[attempts]` 最接近 1，`C_overshoot` 有硬上界；B 的 `C_overshoot=0` 但 `E[attempts]` 明显 >1；C 在 review 场景的 `E[attempts]` 也不稳；D 的 `E[attempts]=1` 但 `C_overshoot` 无界。**有界的小浪费优于无界的大浪费，也优于确定性的重跑。**

---

## 推荐默认值

### 三档 review 任务的建议

设 `D` = 软超时（deadline），`G` = grace，硬上限 `= D + G + 2s`。

| 场景 | 典型 | 建议 `--timeout` | 建议 `--timeout-grace` | 硬上限 | 依据 |
|---|---|---|---|---|---|
| 单文件/单 diff 快速评审 | 40–80k token | **90s** | **15s** | 107s | deadline ≈ 1.5× p95；G 取 15s 足够写完结论并 flush |
| 单 PR / 单模块评审 | 150–300k token | **600s** | **60s** | 662s | 与当前 10 分钟档一致，但 G 从 120 降到 60（10%） |
| 深度审计 / 多文件 + 交叉验证 | 400k+ token | **1800s** | **90s** | 1892s | 长任务的过冲比例本来就低，G 不需要 120 |
| 长跑批处理 / 研究型 | 不限 | 3600s | 120s | 3722s | 保留一个明确的 1 小时天花板，而不是无限制 |

关键改动：**grace 从 `clamp(N/2,5,120)` 改成 `clamp(N/10, 15, 120)`**。
理由：`N/2` 在 1 分钟档给 30 秒（50% 过冲），在 10 秒档给 5 秒（70% 过冲），短任务被罚得最重；而 10% 对 90s 是 9→clamp 到 15s，对 600s 是 60s，对 1800s 是 120s，过冲比例稳定在 10% 以内。

### 参数命名与组合

当前命名的问题：`--timeout` 实际是「软 deadline」，`--timeout-grace` 实际是「SIGTERM 前的宽限」，两个词都不准确，而且 `0` 被赋予了**相反**的语义（`--timeout 0` = 永不超时；`--timeout-grace 0` = 立刻杀）。这是配置生成器最容易出错的地方，一次错配就是「本该 15 分钟的任务跑了一整夜」或「本该跑完的任务被瞬杀」。

建议：

```
--deadline <secs>        软截止：只告警/标 overdue，不杀          （原 --timeout）
--grace <secs>           deadline 之后到 SIGTERM 的宽限，默认 15     （原 --timeout-grace）
--kill-after <secs>      SIGTERM 到 SIGKILL 的间隔，默认 2，可调      （新增，现为硬编码 2）
--no-deadline            显式关闭超时；不再用 0 表示无限              （替代 --timeout 0）
--on-deadline warn|kill  deadline 到点后的动作，默认 warn            （新增，B 模型=kill，A 模型=warn）
```

组合规则（写进 `resolve_timeout_grace` 的校验）：

- `--grace` / `--kill-after` / `--on-deadline` 必须配合 `--deadline`，否则用法错误（现在 `--timeout-grace` 单独出现已报错，保持）。
- `--deadline 0` 直接拒绝，提示用 `--no-deadline`；`--grace 0` 保留「到点即 SIGTERM」的合法语义。
- 若 `deadline` 落在 `(0, 30)`，仍然允许（测试要用），但 `runner list` 里标 `tiny_timeout:true`，避免误当生产配置。
- **`--lease` 与 deadline 联动**：建议 `lease >= deadline + grace + 60`，因为 lease 是 supervisor 崩溃后唯一能兜底回收的机制。当前默认 lease 1800s 对 30 分钟档刚好踩线（1800 < 1892），一旦 supervisor 挂掉，任务要等 lease 过期才被回收，而回收又是惰性的。

### 默认值之外的两个杠杆（成本上比调 timeout 更有效）

1. **并发上限就是预算上限**。`max_agent=16 / max_total=32` 意味着最坏同时有 32 个 runner 在烧钱。成本控制首先应该卡这个数，其次才是单个任务的 deadline。建议 review 类任务用 `--max-total 8` 左右起步。
2. **不要给「重跑」免费额度**。`MAX_ATTEMPTS=5` 对超时/lease 过期同样生效，等于最坏 5× 花费。建议超时失败**不计入自动重排**（现在 `task_fail` 是终态，这点是对的，保持），只有 lease 过期才允许重排，且把上限降到 3。

---

## 风险 / 边界

### 1. grace 内完成时，状态与退出码不一致（真实的重复计费入口）

`run_task_with_runner` 在发出 SIGTERM 的瞬间就 `timed_out.store(true)`，但它随后仍然执行：

```rust
let outcome = match status {
    Ok(status) if status.success() => store.task_done(...),   // 任务被置 completed
    ...
};
match outcome {
    Ok(_) if succeeded => Ok(()),   // succeeded = success && !timed_out
    Ok(_) => Err(BusError::Invalid(result)),  // completed 但返回 Err
}
```

于是：runner 收到 SIGTERM 后在 2 秒内正常退出 0 → **任务 state = `completed`，但 `bus task exec` 返回错误、result 前缀写着 `timeout=Ns`**。
`task create` 是 detached 启动，没人看 exec 的退出码，所以平时不炸；但下游编排器只要用「exec 退出码 / result 里是否含 timeout」判断成败，就会对一个**已经成功并计过费**的任务再次 `task create`（`task retry` 会被 `TaskState("dispatched")`/终态挡掉，但新建任务挡不住）→ 白付第二次 `C`。
建议：要么 `timed_out` 只在「确实需要判失败」时置位（即 SIGTERM 后仍未退出），要么在 `succeeded` 判定里改成「进程 0 退出即以 completed 为准」，并把 result 前缀降级为 warning。

### 2. SIGTERM 被忽略 / 需要长 flush：2 秒后无条件 SIGKILL

- 2 秒是硬编码，对 opencode/claude 这类自己管子进程、可能要落盘会话状态的 CLI 偏紧。SIGKILL 之后 `read_log_tail` 只能捞到 16 KiB，**已花掉的 token 一点救不回来，也没有任何「部分结论」可用**——这是纯损失，不是延迟。
- 更隐蔽的一点：SIGKILL 是**无条件**发出的（`sleep(2)` 之后直接 kill 进程组），即使子进程早已退出。在 32 路并发的机器上，2 秒内 PID/PGID 被复用虽罕见，但一旦命中就是**误杀另一个 agent 的 runner**（同样是一次 `C` 的浪费）。建议 kill 前先 `group_or_pid_alive` 检查一次。

### 3. 超时线程寄生在 supervisor，supervisor 一死就失去 deadline

`timeout_thread` 活在 `bus task exec` 进程里。如果 supervisor 被 OOM killer 干掉、或被 `runner kill` 之外的方式杀掉，runner 子进程（独立 `setsid` 进程组）会**继续跑，且不再有任何 wall-clock 上界**。此时唯一的兜底是 lease：

- 心跳线程也随 supervisor 一起死了 → lease 到期；
- 但 `reap_expired_in_tx` 只在 `task list` / `status` 被调用时惰性触发（`main.rs:1123`、`1548`）；
- 没人轮询 = 没人回收 = 无限烧钱。

**这是当前实现唯一能突破 `N+G+2s` 上界的路径**，也是我认为最该修的成本洞。修法不是改 timeout 模型，而是：把 deadline 冗余写进 dispatch（已有 `timeout_secs` 字段），让 `runner list` / `status` 也能按 `created_at + timeout + grace` 判定 overdue 并主动 kill；或者让 supervisor 变成 systemd/独立 watchman 的子进程。

### 4. lease 过期自动重排最多 5 次 = 最坏 5× 重复计费

`reap_expired_in_tx` 在 `attempts < MAX_ATTEMPTS(5)` 时把任务置回 `ready`。每个 attempt 都是从零开始（prompt 重放，没有 checkpoints、没有 partial result 复用），所以被回收的那次 `C` 是**全额沉没**，不是增量。5 次上限意味着单个任务最坏 `5C`。
对 review 任务尤其糟：一份 30 分钟的深度评审，跑到 28 分钟被 lease 回收，重跑的还是同一份代码、同样的模型，等于把最贵的那段思考重买一遍。
建议：attempts 降到 3；并且重排时把上一次的 `result` 尾部和 `last_error` 注入下一次 prompt（「上次在第 X 步被杀，请从中断处继续/先给结论」），把沉没成本转成可复用上下文。

### 5. 长静默推理无法与卡死区分

wall-clock 计时对「模型在长 thinking 块里安静地烧 token」和「进程挂死」一视同仁。A 模型在这种情况下只能等到 `N+G` 才止损；C 模型（idle）反而会误杀前者。当前没有任何 usage/进度信号可用，所以**最经济的做法是只加告警**：在 `N/2` 和 `N` 各打一条带 `overdue_secs` 的日志 + 可选 `bus send` 给编排者，让人工/上层决定是否提前 `cancel`，而不是让 bus 去猜。

### 6. `task await --timeout` 的 TIMEOUT 是 `retryable:true`，但任务还在跑

`await_tasks` 超时返回 `code: TIMEOUT, retryable: true, timed_out: true`，退出码 4。语义上这是「等待超时」，不是「任务失败」，runner 仍在正常执行、仍在计费。一个把 `retryable:true` 当指令的编排器很容易**再建一个同样的任务**，于是同一份 review 被并行跑两遍。建议：await 超时的 JSON 里显式给 `runner_alive: true` / `task_state`，并把 `retryable` 改为 `false`（正确动作是继续 await 或 `task show`，不是重试）。

### 7. `0` 的双重语义

`--timeout 0` = 永不超时（关闭保护），`--timeout-grace 0` = 立即 SIGTERM（最激进）。同一个值在两个相邻参数上代表相反方向，是配置文件/模板生成最容易踩的坑，且两种误配的代价都很高（烧整夜 / 秒杀）。这也是建议引入 `--no-deadline` 的主要原因。

---

## 一句话结论

**保留软超时 + grace，但把 grace 从 `N/2` 收紧到 `N/10`（下限 15 秒）、给 review 任务设 90s/600s/1800s 三档默认 deadline、并把 `--timeout 0` 换成显式的 `--no-deadline`——因为在多 agent 并行下，误杀一次 attempt 要付两份钱，而 grace 多等几十秒只付一份钱的零头；真正需要修的不是软/硬之争，而是「默认无限跑」和「supervisor 死后 deadline 消失」这两个无界成本洞。**
