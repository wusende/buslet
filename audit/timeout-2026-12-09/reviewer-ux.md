# 多 agent 场景下的 timeout 方案评审（编排 / UX）

评审对象：`<repo>`，v0.4.1 / schema v6  
范围：只读源码与 README；关注协调者的认知成本、可预测性和批量控制。

## 结论

**推荐把 `--timeout` 定义为 runner 的硬运行时上限（wall-clock deadline），超时后终止进程组并将任务置为 `failed`；超时前可以发非阻断的即将超时提示，但提示不改变 deadline。** 这是唯一模型时最容易预测、组合和排障的选择：一个数字对应一个最晚结束时间，不需要协调者记住软阈值、grace、信号发送与最终杀进程之间的多段时间。

当前软超时 + grace 对“临近完成时再多等一会儿”比较宽容，但用户必须同时理解两个时长；默认 grace 随 N 变化且有 5 秒下限 / 120 秒上限，实际最晚耗时不是 `--timeout N`，而约为 `N + grace + 2s`。更重要的是，软超时发生时实现只向 runner 日志写提示，任务仍是 `dispatched`；README 表述的 overdue 没有成为可查询状态。因而当前行为的“宽容”无法被协调者可靠观察。

实现证据：`src/main.rs:2431-2459` 定义 grace 默认值；`src/main.rs:3075-3102` 在 N 秒后仅记日志，再等 grace 才发 TERM/KILL；`src/main.rs:3118-3149` 只有最终杀进程后才以 timeout 结果失败。`task await` 独立于 runner timeout：默认为 300 秒、上限 600 秒；等候超时只返回当前任务快照，不杀 runner（`src/main.rs:697-709, 2834-2873`）。

## 候选模型

### A. 当前：软超时 + grace + 强制终止

- **概念 / 默认**：协调者要理解 N 是“开始 overdue 的时刻”，G 是额外宽限期，另有约 2 秒 TERM→KILL；默认 G=`clamp(N/2, 5, 120)` 不太能凭参数名猜到。`G=0` 才接近硬超时，`N=0` 则完全关闭。
- **状态可见性**：目前到 N 仍为 `dispatched`，没有数据库字段或 list/show 的 overdue 指示；只在 runner log 写一行。runner list 暴露配置的 `timeout_secs` / `timeout_grace_secs`，不暴露当前阶段或剩余时间。最终超时为 `failed`。
- **再等还是杀**：自动等到 G 结束；要提前做决定需人工读日志并调用 runner kill。重试前需要确认旧 runner 已被杀，避免重复执行/费用叠加。
- **命令视图**：task show/list 应显示 `overdue_since`、`grace_remaining_secs`、`hard_deadline_at`；runner list 应将进程存活和 timeout phase 放同一行。当前缺少前两者。
- **批量影响**：grace 给慢任务余地，但也把最坏批次时长拉长且因默认值非显式而难排期。`task await` 一次等所有 ID 到终态，单个长尾任务会让调用等到 await 自己超时。

### B. 硬超时（推荐；单一模型首选）

- **概念 / 默认**：只需理解一个 N：runner 从启动起最多运行 N 秒。0 是否禁用可保留现有约定，但帮助文案和 JSON 必须明确。默认值容易根据预算猜测。
- **状态可见性**：N 前 `dispatched` / `running`；到达 deadline 后明确记录 `failed` + `reason=timeout`。如果加入即将超时提示，应是附加字段/日志，不是第二阶段。
- **再等还是杀**：deadline 前可选择继续等；deadline 到则自动终止。协调者不需要推算 N+G+2。若需要延长，应在 deadline 前提供明确的延长/续租动作；若暂不支持，就说明只能取消后重建/重试。
- **命令视图**：list/show 展示 `timeout_secs`、`deadline_at`、`remaining_secs`、`alive`；runner list 同样显示 deadline / 剩余秒数。await 超时返回活任务快照和剩余时间。
- **批量影响**：每项都受明确的资源上限约束；长尾有界。协调者可以分组 await 或先收已完成项，再单独处置剩余项。

### C. 空闲 / 无进展超时（`--stall-timeout`）

- **概念 / 默认**：除了总预算，还要区分“任务总体慢”与“任务卡住”。默认很难猜：无 stdout 不代表没工作，模型可能在思考、等待工具，静默 review 也正常。
- **状态可见性**：最好显示 `last_progress_at`、`stall_for_secs`、监测来源及 `stall_suspected`；仅靠 stdout 时间戳风险很高。若只有心跳，heartbeat 证明进程/监督器活着，不一定证明有业务进展。
- **再等还是杀**：stall 更适合作为提醒/人工判断，直接杀可能误伤；若自动杀，应设置独立总 wall-clock timeout 兜底。
- **命令视图**：list/show 和 runner list 要显示最后输出/进展时间、stall 阈值和是否触发；await 应仍按终态等待。
- **批量影响**：能较快暴露挂起的 runner，但实现、校准和误报成本更高；不应作为唯一 timeout 模型或默认规则。

### D. 只标 overdue，不自动终止

- **概念 / 默认**：只有一个 overdue threshold，语义易懂，但协调者需要承担所有后续决策；必须额外理解 runner kill、重试和重复执行风险。阈值可猜，但“何时必须处理”不可猜。
- **状态可见性**：应把 overdue 作为可计算/可查询的标记，不要把 `dispatched` 直接改成终态；显示 overdue 时长和 alive。
- **再等还是杀**：完全由协调者判断。适合人工审批、长时间研究任务，不适合作为默认自动编排：容易忘记处理并长期占 runner 槽位、token 与并发额度。
- **命令视图**：task list 必须可按 overdue 筛选/排序；show 给出超时阈值、超期时长、日志尾部；runner list 需显著标注并支持批量 kill dry-run。
- **批量影响**：一个慢任务不会自动失败，但可能无限拖住容量；需要独立 watchdog / overdue 队列才能避免静默积压。

### E. 组合：硬 deadline + overdue 提示 + 可选 stall 提醒

- **概念 / 默认**：核心仍只有一个硬上限；overdue 不存在，取而代之的是 deadline 前的一次非阻断“即将超时”提醒。stall 只作 opt-in 观察信号，不隐式杀进程。
- **状态可见性**：清楚区分 `state=dispatched`、`phase=running|near_deadline|terminating` 与最终 `failed(timeout)`；如果要展示过期概念，最好叫 `near_deadline`，而不是暗示状态已改变的 overdue。
- **再等还是杀**：deadline 前看到提醒后协调者可以继续观察、人工 kill 或采用扩展操作；未操作则由硬 deadline 收尾。提醒不重置 deadline。
- **命令视图**：所有视图一致显示绝对 deadline、倒计时、alive、phase；await 到期只停止等待，runner deadline 到期才结束任务。
- **批量影响**：比当前模型容易估计最晚结束时间，又保留对临近完成任务的可见提示；推荐作为未来 UX 完整形态，但不要把提醒误做成额外 grace。

## 对比表

| 模型 | 协调者需理解的概念 | 默认值可预测 | 状态/超期可见 | 长尾任务是否有界 | 适合作为唯一模型 |
|---|---:|---:|---:|---:|---:|
| A. 软超时 + grace | 3（阈值、宽限、TERM/KILL） | 一般偏差 | 当前差；日志不可聚合 | 是，但总时长不直观 | 可用，非首选 |
| B. 硬超时 | 1（最大运行时长） | **最好** | 简单明确 | **是，强边界** | **是，首选** |
| C. stall timeout | 2+（静默、进展、总预算） | 差 | 需额外观测 | 单独使用否 | 否 |
| D. 只标 overdue | 1（超期阈值） | 阈值容易、处置难猜 | 可做到很好 | **否** | 仅人工流程 |
| E. 硬 deadline + 提示 / 可选 stall | 1 个核心 + 可选信号 | 很好 | **最好** | **是** | 推荐演进目标 |

**如果只能保留一种模型：选 B 硬超时。** 它最符合批量编排的预期：“给每个 worker 一个预算，到点任务有确定结果”；单参数适合模板化和并行扇出。可额外输出 deadline 前提示，但不改变硬终止时刻。

## 参数 / 默认值建议

### 命名和语义

推荐统一以下契约：

1. `--timeout N` = runner 从启动起的**最大 wall-clock 时间**；到点后 TERM，再固定 2 秒后 KILL，任务记为 `failed`，错误原因使用结构化 `timeout`。CLI help、task JSON、runner list 和 README 都写“硬上限”。
2. 如果用户需要柔性提醒，使用非阻断的 `--warn-before-timeout S`（或一个固定内置提醒时刻）；它只输出事件 / 状态，不改变 timeout。不要叫 `--timeout-grace`，因为 grace 现在实际改变最晚执行时间。
3. 不建议让 `--hard-timeout` 与 `--timeout` 并存作为两个可选上限，会产生重复入口；若兼容现有软语义而暂不能改，则应将现有选项更名为 `--soft-timeout N --kill-after G`，并把真正总上限显示为 `N+G+2s`。长期应收敛到单一 `--timeout`。
4. `--stall-timeout S` 是不同维度，只能作为 opt-in 提醒/检测；若未来可自动终止，仍必须受 `--timeout` 总预算约束。不要把“无输出”作为通用默认卡死判断。
5. `N=0` 可继续表示禁用，但应在 `task show/list` 明示 `timeout=disabled`；unset 与 disabled 不应在 JSON 里都变成含糊的 null。若产品选择默认启用，CLI create/run/exec 应一致提供默认，并让输出可见。

### 1 / 10 / 30 分钟 review 的预算参考

下表把用户描述的时长当作“期望工作时间”，给模型波动留余量；这是 runner 的硬上限，不是 `task await` 时长：

| 期望 review 时长 | runner `--timeout` 建议 | 可选提醒 | 说明 |
|---|---:|---:|---|
| 1 分钟 | 120 秒 | 剩 30 秒提醒 | 允许启动、读文件、组织短报告；超过 2 分钟应检查是否卡住 |
| 10 分钟 | 900 秒（15 分钟） | 剩 120 秒提醒 | 给模型/工具调用约 50% 余量，仍能收住批次 |
| 30 分钟 | 2700 秒（45 分钟） | 剩 300 秒提醒 | 深度 review 有调用抖动余量；如确需更久，创建任务时显式调大 |

不应按任务标题静默猜 timeout；将预算显式写入 `task create`，并让创建响应回显 `timeout_secs` 与 `deadline_at`。同一任务 retry 是否重置运行时预算应定义为“每次 dispatch 重新计时”，并同时保留累计 attempts / 历史 timeout，避免无限重试伪装成一次长任务。

### `task await` 配合

- 明确两套计时：runner `--timeout` 控制 worker 生命周期；`task await --timeout` 是调用方愿意阻塞多久，**超时只停止 await，不取消或杀 worker**。当前实现如此。
- 单任务一次等待可设为 runner timeout 再加 5–10 秒收尾余量；若有 deadline_at，协调者更适合按剩余时间等待，而不是从每次 await 重新累计完整 timeout。
- 当前 `task await` 默认 300 秒、最大 600 秒。1 分钟 / 10 分钟预算可用约 150 秒 / 910 秒等待，但 10 分钟已超过当前上限；30 分钟任务不能单次 await。建议把 await 上限提高到至少 3600 秒，或让协调者每个观察窗口 await 300–600 秒，再基于返回快照续等。
- 多任务 await 是“等所有传入 ID 到终态”，不是“任一完成就返回”。为避免一个长尾拖住整批：按相近预算分组 await；短任务先单独收集；较长的任务用较短观察窗口，窗口超时后读取已完成结果并只继续等待非终态 ID。await timeout 返回的任务数组应明确每项 `state`、`alive`、`deadline_at`、`remaining_secs`。
- 看到 await 自身超时，先 `task list/show` 或 `runner list` 判断 runner 是否存活及是否超过 deadline；尚未超过则继续 await，超期/卡死则看 log 后 kill 或 retry。不要把 await 的退出码 4 当成 runner 已失败。

## 编排者操作建议

### 必须可观察的字段

- `task list --compact`：状态、owner、dispatch、runner alive、timeout/deadline、剩余秒数、是否 near-deadline / overdue、last_error；支持按状态/overdue 过滤和按剩余时间排序。
- `task show`：展示当前 dispatch 的预算、启动时刻、绝对 deadline、timeout phase、grace/TERM 状态（若实现存在）、log_path，以及所有历史 dispatch 的终态和结束原因。
- `runner list`：每个 runner 同时显示 `alive`、`task_state`、`timeout_secs`、`deadline_at`、`remaining_secs`、`phase`、`last_output_at`（若支持 stall）。`alive=false` 的 dispatched 任务需要明确突出，不要只展示活进程。
- 状态模型保持 `dispatched`，不要为每一种计时阶段膨胀任务 state enum；新增计算/事件字段如 `timeout_phase` 和 `overdue_since`。超时最终失败时才进入 `failed`，并提供可机器判断的 `failure_kind=timeout`，不是只靠 result 文本。
- list/show 的时间与 runner list 要来自同一套 deadline 计算，避免“看起来还活着”但已经超期。软阈值事件应落到结构化任务事件/日志中，不能只写进 runner 私有 stdout/stderr log。

### 并行任务如何不拖住整批

1. 按预期时长设置每任务硬预算；短 review 不要继承 30 分钟默认值。
2. 批量 fan-out 后保留 task id 列表，分短/中/长 cohort；长 cohort 用有限 await 窗口，结束后只续等仍非终态的 ID。
3. await 到期先收已完成结果；对活任务读 deadline、alive、最近日志，再决定继续等、kill 或 retry。retry 前确认旧 dispatch 已终止，避免重复跑模型与竞争性完成。
4. 提供批量操作前的 `runner kill --dry-run`；批量 kill 只面向明确超期/确认卡住的 runner，不以“未在第一次 await 完成”作为杀进程条件。
5. 并发上限是容量保护，不替代 timeout。为排队任务与运行任务分别显示 `ready` / `dispatched`，避免“没启动”被误认为超时。

## 一句话结论

**编排者最友好的方案是一个可见、可计算的硬 wall-clock deadline：`--timeout` 到点就结束 runner，`task await` 只管等待窗口，提前提醒与 stall 检测只能辅助、不能偷偷延长或改变 deadline。**
