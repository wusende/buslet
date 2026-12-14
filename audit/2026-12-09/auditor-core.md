# buslet 可靠性审计（核心 / 并发视角）

审计对象：`<repo>`，源码版本 v0.3.0。实验数据库仅用 `/tmp/opencode/buslet-audit/scratch-core.db`；测试构建产物在 `/tmp/opencode/buslet-audit/target`，未改仓库文件，也未调用真实模型。

## 1. 结论

**有条件可用**：SQLite claim/dispatch 的事务状态机整体可靠，但默认 runner 在 supervisor 崩溃或 heartbeat 遇到一次暂时性数据库忙时可能“旧 CLI 仍运行、租约却被重新分派”；未修复/加外部监督前，不宜把自动 runner 用于不可幂等或高成本任务。

## 2. 阻断 / 高风险问题

### H1. `bus task exec` 被杀后，子 CLI 孤儿化，runner 监控和 `runner kill` 都找不到它

- **位置**：`src/main.rs:2087-2097`（setsid 后启动 exec）、`2141-2165`（heartbeat 仅在 exec 进程的线程中）、`2215-2273`（只扫描 `bus task exec`）、`1628-1637`（仅对扫描到的进程 kill 并 abort）；回收/重派在 `src/lib.rs:2531-2577`。
- **触发路径**：自动 runner 启动后 `kill -9 <bus task exec pid>`。`setsid` 后的模型 CLI 不会随父进程退出；heartbeat 随 exec 死亡。lease 到期后任一 `task claim` 将旧 dispatch 标成 abandoned 并重新 claim，但旧 CLI 仍在做同一任务。`runner list` 只看 exec 进程，`runner kill --all` 因而无法终止孤儿。
- **复现**（实验中 stub 为 `#!/bin/sh; echo $$ > /tmp/opencode/buslet-audit/orphan-child.pid; exec sleep 30`，通过 `BUS_OPENCODE_BIN` 注入；scratch DB）：创建带 `--lease 10` 的 runner 任务，读取 JSON 的 `run.pid` 后执行 `kill -9 <run.pid>`，等 11 秒，再执行：
  ```sh
  /tmp/opencode/buslet-audit/target/debug/bus --db /tmp/opencode/buslet-audit/scratch-core.db task claim --agent audit-crash --lease 10 --json
  /tmp/opencode/buslet-audit/target/debug/bus --db /tmp/opencode/buslet-audit/scratch-core.db runner list --json
  /tmp/opencode/buslet-audit/target/debug/bus --db /tmp/opencode/buslet-audit/scratch-core.db runner kill --all --json
  ```
  实测：claim 获得新 dispatch `01M9DEQBNSZEQ60SNAGP4BFKTD`（旧 dispatch `01M9DEQ0TJC0HSQY71NVV8D9EM`），旧 CLI 仍存活；另一轮未等 lease 过期的检查中，`runner list` 对仍 dispatched 的任务返回 `alive:false,pid:null`，`runner kill --all` 返回 `count:0`，而 stub 子进程仍存活。
- **影响**：重复执行、并发写同一工作区/重复消耗模型额度；还无法通过产品提供的 kill 命令清理。lease 到期只在后续 task claim 时被处理；自动 runner 模式没有独立重启/回收监督器。
- **建议**：把 child 的生命周期与 supervisor 绑定（父进程死亡时可靠终止子进程/进程组），并在持久化层记录可校验的 runner PID/PGID 与启动标识，支持发现和清理孤儿；恢复重派前确认旧进程已停，或要求任务执行端具备 fencing/idempotency。增加启动时/周期性 reaper；不要只依赖 lease 把仍运行的工作重新分派。

### H2. Heartbeat 遇到一次 `BUSY` 就永久退出，runner 仍执行且 lease 不再续期

- **位置**：`src/main.rs:2146-2165`：heartbeat 线程每 `(lease/2).max(5)` 才首次心跳；任一错误仅打印后 `break`。单连接 `busy_timeout` 为 5 秒：`src/lib.rs:1271-1280`。过期 dispatch 会在下一次 claim 被回收：`src/lib.rs:2536-2577`。
- **触发路径**：运行中的 runner 遇到较长 SQLite 写锁（超过 busy timeout）。一次 `task_heartbeat` 返回 `BUSY` 后，线程不重试；CLI 主进程仍阻塞在 `command.status()`，子 CLI 继续执行。lease 到期后其他 worker 可重新 claim，形成与 H1 相同的重复执行窗口。默认 1800 秒 lease 会把问题推迟，但不消除它；显式短 lease 更容易触发。
- **实测**：在 10 秒 lease 的 stub runner 执行期间，用第二个 SQLite 连接在任务启动约 4 秒后持有 `BEGIN IMMEDIATE` 7 秒。日志出现：
  ```text
  bus: heartbeat failed for dispatch 01M9DETM0KP6JXW8F6G2ZHR55B: database busy
  ```
  随后 `task claim --agent audit-busybeat` 得到新 dispatch `01M9DETZDD2EXR6HZ5W5QYS04C`，而原 stub CLI 仍存活。
- **影响**：SQLite 的可恢复竞争被当作 runner 失效；正常的数据库繁忙/长事务可造成重复工作与超额执行。代码虽将 BUSY 标为可重试，但心跳线程自身没有使用重试语义。
- **建议**：对 `BUSY` 做有界退避重试，并按剩余 lease 时间安排重试/预留安全余量；持续失败时应停止子 CLI 或明确 fencing，而不是只停止 heartbeat。添加心跳状态监控，禁止 lease 失效后旧 worker继续提交结果。

## 3. 非阻断但会被正常编排踩到的问题

1. **同 dedupe key 重试不会重新启动自动 runner**：`src/main.rs:1183-1194` 对已有 task 直接返回 `already_exists`，不再调用 runner；而并发上限分支可将新任务留在 ready（`1205-1211`），README `:162` 又建议稍后重试 create。实测：第一个 stub runner 占满 `--max-running 1`；第二个带 `--dedupe-key audit-key-1` 的任务返回 `concurrency_limit`/ready；runner 结束后原样重试返回 `already:true, started:false, reason:already_exists`，任务仍 ready。**规避**：显式 `task claim`/`task exec`，或调整文档/API 使已有 ready task 可安全恢复启动。
2. **自动 runner 只针对刚创建的 task，不是常驻队列消费者**：`src/main.rs:2044` 用 `task_claim_one_limited(..., Some(task.id), ...)` 限定为当前 task。崩溃后 lease 回收能把任务置 ready，但不会自动启动该旧任务；必须有 worker 显式 `task claim`/`exec`。应明确这是 pull/manual recovery，而非自动重试队列。
3. **普通写命令依赖调用方重试 BUSY**：连接等待 5 秒后返回 exit 3 / `BUSY,retryable:true`，没有跨命令自动重试。实测持有 `BEGIN IMMEDIATE` 约 7 秒时，`send --json` 在 5.0 秒以 exit 3 返回 `{"error":{"code":"BUSY","message":"database busy","retryable":true},"ok":false}`。带 dedupe key 的 send/create 可安全重试；不带 key 的调用方应先确认提交结果或补幂等键。
4. **消息与 task dedupe 并发正确，但缺相应回归测试**：我在 scratch DB 上分别启动 8 个并发 send/task create，同一 key 最终各只有 1 个 ID、恰好 1 次 `already:false`。当前 51 个集成测试覆盖普通幂等，不覆盖多进程同 key 竞争；建议纳入测试，防止事务/唯一索引改动回归。

## 4. 验证过有效的历史修复

1. **消息 claim 原子性**：`src/lib.rs:1742-1804` 使用 `BEGIN IMMEDIATE`，选中后按 `state='pending'` 条件更新；`tests/bus.rs:104-177` 有线程和多进程回归。另在 scratch DB 实际并发 4 个 inbox 进程消费 24 条消息，结果 `claimed=24, unique=24, exactly_once=true`。
2. **task claim / dispatch 并发与回收**：`src/lib.rs:2531-2666` 在 IMMEDIATE 事务中回收过期 dispatch、计 active 上限并插入 dispatch；唯一 active dispatch 索引见 `:121-122`。`tests/bus.rs:591-634,839-889` 覆盖过期生成新 dispatch和多进程 claim 唯一性。
3. **租约过期与旧 dispatch 防护**：消息 touch/ack 和 task heartbeat/done 对过期返回 `LEASE_EXPIRED`，旧 dispatch 返回 `STALE_DISPATCH`；对应回归在 `tests/bus.rs:1428-1492`、`:467-520`。已验证此保护在状态机层有效（runner 继续运行的监督问题见 H1/H2）。
4. **迁移索引修复**：`src/lib.rs:160-225` 在迁移/`ENSURE_INDEXES` 中创建 reply/dedupe/lease 等索引；`tests/bus.rs:712-837,1401-1426` 验证 v1 迁移、reply 幂等以及重复数据可辨识报错。
5. **export 快照与进程组 kill**：export 使用 Deferred 读事务（`src/lib.rs:3354-3413`）；`setsid` 与进程组终止实现见 `src/main.rs:2087-2095,2281-2328`，正常存活 runner 的 kill 回归见 `tests/bus.rs:1925-2000`。注意 kill 的有效性依赖 `bus task exec` 仍可被扫描到，见 H1。

## 5. 缺失的关键测试

1. `kill -9 bus task exec` / 创建者在 claim-spawn 边界崩溃：验证子 CLI 是否被回收、孤儿能否被 runner list/kill 发现，以及重新分派不会与旧执行重叠。
2. heartbeat 请求遇 `BUSY`、短暂锁释放后是否续期；连续失败时是否停止 child/fence，不能只测 heartbeat 成功路径。
3. `--dedupe-key` + `concurrency_limit` 后释放容量，再次 create 是否能恢复同一 ready task 的 runner。
4. 多进程同时 message/task create 相同 dedupe key：唯一一条记录，返回同一个 ID，只有一个 `already:false`。
5. lease 截止边界处 ack/done/heartbeat 与 reclaim 的多进程竞态，以及过期任务在仅使用默认自动 runner 时的恢复行为。

## 验证记录

- `CARGO_TARGET_DIR=/tmp/opencode/buslet-audit/target cargo test --all-targets`：通过，4 unit + 51 integration，0 failed。
- `CARGO_TARGET_DIR=/tmp/opencode/buslet-audit/target cargo clippy --all-targets -- -D warnings`：通过，无警告。
- 额外实验均使用指定 scratch DB；runner 实验通过 `BUS_OPENCODE_BIN` 指向本地 stub，没有调用模型。
- 子 CLI 单独 `SIGKILL` 实测：heartbeat 已延长 lease；exec 观察到非零退出后将 task 置为 `failed`。创建者在 claim→spawn 的窄窗口内 `SIGKILL` 未单独注入，列为缺失测试。
