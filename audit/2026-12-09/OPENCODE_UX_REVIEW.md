# buslet UX / 人体工学评审（独立 · 只读源码 · 全部场景实测）

测试库：临时 SQLite（`mktemp`，已清理，未触碰默认库，未改任何仓库文件）。二进制用现有 `target/release/bus`（v0.2，schema v3）。以下所有结论都来自实际跑出来的输出。

## Verdict：**基本顺手**（不是非常顺手）

理由：核心闭环确实好——`inbox claim → reply/ack`、`task claim → done`、`request/await` 每个 turn 只需 2–3 条命令，JSON 单对象稳定可解析，幂等重试（`already:true`）贯穿全部命令，错误带 code 且大部分可行动。这些是 agent 真正依赖的地板，做得扎实。

但离「非常顺手」差一口气，卡在三类问题上：**① lease 过期后的行为与文档承诺相反且静默成功（僵尸续约）**，这是 agent 高频踩的恢复路径；**② 几个会炸掉 turn 的硬错误**（负数优先级被 clap 拒收、`task done` 的 `--result` 不存在）；**③ 错误文案不区分根因**（一切异常所有权都叫 `NOT_OWNER`）。对无人值守的 agent 来说，「静默成功」比「报错」更痛。

---

## 最痛的 5 个摩擦点

### 1. lease 已过期但未被回收时，`touch` / `task heartbeat` / `task done` 静默成功，还把 lease 续成 30 分钟（僵尸续约）

实际命令与输出：

```bash
$ bus inbox --agent worker1 --lease 10      # claim，lease 10s
$ sleep 11                                   # lease 已过期 1s，尚无人重新认领
$ sqlite3 $DB "SELECT lease_until FROM messages WHERE id=...;"
1796812640623        # ← 已是过去时刻
$ bus touch <id> --agent worker1
{"ok":true,"already":false,"lease_until":"2026-12-09T11:07:21.633Z"}   # 续到 +30min，exit 0
```

task 侧同样：`task heartbeat --lease 10` → sleep 11 → `task heartbeat --lease 1800` 返回 `ok:true`，且随后 `task done` 也成功。而 README 明确承诺「过期后原 worker 的 ack/heartbeat 会报 NOT_OWNER」——**实测要等另一个 worker 真正重新认领之后才会报**。在「过期 → 下一个 worker 来认领」这个窗口里（轮询慢的团队里这是常态），老 worker 完全无感知地继续干活并成功收尾，而消息可能早已被别人认领。at-least-once 语义下双做不可避免，但**静默**是 UX 的最坏解：agent 连“我该检查一下是否重复劳动”的信号都没有。

建议：`touch`/`task heartbeat`/`ack`/`task done` 命中 `lease_until < now` 时，要么直接报 `LEASE_EXPIRED`（exit 1，retryable），要么照常成功但在 JSON 里加 `"lease_expired":true` + `"reclaimed_risk":true` 警告字段；README 同步改。

### 2. 一切异常所有权都报同一个 `NOT_OWNER`，无法区分「没领过 / 被别人领走 / lease 过期被回收」

实际命令与输出：

```bash
$ bus touch <未认领的 pending 消息> --agent pi
{"error":{"code":"NOT_OWNER","message":"not owner of message 01M9D619..."},"ok":false}   # exit 1
```

这是 agent 最常见的恢复路径：工作超时 → lease 过期 → 想续约或想 ack，得到的确是「not owner」——完全无法行动：不知道是该重新 `inbox` 认领，还是消息已被别人接走，还是 id 写错了。对比之下 `ack` 未认领消息也是同一句。

建议：拆成三个 code——`NOT_CLAIMED`（提示"run `bus inbox` to claim"）、`CLAIMED_BY_OTHER`（附当前 `claimed_by`，提示找对方或放弃）、`LEASE_EXPIRED`（提示消息已回队列）。现有 schema 里这些信息都有，纯文案/映射层改动。

### 3. 负数优先级会被 clap 拒收，且三种写法只有一种能过

实际命令与输出：

```bash
$ bus send --to worker9 --priority -10 --body "P-10"      # 消息根本没发出去
{"error":{"code":"USAGE","message":"error: unexpected argument '-1' found\n\nUsage: bus send [OPTIONS] --to <TO>"}}  # exit 2
$ bus send --to worker9 --priority "-10" ...              # 引号包起来也炸，exit 2
$ bus send --to worker9 --priority=-10 ...                # 唯一能过；task create 同样
```

priority 的合法域是 `-100..=100`，负值是设计内输入，却被当成 flag。agent 在 turn 中段撞上 exit 2 会直接丢这条消息（我第一次实测就没发出去，排查了半天）。`send` 甚至不报「消息未创建」，静默失败感很强。

建议：`#[arg(allow_hyphen_values = true)]` 一行修掉；或至少在 USAGE JSON 的 tip 里点明 `use --priority=-10`。

### 4. 「完成结果」参数名三处三个样，agent 第一次就猜错

实际命令与输出：

```bash
$ bus task done <task> --dispatch <disp> --agent omp --result "已完成，diff 在 PR #12"
{"error":{"code":"USAGE","message":"error: unexpected argument '--result' found\n\n  tip: to pass '--result' as a value, use '-- --result'\n\nUsage: bus task done --dispatch <DISPATCH> --agent <AGENT> <ID>"}}  # exit 2
# 正确写法是 --body
```

`task done` 把结果写进 `result` 字段、`task show` 里也叫 `result`，但参数叫 `--body`；`task fail`/`task release` 又叫 `--reason`；消息侧统一 `--body`。我作为“按直觉操作的 agent”第一次就猜了 `--result` 并吃了 exit 2。这类错误每次都浪费一整个 roundtrip。

建议：给 `task done` 加 `--result` 别名（`--body` 保留兼容）；`fail`/`release` 的 `--reason` 也接受 `--note`（输出字段就叫 note），把「输出字段名 = 参数名」作为铁律。

### 5. task 全生命周期命令都要同时传两个 ULID，且传错时的报错文案还是错的名词

实际命令与输出：

```bash
$ bus task heartbeat <TASK_ID> --dispatch <DISPATCH> --agent omp ...   # 两个都要
$ bus task done <task> --dispatch <别人的dispatch> --agent codex
{"error":{"code":"NOT_OWNER","message":"not owner of message 01M9D65F..."},"ok":false}
#                       ^^^^^^ 你在对一个 dispatch 做操作，报错却说 "message"
```

`claim` 输出里 `dispatch_id`、`task.id`、`task.dispatch.id` 三处冗余都有，但 agent 必须把两个 26 位 ULID 都穿进后续每条 `heartbeat/done/fail/release`。传错一个，得到的报错要么是 `STALE_DISPATCH`（还好），要么是上面这句把 dispatch 叫 message 的 `NOT_OWNER`（误导排查方向）。

建议：dispatch id 全局唯一，允许 `bus task done <DISPATCH_ID>` 单参数（内部反查 task）；同时把 task 域的 `NOT_OWNER` 文案改成 `not owner of dispatch <id>`。

---

**未进前五但值得记下的**：拼错收件人（`--to odp`）静默入队、消息永远沉底，建议 send 时对未知 agent 给 `"warning":"unknown recipient"` 字段；`TIMEOUT` 退出码 1 且 `retryable:false`，agent 没法靠退出码区分「可重试」和「永久失败」，建议 timeout 归为 retryable 或给退出码 4；`log --thread` 明明给了 thread id 还强制 `--agent/--all`，多一次无意义 roundtrip。

## 最顺手的 3 个设计

1. **全链路幂等，重试永远安全**。重复 `init`（"already initialized"）、重复 `ack`、重复 `task done`、对 pending 消息 `release`，全部返回 `already:true` + exit 0；`--dedupe-key` 在消息和 task 两侧都实测生效（第二次返回原 id + `already:true`）。agent 的 bash 重试逻辑可以无脑重跑，这是跨进程消息层最值钱的性质。
2. **错误是 JSON、带稳定 code、且大多可行动**。`--json` 下连 clap 的 usage 错误都包进 stdout（exit 2 可判）；`AGENT_REQUIRED` 直接告诉你"use --agent"；`@group:team` 无成员时报 `no recipients for @group:team`。退出码 0/1/2/3 分层（忙=3）在 README 里写清楚了。
3. **request/await 把「同步 RPC」压成一条命令**。实测后台 2s 后回复，`request --timeout 10` 在 1s 内返回 `{request, reply}` 且**自动 ack 了回复**；`inbox --wait 5` 长轮询真的等到消息（耗时 1.09s）。超时路径报 `TIMEOUT` exit 1、请求留在队列——语义干净，不需要 agent 自己拼「send + 轮询 inbox + match reply_to」。

## 如果只改 3 处

1. **把 lease 诚实化**（摩擦点 1+2 合并是一件事）：`touch/heartbeat/ack/done` 在 `lease_until < now` 时返回警告或报 `LEASE_EXPIRED`；`NOT_OWNER` 拆成 `NOT_CLAIMED / CLAIMED_BY_OTHER / LEASE_EXPIRED` 三种 code 并修正 task 域的 "message" 文案。这是唯一一类「静默错误行为」，改完 agent 的恢复路径才真正可编程。
2. **`task done` 加 `--result` 别名**，并把 `--body/--reason/--note` 与输出字段名对齐（摩擦点 4）——一行 clap 改动，消除最高频的 exit 2。
3. **负数优先级放行**（`allow_hyphen_values` 或 tip 指向 `--priority=-10`，摩擦点 3）——同上，消掉一类必然发生的静默丢消息。

双 ULID 问题（摩擦点 5）排第四，等前三个落地后再做也不迟。

---

*测试时间线、全部原始 JSON 输出均在本次会话中复现可查；临时库与中间文件已清理。*

---

## 评审后修复（2026-12-09）

- **lease 诚实化**：`touch` / `ack` / `task heartbeat` / `task done` / `task fail` / `task release` 命中过期 lease 时返回 `LEASE_EXPIRED`；新增 `NOT_CLAIMED`、`CLAIMED_BY_OTHER`、`LEASE_EXPIRED` 三个 code，`NOT_OWNER` 只保留 task 级 owner/creator 不符。
- **参数可猜性**：`task done` 接受 `--result` 别名（`--body` 保留）；`task fail` / `task release` 的 `--reason` 接受 `--note`。
- **负数优先级**：`send` / `request` / `task create` 的 `--priority -10` 直接可用，不再被 clap 当 flag。
- **未知收件人**：`send` / `request` 对无历史的目标 agent 返回 `warning` 字段，消息仍入队。
- **超时退出码**：`TIMEOUT` 使用退出码 `4`，与普通运行时错误区分。
- **`log --thread`**：只给 thread 时自动按 `--all` 读，不再强制 `--agent`/`--all`。
- **dispatch 单参数**：`task done` / `task heartbeat` / `task fail` / `task release` 可直接把 dispatch ULID 当位置参数，省略 `--dispatch`。
- 回归：新增过期 lease、负数 priority、`--result` 别名、未知收件人、thread log、dispatch 简写、timeout exit 4 测试；总计 **43** 个测试。

评审列出的阻断项和非阻断项均已处理。
