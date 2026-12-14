# 审计报告：buslet 多 agent 消息层是否顺手（使用方视角）

- 审计员：`auditor-msg`（独立，只读，未改仓库任何文件）
- 环境：`bus 0.3.0`（schema v4），scratch 库 `/tmp/opencode/buslet-audit/scratch-msg.db`（新建，未触碰 `~/.agents/bus/bus.db`）
- 方法：全部结论来自 shell 实测（多 agent 用不同 `--agent` 名模拟、并发用 4 个后台 shell），辅以 README / REVIEW.md / OPENCODE_REVIEW.md / OPENCODE_UX_REVIEW.md 对照。不重复历史评审已确认修复的项，除非实测发现修复未生效（未发现）。

## 1. 结论

**消息层基本顺畅，但「多 agent 协作」场景还差三块硬骨头（接管、广播可见性、唤醒），所以是「基本顺畅」而非「顺畅」。**

单链路（send → inbox claim → reply → ack）一条命令都不会多，幂等、错误契约、lease 诚实化全部实测生效；历史上两轮评审列的修复项我逐一验证均确实落地。真正的痛在**多 agent 之间的语义缺口**：消息只能 1:1 寻址，别人既不能帮你认领也不能接管死掉 agent 的队列；`@all` 靠历史推导导致新 agent 收不到广播；pull-only 意味着谁也不会被唤醒。

## 2. 摩擦点（按严重度排序）

### F1. 跨 agent 无任何队列共享/接管手段，死 agent 的队列永久搁浅，且 README 的「另一 consumer 可以重新认领」措辞有误导

实际命令与输出：

```bash
$ bus --db $DB send --agent coord --to worker --body "job$i"   # ×10
$ for w in 1 2 3 4; do ... bus inbox --agent c$w --limit 1 --json; done
c1 claimed=0  c2 claimed=0  c3 claimed=0  c4 claimed=0          # 全部为 0
$ bus inbox --agent c1 --peek --json
{"count":0,"messages":[],"ok":true}                            # 别人的队列你永远看不见
$ bus --db $DB task claim --agent worker4 --limit 5 --json
{"claims":[],"count":0,"ok":true}                              # 任务层同样按 owner 隔离
$ bus --db $DB release <worker2 claim 的消息> --agent c1 --json
{"error":{"code":"NOT_OWNER","message":"not owner: 01M9DEPR8...","retryable":false},"ok":false}
```

为什么多 agent 场景会痛：README「lease 过期后另一 consumer 可以重新认领」实测含义是**同名 agent 的另一个 shell**——不同 agent 名永远认领不到（我先跑了一轮 c1–c4 并发以为并发坏了，排查后才发现是寻址语义）。后果是：alice 崩溃/超时后，她 inbox 里堆积的消息**没有任何 agent 能认领或 release**（release 也报 `NOT_OWNER`），队列只能等人回来或手改 SQLite。5 个 agent 长期协作，这几乎是必然发生的事故。

建议：(a) README 把「另一 consumer」改写为「同一 agent 的新一次 claim」；(b) 提供 `inbox --takeover <agent>` 或 `release --as <admin-agent>`（本地单用户信任模型下无安全障碍）；(c) 或引入 `--to queue:<name>` 共享队列语义，多个 agent 名可认领同一队列。

### F2. `@all` / `@group` 收件人靠历史推导，新 agent 在第一次被点名之前收不到任何广播，且无警告

实际命令与输出：

```bash
$ bus send --agent coord --to @all --body "broadcast1" --json
{"count":4, ... recipients: [alice,bob,worker,worker2]}   # c1 全程在场（发过 release 尝试）却不在列表
$ bus group add team newbie
$ bus send --agent coord --to @all --body "broadcast3" --json
recipients: ['alice','bob','newbie','worker','worker2']   # group add 之后才被计入
```

为什么多 agent 场景会痛：新 agent 加入团队的第一个动作往往是「等着接活」，而协调者的第一条广播恰好就漏掉它——这正是最需要可靠送达的时刻。send 对**未知直接收件人**有 `warning:"unknown recipient"`（实测生效），但广播路径静默跳过、无任何提示；`who` 也不显示「谁从未被注册过」。唯一把新 agent 纳入 `@all` 的办法是 `group add` 或直接点名发一条，README 没把 `group add` 当 onboarding 步骤写。

建议：广播 JSON 里带上 `skipped_unknown:[]` 或 `recipient_source` 说明；README 快速开始加一行「新 agent 先 `group add` 或被点名一次，否则不在 `@all` 里」。

### F3. `log --thread` 不含线程根消息，对话还原永远缺第一句

实际命令与输出：

```bash
$ bus log --thread 01M9DEN2X447EPJ68RT9ER1HSZ --json     # 该 id 是根消息本身
{"count":1,"messages":[<seq 2, bob 的回复>]}              # seq 1（根）不在结果里
$ bus log --thread 01M9DETSK... --json                    # 另一线程
{"count":0,"messages":[]}                                 # 根 + 已 ack 的回复都不在
```

为什么多 agent 场景会痛：回复的 `thread_id` = 父消息 id，但根消息自身 `thread_id` 为 NULL，所以「用 thread 还原完整对话」必然缺根。而根的正文恰恰是回复在回答什么——新接手的 agent 调试时必须再手工用首条回复的 `reply_to` 反查根消息，一次 `log --thread` 不够用，容易误以为线程是空的（上面 count:0 就是这么来的）。

建议：`log --thread <id>` 时同时匹配 `id = <id> OR thread_id = <id>`，把根带回来；一行 SQL 谓词的事。

### F4. `reply` 成功输出不显示发给谁，回复目标全靠人肉挑 id，错回复会静默落到第三者收件箱

实际命令与输出（实测发生的事故）：

```bash
$ # 我的测试脚本从 bob 的 inbox 拿第一条消息 id（其实是 broadcast），对它 reply：
$ bus reply <broadcast_id> --agent bob --body "pong" --json
{"already":false,"id":"01M9DEN90F7...","ok":true,"seq":2,"thread_id":"01M9DEN2..."}
#                                                          ↑ 输出里没有任何 to_agent 字段
$ bus log --agent coord ...
28 bob -> coord pending 'pong'    # "pong" 就这样错路由进了 coord 的收件箱，coord 无从知晓上下文
```

为什么多 agent 场景会痛：inbox 同屏混着 request（`kind="request"`，实测可辨）、broadcast、普通消息，agent 批量处理时拿错 id 的概率不低；reply 又是「对这条消息的 from_agent 回信」，发错了没有任何反馈——发送方 JSON 没有 `to_agent`，错路由的消息也只会在别人的 inbox 里静默堆积（`status` 里只是一行 pending 计数）。我这次是把 pong 发给了 coord，真实场景就是把任务结论发给不相干的人。

建议：reply 输出加 `to_agent`（数据就在手边）；进一步可在发送前输出 `will reply to: <agent>`。request 类消息建议在 inbox 视图加 `expects_reply:true` 派生字段，降低挑 id 出错概率。

### F5. `TIMEOUT` / `LEASE_EXPIRED` 的 `retryable:false` 与「正确动作就是重试」的事实矛盾

实际命令与输出：

```bash
$ bus request --agent alice --to bob --body "no answer" --timeout 3 --json
{"error":{"code":"TIMEOUT",...,"retryable":false},"ok":false}    # exit 4
$ bus reply 01M9DERNEH... --agent bob --body "late answer" --json   # 回复迟到了
$ bus await 01M9DERNEH... --agent alice --timeout 3 --json
{"ok":true,"reply":{...,"body":"late answer"}}                    # 再 await 一次就拿到了
```

为什么多 agent 场景会痛：lease 过期实测同样报 `LEASE_EXPIRED, retryable:false`，但两条错误**唯一正确的恢复动作恰好都是重试**（再 await / 再 claim）。agent 代码普遍把 `retryable:false` 当「放弃」信号，会把本可自愈的场景变成失败上报。另外 `LEASE_EXPIRED` 报错不带「此刻是否已被别人认领/被谁」，要弄清还得再来一次 `inbox`，多一个 roundtrip。

建议：这两条置 `retryable:true`（或在 message 里直接写 "retry by re-claim / re-await"）；`LEASE_EXPIRED` 错误体附 `now_claimed_by`（NULL 表示没人领）。

### F6. `status` 的 claimed 只有总数，看不出谁握着什么、握了多久

实际命令与输出：

```bash
$ bus status --json
"counts": {"acked":15,"claimed":3,"dead":0,"pending":15}   # claimed:3 无明细
$ bus who --json   # 也只有每 agent 的 claimed 数，没有最老 lease 剩余时间
```

为什么多 agent 场景会痛：诊断「活儿卡在谁手里」是多 agent 日常第一问。现在要拼 `status`（总数）+ `who`（每人计数）+ `log --agent X --state claimed`（逐条）+ 对比 `lease_until`，4 次调用才得出「worker2 的 lease 还有 25 分钟」。一个新 agent 想知道「现在谁在、有什么在等我」，`status`+`inbox` 够用；想知道「谁阻塞了团队」则明显不够。

建议：`status` 增加 `claimed_by_agent: {agent: [count, oldest_lease_until]}`；或 `who` 的 claimed 项附最老 lease 截止时间。

### F7. 未知组 / 空组（成员全是发送者）报 exit 1 `INVALID`，语义上是用法错

实际命令与输出：

```bash
$ bus send --agent coord --to @group:nogroup --body "x" --json; echo "exit=$?"
{"error":{"code":"INVALID","message":"invalid input: no recipients for @group:nogroup",...}}
exit=1
$ bus group add solo coord && bus send --agent coord --to @group:solo --body "solo" --json
{"error":{"code":"INVALID","message":"invalid input: no recipients for @group:solo",...}}  # exit 1
```

为什么多 agent 场景会痛：这是拼错组名/组还没建成员的情况，属于「输入写错」，按本项目的退出码契约应为 exit 2（usage）。exit 1 会让自动化把它归入「运行时错误、可能值得重试」一类，重试 N 次全失败才改查组名。影响小，但和项目自己立的契约不一致。

建议：这类错误用 exit 2 / USAGE 码，或至少 message 里提示 `bus group list` 查看现有组。

### F8. `group remove` 撤人后，此前已 fan-out 的广播消息不受影响——文档未写明，易误判为「撤回」

实测依据：`@all`/`@group` 每个接收者是一条独立落库消息（`send` 返回 `count:4` 逐条 id），remove 只是影响之后的解析。这是合理设计（每条消息独立 claim/ack/dedupe 实测正确），但文档里没有一句话点明「广播发出即定稿，撤人不召回」。对把 group 当「频道」用的新 agent 会产生预期差。

建议：README broadcast 一节加一行「组变更只影响之后的 send」。

## 3. 做得好的地方（具体到命令）

1. **幂等贯穿全链路，实测无一例外**：广播 + `--dedupe-key` 重发，4 个接收者逐条返回原 id + `already:true`；p2p dedupe、`release`/`ack` 重试同理。agent 的 bash 重试逻辑可以无脑重跑。
2. **JSON/退出码契约与 README 完全一致（实测）**：空 inbox exit 0、`INVALID` exit 1、缺参数 exit 2（`--json` 下 clap 报错也包成可解析 JSON）、超时 exit 4；缺库报 `NOT_INITIALIZED` 并提示 `bus init`。
3. **lease 诚实化修复实测生效**：过期后 `touch`/`ack` 均报 `LEASE_EXPIRED`（exit 1）；从未 claim 的消息 `ack` 报 `NOT_CLAIMED`；同 agent 二次认领后旧 shell 的 touch 报错——历史评审要求的三码拆分确实落地。
4. **`await` 的两个边界都修好了（实测）**：超时后回复才到，再 `await` 能拿到（且自动 ack）；回复被自己先经 inbox 手动 ack，`await` 也返回该回复（N9 修复生效）。
5. **可观测三件套够用且行为正确**：`inbox --wait 3` 实测阻塞 3.24s（真长轮询）；`watch --once --since 0` 回放、`--agent`/`--thread` 过滤、实时跟随各 1 行/条；`status` 的 `pending_by_agent` + `oldest_pending_at` 一眼看清积压。人类输出对控制字符转义（`\u{1b}[31mRED\u{7}bell`）、正文截断、`--body-file -` 多行输入全部正常。

## 4. 5 个 agent 长期在线协作，最缺的 3 个能力

1. **推送/唤醒（最大缺口）**。pull-only，发送者无法唤醒任何 agent；每个 agent 必须常驻轮询才能保证响应。现状 workaround：agent 侧起 `bus inbox --agent X --wait 60` 循环（每个 agent 烧一个常驻 shell/定时器），或由协调者循环 `inbox --wait 60` 代替全员轮询。建议后续接 MCP notify / 目录内 watch 文件触发。
2. **在线状态与心跳**。`who` 的 `last_at` 是历史推导，没有任何「此刻活着/卡死」的概念，claimed lease 的剩余时间不可见（见 F6）。现状 workaround：约定每个 agent 周期发 `kind:status` 心跳消息 + 看 `status.oldest_pending_at`；判定「超过 N 分钟无消息即视为离线」纯靠外部时钟。建议增加轻量 heartbeat（或复用 touch 记录活跃时间并在 `who` 展示 lease 剩余）。
3. **共享队列 / 故障接管**。两层（消息、任务）都是 1:1 owner 寻址，agent 崩溃后其队列/任务无人能接（见 F1）。现状 workaround：协调者在 `release --retry` 回 ready 后重新以新 owner `task create --dedupe-key` 一份（dedupe 防重），或极端情况下人工 sqlite 改 `claimed_by`（绕过所有守卫，慎用）。建议最小化方案是给 admin 角色一个 `takeover`/`release --as` 命令，本地单用户信任模型下无安全代价。

## 5. 与历史评审的关系

- OPENCODE_UX_REVIEW 的 7 项修复（LEASE_EXPIRED 拆码、`--result` 别名、负数 priority、未知收件人 warning、timeout exit 4、`log --thread` 免 `--agent`、dispatch 单参数）本轮实测均生效，未发现回归。
- 本报告的摩擦点全部为历史评审未覆盖的多 agent 协作语义（寻址/广播可见性/线程还原/错误语义与行动的匹配），非重复。
