# buslet v0 — 多 agent 评审结论

评审对象：`DESIGN.md`（评审前版本）。三个独立评审：架构/DB、CLI/集成、安全/对抗。三者结论均为 **revise**，无 redesign。

## 评审来源

- ArchReview（reviewer）：SQLite 事务、schema、状态机、Rust API。
- CLIReview（task）：命令面、JSON 契约、跨 CLI 使用、turn 边界。
- SecurityReview（security-reviewer）：本地信任模型、DoS、泄露、注入、权限。

## 阻断项与采纳决定

| # | 问题 | 决定 |
|---|---|---|
| 1 | `next_attempt_at <= now` 对 NULL 为 NULL，inbox 永远为空 | 所有可空时间谓词改为 `IS NULL OR <= now`；新增测试 |
| 2 | `claimed` 行 `lease_until` 为空会永久卡死 | 用完整 CHECK 约束绑定 state 与 claim 字段；reclaim 加 `lease_until IS NOT NULL` |
| 3 | `BEGIN IMMEDIATE` 的 `SQLITE_BUSY` 没有重试/退出码 | claim 遇 Busy 重试；退出码 3 + `error.code=busy`，JSON `retryable=true` |
| 4 | reclaim 全局扫描、每次 poll 都写 | reclaim 限定 `to_agent`；加 `(to_agent, lease_until)` 与 `acked_at` 索引；先只读 preflight |
| 5 | RFC3339 TEXT 比较不可靠 | 所有时间列改 `INTEGER` epoch millis；JSON 层格式化为 `...SSS Z` |
| 6 | 自动建表会污染外来 SQLite / 掩盖 typo | 取消自动建表；显式 `bus init`；`PRAGMA user_version` 做 schema 版本；`doctor` 不建表 |
| 7 | `send --reply-to` 与 `reply` 规则冲突；`UNIQUE(reply_to)` 只允许一个回复 | 删除 `send --reply-to`；`reply` 在 IMMEDIATE 事务里读父再插入；唯一键改 `(reply_to, from_agent)`，允许多个 agent 各回一次；同一 agent 重试幂等返回 |
| 8 | `--body` 无法承载多行/diff；argv 泄露 | `--body` 与 `--body-file <path|->` 互斥必选；`--meta-file` 同理；正文出错不回显 |
| 9 | lease 无上限、limit/priority/agent 名无约束 | lease `10..=3600`（默认 1800）；limit `1..=1000`；priority `-100..=100`；agent `^[a-z0-9][a-z0-9._:-]{0,63}$`；thread/reply 校验 ULID |
| 10 | `ack` 幂等泄露所有权 | 仅 `state=acked AND claimed_by=agent` 返回 already；别人 ack 的返回 NOT_OWNER；自己 lease 过期但未被 reclaim 时允许 ack |
| 11 | `expires_at`/`dead` 不可达，ghost 消息堆积 | 实现 `send --expires-in`；claim 时把过期消息置 dead；`attempts>=5` 置 dead；`release` 支持 `--dead` 与 `--retry-in` |
| 12 | `log` 可全量读所有 agent 的消息 | `log` 必须给 `--agent` 或显式 `--all`；人类模式正文截断 200 字符，`--full` 关闭 |
| 13 | 多 agent 身份不清 / env 污染 | 所有需要身份的命令必须显式 `--agent`；`--from` 仅作 send/reply 的隐藏别名；v0 不读 `BUS_AGENT`；`from` 只是路由提示，不是认证 |
| 14 | `--wait` 与 agent bash 超时冲突 | `--wait 0..=60`，默认 0；`--peek` 与 `--wait` 互斥；README 明确 pull-only、无唤醒 |
| 15 | `--json` 用法错误不是 JSON | 解析失败时若 argv 含 `--json`/`-j`，输出 `{"ok":false,"error":{...}}` 到 stdout，exit 2 |
| 16 | DB 路径/权限/WAL 泄露 | 默认 `~/.agents/bus/bus.db`；目录 0700、文件 0600；`umask(0o077)`；拒绝 symlink DB；busy_timeout 先于 WAL |
| 17 | 终端转义注入 | 人类模式对正文中的控制字符做可见转义；JSON 原样 |
| 18 | `body`/`meta` 上限、日志洪泛 | body 64 KiB、meta 8 KiB；`log --limit` 上限 1000；人类正文截断 |

## 明确不做（v0）

- 不读 `BUS_AGENT`（避免子进程继承导致冒名）。
- 不做认证/签名/HMAC；README 写明 `from` 可伪造。
- 不做网络、HTTP、MCP、任务状态机、dispatchId、Web UI、推送、加密。
- 不做 `watch`/`request`；`inbox --wait` 只是短轮询。
- 不自动 `gc`；提供手动 `bus gc`。

## 最终 v0 命令面

```bash
bus init
bus send --agent <a> --to <b> (--body <t> | --body-file <p|->)
         [--thread <ulid>] [--kind <k>] [--priority <-100..100>]
         [--meta <json> | --meta-file <p|->] [--dedupe-key <k>]
         [--expires-in <sec>] [--json]
bus inbox --agent <a> [--limit 1..1000] [--wait 0..60] [--lease 10..3600]
          [--peek] [--json]
bus ack <ulid> --agent <a> [--json]
bus reply <ulid> --agent <a> (--body <t> | --body-file <p|->) [--json]
bus release <ulid> --agent <a> [--retry-in <sec>] [--dead] [--reason <t>] [--json]
bus status [--json]
bus log (--agent <a> | --all) [--thread <ulid>] [--from <a>] [--to <a>]
        [--state <s>] [--limit 20] [--full] [--json]
bus gc [--older-than-days 30] [--pending-older-than-days 0] [--dry-run] [--json]
bus doctor [--json]
```

## 评审后仍保留的风险

- `from` 可伪造；同 uid 的进程可直接读/改 DB，bus 不是机密性或真实性边界。
- 同 uid 的 prompt-injected agent 可以读全库；`log` 作用域只是降噪，不是安全控制。
- `synchronous=FULL` 降低丢失窗口，但本机单机 bus 不是事务级消息队列。
- 人类模式转义不能阻止所有终端攻击；敏感内容仍不应写入消息。

## 测试补充

- 新 send 后 inbox 能拿到（NULL 谓词回归）。
- 多**进程**并发 claim，每条消息恰好一次。
- lease 过期回收；ack 过期但未 reclaim；别人 ack 后 NOT_OWNER。
- `init` 并发；`user_version=99` 拒绝；`doctor` 不创建文件。
- 外来 SQLite / symlink DB 拒绝。
- 多行 body、`--body-file -`、正文/ meta 超限。
- `reply` 重试幂等；两个 agent 各回一次都成功。
- `--json` 空 inbox exit 0；错误 exit 1/2/3 且 JSON 可解析。
- `log --agent` 只返回自己收发的消息。
