# buslet v0 — 设计规格（评审稿）

> **状态：评审前版本。** 最终采纳/修正见 `REVIEW.md`；实现以 `README.md` 与代码为准。
> 目标：给本机多个 CLI agent（omp / Codex / Claude Code / opencode / pi）提供中立的跨进程消息总线。
> 形态：Rust 单二进制 + SQLite，`~/tools/builtin/buslet`，命令名 `bus`。
> 本文件是实现前评审对象；评审结论写入 `REVIEW.md`，规格改动再更新本文件。

## 1. 问题与边界

`agent://` 是 omp 内部 URI，其他 CLI 无法使用；跨 CLI 目前只能靠子进程请求/响应，没有共享消息层。`bus` 提供：

- 任意 CLI 通过 bash 调用的统一命令；
- 持久化消息、原子认领、ack、线程与回复；
- 本地单用户、无网络、无守护进程。

**v0 非目标**：网络/HTTP 服务、跨机器 SQLite、任务状态机、dispatchId、MCP server、Web UI、加密、用户认证、推送唤醒、消息优先级抢占、附件存储、消息编辑/撤回。

## 2. 目录与交付

```
~/tools/builtin/buslet/
  Cargo.toml
  README.md
  DESIGN.md
  REVIEW.md
  src/main.rs        # clap CLI
  src/lib.rs         # 公开核心 API（供测试与后续复用）
  src/db.rs          # schema、连接、claim 事务
  src/model.rs       # Message、状态、JSON 结构
  tests/bus.rs       # 集成/并发测试
  bin/bus            # release 构建产物（安装时复制）
```

安装：`cargo build --release` → 复制到 `bin/bus` → `ln -sf ~/tools/builtin/buslet/bin/bus ~/.local/bin/bus`。

## 3. 数据库

路径优先级：`--db <path>` > `BUS_DB` > `$XDG_DATA_HOME/buslet/bus.db` > `~/.local/share/buslet/bus.db`。

创建目录 `0700`、数据库文件 `0600`（Unix）。连接设置：

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;
```

Schema v1：

```sql
CREATE TABLE meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE messages (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  created_at TEXT NOT NULL,          -- RFC3339 UTC
  from_agent TEXT NOT NULL,
  to_agent TEXT NOT NULL,
  thread_id TEXT,
  reply_to TEXT,
  kind TEXT NOT NULL DEFAULT 'message',
  priority INTEGER NOT NULL DEFAULT 0,
  body TEXT NOT NULL,
  meta TEXT,                          -- JSON object 或 NULL
  state TEXT NOT NULL DEFAULT 'pending'
    CHECK (state IN ('pending','claimed','acked','dead')),
  claimed_by TEXT,
  claimed_at TEXT,
  lease_until TEXT,
  acked_at TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TEXT,
  expires_at TEXT
);

CREATE INDEX idx_messages_inbox
  ON messages(to_agent, state, priority DESC, seq);
CREATE INDEX idx_messages_thread
  ON messages(thread_id, seq);
CREATE UNIQUE INDEX idx_messages_reply
  ON messages(reply_to) WHERE reply_to IS NOT NULL;
```

`meta.schema_version = 1`。首次打开自动建表；`init` 显式初始化。

## 4. 消息语义

### 状态

`pending → claimed → acked`；`claimed → pending`（nack/lease 过期）；`pending/claimed → dead`（重试耗尽/显式失败，v0 仅预留，不实现重试上限）。

### 认领

`inbox` 默认认领（claim），`--peek` 只读不认领。认领在一个 `BEGIN IMMEDIATE` 事务内：

1. 回收过期 lease：`state='claimed' AND lease_until <= now` → `pending`，清空 claim 字段。
2. 选 `to_agent = agent`、`state='pending'`、`next_attempt_at <= now`、`expires_at 为空或 > now`，按 `priority DESC, seq ASC` 取最多 `limit` 条。
3. 逐条 `UPDATE ... SET state='claimed', claimed_by=?, claimed_at=?, lease_until=?, attempts=attempts+1 WHERE seq=? AND state='pending'`；失败则跳过（并发下一条）。
4. 提交后返回消息。

`--lease` 默认 300 秒，最小 10 秒。`--wait` 默认 0；最多等待指定秒数，每 250ms 重试。

### ack

`ack <id> --agent <name>`：仅 `claimed_by = name` 且 `state='claimed'` 可 ack；已 acked 视为幂等成功；不存在/非本人认领报错。`acked_at` 写入，`state='acked'`，保留 claimed 字段供审计。

### send

`send --from <agent> --to <agent> --body <text>`；可选 `--thread`、`--kind`、`--priority`、`--meta`、`--reply-to`、`--json`。

- `body` 必填，长度上限 64 KiB（UTF-8 字节）；`--body-file -` 从 stdin 读（v0 可只支持 `--body`）。
- `kind` 默认 `message`；允许 `[a-z0-9_-]{1,32}`。
- `meta` 必须是 JSON object，长度上限 8 KiB。
- `thread_id` 为空时存 NULL；`reply` 会自动填。
- 生成 ULID 作为 `id`。

### reply

`reply <id> --from <agent> --body <text>`：查原消息，`to = 原 from_agent`，`thread_id = 原 thread_id 或 原 id`，`reply_to = 原 id`，`kind='reply'`。原消息不存在报错。

### 过期与清理

`gc --older-than-days N`：删除 `state='acked'` 且 `acked_at < now-N days` 的消息；默认 30 天。`pending`/`claimed` 不删。

## 5. CLI 表面

全局：`--db <path>`、`--json`、`--version`。

```bash
bus init [--json]
bus send --from <agent> --to <agent> --body <text>
         [--thread <id>] [--kind <kind>] [--priority <i64>]
         [--meta <json>] [--reply-to <id>] [--json]
bus inbox --agent <agent> [--limit 1] [--wait 0] [--lease 300]
          [--peek] [--json]
bus ack <id> --agent <agent> [--json]
bus reply <id> --from <agent> --body <text> [--json]
bus status [--json]
bus log [--thread <id>] [--agent <agent>] [--limit 20] [--json]
bus gc [--older-than-days 30] [--json]
bus doctor [--json]
```

身份：`--from` / `--agent` 必填；若缺失读 `BUS_AGENT`。不做身份认证，本地信任；`from` 仅作审计字段。

退出码：

- `0` 成功（包括 inbox 空结果、ack 已 ack 的幂等成功）
- `1` 运行时错误（DB、未找到、非本人认领）
- `2` 用法错误（clap）

`--json` 输出稳定结构；错误也输出 `{"ok":false,"error":{"code":"...","message":"..."}}` 到 stdout，退出非零。人类模式错误写 stderr。

### JSON 形状

```json
// send / reply
{"ok":true,"id":"01J...","seq":12,"thread_id":"01J..."}
// inbox
{"ok":true,"messages":[{"id":"01J...","seq":12,"from_agent":"codex","to_agent":"omp",
  "thread_id":null,"reply_to":null,"kind":"task","priority":0,"body":"...",
  "meta":null,"state":"claimed","claimed_by":"omp","created_at":"...",
  "claimed_at":"...","lease_until":"...","attempts":1}]}
// ack
{"ok":true,"id":"01J...","state":"acked"}
// status
{"ok":true,"db":"/path/bus.db","schema_version":1,"counts":{"pending":3,"claimed":1,"acked":9,"dead":0},
 "pending_by_agent":{"omp":2,"codex":1},"oldest_pending_at":"..."}
// doctor
{"tool":"bus","ok":true,"version":"0.1.0","checks":[
  {"name":"db","ok":true,"status":"ok","detail":"/path/bus.db"},
  {"name":"schema","ok":true,"status":"ok","detail":"1"},
  {"name":"journal_mode","ok":true,"status":"ok","detail":"wal"},
  {"name":"integrity","ok":true,"status":"ok","detail":"ok"}]}
```

## 6. 安全与隐私

- 本地单用户；DB 目录 `0700`、文件 `0600`；不监听端口。
- 不做认证/签名；`from` 可伪造，v0 接受，文档写明。
- `body`/`meta` 长度上限；不执行消息内容；不解析 shell。
- 日志与错误不回显 `meta` 中的疑似密钥；README 提示不要把密钥写进消息。
- 消息内容视为不可信数据；消费方不得把 body 当指令执行（文档提示）。

## 7. 实现

- Rust 2024，单二进制，依赖：`clap`（derive）、`rusqlite`（bundled）、`serde`/`serde_json`、`chrono`、`ulid`、`anyhow`。
- `src/lib.rs` 暴露 `Bus`/`Store` API：`open`、`send`、`claim`、`ack`、`reply`、`status`、`log`、`gc`、`doctor`。
- 每条命令独立 `Connection`；claim 用 `TransactionBehavior::Immediate`；`busy_timeout` 处理并发。
- 时间统一 UTC RFC3339 毫秒；比较用字符串（RFC3339 同格式可比较）或解析为 `DateTime<Utc>` 后再写；不要混用本地时区。
- `doctor` 自动初始化 schema（首次运行可用）；`quick_check` + `journal_mode`。
- README 写清安装、各 CLI 的调用约定、at-least-once 语义、去重建议。

## 8. 测试

- 单元：schema 初始化、send/reply/thread、ack 幂等、非法 kind/meta/body 上限、status/log 过滤。
- 并发：8 个线程/连接各 claim 20 条，断言每条只被一个 consumer 拿到，总消费数正确。
- lease：`--lease 10` 不够快，测试用内部 API 把 lease 设为 1 秒或注入时间；过期后重新 claim。
- 集成：临时目录 + `assert_cmd` 调二进制，验证 JSON 形状与退出码。
- `doctor` 输出符合 self-check 契约。

## 9. 待评审问题

1. claim 事务在 WAL + 多进程下是否足够？是否需要 `UPDATE ... WHERE seq=? AND state='pending'` 的冲突重试？
2. `ack` 是否必须绑定 `claimed_by`？幂等 ack 是否应允许无 `--agent`？
3. `inbox --wait` 250ms 轮询是否可接受？是否应使用 `PRAGMA data_version` 降低开销？
4. `reply` 的 `thread_id` 默认规则（原 thread 或原 id）是否会造成线程爆炸？
5. v0 是否缺关键命令（`nack`、`watch`、`request`）？是否应砍掉 `gc` 保持最小？
6. `--json` 错误输出到 stdout 是否合适？退出码是否够区分“空 inbox”和“错误”？
7. 安全边界：本地信任/`from` 可伪造是否可接受？body 长度 64 KiB 是否合理？
8. 跨 CLI 集成：agent 只在 turn 边界查 inbox，是否需要在 README 明确“不是实时推送”？
9. 并发测试是否覆盖多进程（不只是多线程）？SQLite 文件锁在同一进程多连接下与多进程行为不同。
10. 是否需要从一开始加 `messages.state='dead'` 与 `attempts` 上限，还是 v0 预留即可？
