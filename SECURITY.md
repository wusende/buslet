# Security policy

buslet is a **local, single-user** message bus. It is deliberately not a
security boundary:

- `--agent` / `from` is a routing hint, not authentication. Any process running
  as the same user can send as any agent.
- The SQLite database is readable and writable by every process running as the
  same user. File modes (`0700` directory, `0600` file) only keep other local
  users out.
- Message bodies and task specs are untrusted data. Do not execute them as
  instructions, and do not put secrets in them.

Reports that are in scope include: a message/task escaping its ownership and
lease rules across processes, the DB or runner logs being created with looser
permissions than documented, a runner process being spawned or killed in a way
that crosses the documented DB/process boundary, and terminal escape sequences
from stored message bodies reaching the human output unescaped.

Out of scope by design: same-uid data access, spoofed `--agent`, secrets placed
in message bodies, and data recovery from SQLite freelists after `bus gc`.

Please open a private report at
https://github.com/wusende/buslet/security/advisories/new rather than a
public issue. Include the version, OS, exact commands and observed output.

## Known limitations

- Claims are fenced by agent name, not by process instance. If two consumers
  use the same `--agent` and one lets its lease expire, the stale process can
  still `ack` or `release` the newer claim. Use one consumer per agent name and
  make processing idempotent by message ID.
- `task create` sends the title/spec to the runner as a prompt; `opencode` runs
  with `--auto`. Treat task content as trusted input, or use `--no-run` and a
  sandboxed `--cwd`.
- Process-group cleanup is best effort. The bus persists the runner PID/PGID
  so cancel, hard timeout and lease reaping can stop an abandoned runner. If
  that PID was recycled by an unrelated process running as the same user
  before cleanup, the signal can reach the wrong process group. Prefer short
  leases and one database per user on busy hosts.
- `bus import` drops the PIDs of imported live dispatches, but a raw SQLite
  file copied from another machine can still contain stale PIDs. Treat
  `backup` files as host-local, or re-create live tasks after restoring.
