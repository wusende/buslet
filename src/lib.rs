//! buslet v0: a local SQLite message bus for multiple coding-agent CLIs.
//!
//! Usage, behavior and the security model live in `README.md`.

use chrono::{SecondsFormat, TimeZone, Utc};
use rusqlite::{
    Connection, OptionalExtension, Row, TransactionBehavior, params, params_from_iter, types::Value,
};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use ulid::Ulid;

pub const SCHEMA_VERSION: i64 = 8;
pub const MAX_BODY_BYTES: usize = 64 * 1024;
pub const MAX_META_BYTES: usize = 8 * 1024;
pub const MAX_ATTEMPTS: i64 = 5;
pub const DEFAULT_LEASE_SECS: u64 = 1800;
pub const MAX_LEASE_SECS: u64 = 3600;
pub const MAX_LIMIT: u32 = 1000;
pub const MAX_WAIT_SECS: u64 = 60;
pub const MAX_PRIORITY: i64 = 100;

const MSG_COLS: &str = "seq,id,created_at,from_agent,to_agent,thread_id,task_id,reply_to,kind,priority,body,meta,state,claimed_by,claimed_at,lease_until,acked_at,attempts,next_attempt_at,expires_at,dedupe_key,note,execution_id";

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS messages (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  created_at INTEGER NOT NULL,
  from_agent TEXT NOT NULL,
  to_agent TEXT NOT NULL,
  thread_id TEXT,
  task_id TEXT,
  execution_id TEXT,
  reply_to TEXT,
  kind TEXT NOT NULL DEFAULT 'message',
  priority INTEGER NOT NULL DEFAULT 0 CHECK (priority BETWEEN -100 AND 100),
  body TEXT NOT NULL,
  meta TEXT CHECK (meta IS NULL OR json_valid(meta)),
  dedupe_key TEXT,
  note TEXT,
  state TEXT NOT NULL DEFAULT 'pending'
    CHECK (state IN ('pending','claimed','acked','dead')),
  claimed_by TEXT,
  claimed_at INTEGER,
  lease_until INTEGER,
  acked_at INTEGER,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER,
  expires_at INTEGER,
  CHECK (
    (state = 'pending' AND claimed_by IS NULL AND claimed_at IS NULL AND lease_until IS NULL)
    OR (state = 'claimed' AND claimed_by IS NOT NULL AND claimed_at IS NOT NULL AND lease_until IS NOT NULL)
    OR state IN ('acked','dead')
  )
);

CREATE INDEX IF NOT EXISTS idx_messages_inbox
  ON messages(to_agent, state, priority DESC, seq);
CREATE INDEX IF NOT EXISTS idx_messages_lease
  ON messages(to_agent, lease_until) WHERE state = 'claimed';
CREATE INDEX IF NOT EXISTS idx_messages_gc
  ON messages(acked_at) WHERE state = 'acked';
CREATE INDEX IF NOT EXISTS idx_messages_thread
  ON messages(thread_id, seq);
CREATE INDEX IF NOT EXISTS idx_messages_task
  ON messages(task_id, seq);
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_dedupe
  ON messages(from_agent, dedupe_key, to_agent) WHERE dedupe_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_reply_owner
  ON messages(reply_to, from_agent) WHERE reply_to IS NOT NULL;

CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  created_by TEXT NOT NULL,
  owner TEXT,
  title TEXT NOT NULL,
  spec TEXT,
  meta TEXT CHECK (meta IS NULL OR json_valid(meta)),
  state TEXT NOT NULL CHECK (state IN ('ready','dispatched','completed','failed','blocked','canceled')),
  result TEXT,
  thread_id TEXT,
  execution_id TEXT,
  priority INTEGER NOT NULL DEFAULT 0 CHECK (priority BETWEEN -100 AND 100),
  due_at INTEGER,
  dedupe_key TEXT,
  model TEXT,
  runner TEXT,
  cwd TEXT,
  lease_secs INTEGER,
  timeout_secs INTEGER,
  timeout_grace_secs INTEGER,
  hard_timeout_secs INTEGER,
  last_run_reason TEXT,
  last_error TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_queue
  ON tasks(state, owner, priority DESC, due_at, created_at, id);
CREATE INDEX IF NOT EXISTS idx_tasks_thread
  ON tasks(thread_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_dedupe
  ON tasks(created_by, dedupe_key) WHERE dedupe_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS groups (
  name TEXT NOT NULL,
  agent TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (name, agent)
);
CREATE INDEX IF NOT EXISTS idx_groups_agent ON groups(agent);

CREATE TABLE IF NOT EXISTS dispatches (
  id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  agent TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('dispatched','completed','failed','abandoned')),
  created_at INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  finished_at INTEGER,
  result TEXT,
  note TEXT,
  runner TEXT,
  runner_pid INTEGER,
  runner_pgid INTEGER,
  timeout_secs INTEGER,
  timeout_grace_secs INTEGER,
  hard_timeout_secs INTEGER,
  log_path TEXT
);
CREATE INDEX IF NOT EXISTS idx_dispatches_task
  ON dispatches(task_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_dispatches_active
  ON dispatches(task_id) WHERE state='dispatched';

CREATE TABLE IF NOT EXISTS executions (
  id TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  created_by TEXT NOT NULL,
  title TEXT NOT NULL,
  note TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_execution
  ON tasks(execution_id, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_execution
  ON messages(execution_id, seq);
"#;

const MIGRATION_1_2: &str = r#"
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  created_by TEXT NOT NULL,
  owner TEXT,
  title TEXT NOT NULL,
  spec TEXT,
  meta TEXT CHECK (meta IS NULL OR json_valid(meta)),
  state TEXT NOT NULL CHECK (state IN ('ready','dispatched','completed','failed','blocked','canceled')),
  result TEXT,
  thread_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_queue
  ON tasks(state, owner, created_at, id);
CREATE INDEX IF NOT EXISTS idx_tasks_thread
  ON tasks(thread_id);
CREATE TABLE IF NOT EXISTS dispatches (
  id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  agent TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('dispatched','completed','failed','abandoned')),
  created_at INTEGER NOT NULL,
  lease_until INTEGER NOT NULL,
  finished_at INTEGER,
  result TEXT,
  note TEXT
);
CREATE INDEX IF NOT EXISTS idx_dispatches_task
  ON dispatches(task_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_dispatches_active
  ON dispatches(task_id) WHERE state='dispatched';
"#;

const MIGRATION_2_3: &str = r#"
ALTER TABLE messages ADD COLUMN task_id TEXT;
CREATE INDEX IF NOT EXISTS idx_messages_task
  ON messages(task_id, seq);
CREATE INDEX IF NOT EXISTS idx_messages_inbox
  ON messages(to_agent, state, priority DESC, seq);
CREATE INDEX IF NOT EXISTS idx_messages_lease
  ON messages(to_agent, lease_until) WHERE state='claimed';
CREATE INDEX IF NOT EXISTS idx_messages_gc
  ON messages(acked_at) WHERE state='acked';
CREATE INDEX IF NOT EXISTS idx_messages_thread
  ON messages(thread_id, seq);
DROP INDEX IF EXISTS idx_messages_dedupe;
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_dedupe
  ON messages(from_agent, dedupe_key, to_agent) WHERE dedupe_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_reply_owner
  ON messages(reply_to, from_agent) WHERE reply_to IS NOT NULL;

ALTER TABLE tasks ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN due_at INTEGER;
ALTER TABLE tasks ADD COLUMN dedupe_key TEXT;
DROP INDEX IF EXISTS idx_tasks_queue;
CREATE INDEX IF NOT EXISTS idx_tasks_queue
  ON tasks(state, owner, priority DESC, due_at, created_at, id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_dedupe
  ON tasks(created_by, dedupe_key) WHERE dedupe_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS groups (
  name TEXT NOT NULL,
  agent TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (name, agent)
);
CREATE INDEX IF NOT EXISTS idx_groups_agent ON groups(agent);
"#;

const MIGRATION_3_4: &str = r#"
ALTER TABLE tasks ADD COLUMN model TEXT;
"#;

const MIGRATION_4_5: &str = r#"
ALTER TABLE tasks ADD COLUMN runner TEXT;
ALTER TABLE tasks ADD COLUMN cwd TEXT;
ALTER TABLE tasks ADD COLUMN lease_secs INTEGER;
ALTER TABLE tasks ADD COLUMN timeout_secs INTEGER;
ALTER TABLE tasks ADD COLUMN last_run_reason TEXT;
ALTER TABLE tasks ADD COLUMN last_error TEXT;
ALTER TABLE dispatches ADD COLUMN runner TEXT;
ALTER TABLE dispatches ADD COLUMN runner_pid INTEGER;
ALTER TABLE dispatches ADD COLUMN runner_pgid INTEGER;
ALTER TABLE dispatches ADD COLUMN timeout_secs INTEGER;
ALTER TABLE dispatches ADD COLUMN log_path TEXT;
"#;

const MIGRATION_5_6: &str = r#"
ALTER TABLE tasks ADD COLUMN timeout_grace_secs INTEGER;
ALTER TABLE dispatches ADD COLUMN timeout_grace_secs INTEGER;
"#;

const MIGRATION_6_7: &str = r#"
ALTER TABLE tasks ADD COLUMN hard_timeout_secs INTEGER;
ALTER TABLE dispatches ADD COLUMN hard_timeout_secs INTEGER;
"#;

const MIGRATION_7_8: &str = r#"
CREATE TABLE IF NOT EXISTS executions (
  id TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  created_by TEXT NOT NULL,
  title TEXT NOT NULL,
  note TEXT
);
ALTER TABLE tasks ADD COLUMN execution_id TEXT;
ALTER TABLE messages ADD COLUMN execution_id TEXT;
"#;

/// `MIGRATIONS[n]` takes a database from schema version `n + 1` to `n + 2`.
/// The length is tied to `SCHEMA_VERSION`, so a new version cannot be declared
/// without its migration.
const MIGRATIONS: [&str; (SCHEMA_VERSION - 1) as usize] = [
    MIGRATION_1_2,
    MIGRATION_2_3,
    MIGRATION_3_4,
    MIGRATION_4_5,
    MIGRATION_5_6,
    MIGRATION_6_7,
    MIGRATION_7_8,
];

const ENSURE_INDEXES: &str = r#"
CREATE INDEX IF NOT EXISTS idx_messages_inbox
  ON messages(to_agent, state, priority DESC, seq);
CREATE INDEX IF NOT EXISTS idx_messages_lease
  ON messages(to_agent, lease_until) WHERE state='claimed';
CREATE INDEX IF NOT EXISTS idx_messages_gc
  ON messages(acked_at) WHERE state='acked';
CREATE INDEX IF NOT EXISTS idx_messages_thread
  ON messages(thread_id, seq);
CREATE INDEX IF NOT EXISTS idx_messages_task
  ON messages(task_id, seq);
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_dedupe
  ON messages(from_agent, dedupe_key, to_agent) WHERE dedupe_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_reply_owner
  ON messages(reply_to, from_agent) WHERE reply_to IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tasks_queue
  ON tasks(state, owner, priority DESC, due_at, created_at, id);
CREATE INDEX IF NOT EXISTS idx_tasks_thread
  ON tasks(thread_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_dedupe
  ON tasks(created_by, dedupe_key) WHERE dedupe_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_dispatches_task
  ON dispatches(task_id, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_dispatches_active
  ON dispatches(task_id) WHERE state='dispatched';
CREATE INDEX IF NOT EXISTS idx_groups_agent ON groups(agent);
CREATE INDEX IF NOT EXISTS idx_tasks_execution
  ON tasks(execution_id, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_execution
  ON messages(execution_id, seq);
"#;

#[derive(Debug, Error)]
pub enum BusError {
    #[error("usage: {0}")]
    Usage(String),
    #[error("agent is required (use --agent)")]
    AgentRequired,
    #[error("not found: {0}")]
    NotFound(String),
    #[error("not owner: {0}")]
    NotOwner(String),
    #[error("not claimed: {0}")]
    NotClaimed(String),
    #[error("message is already acked: {0}")]
    AlreadyAcked(String),
    #[error("claimed by another agent: {0}")]
    ClaimedByOther(String),
    #[error("lease expired: {0}")]
    LeaseExpired(String),
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("concurrency limit: {0}")]
    ConcurrencyLimit(String),
    #[error("not initialized: run `bus init`")]
    NotInitialized,
    #[error("database is not an buslet database")]
    NotBusDb,
    #[error("schema version {0} is newer than this binary")]
    SchemaTooNew(i64),
    #[error("schema version {0} is older; run `bus init` to migrate")]
    SchemaTooOld(i64),
    #[error("stale dispatch {0}")]
    StaleDispatch(String),
    #[error("task state: {0}")]
    TaskState(String),
    #[error("task has no active dispatch: {0}")]
    NoActiveDispatch(String),
    #[error(
        "task was never started (no dispatch): {0}; start it with `bus task run <id> --trusted`, \
         or omit --require-started to wait for another worker"
    )]
    NotStarted(String),
    #[error("log not found for task: {0}")]
    NoLog(String),
    #[error("timed out waiting for {0}")]
    Timeout(String),
    #[error("database is not empty; use --force to import")]
    NotEmpty,
    #[error("migration failed: {0}")]
    Migration(String),
    #[error("database busy")]
    Busy,
    #[error("database error: {0}")]
    Db(#[source] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl BusError {
    pub fn code(&self) -> &'static str {
        match self {
            BusError::Usage(_) => "USAGE",
            BusError::AgentRequired => "AGENT_REQUIRED",
            BusError::NotFound(_) => "NOT_FOUND",
            BusError::NotOwner(_) => "NOT_OWNER",
            BusError::NotClaimed(_) => "NOT_CLAIMED",
            BusError::AlreadyAcked(_) => "ALREADY_ACKED",
            BusError::ClaimedByOther(_) => "CLAIMED_BY_OTHER",
            BusError::LeaseExpired(_) => "LEASE_EXPIRED",
            BusError::Invalid(_) => "INVALID",
            BusError::ConcurrencyLimit(_) => "CONCURRENCY_LIMIT",
            BusError::NotInitialized => "NOT_INITIALIZED",
            BusError::NotBusDb => "NOT_A_BUS_DB",
            BusError::SchemaTooNew(_) => "SCHEMA_TOO_NEW",
            BusError::SchemaTooOld(_) => "SCHEMA_TOO_OLD",
            BusError::StaleDispatch(_) => "STALE_DISPATCH",
            BusError::TaskState(_) => "TASK_STATE",
            BusError::NoActiveDispatch(_) => "NO_ACTIVE_DISPATCH",
            BusError::NotStarted(_) => "NOT_STARTED",
            BusError::NoLog(_) => "NO_LOG",
            BusError::Timeout(_) => "TIMEOUT",
            BusError::NotEmpty => "NOT_EMPTY",
            BusError::Migration(_) => "MIGRATION",
            BusError::Busy => "BUSY",
            BusError::Db(_) => "DB",
            BusError::Io(_) => "IO",
            BusError::Json(_) => "JSON",
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(self, BusError::Busy | BusError::LeaseExpired(_))
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            BusError::Usage(_) | BusError::AgentRequired => 2,
            BusError::Busy => 3,
            BusError::Timeout(_) => 4,
            _ => 1,
        }
    }
}

impl From<rusqlite::Error> for BusError {
    fn from(e: rusqlite::Error) -> Self {
        map_db_error(e)
    }
}

fn is_busy_err(e: &rusqlite::Error) -> bool {
    match e {
        rusqlite::Error::SqliteFailure(err, _) => matches!(
            err.code,
            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
        ),
        _ => false,
    }
}

fn is_not_db_err(e: &rusqlite::Error) -> bool {
    e.to_string()
        .to_ascii_lowercase()
        .contains("not a database")
}

fn is_constraint_err(e: &rusqlite::Error) -> bool {
    match e {
        rusqlite::Error::SqliteFailure(err, _) => {
            err.code == rusqlite::ErrorCode::ConstraintViolation
        }
        _ => e.to_string().to_ascii_lowercase().contains("constraint"),
    }
}

fn map_db_error(e: rusqlite::Error) -> BusError {
    if is_busy_err(&e) {
        BusError::Busy
    } else if is_not_db_err(&e) {
        BusError::NotBusDb
    } else {
        BusError::Db(e)
    }
}

fn map_migration_error(e: rusqlite::Error, stage: &str) -> BusError {
    if is_constraint_err(&e) {
        BusError::Migration(format!(
            "{stage}: {e}; clean duplicate rows (e.g. same reply_to/from_agent or dedupe key) and retry"
        ))
    } else {
        map_db_error(e)
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Best-effort SIGKILL for a persisted runner process group.
/// Used to fence an expired/canceled dispatch before it can be re-claimed.
///
/// PID 1 is never a runner: `kill(-1, ...)` would signal every process the
/// user can reach, so anything below 2 is rejected here.
pub fn terminate_process_group(pgid: i64) -> bool {
    #[cfg(unix)]
    {
        let Ok(pgid) = i32::try_from(pgid) else {
            return true; // nothing valid to kill; safe to reclaim
        };
        if pgid <= 1 {
            return true;
        }
        // Never kill the process group we are running in (a worker may
        // release/cancel its own dispatch). The caller must not reclaim
        // the dispatch in that case.
        if unsafe { libc::getpgrp() } == pgid {
            return false;
        }
        let rc = unsafe { libc::kill(-pgid, libc::SIGKILL) };
        if rc == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    {
        let _ = pgid;
        true
    }
}

pub fn format_time(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .unwrap_or_else(|| Utc.timestamp_opt(0, 0).unwrap())
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub fn format_opt_time(ms: Option<i64>) -> Option<String> {
    ms.map(format_time)
}

pub fn default_db_path() -> Result<PathBuf, BusError> {
    let home =
        std::env::var_os("HOME").ok_or_else(|| BusError::Invalid("HOME is not set".into()))?;
    Ok(PathBuf::from(home).join(".agents/bus/bus.db"))
}

pub fn resolve_db_path(explicit: Option<&Path>) -> Result<PathBuf, BusError> {
    match explicit {
        Some(p) => Ok(p.to_path_buf()),
        None => default_db_path(),
    }
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) -> Result<(), BusError> {
    use std::os::unix::fs::PermissionsExt;
    if path.exists() {
        let mut perms = fs::metadata(path)?.permissions();
        perms.set_mode(mode);
        fs::set_permissions(path, perms)?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: u32) -> Result<(), BusError> {
    Ok(())
}

fn check_not_symlink(path: &Path) -> Result<(), BusError> {
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.file_type().is_symlink()
    {
        return Err(BusError::Invalid(format!(
            "refusing symlink database path: {}",
            path.display()
        )));
    }
    Ok(())
}

fn ensure_parent(path: &Path) -> Result<(), BusError> {
    let parent = path
        .parent()
        .ok_or_else(|| BusError::Invalid("database path has no parent".into()))?;
    if parent.exists() {
        if !parent.is_dir() {
            return Err(BusError::Invalid(format!(
                "database parent is not a directory: {}",
                parent.display()
            )));
        }
        // Do not chmod a directory we did not create: `--db ./bus.db` would
        // otherwise turn the user's current project directory into 0700.
    } else {
        fs::create_dir_all(parent)?;
        set_mode(parent, 0o700)?;
    }
    Ok(())
}

fn set_db_perms(path: &Path) -> Result<(), BusError> {
    set_mode(path, 0o600)?;
    for suffix in ["-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        if p.exists() {
            set_mode(&p, 0o600)?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct Message {
    pub seq: i64,
    pub id: String,
    pub created_at: i64,
    pub from_agent: String,
    pub to_agent: String,
    pub thread_id: Option<String>,
    pub task_id: Option<String>,
    pub reply_to: Option<String>,
    pub kind: String,
    pub priority: i64,
    pub body: String,
    pub meta: Option<String>,
    pub state: String,
    pub claimed_by: Option<String>,
    pub claimed_at: Option<i64>,
    pub lease_until: Option<i64>,
    pub acked_at: Option<i64>,
    pub attempts: i64,
    pub next_attempt_at: Option<i64>,
    pub expires_at: Option<i64>,
    pub dedupe_key: Option<String>,
    pub note: Option<String>,
    #[serde(default)]
    pub execution_id: Option<String>,
}

impl Message {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Message {
            seq: row.get(0)?,
            id: row.get(1)?,
            created_at: row.get(2)?,
            from_agent: row.get(3)?,
            to_agent: row.get(4)?,
            thread_id: row.get(5)?,
            task_id: row.get(6)?,
            reply_to: row.get(7)?,
            kind: row.get(8)?,
            priority: row.get(9)?,
            body: row.get(10)?,
            meta: row.get(11)?,
            state: row.get(12)?,
            claimed_by: row.get(13)?,
            claimed_at: row.get(14)?,
            lease_until: row.get(15)?,
            acked_at: row.get(16)?,
            attempts: row.get(17)?,
            next_attempt_at: row.get(18)?,
            expires_at: row.get(19)?,
            dedupe_key: row.get(20)?,
            note: row.get(21)?,
            execution_id: row.get(22)?,
        })
    }
}

const TASK_COLS: &str = "id,created_at,updated_at,created_by,owner,title,spec,meta,state,result,thread_id,priority,due_at,dedupe_key,model,runner,cwd,lease_secs,timeout_secs,timeout_grace_secs,hard_timeout_secs,last_run_reason,last_error,execution_id";
const TASK_COL_COUNT: usize = 24;
const DISPATCH_COLS: &str = "id,task_id,agent,state,created_at,lease_until,finished_at,result,note,runner,runner_pid,runner_pgid,timeout_secs,timeout_grace_secs,hard_timeout_secs,log_path";

impl Task {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Task {
            id: row.get(0)?,
            created_at: row.get(1)?,
            updated_at: row.get(2)?,
            created_by: row.get(3)?,
            owner: row.get(4)?,
            title: row.get(5)?,
            spec: row.get(6)?,
            meta: row.get(7)?,
            state: row.get(8)?,
            result: row.get(9)?,
            thread_id: row.get(10)?,
            priority: row.get(11)?,
            due_at: row.get(12)?,
            dedupe_key: row.get(13)?,
            model: row.get(14)?,
            runner: row.get(15)?,
            cwd: row.get(16)?,
            lease_secs: row.get(17)?,
            timeout_secs: row.get(18)?,
            timeout_grace_secs: row.get(19)?,
            hard_timeout_secs: row.get(20)?,
            last_run_reason: row.get(21)?,
            last_error: row.get(22)?,
            execution_id: row.get(23)?,
        })
    }
}

impl Dispatch {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Dispatch {
            id: row.get(0)?,
            task_id: row.get(1)?,
            agent: row.get(2)?,
            state: row.get(3)?,
            created_at: row.get(4)?,
            lease_until: row.get(5)?,
            finished_at: row.get(6)?,
            result: row.get(7)?,
            note: row.get(8)?,
            runner: row.get(9)?,
            runner_pid: row.get(10)?,
            runner_pgid: row.get(11)?,
            timeout_secs: row.get(12)?,
            timeout_grace_secs: row.get(13)?,
            hard_timeout_secs: row.get(14)?,
            log_path: row.get(15)?,
        })
    }
}

#[derive(Debug, Serialize)]
pub struct MessageView {
    pub seq: i64,
    pub id: String,
    pub created_at: String,
    pub from_agent: String,
    pub to_agent: String,
    pub thread_id: Option<String>,
    pub task_id: Option<String>,
    pub reply_to: Option<String>,
    pub kind: String,
    pub priority: i64,
    pub body: String,
    pub meta: Option<serde_json::Value>,
    pub state: String,
    pub claimed_by: Option<String>,
    pub claimed_at: Option<String>,
    pub lease_until: Option<String>,
    pub acked_at: Option<String>,
    pub attempts: i64,
    pub next_attempt_at: Option<String>,
    pub expires_at: Option<String>,
    pub dedupe_key: Option<String>,
    pub note: Option<String>,
    pub execution_id: Option<String>,
    pub trust: &'static str,
}

impl From<&Message> for MessageView {
    fn from(m: &Message) -> Self {
        MessageView {
            seq: m.seq,
            id: m.id.clone(),
            created_at: format_time(m.created_at),
            from_agent: m.from_agent.clone(),
            to_agent: m.to_agent.clone(),
            thread_id: m.thread_id.clone(),
            task_id: m.task_id.clone(),
            reply_to: m.reply_to.clone(),
            kind: m.kind.clone(),
            priority: m.priority,
            body: m.body.clone(),
            meta: m.meta.as_deref().and_then(|s| serde_json::from_str(s).ok()),
            state: m.state.clone(),
            claimed_by: m.claimed_by.clone(),
            claimed_at: format_opt_time(m.claimed_at),
            lease_until: format_opt_time(m.lease_until),
            acked_at: format_opt_time(m.acked_at),
            attempts: m.attempts,
            next_attempt_at: format_opt_time(m.next_attempt_at),
            expires_at: format_opt_time(m.expires_at),
            dedupe_key: m.dedupe_key.clone(),
            note: m.note.clone(),
            execution_id: m.execution_id.clone(),
            trust: "untrusted",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Sent {
    pub id: String,
    pub seq: i64,
    pub to_agent: String,
    pub thread_id: Option<String>,
    pub already: bool,
}

#[derive(Debug, Serialize)]
pub struct AckOutcome {
    pub id: String,
    pub state: String,
    pub already: bool,
}

#[derive(Debug, Serialize)]
pub struct ReleaseOutcome {
    pub id: String,
    pub state: String,
    pub attempts: i64,
    pub already: bool,
}

#[derive(Debug, Serialize)]
pub struct InitOutcome {
    pub created: bool,
    pub migrated: bool,
    pub schema_version: i64,
}

#[derive(Debug, Serialize)]
pub struct Status {
    pub db: String,
    pub schema_version: i64,
    pub counts: BTreeMap<String, i64>,
    pub pending_by_agent: BTreeMap<String, i64>,
    pub oldest_pending_at: Option<i64>,
    pub task_counts: BTreeMap<String, i64>,
    pub claimed_by_agent: BTreeMap<String, ClaimedInfo>,
}

#[derive(Debug, Serialize)]
pub struct ClaimedInfo {
    pub count: i64,
    pub oldest_lease_until: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct GcResult {
    pub acked_deleted: u64,
    pub dead_deleted: u64,
    pub pending_deleted: u64,
    pub tasks_deleted: u64,
    pub logs_deleted: u64,
    pub dry_run: bool,
    pub vacuumed: bool,
}

/// What `gc` may delete. A day value of 0 leaves that kind of data alone.
#[derive(Debug, Clone, Default)]
pub struct GcOptions {
    pub older_than_days: u64,
    pub pending_older_than_days: u64,
    /// Finished tasks (with their dispatches) whose last update is older than
    /// this. Deleting a task frees its `--dedupe-key` for reuse.
    pub tasks_older_than_days: u64,
    /// Runner logs of finished or deleted tasks, by file modification time.
    pub logs_older_than_days: u64,
    pub dry_run: bool,
    pub vacuum: bool,
}

#[derive(Debug, Serialize)]
pub struct WhoRow {
    pub agent: String,
    pub sent: i64,
    pub received: i64,
    pub pending: i64,
    pub claimed: i64,
    pub last_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct Task {
    pub id: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub created_by: String,
    pub owner: Option<String>,
    pub title: String,
    pub spec: Option<String>,
    pub meta: Option<String>,
    pub state: String,
    pub result: Option<String>,
    pub thread_id: Option<String>,
    pub priority: i64,
    pub due_at: Option<i64>,
    pub dedupe_key: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub runner: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub lease_secs: Option<i64>,
    #[serde(default)]
    pub timeout_secs: Option<i64>,
    #[serde(default)]
    pub timeout_grace_secs: Option<i64>,
    #[serde(default)]
    pub hard_timeout_secs: Option<i64>,
    #[serde(default)]
    pub last_run_reason: Option<String>,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub execution_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct Dispatch {
    pub id: String,
    pub task_id: String,
    pub agent: String,
    pub state: String,
    pub created_at: i64,
    pub lease_until: i64,
    pub finished_at: Option<i64>,
    pub result: Option<String>,
    pub note: Option<String>,
    #[serde(default)]
    pub runner: Option<String>,
    #[serde(default)]
    pub runner_pid: Option<i64>,
    #[serde(default)]
    pub runner_pgid: Option<i64>,
    #[serde(default)]
    pub timeout_secs: Option<i64>,
    #[serde(default)]
    pub timeout_grace_secs: Option<i64>,
    #[serde(default)]
    pub hard_timeout_secs: Option<i64>,
    #[serde(default)]
    pub log_path: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
pub struct DispatchView {
    pub id: String,
    pub task_id: String,
    pub agent: String,
    pub state: String,
    pub created_at: String,
    pub lease_until: String,
    pub finished_at: Option<String>,
    pub result: Option<String>,
    pub note: Option<String>,
    pub runner: Option<String>,
    pub runner_pid: Option<i64>,
    pub runner_pgid: Option<i64>,
    pub timeout_secs: Option<i64>,
    pub timeout_grace_secs: Option<i64>,
    pub hard_timeout_secs: Option<i64>,
    pub log_path: Option<String>,
}

impl From<&Dispatch> for DispatchView {
    fn from(d: &Dispatch) -> Self {
        DispatchView {
            id: d.id.clone(),
            task_id: d.task_id.clone(),
            agent: d.agent.clone(),
            state: d.state.clone(),
            created_at: format_time(d.created_at),
            lease_until: format_time(d.lease_until),
            finished_at: format_opt_time(d.finished_at),
            result: d.result.clone(),
            note: d.note.clone(),
            runner: d.runner.clone(),
            runner_pid: d.runner_pid,
            runner_pgid: d.runner_pgid,
            timeout_secs: d.timeout_secs,
            timeout_grace_secs: d.timeout_grace_secs,
            hard_timeout_secs: d.hard_timeout_secs,
            log_path: d.log_path.clone(),
        }
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct TaskView {
    pub id: String,
    pub created_at: String,
    pub updated_at: String,
    pub created_by: String,
    pub owner: Option<String>,
    pub title: String,
    pub spec: Option<String>,
    pub trust: &'static str,
    pub meta: Option<serde_json::Value>,
    pub state: String,
    pub result: Option<String>,
    pub thread_id: Option<String>,
    pub priority: i64,
    pub due_at: Option<String>,
    pub dedupe_key: Option<String>,
    pub model: Option<String>,
    pub runner: Option<String>,
    pub cwd: Option<String>,
    pub lease_secs: Option<i64>,
    pub timeout_secs: Option<i64>,
    pub timeout_grace_secs: Option<i64>,
    pub hard_timeout_secs: Option<i64>,
    pub last_run_reason: Option<String>,
    pub last_error: Option<String>,
    pub execution_id: Option<String>,
    pub dispatch: Option<DispatchView>,
}

impl TaskView {
    pub fn from_task(task: &Task, dispatch: Option<&Dispatch>) -> Self {
        TaskView {
            id: task.id.clone(),
            created_at: format_time(task.created_at),
            updated_at: format_time(task.updated_at),
            created_by: task.created_by.clone(),
            owner: task.owner.clone(),
            title: task.title.clone(),
            spec: task.spec.clone(),
            trust: "untrusted",
            meta: task
                .meta
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok()),
            state: task.state.clone(),
            result: task.result.clone(),
            thread_id: task.thread_id.clone(),
            priority: task.priority,
            due_at: format_opt_time(task.due_at),
            dedupe_key: task.dedupe_key.clone(),
            model: task.model.clone(),
            runner: task.runner.clone(),
            cwd: task.cwd.clone(),
            lease_secs: task.lease_secs,
            timeout_secs: task.timeout_secs,
            timeout_grace_secs: task.timeout_grace_secs,
            hard_timeout_secs: task.hard_timeout_secs,
            last_run_reason: task.last_run_reason.clone(),
            last_error: task.last_error.clone(),
            execution_id: task.execution_id.clone(),
            dispatch: dispatch.map(DispatchView::from),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct TaskClaim {
    pub task: TaskView,
    pub dispatch_id: String,
    pub lease_until: String,
}

#[derive(Debug, Serialize)]
pub struct TaskShow {
    pub task: TaskView,
    pub dispatches: Vec<DispatchView>,
    pub messages: Vec<MessageView>,
}

#[derive(Debug, Serialize)]
pub struct TaskOutcome {
    pub id: String,
    pub state: String,
    pub dispatch_id: Option<String>,
    pub already: bool,
}

#[derive(Debug, Serialize)]
pub struct SendBatch {
    pub messages: Vec<Sent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TaskCreateOutcome {
    pub task: TaskView,
    pub already: bool,
}

impl std::ops::Deref for TaskCreateOutcome {
    type Target = TaskView;

    fn deref(&self) -> &Self::Target {
        &self.task
    }
}

#[derive(Debug, Serialize)]
pub struct TouchOutcome {
    pub id: String,
    pub lease_until: String,
    pub already: bool,
}

#[derive(Debug, Serialize)]
pub struct HeartbeatOutcome {
    pub task_id: String,
    pub dispatch_id: String,
    pub lease_until: String,
}

#[derive(Debug, Serialize)]
pub struct RequestOutcome {
    pub request: Sent,
    pub reply: Message,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct Group {
    pub name: String,
    pub agent: String,
    pub created_at: i64,
}

/// An execution: one batch of tasks and messages, typically a single fan-out.
#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct Execution {
    pub id: String,
    pub created_at: i64,
    pub created_by: String,
    pub title: String,
    pub note: Option<String>,
}

impl Execution {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Execution {
            id: row.get(0)?,
            created_at: row.get(1)?,
            created_by: row.get(2)?,
            title: row.get(3)?,
            note: row.get(4)?,
        })
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct ExecutionView {
    pub id: String,
    pub created_at: String,
    pub created_by: String,
    pub title: String,
    pub note: Option<String>,
}

impl From<&Execution> for ExecutionView {
    fn from(e: &Execution) -> Self {
        ExecutionView {
            id: e.id.clone(),
            created_at: format_time(e.created_at),
            created_by: e.created_by.clone(),
            title: e.title.clone(),
            note: e.note.clone(),
        }
    }
}

/// Task counts of a batch, by state, with the activity time of the newest of
/// them. `agent_count` counts owners of its tasks and recipients of its
/// messages; an agent that only sent messages is not part of the batch, and
/// neither is the one that opened it unless it has tasks in it.
#[derive(Debug, Serialize)]
pub struct ExecutionRow {
    pub execution: ExecutionView,
    pub tasks: BTreeMap<String, i64>,
    pub message_count: i64,
    pub agent_count: i64,
    /// True once no task is waiting to be claimed or running.
    pub finished: bool,
    pub last_activity_at: Option<String>,
}

/// One agent's share of a batch.
#[derive(Debug, Serialize)]
pub struct ExecutionAgent {
    pub agent: String,
    /// `running` while one of its tasks is dispatched, else `queued`, `failed`
    /// or `done`; `idle` when it only received messages. The CLI turns
    /// `running` into `overdue` or `lost` once it knows whether the runner is
    /// alive and past its soft deadline.
    pub status: String,
    /// Its tasks by state.
    pub tasks: BTreeMap<String, i64>,
    /// The task it is on, or the most recent one.
    pub task: Option<TaskView>,
    /// The latest message to or from it in this batch.
    pub last_message: Option<MessageView>,
    pub last_activity_at: Option<String>,
}

/// A batch and everything needed to tell how far along each of its agents is.
#[derive(Debug, Serialize)]
pub struct ExecutionSummary {
    pub execution: ExecutionView,
    pub tasks: BTreeMap<String, i64>,
    pub message_count: i64,
    pub finished: bool,
    pub last_activity_at: Option<String>,
    pub agents: Vec<ExecutionAgent>,
}

#[derive(Debug, Serialize, serde::Deserialize)]
pub struct ExportData {
    pub schema_version: i64,
    pub messages: Vec<Message>,
    pub tasks: Vec<Task>,
    pub dispatches: Vec<Dispatch>,
    pub groups: Vec<Group>,
    /// Absent from exports made before schema v8.
    #[serde(default)]
    pub executions: Vec<Execution>,
}

#[derive(Debug, Serialize)]
pub struct ImportResult {
    pub messages: usize,
    pub tasks: usize,
    pub dispatches: usize,
    pub groups: usize,
    pub executions: usize,
}

#[derive(Debug, Clone, Default)]
pub struct TaskCreateReq {
    pub created_by: String,
    pub owner: Option<String>,
    pub title: String,
    pub spec: Option<String>,
    pub meta: Option<String>,
    pub thread_id: Option<String>,
    pub priority: i64,
    pub due_in: Option<u64>,
    pub dedupe_key: Option<String>,
    pub model: Option<String>,
    /// Batch this task belongs to; must be an existing execution.
    pub execution_id: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct TaskCreateConfig {
    pub runner: Option<String>,
    pub cwd: Option<String>,
    pub lease_secs: Option<u64>,
    pub timeout_secs: Option<u64>,
    pub timeout_grace_secs: Option<u64>,
    pub hard_timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct TaskListFilter {
    pub agent: Option<String>,
    /// Allowed task states; empty matches any state.
    pub states: Vec<String>,
    /// Only tasks of this execution.
    pub execution_id: Option<String>,
    /// Only tasks created at or after this time (epoch milliseconds).
    pub created_after: Option<i64>,
    pub limit: u32,
    pub offset: u32,
}

#[derive(Debug, Serialize)]
pub struct TaskListPage {
    pub tasks: Vec<TaskView>,
    pub total: i64,
}

#[derive(Debug, Clone)]
pub struct TaskClaimQuery {
    pub agent: String,
    pub limit: u32,
    pub lease_secs: u64,
    pub wait_secs: u64,
}

#[derive(Debug, Clone)]
pub struct TaskDoneReq {
    pub task_id: String,
    pub agent: String,
    pub dispatch_id: String,
    pub result: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TaskReleaseReq {
    pub task_id: String,
    pub agent: String,
    pub dispatch_id: String,
    pub retry: bool,
    pub blocked: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub ok: Option<bool>,
    pub status: String,
    pub detail: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DoctorReport {
    pub tool: &'static str,
    pub ok: Option<bool>,
    pub version: &'static str,
    pub checks: Vec<DoctorCheck>,
}

#[derive(Debug, Clone)]
pub struct SendReq {
    pub agent: String,
    pub to: String,
    pub body: String,
    pub thread_id: Option<String>,
    pub task_id: Option<String>,
    pub kind: String,
    pub priority: i64,
    pub meta: Option<String>,
    pub dedupe_key: Option<String>,
    pub expires_in: Option<u64>,
    /// Batch this message belongs to; must be an existing execution.
    pub execution_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ReplyReq {
    pub parent_id: String,
    pub agent: String,
    pub body: String,
}

#[derive(Debug, Clone)]
pub struct ClaimQuery {
    pub agent: String,
    pub limit: u32,
    pub lease_secs: u64,
    pub wait_secs: u64,
    pub peek: bool,
    pub task_id: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct LogFilter {
    pub agent: Option<String>,
    pub all: bool,
    pub thread: Option<String>,
    pub task_id: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub state: Option<String>,
    /// Only messages of this execution.
    pub execution_id: Option<String>,
    pub limit: u32,
}

pub fn validate_agent(value: &str) -> Result<String, BusError> {
    if value.is_empty() || value.len() > 64 {
        return Err(BusError::Invalid(
            "agent name must be 1..=64 characters".into(),
        ));
    }
    let mut chars = value.chars();
    let first = chars.next().unwrap();
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(BusError::Invalid(
            "agent name must start with a lowercase letter or digit".into(),
        ));
    }
    if !value
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-' | '.' | ':'))
    {
        return Err(BusError::Invalid(
            "agent name may contain lowercase letters, digits, _, -, ., :".into(),
        ));
    }
    Ok(value.to_string())
}

pub fn validate_group_name(value: &str) -> Result<String, BusError> {
    if value.is_empty() || value.len() > 32 {
        return Err(BusError::Invalid(
            "group name must be 1..=32 characters".into(),
        ));
    }
    let mut chars = value.chars();
    let first = chars.next().unwrap();
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(BusError::Invalid(
            "group name must start with a lowercase letter or digit".into(),
        ));
    }
    if !value
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-'))
    {
        return Err(BusError::Invalid(
            "group name may contain lowercase letters, digits, _, -".into(),
        ));
    }
    Ok(value.to_string())
}

pub fn validate_kind(value: &str) -> Result<String, BusError> {
    if value.is_empty() || value.len() > 32 {
        return Err(BusError::Invalid("kind must be 1..=32 characters".into()));
    }
    let mut chars = value.chars();
    let first = chars.next().unwrap();
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(BusError::Invalid(
            "kind must start with a lowercase letter or digit".into(),
        ));
    }
    if !value
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '-'))
    {
        return Err(BusError::Invalid(
            "kind may contain lowercase letters, digits, _, -".into(),
        ));
    }
    Ok(value.to_string())
}

pub fn validate_ulid(value: &str) -> Result<String, BusError> {
    Ulid::from_string(value)
        .map(|u| u.to_string())
        .map_err(|_| BusError::Invalid(format!("invalid ULID: {value}")))
}

pub fn normalize_ulid(value: Option<&str>) -> Result<Option<String>, BusError> {
    match value {
        None => Ok(None),
        Some("") => Ok(None),
        Some(s) => validate_ulid(s).map(Some),
    }
}

pub fn validate_body(body: &str) -> Result<(), BusError> {
    if body.is_empty() {
        return Err(BusError::Invalid("body must not be empty".into()));
    }
    if body.len() > MAX_BODY_BYTES {
        return Err(BusError::Invalid(format!(
            "body is too large ({} bytes, max {MAX_BODY_BYTES})",
            body.len()
        )));
    }
    Ok(())
}

pub fn validate_title(title: &str) -> Result<String, BusError> {
    if title.is_empty() || title.len() > 200 {
        return Err(BusError::Invalid("title must be 1..=200 characters".into()));
    }
    Ok(title.to_string())
}

fn validate_model(value: Option<&str>) -> Result<Option<String>, BusError> {
    match value {
        None => Ok(None),
        Some(text) if text.is_empty() || text.trim() != text => Err(BusError::Invalid(
            "model must be non-empty without surrounding whitespace".into(),
        )),
        Some(text) if text.len() > 128 => {
            Err(BusError::Invalid("model must be <= 128 bytes".into()))
        }
        Some(text) if text.chars().any(char::is_control) => Err(BusError::Invalid(
            "model must not contain control characters".into(),
        )),
        Some(text) => Ok(Some(text.to_string())),
    }
}

pub fn validate_optional_text(
    value: Option<&str>,
    name: &str,
    max_bytes: usize,
) -> Result<Option<String>, BusError> {
    match value {
        None => Ok(None),
        Some(text) if text.len() > max_bytes => Err(BusError::Invalid(format!(
            "{name} is too large ({} bytes, max {max_bytes})",
            text.len()
        ))),
        Some(text) => Ok(Some(text.to_string())),
    }
}

pub fn validate_meta(meta: Option<&str>) -> Result<Option<String>, BusError> {
    let Some(raw) = meta else { return Ok(None) };
    if raw.len() > MAX_META_BYTES {
        return Err(BusError::Invalid(format!(
            "meta is too large ({} bytes, max {MAX_META_BYTES})",
            raw.len()
        )));
    }
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|_| BusError::Invalid("meta must be valid JSON".into()))?;
    if !value.is_object() {
        return Err(BusError::Invalid("meta must be a JSON object".into()));
    }
    let compact = serde_json::to_string(&value)?;
    if compact.len() > MAX_META_BYTES {
        return Err(BusError::Invalid(
            "meta is too large after compaction".into(),
        ));
    }
    Ok(Some(compact))
}

pub fn validate_priority(priority: i64) -> Result<i64, BusError> {
    if !(-MAX_PRIORITY..=MAX_PRIORITY).contains(&priority) {
        return Err(BusError::Invalid(format!(
            "priority must be in -{MAX_PRIORITY}..={MAX_PRIORITY}"
        )));
    }
    Ok(priority)
}

pub fn validate_state(state: &str) -> Result<String, BusError> {
    match state {
        "pending" | "claimed" | "acked" | "dead" => Ok(state.to_string()),
        _ => Err(BusError::Invalid(
            "state must be pending, claimed, acked, or dead".into(),
        )),
    }
}

fn validate_task_state(state: &str) -> Result<String, BusError> {
    match state {
        "ready" | "dispatched" | "completed" | "failed" | "blocked" | "canceled" => {
            Ok(state.to_string())
        }
        _ => Err(BusError::Invalid(
            "task state must be ready, dispatched, completed, failed, blocked, or canceled".into(),
        )),
    }
}

/// States in which a task is neither queued nor running. Only an explicit
/// `task retry` moves a finished task on again.
pub fn task_is_terminal(state: &str) -> bool {
    matches!(state, "completed" | "failed" | "blocked" | "canceled")
}

fn is_regular_file(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|meta| meta.file_type().is_file())
        .unwrap_or(false)
}

const TASK_STATES: [&str; 6] = [
    "ready",
    "dispatched",
    "completed",
    "failed",
    "blocked",
    "canceled",
];

/// Task counts by state, with every state present.
fn task_state_counts() -> BTreeMap<String, i64> {
    TASK_STATES
        .iter()
        .map(|state| (state.to_string(), 0))
        .collect()
}

fn parse_time_ms(value: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|time| time.timestamp_millis())
}

/// `--execution` must name a batch that exists, so a mistyped id fails here
/// instead of filing the row under a batch nobody can list.
fn require_execution(conn: &Connection, id: &str) -> Result<(), BusError> {
    let exists: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM executions WHERE id=?1",
            params![id],
            |row| row.get(0),
        )
        .map_err(map_db_error)?;
    if exists == 0 {
        return Err(BusError::NotFound(id.to_string()));
    }
    Ok(())
}

/// Aggregate figures of one batch, shared by listing and overview.
#[derive(Debug, Default)]
struct ExecutionStats {
    tasks: BTreeMap<String, i64>,
    message_count: i64,
    agent_count: i64,
    last_activity_at: Option<i64>,
}

impl ExecutionStats {
    /// True once the batch has tasks and none is waiting or running.
    fn is_finished(&self) -> bool {
        let open = self.tasks.get("ready").copied().unwrap_or(0)
            + self.tasks.get("dispatched").copied().unwrap_or(0);
        open == 0 && self.tasks.values().sum::<i64>() > 0
    }
}

/// One word for an agent's tasks. `running` means a dispatch is live as far as
/// the database can tell; the CLI refines it with process liveness.
fn agent_status(tasks: &BTreeMap<String, i64>) -> &'static str {
    let count = |state: &str| tasks.get(state).copied().unwrap_or(0);
    if count("dispatched") > 0 {
        "running"
    } else if count("failed") + count("blocked") + count("canceled") > 0 {
        "failed"
    } else if count("ready") > 0 {
        "queued"
    } else if count("completed") > 0 {
        "done"
    } else {
        "idle"
    }
}

fn bump_activity(activity: &mut BTreeMap<String, i64>, name: &str, at: i64) {
    let slot = activity.entry(name.to_string()).or_insert(at);
    *slot = (*slot).max(at);
}

fn execution_agent<'a>(
    agents: &'a mut BTreeMap<String, ExecutionAgent>,
    name: &str,
) -> &'a mut ExecutionAgent {
    agents
        .entry(name.to_string())
        .or_insert_with(|| ExecutionAgent {
            agent: name.to_string(),
            status: "idle".into(),
            tasks: task_state_counts(),
            task: None,
            last_message: None,
            last_activity_at: None,
        })
}

fn validate_lease(lease: u64) -> Result<u64, BusError> {
    if !(10..=MAX_LEASE_SECS).contains(&lease) {
        return Err(BusError::Invalid(format!(
            "lease must be 10..={MAX_LEASE_SECS} seconds"
        )));
    }
    Ok(lease)
}

fn validate_limit(limit: u32) -> Result<u32, BusError> {
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(BusError::Invalid(format!("limit must be 1..={MAX_LIMIT}")));
    }
    Ok(limit)
}

fn validate_wait(wait: u64) -> Result<u64, BusError> {
    if wait > MAX_WAIT_SECS {
        return Err(BusError::Invalid(format!(
            "wait must be 0..={MAX_WAIT_SECS} seconds"
        )));
    }
    Ok(wait)
}

fn validate_expires(expires_in: Option<u64>) -> Result<Option<i64>, BusError> {
    match expires_in {
        None => Ok(None),
        Some(secs) if (1..=86_400).contains(&secs) => Ok(Some(now_ms() + secs as i64 * 1000)),
        Some(_) => Err(BusError::Invalid(
            "expires-in must be 1..=86400 seconds".into(),
        )),
    }
}

fn validate_dedupe_key(key: Option<&str>) -> Result<Option<String>, BusError> {
    match key {
        None => Ok(None),
        Some("") => Ok(None),
        Some(k) if k.len() <= 128 && !k.contains('\n') && !k.contains('\r') => {
            Ok(Some(k.to_string()))
        }
        Some(_) => Err(BusError::Invalid(
            "dedupe-key must be 1..=128 characters without newlines".into(),
        )),
    }
}

fn validate_reason(reason: Option<&str>) -> Result<Option<String>, BusError> {
    match reason {
        None => Ok(None),
        Some(r) if r.len() <= 2000 => Ok(Some(r.to_string())),
        Some(_) => Err(BusError::Invalid(
            "reason must be at most 2000 characters".into(),
        )),
    }
}

fn table_count(conn: &Connection) -> Result<i64, BusError> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
            [],
            |row| row.get(0),
        )
        .map_err(map_db_error)?;
    Ok(count)
}

fn has_table(conn: &Connection, name: &str) -> Result<bool, BusError> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
            params![name],
            |row| row.get(0),
        )
        .map_err(map_db_error)?;
    Ok(count == 1)
}

fn has_messages_table(conn: &Connection) -> Result<bool, BusError> {
    has_table(conn, "messages")
}

fn has_core_tables(conn: &Connection) -> Result<bool, BusError> {
    Ok(has_table(conn, "messages")?
        && has_table(conn, "tasks")?
        && has_table(conn, "dispatches")?
        && has_table(conn, "groups")?)
}

fn schema_version(conn: &Connection) -> Result<i64, BusError> {
    conn.pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(map_db_error)
}

#[derive(Debug, Clone)]
pub struct Store {
    path: PathBuf,
}

impl Store {
    pub fn new(path: PathBuf) -> Self {
        Store { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Directory of the runner logs: `logs/` next to the database.
    pub fn logs_dir(&self) -> PathBuf {
        let db = fs::canonicalize(&self.path).unwrap_or_else(|_| self.path.clone());
        db.parent().unwrap_or_else(|| Path::new(".")).join("logs")
    }

    fn connect(&self) -> Result<Connection, BusError> {
        let conn = Connection::open(&self.path).map_err(map_db_error)?;
        // busy_timeout must be set before any locking pragma/transaction.
        // BUS_BUSY_TIMEOUT_MS allows tuning lock wait for busy multi-agent DBs.
        let busy_ms = std::env::var("BUS_BUSY_TIMEOUT_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(5_000)
            .min(60_000);
        conn.busy_timeout(Duration::from_millis(busy_ms))
            .map_err(map_db_error)?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(map_db_error)?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(map_db_error)?;
        set_db_perms(&self.path)?;
        Ok(conn)
    }

    fn open_existing(&self) -> Result<Connection, BusError> {
        if !self.path.exists() {
            return Err(BusError::NotInitialized);
        }
        check_not_symlink(&self.path)?;
        let conn = self.connect()?;
        let version = schema_version(&conn)?;
        if version == 0 {
            if table_count(&conn)? > 0 {
                return Err(BusError::NotBusDb);
            }
            return Err(BusError::NotInitialized);
        }
        if version > SCHEMA_VERSION {
            return Err(BusError::SchemaTooNew(version));
        }
        if version < SCHEMA_VERSION {
            return Err(BusError::SchemaTooOld(version));
        }
        if !has_core_tables(&conn)? {
            return Err(BusError::NotBusDb);
        }
        Ok(conn)
    }

    /// Create the database/schema if absent, or migrate it to the current
    /// version. Idempotent.
    pub fn init(&self) -> Result<InitOutcome, BusError> {
        ensure_parent(&self.path)?;
        check_not_symlink(&self.path)?;
        if self.path.exists() && !self.path.is_file() {
            return Err(BusError::Invalid(format!(
                "database path is not a regular file: {}",
                self.path.display()
            )));
        }
        let mut conn = self.connect()?;
        conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))
            .map_err(map_db_error)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(map_db_error)?;
        let set_version = format!("PRAGMA user_version = {SCHEMA_VERSION};");
        let (created, migrated) = if version == 0 {
            let existing_tables: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
                    [],
                    |row| row.get(0),
                )
                .map_err(map_db_error)?;
            if existing_tables > 0 {
                return Err(BusError::NotBusDb);
            }
            tx.execute_batch(SCHEMA)?;
            tx.execute_batch(&set_version)?;
            (true, false)
        } else if version == SCHEMA_VERSION {
            if !has_core_tables(&tx)? {
                return Err(BusError::NotBusDb);
            }
            (false, false)
        } else if version > SCHEMA_VERSION {
            return Err(BusError::SchemaTooNew(version));
        } else {
            // v1 and v2 predate the task tables; from v3 on the core tables exist.
            let bus_db = if version < 3 {
                has_messages_table(&tx)?
            } else {
                has_core_tables(&tx)?
            };
            if !bus_db {
                return Err(BusError::NotBusDb);
            }
            for (index, migration) in MIGRATIONS.iter().enumerate().skip(version as usize - 1) {
                let stage = format!("v{}->v{}", index + 1, index + 2);
                tx.execute_batch(migration)
                    .map_err(|e| map_migration_error(e, &stage))?;
            }
            tx.execute_batch(&set_version)?;
            (false, true)
        };
        // Repair indexes for databases created before a migration fix.
        tx.execute_batch(ENSURE_INDEXES)
            .map_err(|e| map_migration_error(e, "index repair"))?;
        tx.commit()?;
        set_db_perms(&self.path)?;
        Ok(InitOutcome {
            created,
            migrated,
            schema_version: SCHEMA_VERSION,
        })
    }

    fn known_agents(conn: &Connection) -> Result<Vec<String>, BusError> {
        let mut stmt = conn
            .prepare(
                "SELECT agent FROM (
                   SELECT from_agent AS agent FROM messages
                   UNION SELECT to_agent FROM messages
                   UNION SELECT created_by FROM tasks
                   UNION SELECT owner FROM tasks WHERE owner IS NOT NULL
                   UNION SELECT agent FROM dispatches
                   UNION SELECT agent FROM groups
                 ) WHERE agent IS NOT NULL ORDER BY agent",
            )
            .map_err(map_db_error)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    fn group_agents(conn: &Connection, name: &str) -> Result<Vec<String>, BusError> {
        let mut stmt = conn
            .prepare("SELECT agent FROM groups WHERE name=?1 ORDER BY agent")
            .map_err(map_db_error)?;
        let rows = stmt
            .query_map(params![name], |row| row.get::<_, String>(0))
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    fn resolve_recipients(
        conn: &Connection,
        from: &str,
        to: &str,
    ) -> Result<Vec<String>, BusError> {
        let mut recipients = if to == "@all" {
            Self::known_agents(conn)?
        } else if let Some(name) = to.strip_prefix("@group:") {
            validate_group_name(name)?;
            Self::group_agents(conn, name)?
        } else {
            vec![validate_agent(to)?]
        };
        recipients.retain(|agent| agent != from);
        recipients.sort();
        recipients.dedup();
        if recipients.is_empty() {
            return Err(BusError::Usage(format!("no recipients for {to}")));
        }
        Ok(recipients)
    }

    pub fn send(&self, req: &SendReq) -> Result<SendBatch, BusError> {
        let from = validate_agent(&req.agent)?;
        validate_body(&req.body)?;
        let kind = validate_kind(&req.kind)?;
        let priority = validate_priority(req.priority)?;
        let meta = validate_meta(req.meta.as_deref())?;
        let thread_id = normalize_ulid(req.thread_id.as_deref())?;
        let task_id = normalize_ulid(req.task_id.as_deref())?;
        let dedupe_key = validate_dedupe_key(req.dedupe_key.as_deref())?;
        let expires_at = validate_expires(req.expires_in)?;
        let mut execution_id = normalize_ulid(req.execution_id.as_deref())?;

        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let recipients = Self::resolve_recipients(&tx, &from, &req.to)?;
        if let Some(task_id) = &task_id {
            let task: Option<Option<String>> = tx
                .query_row(
                    "SELECT execution_id FROM tasks WHERE id=?1",
                    params![task_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(map_db_error)?;
            // A message about a task belongs to the task's batch.
            execution_id =
                execution_id.or(task.ok_or_else(|| BusError::NotFound(task_id.clone()))?);
        }
        if let Some(id) = &execution_id {
            require_execution(&tx, id)?;
        }
        let warning = if req.to == "@all" {
            Some(
                "recipients for @all are derived from message/task/dispatch/group history; \
                 agents with no history are not included (use `bus group add` or address them directly)"
                    .into(),
            )
        } else if !req.to.starts_with('@') && req.to != from {
            let known = Self::known_agents(&tx)?;
            if known.is_empty() || known.iter().any(|agent| agent == &req.to) {
                // A fresh database has no history to compare against; a first
                // message to a new agent is normal, not a likely typo.
                None
            } else {
                Some(format!(
                    "unknown recipient: {} (message queued; agent has no history yet)",
                    req.to
                ))
            }
        } else {
            None
        };

        let now = now_ms();
        let mut messages = Vec::new();
        for to in recipients {
            let id = Ulid::generate().to_string();
            let result = tx.execute(
                "INSERT INTO messages
                 (id,created_at,from_agent,to_agent,thread_id,task_id,kind,priority,body,meta,dedupe_key,state,attempts,expires_at,execution_id)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'pending',0,?12,?13)",
                params![
                    id,
                    now,
                    from,
                    to,
                    thread_id,
                    task_id,
                    kind,
                    priority,
                    req.body,
                    meta,
                    dedupe_key,
                    expires_at,
                    execution_id
                ],
            );
            match result {
                Ok(_) => messages.push(Sent {
                    id,
                    seq: tx.last_insert_rowid(),
                    to_agent: to,
                    thread_id: thread_id.clone(),
                    already: false,
                }),
                Err(e) if is_constraint_err(&e) => {
                    if let Some(key) = &dedupe_key {
                        let existing: Option<(String, i64, Option<String>)> = tx
                            .query_row(
                                "SELECT id,seq,thread_id FROM messages
                                 WHERE from_agent=?1 AND dedupe_key=?2 AND to_agent=?3",
                                params![from, key, to],
                                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                            )
                            .optional()?;
                        if let Some((id, seq, existing_thread)) = existing {
                            messages.push(Sent {
                                id,
                                seq,
                                to_agent: to,
                                thread_id: existing_thread,
                                already: true,
                            });
                            continue;
                        }
                    }
                    return Err(map_db_error(e));
                }
                Err(e) => return Err(map_db_error(e)),
            }
        }
        tx.commit()?;
        Ok(SendBatch { messages, warning })
    }

    pub fn reply(&self, req: &ReplyReq) -> Result<Sent, BusError> {
        let agent = validate_agent(&req.agent)?;
        validate_body(&req.body)?;
        let parent_id = validate_ulid(&req.parent_id)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let parent: Option<Message> = tx
            .query_row(
                &format!("SELECT {MSG_COLS} FROM messages WHERE id=?1"),
                params![parent_id],
                Message::from_row,
            )
            .optional()?;
        let parent = parent.ok_or_else(|| BusError::NotFound(parent_id.clone()))?;
        if parent.state == "dead" {
            return Err(BusError::Invalid("cannot reply to a dead message".into()));
        }
        if parent.to_agent != agent
            && !(parent.claimed_by.as_deref() == Some(agent.as_str())
                && matches!(parent.state.as_str(), "claimed" | "acked"))
        {
            return Err(BusError::NotOwner(parent.id.clone()));
        }
        let thread_id = parent
            .thread_id
            .clone()
            .unwrap_or_else(|| parent.id.clone());
        let id = Ulid::generate().to_string();
        let now = now_ms();
        let result = tx.execute(
            "INSERT INTO messages
             (id,created_at,from_agent,to_agent,thread_id,task_id,reply_to,kind,priority,body,state,attempts,execution_id)
             VALUES (?1,?2,?3,?4,?5,?6,?7,'reply',0,?8,'pending',0,?9)",
            params![
                id,
                now,
                agent,
                parent.from_agent,
                thread_id,
                parent.task_id,
                parent.id,
                req.body,
                parent.execution_id
            ],
        );
        match result {
            Ok(_) => {
                let seq = tx.last_insert_rowid();
                tx.commit()?;
                Ok(Sent {
                    id,
                    seq,
                    to_agent: parent.from_agent.clone(),
                    thread_id: Some(thread_id),
                    already: false,
                })
            }
            Err(e) if is_constraint_err(&e) => {
                let existing: Option<(String, i64, Option<String>)> = tx
                    .query_row(
                        "SELECT id,seq,thread_id FROM messages WHERE reply_to=?1 AND from_agent=?2",
                        params![parent.id, agent],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?;
                if let Some((id, seq, thread_id)) = existing {
                    tx.commit()?;
                    return Ok(Sent {
                        id,
                        seq,
                        to_agent: parent.from_agent,
                        thread_id,
                        already: true,
                    });
                }
                Err(map_db_error(e))
            }
            Err(e) => Err(map_db_error(e)),
        }
    }

    pub fn claim(&self, query: &ClaimQuery) -> Result<Vec<Message>, BusError> {
        self.claim_for(query, None)
    }

    /// Claim messages addressed to `takeover` as `query.agent`.
    /// Explicit opt-in for taking over a dead agent's inbox in the local
    /// single-user trust model.
    pub fn claim_for(
        &self,
        query: &ClaimQuery,
        takeover: Option<&str>,
    ) -> Result<Vec<Message>, BusError> {
        let agent = validate_agent(&query.agent)?;
        let target = match takeover {
            Some(target) => validate_agent(target)?,
            None => agent.clone(),
        };
        let limit = validate_limit(query.limit)?;
        let lease = validate_lease(query.lease_secs)?;
        let wait = validate_wait(query.wait_secs)?;
        let task_id = normalize_ulid(query.task_id.as_deref())?;
        if query.peek {
            if wait != 0 {
                return Err(BusError::Usage(
                    "--peek cannot be combined with --wait".into(),
                ));
            }
            return self.peek(&target, limit, task_id.as_deref());
        }

        let deadline = Instant::now() + Duration::from_secs(wait);
        loop {
            let claimable = match self.has_claimable(&target, task_id.as_deref()) {
                Ok(value) => value,
                Err(BusError::Busy) if wait > 0 && Instant::now() < deadline => {
                    sleep_jitter();
                    continue;
                }
                Err(e) => return Err(e),
            };
            if !claimable {
                if wait == 0 || Instant::now() >= deadline {
                    return Ok(Vec::new());
                }
                sleep_jitter();
                continue;
            }
            match self.try_claim(&agent, &target, limit, lease, task_id.as_deref()) {
                Ok(rows) if !rows.is_empty() => return Ok(rows),
                Ok(_) => {
                    if wait == 0 || Instant::now() >= deadline {
                        return Ok(Vec::new());
                    }
                    sleep_jitter();
                }
                Err(BusError::Busy) => {
                    if wait == 0 || Instant::now() >= deadline {
                        return Err(BusError::Busy);
                    }
                    sleep_jitter();
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn has_claimable(&self, agent: &str, task_id: Option<&str>) -> Result<bool, BusError> {
        let conn = self.open_existing()?;
        let now = now_ms();
        let exists: i64 = conn
            .query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM messages
                   WHERE to_agent=?1 AND (?4 IS NULL OR task_id=?4) AND (
                     (state='pending'
                       AND (next_attempt_at IS NULL OR next_attempt_at <= ?2)
                       AND (expires_at IS NULL OR expires_at > ?2)
                       AND attempts < ?3)
                     OR
                     (state='claimed' AND lease_until IS NOT NULL AND lease_until <= ?2)
                     OR
                     (state IN ('pending','claimed') AND expires_at IS NOT NULL AND expires_at <= ?2)
                     OR
                     (state='pending' AND attempts >= ?3)
                   )
                 )",
                params![agent, now, MAX_ATTEMPTS, task_id],
                |row| row.get(0),
            )
            .map_err(map_db_error)?;
        Ok(exists != 0)
    }

    fn peek(
        &self,
        agent: &str,
        limit: u32,
        task_id: Option<&str>,
    ) -> Result<Vec<Message>, BusError> {
        let conn = self.open_existing()?;
        let now = now_ms();
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {MSG_COLS} FROM messages
                 WHERE to_agent=?1 AND state='pending'
                   AND (next_attempt_at IS NULL OR next_attempt_at <= ?2)
                   AND (expires_at IS NULL OR expires_at > ?2)
                   AND attempts < ?3
                   AND (?4 IS NULL OR task_id=?4)
                 ORDER BY priority DESC, seq ASC LIMIT ?5"
            ))
            .map_err(map_db_error)?;
        let rows = stmt
            .query_map(
                params![agent, now, MAX_ATTEMPTS, task_id, limit],
                Message::from_row,
            )
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    fn try_claim(
        &self,
        agent: &str,
        target: &str,
        limit: u32,
        lease_secs: u64,
        task_id: Option<&str>,
    ) -> Result<Vec<Message>, BusError> {
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = now_ms();
        let lease_until = now + lease_secs as i64 * 1000;

        tx.execute(
            "UPDATE messages SET state='dead'
             WHERE to_agent=?1 AND state IN ('pending','claimed')
               AND expires_at IS NOT NULL AND expires_at <= ?2",
            params![target, now],
        )?;
        tx.execute(
            "UPDATE messages SET state='pending', claimed_by=NULL, claimed_at=NULL, lease_until=NULL
             WHERE to_agent=?1 AND state='claimed'
               AND lease_until IS NOT NULL AND lease_until <= ?2",
            params![target, now],
        )?;
        tx.execute(
            "UPDATE messages SET state='dead'
             WHERE to_agent=?1 AND state='pending' AND attempts >= ?2",
            params![target, MAX_ATTEMPTS],
        )?;

        let selected: Vec<Message> = {
            let mut stmt = tx.prepare(&format!(
                "SELECT {MSG_COLS} FROM messages
                 WHERE to_agent=?1 AND state='pending'
                   AND (next_attempt_at IS NULL OR next_attempt_at <= ?2)
                   AND (expires_at IS NULL OR expires_at > ?2)
                   AND attempts < ?3
                   AND (?4 IS NULL OR task_id=?4)
                 ORDER BY priority DESC, seq ASC LIMIT ?5"
            ))?;
            let rows = stmt.query_map(
                params![target, now, MAX_ATTEMPTS, task_id, limit],
                Message::from_row,
            )?;
            let mut v = Vec::new();
            for row in rows {
                v.push(row?);
            }
            v
        };

        let mut out = Vec::new();
        for mut msg in selected {
            let changed = tx.execute(
                "UPDATE messages
                 SET state='claimed', claimed_by=?1, claimed_at=?2, lease_until=?3, attempts=attempts+1
                 WHERE seq=?4 AND state='pending'",
                params![agent, now, lease_until, msg.seq],
            )?;
            if changed == 1 {
                msg.state = "claimed".into();
                msg.claimed_by = Some(agent.to_string());
                msg.claimed_at = Some(now);
                msg.lease_until = Some(lease_until);
                msg.attempts += 1;
                out.push(msg);
            }
        }
        tx.commit()?;
        Ok(out)
    }

    pub fn ack(&self, id: &str, agent: &str) -> Result<AckOutcome, BusError> {
        let id = validate_ulid(id)?;
        let agent = validate_agent(agent)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let msg: Option<Message> = tx
            .query_row(
                &format!("SELECT {MSG_COLS} FROM messages WHERE id=?1"),
                params![id],
                Message::from_row,
            )
            .optional()?;
        let msg = msg.ok_or_else(|| BusError::NotFound(id.clone()))?;
        match msg.state.as_str() {
            "acked" => {
                if msg.claimed_by.as_deref() == Some(agent.as_str()) {
                    tx.commit()?;
                    Ok(AckOutcome {
                        id,
                        state: "acked".into(),
                        already: true,
                    })
                } else {
                    Err(BusError::ClaimedByOther(id))
                }
            }
            "claimed" => {
                if msg.claimed_by.as_deref() != Some(agent.as_str()) {
                    return Err(BusError::ClaimedByOther(id));
                }
                if msg.lease_until.unwrap_or(0) < now_ms() {
                    return Err(BusError::LeaseExpired(id));
                }
                tx.execute(
                    "UPDATE messages SET state='acked', acked_at=?1
                     WHERE id=?2 AND state='claimed' AND claimed_by=?3",
                    params![now_ms(), id, agent],
                )?;
                tx.commit()?;
                Ok(AckOutcome {
                    id,
                    state: "acked".into(),
                    already: false,
                })
            }
            "pending" => Err(BusError::NotClaimed(id)),
            "dead" => Err(BusError::Invalid("message is dead".into())),
            _ => Err(BusError::Invalid("unknown message state".into())),
        }
    }

    pub fn release(
        &self,
        id: &str,
        agent: &str,
        retry_in: u64,
        dead: bool,
        reason: Option<&str>,
    ) -> Result<ReleaseOutcome, BusError> {
        let id = validate_ulid(id)?;
        let agent = validate_agent(agent)?;
        if retry_in > 86_400 {
            return Err(BusError::Invalid("retry-in must be 0..=86400".into()));
        }
        let reason = validate_reason(reason)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let msg: Option<Message> = tx
            .query_row(
                &format!("SELECT {MSG_COLS} FROM messages WHERE id=?1"),
                params![id],
                Message::from_row,
            )
            .optional()?;
        let msg = msg.ok_or_else(|| BusError::NotFound(id.clone()))?;
        match msg.state.as_str() {
            "pending" => {
                tx.commit()?;
                Ok(ReleaseOutcome {
                    id,
                    state: "pending".into(),
                    attempts: msg.attempts,
                    already: true,
                })
            }
            "acked" => {
                if msg.claimed_by.as_deref() == Some(agent.as_str()) {
                    Err(BusError::AlreadyAcked(id))
                } else {
                    Err(BusError::NotOwner(id))
                }
            }
            "dead" => {
                tx.commit()?;
                Ok(ReleaseOutcome {
                    id,
                    state: "dead".into(),
                    attempts: msg.attempts,
                    already: true,
                })
            }
            "claimed" => {
                if msg.claimed_by.as_deref() != Some(agent.as_str()) {
                    return Err(BusError::NotOwner(id));
                }
                if dead {
                    tx.execute(
                        "UPDATE messages SET state='dead', claimed_by=NULL, claimed_at=NULL,
                         lease_until=NULL, next_attempt_at=NULL, note=?1 WHERE id=?2",
                        params![reason, id],
                    )?;
                    tx.commit()?;
                    Ok(ReleaseOutcome {
                        id,
                        state: "dead".into(),
                        attempts: msg.attempts,
                        already: false,
                    })
                } else {
                    let next = now_ms() + retry_in as i64 * 1000;
                    tx.execute(
                        "UPDATE messages SET state='pending', claimed_by=NULL, claimed_at=NULL,
                         lease_until=NULL, next_attempt_at=?1, note=?2 WHERE id=?3",
                        params![next, reason, id],
                    )?;
                    tx.commit()?;
                    Ok(ReleaseOutcome {
                        id,
                        state: "pending".into(),
                        attempts: msg.attempts,
                        already: false,
                    })
                }
            }
            _ => Err(BusError::Invalid("unknown message state".into())),
        }
    }

    pub fn status(&self) -> Result<Status, BusError> {
        self.status_for_agent(None)
    }

    pub fn status_for_agent(&self, agent: Option<&str>) -> Result<Status, BusError> {
        let agent = match agent {
            Some(agent) => Some(validate_agent(agent)?),
            None => None,
        };
        let conn = self.open_existing()?;
        let mut counts = BTreeMap::new();
        for state in ["pending", "claimed", "acked", "dead"] {
            counts.insert(state.to_string(), 0);
        }
        {
            let mut stmt = conn
                .prepare("SELECT state, COUNT(*) FROM messages GROUP BY state")
                .map_err(map_db_error)?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (state, count) = row?;
                counts.insert(state, count);
            }
        }
        let mut pending_by_agent = BTreeMap::new();
        {
            let mut stmt = if agent.is_some() {
                conn.prepare(
                    "SELECT to_agent, COUNT(*) FROM messages
                     WHERE state='pending' AND to_agent=?1 GROUP BY to_agent",
                )
                .map_err(map_db_error)?
            } else {
                conn.prepare(
                    "SELECT to_agent, COUNT(*) FROM messages WHERE state='pending' GROUP BY to_agent",
                )
                .map_err(map_db_error)?
            };
            let rows: Vec<(String, i64)> = if let Some(agent) = &agent {
                stmt.query_map(params![agent], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .map_err(map_db_error)?
                .collect::<Result<_, _>>()
                .map_err(map_db_error)?
            } else {
                stmt.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .map_err(map_db_error)?
                .collect::<Result<_, _>>()
                .map_err(map_db_error)?
            };
            for (agent, count) in rows {
                pending_by_agent.insert(agent, count);
            }
        }
        let oldest_pending_at: Option<i64> = if let Some(agent) = &agent {
            conn.query_row(
                "SELECT MIN(created_at) FROM messages WHERE state='pending' AND to_agent=?1",
                params![agent],
                |row| row.get(0),
            )
            .optional()?
            .flatten()
        } else {
            conn.query_row(
                "SELECT MIN(created_at) FROM messages WHERE state='pending'",
                [],
                |row| row.get(0),
            )
            .optional()?
            .flatten()
        };
        let mut task_counts = BTreeMap::new();
        for state in [
            "ready",
            "dispatched",
            "completed",
            "failed",
            "blocked",
            "canceled",
        ] {
            task_counts.insert(state.to_string(), 0);
        }
        {
            let mut stmt = conn
                .prepare("SELECT state, COUNT(*) FROM tasks GROUP BY state")
                .map_err(map_db_error)?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (state, count) = row?;
                task_counts.insert(state, count);
            }
        }
        let mut claimed_by_agent = BTreeMap::new();
        {
            let mut stmt = if agent.is_some() {
                conn.prepare(
                    "SELECT claimed_by, COUNT(*), MIN(lease_until)
                     FROM messages
                     WHERE state='claimed' AND claimed_by IS NOT NULL AND claimed_by=?1
                     GROUP BY claimed_by",
                )
                .map_err(map_db_error)?
            } else {
                conn.prepare(
                    "SELECT claimed_by, COUNT(*), MIN(lease_until)
                     FROM messages WHERE state='claimed' AND claimed_by IS NOT NULL
                     GROUP BY claimed_by",
                )
                .map_err(map_db_error)?
            };
            let rows: Vec<(String, ClaimedInfo)> = if let Some(agent) = &agent {
                stmt.query_map(params![agent], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        ClaimedInfo {
                            count: row.get(1)?,
                            oldest_lease_until: row.get(2)?,
                        },
                    ))
                })
                .map_err(map_db_error)?
                .collect::<Result<_, _>>()
                .map_err(map_db_error)?
            } else {
                stmt.query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        ClaimedInfo {
                            count: row.get(1)?,
                            oldest_lease_until: row.get(2)?,
                        },
                    ))
                })
                .map_err(map_db_error)?
                .collect::<Result<_, _>>()
                .map_err(map_db_error)?
            };
            for (agent, info) in rows {
                claimed_by_agent.insert(agent, info);
            }
        }
        Ok(Status {
            db: self.path.display().to_string(),
            schema_version: schema_version(&conn)?,
            counts,
            pending_by_agent,
            oldest_pending_at,
            task_counts,
            claimed_by_agent,
        })
    }

    pub fn log(&self, filter: &LogFilter) -> Result<Vec<Message>, BusError> {
        let limit = validate_limit(filter.limit)?;
        let mut sql = format!("SELECT {MSG_COLS} FROM messages WHERE 1=1");
        let mut values: Vec<Value> = Vec::new();
        if let Some(agent) = &filter.agent {
            let agent = validate_agent(agent)?;
            sql.push_str(" AND (from_agent=? OR to_agent=?)");
            values.push(Value::Text(agent.clone()));
            values.push(Value::Text(agent));
        }
        if let Some(from) = &filter.from {
            let from = validate_agent(from)?;
            sql.push_str(" AND from_agent=?");
            values.push(Value::Text(from));
        }
        if let Some(to) = &filter.to {
            let to = validate_agent(to)?;
            sql.push_str(" AND to_agent=?");
            values.push(Value::Text(to));
        }
        if let Some(thread) = normalize_ulid(filter.thread.as_deref())? {
            sql.push_str(" AND (thread_id=? OR id=?)");
            values.push(Value::Text(thread.clone()));
            values.push(Value::Text(thread));
        }
        if let Some(task_id) = normalize_ulid(filter.task_id.as_deref())? {
            sql.push_str(" AND task_id=?");
            values.push(Value::Text(task_id));
        }
        if let Some(state) = &filter.state {
            let state = validate_state(state)?;
            sql.push_str(" AND state=?");
            values.push(Value::Text(state));
        }
        if let Some(execution) = normalize_ulid(filter.execution_id.as_deref())? {
            sql.push_str(" AND execution_id=?");
            values.push(Value::Text(execution));
        }
        sql.push_str(" ORDER BY seq DESC LIMIT ?");
        values.push(Value::Integer(limit as i64));

        let conn = self.open_existing()?;
        let mut stmt = conn.prepare(&sql).map_err(map_db_error)?;
        let rows = stmt
            .query_map(params_from_iter(values.iter()), Message::from_row)
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    pub fn who(&self) -> Result<Vec<WhoRow>, BusError> {
        let conn = self.open_existing()?;
        let mut stmt = conn
            .prepare(
                "SELECT agent, SUM(sent), SUM(received), SUM(pending), SUM(claimed), MAX(last_at)
                 FROM (
                   SELECT from_agent AS agent, 1 AS sent, 0 AS received, 0 AS pending,
                          0 AS claimed, created_at AS last_at
                   FROM messages
                   UNION ALL
                   SELECT to_agent AS agent, 0 AS sent, 1 AS received,
                          CASE WHEN state='pending' THEN 1 ELSE 0 END AS pending,
                          CASE WHEN state='claimed' THEN 1 ELSE 0 END AS claimed,
                          created_at AS last_at
                   FROM messages
                   UNION ALL
                   SELECT created_by AS agent, 0, 0, 0, 0, updated_at AS last_at
                   FROM tasks
                   UNION ALL
                   SELECT owner AS agent, 0, 0, 0, 0, updated_at AS last_at
                   FROM tasks WHERE owner IS NOT NULL
                   UNION ALL
                   SELECT agent AS agent, 0, 0, 0, 0,
                          COALESCE(finished_at, created_at) AS last_at
                   FROM dispatches
                 )
                 GROUP BY agent
                 ORDER BY last_at DESC, agent ASC",
            )
            .map_err(map_db_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(WhoRow {
                    agent: row.get(0)?,
                    sent: row.get(1)?,
                    received: row.get(2)?,
                    pending: row.get(3)?,
                    claimed: row.get(4)?,
                    last_at: row.get(5)?,
                })
            })
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    pub fn max_seq(&self) -> Result<i64, BusError> {
        let conn = self.open_existing()?;
        let seq: i64 = conn
            .query_row("SELECT COALESCE(MAX(seq),0) FROM messages", [], |row| {
                row.get(0)
            })
            .map_err(map_db_error)?;
        Ok(seq)
    }

    pub fn messages_since(
        &self,
        agent: Option<&str>,
        thread: Option<&str>,
        task_id: Option<&str>,
        since: i64,
        limit: u32,
    ) -> Result<Vec<Message>, BusError> {
        let limit = validate_limit(limit)?;
        let mut sql = format!("SELECT {MSG_COLS} FROM messages WHERE seq > ?");
        let mut values: Vec<Value> = vec![Value::Integer(since)];
        if let Some(agent) = agent {
            let agent = validate_agent(agent)?;
            sql.push_str(" AND (from_agent=? OR to_agent=?)");
            values.push(Value::Text(agent.clone()));
            values.push(Value::Text(agent));
        }
        if let Some(thread) = normalize_ulid(thread)? {
            sql.push_str(" AND thread_id=?");
            values.push(Value::Text(thread));
        }
        if let Some(task_id) = normalize_ulid(task_id)? {
            sql.push_str(" AND task_id=?");
            values.push(Value::Text(task_id));
        }
        sql.push_str(" ORDER BY seq ASC LIMIT ?");
        values.push(Value::Integer(limit as i64));

        let conn = self.open_existing()?;
        let mut stmt = conn.prepare(&sql).map_err(map_db_error)?;
        let rows = stmt
            .query_map(params_from_iter(values.iter()), Message::from_row)
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    pub fn gc(
        &self,
        older_than_days: u64,
        pending_older_than_days: u64,
        dry_run: bool,
        vacuum: bool,
    ) -> Result<GcResult, BusError> {
        self.gc_with_options(&GcOptions {
            older_than_days,
            pending_older_than_days,
            dry_run,
            vacuum,
            ..Default::default()
        })
    }

    /// Ages out messages always, finished tasks and runner logs only when
    /// `options` asks for it. `dry_run` counts and changes nothing.
    pub fn gc_with_options(&self, options: &GcOptions) -> Result<GcResult, BusError> {
        const DAY_MS: i64 = 86_400_000;
        for (name, days) in [
            ("older-than-days", options.older_than_days),
            ("pending-older-than-days", options.pending_older_than_days),
            ("tasks-older-than-days", options.tasks_older_than_days),
            ("logs-older-than-days", options.logs_older_than_days),
        ] {
            if days > 36_500 {
                return Err(BusError::Invalid(format!("{name} must be <= 36500")));
            }
        }
        let (dry_run, vacuum) = (options.dry_run, options.vacuum);
        let mut conn = self.open_existing()?;
        let now = now_ms();
        let cutoff = now - options.older_than_days as i64 * DAY_MS;
        let pending_cutoff = now - options.pending_older_than_days as i64 * DAY_MS;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let acked: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE state='acked' AND acked_at IS NOT NULL AND acked_at < ?1",
                params![cutoff],
                |row| row.get(0),
            )
            .map_err(map_db_error)?;
        let dead: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE state='dead' AND COALESCE(acked_at, claimed_at, created_at) < ?1",
                params![cutoff],
                |row| row.get(0),
            )
            .map_err(map_db_error)?;
        let pending: i64 = if options.pending_older_than_days == 0 {
            0
        } else {
            tx.query_row(
                "SELECT COUNT(*) FROM messages WHERE state='pending' AND created_at < ?1",
                params![pending_cutoff],
                |row| row.get(0),
            )
            .map_err(map_db_error)?
        };
        if !dry_run {
            tx.execute(
                "DELETE FROM messages WHERE state='acked' AND acked_at IS NOT NULL AND acked_at < ?1",
                params![cutoff],
            )?;
            tx.execute(
                "DELETE FROM messages WHERE state='dead' AND COALESCE(acked_at, claimed_at, created_at) < ?1",
                params![cutoff],
            )?;
            if options.pending_older_than_days > 0 {
                tx.execute(
                    "DELETE FROM messages WHERE state='pending' AND created_at < ?1",
                    params![pending_cutoff],
                )?;
            }
        }

        // Finished tasks go with their dispatches (ON DELETE CASCADE). Messages
        // that point at them keep their task_id and age out on their own.
        let stale_tasks: Vec<String> = if options.tasks_older_than_days == 0 {
            Vec::new()
        } else {
            let task_cutoff = now - options.tasks_older_than_days as i64 * DAY_MS;
            let mut stmt = tx
                .prepare(
                    "SELECT id FROM tasks
                     WHERE state IN ('completed','failed','blocked','canceled')
                       AND updated_at < ?1",
                )
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map(params![task_cutoff], |row| row.get::<_, String>(0))
                .map_err(map_db_error)?;
            let mut ids = Vec::new();
            for row in rows {
                ids.push(row.map_err(map_db_error)?);
            }
            ids
        };
        if !dry_run {
            for id in &stale_tasks {
                tx.execute("DELETE FROM tasks WHERE id=?1", params![id])?;
            }
        }
        tx.commit()?;
        let mut vacuumed = false;
        if vacuum && !dry_run {
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
            conn.execute_batch("VACUUM;")?;
            vacuumed = true;
        }

        // Runner logs: everything of a task that was just deleted, plus old logs
        // whose task is finished or gone. A task that is still queued or running
        // keeps its log, however long the runner has been silent.
        let mut doomed: Vec<PathBuf> = Vec::new();
        if options.tasks_older_than_days > 0 || options.logs_older_than_days > 0 {
            let logs_dir = self.logs_dir();
            for id in &stale_tasks {
                let path = logs_dir.join(format!("{id}.log"));
                if is_regular_file(&path) {
                    doomed.push(path);
                }
            }
            if options.logs_older_than_days > 0 {
                let log_cutoff = now - options.logs_older_than_days as i64 * DAY_MS;
                doomed.extend(self.stale_runner_logs(&conn, &logs_dir, log_cutoff)?);
            }
        }
        let mut logs_deleted = doomed.len() as u64;
        if !dry_run {
            logs_deleted = doomed
                .iter()
                .filter(|path| fs::remove_file(path).is_ok())
                .count() as u64;
        }
        Ok(GcResult {
            acked_deleted: acked as u64,
            dead_deleted: dead as u64,
            pending_deleted: pending as u64,
            tasks_deleted: stale_tasks.len() as u64,
            logs_deleted,
            dry_run,
            vacuumed,
        })
    }

    /// Runner logs older than `cutoff_ms` (epoch milliseconds) whose task is
    /// finished or no longer exists. Only regular files named `<task ULID>.log`
    /// are considered, so nothing else kept in the directory is touched.
    fn stale_runner_logs(
        &self,
        conn: &Connection,
        dir: &Path,
        cutoff_ms: i64,
    ) -> Result<Vec<PathBuf>, BusError> {
        let Ok(entries) = fs::read_dir(dir) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
                continue;
            };
            // `DirEntry::file_type` does not follow symlinks.
            let is_task_log = entry.file_type().is_ok_and(|kind| kind.is_file())
                && path.extension().and_then(|ext| ext.to_str()) == Some("log")
                && validate_ulid(stem).is_ok();
            if !is_task_log {
                continue;
            }
            let Some(modified_ms) = fs::symlink_metadata(&path)
                .ok()
                .and_then(|meta| meta.modified().ok())
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|since| since.as_millis() as i64)
            else {
                continue;
            };
            if modified_ms >= cutoff_ms {
                continue;
            }
            let state: Option<String> = conn
                .query_row(
                    "SELECT state FROM tasks WHERE id=?1",
                    params![stem],
                    |row| row.get(0),
                )
                .optional()
                .map_err(map_db_error)?;
            if state.as_deref().is_none_or(task_is_terminal) {
                out.push(path);
            }
        }
        Ok(out)
    }

    pub fn task_create(&self, req: &TaskCreateReq) -> Result<TaskCreateOutcome, BusError> {
        self.task_create_with_config(req, &TaskCreateConfig::default())
    }

    pub fn task_create_with_config(
        &self,
        req: &TaskCreateReq,
        config: &TaskCreateConfig,
    ) -> Result<TaskCreateOutcome, BusError> {
        let created_by = validate_agent(&req.created_by)?;
        let owner = match &req.owner {
            Some(owner) => Some(validate_agent(owner)?),
            None => None,
        };
        let title = validate_title(&req.title)?;
        let spec = validate_optional_text(req.spec.as_deref(), "spec", MAX_BODY_BYTES)?;
        let meta = validate_meta(req.meta.as_deref())?;
        let thread_id = normalize_ulid(req.thread_id.as_deref())?;
        let priority = validate_priority(req.priority)?;
        if let Some(days) = req.due_in
            && days > 31_536_000
        {
            return Err(BusError::Invalid(
                "due-in must be 0..=31536000 seconds".into(),
            ));
        }
        let due_at = req.due_in.map(|secs| now_ms() + secs as i64 * 1000);
        let dedupe_key = validate_dedupe_key(req.dedupe_key.as_deref())?;
        let model = validate_model(req.model.as_deref())?;
        let execution_id = normalize_ulid(req.execution_id.as_deref())?;
        let runner = config
            .runner
            .as_deref()
            .map(|value| {
                if matches!(value, "opencode" | "claude" | "codex" | "none") {
                    Ok(value.to_string())
                } else {
                    Err(BusError::Invalid(format!(
                        "unknown runner {value}; use opencode|claude|codex|none"
                    )))
                }
            })
            .transpose()?
            .or_else(|| Some("opencode".into()));
        let cwd = validate_optional_text(config.cwd.as_deref(), "cwd", 4096)?;
        let lease_secs = config
            .lease_secs
            .map(|secs| validate_lease(secs).map(|value| value as i64))
            .transpose()?;
        let timeout_secs = config
            .timeout_secs
            .map(|secs| {
                if secs > 86_400 {
                    Err(BusError::Invalid(
                        "timeout must be 0..=86400 seconds".into(),
                    ))
                } else if secs == 0 {
                    Ok(None)
                } else {
                    Ok(Some(secs as i64))
                }
            })
            .transpose()?
            .flatten();
        let timeout_grace_secs = config
            .timeout_grace_secs
            .map(|secs| {
                if secs > 86_400 {
                    Err(BusError::Invalid(
                        "timeout-grace must be 0..=86400 seconds".into(),
                    ))
                } else {
                    Ok(secs as i64)
                }
            })
            .transpose()?;
        let hard_timeout_secs = config
            .hard_timeout_secs
            .map(|secs| {
                if secs == 0 || secs > 86_400 {
                    Err(BusError::Invalid(
                        "hard-timeout must be 1..=86400 seconds".into(),
                    ))
                } else {
                    Ok(secs as i64)
                }
            })
            .transpose()?;
        if let (Some(soft), Some(hard)) = (timeout_secs, hard_timeout_secs)
            && hard < soft
        {
            return Err(BusError::Invalid(
                "hard-timeout must be >= timeout (soft deadline)".into(),
            ));
        }
        if timeout_grace_secs.is_some() && hard_timeout_secs.is_none() {
            return Err(BusError::Usage(
                "timeout-grace requires hard-timeout".into(),
            ));
        }
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(id) = &execution_id {
            require_execution(&tx, id)?;
        }
        let id = Ulid::generate().to_string();
        let now = now_ms();
        let result = tx.execute(
            "INSERT INTO tasks
             (id,created_at,updated_at,created_by,owner,title,spec,meta,state,thread_id,priority,due_at,dedupe_key,model,runner,cwd,lease_secs,timeout_secs,timeout_grace_secs,hard_timeout_secs,execution_id)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'ready',?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)",
            params![
                id,
                now,
                now,
                created_by,
                owner,
                title,
                spec,
                meta,
                thread_id,
                priority,
                due_at,
                dedupe_key,
                model,
                runner,
                cwd,
                lease_secs,
                timeout_secs,
                timeout_grace_secs,
                hard_timeout_secs,
                execution_id
            ],
        );
        match result {
            Ok(_) => {
                let task = Task {
                    id,
                    created_at: now,
                    updated_at: now,
                    created_by,
                    owner,
                    title,
                    spec,
                    meta,
                    state: "ready".into(),
                    result: None,
                    thread_id,
                    priority,
                    due_at,
                    dedupe_key,
                    model,
                    runner,
                    cwd,
                    lease_secs,
                    timeout_secs,
                    timeout_grace_secs,
                    hard_timeout_secs,
                    last_run_reason: None,
                    last_error: None,
                    execution_id,
                };
                tx.commit()?;
                Ok(TaskCreateOutcome {
                    task: TaskView::from_task(&task, None),
                    already: false,
                })
            }
            Err(e) if is_constraint_err(&e) => {
                if let Some(key) = &dedupe_key {
                    let existing: Option<Task> = tx
                        .query_row(
                            &format!(
                                "SELECT {TASK_COLS} FROM tasks WHERE created_by=?1 AND dedupe_key=?2"
                            ),
                            params![created_by, key],
                            Task::from_row,
                        )
                        .optional()?;
                    if let Some(task) = existing {
                        tx.commit()?;
                        return Ok(TaskCreateOutcome {
                            task: TaskView::from_task(&task, None),
                            already: true,
                        });
                    }
                }
                Err(map_db_error(e))
            }
            Err(e) => Err(map_db_error(e)),
        }
    }

    pub fn task_list(&self, filter: &TaskListFilter) -> Result<Vec<TaskView>, BusError> {
        Ok(self.task_list_page(filter)?.tasks)
    }

    pub fn task_list_page(&self, filter: &TaskListFilter) -> Result<TaskListPage, BusError> {
        let limit = validate_limit(filter.limit)?;
        if filter.offset > 1_000_000 {
            return Err(BusError::Invalid("offset must be <= 1000000".into()));
        }
        let mut states: Vec<String> = Vec::new();
        for state in &filter.states {
            let state = validate_task_state(state)?;
            if !states.contains(&state) {
                states.push(state);
            }
        }
        let mut where_sql = String::from(" WHERE 1=1");
        let mut values: Vec<Value> = Vec::new();
        if let Some(agent) = &filter.agent {
            let agent = validate_agent(agent)?;
            where_sql.push_str(
                " AND (t.owner=? OR t.created_by=?
                   OR EXISTS(SELECT 1 FROM dispatches x WHERE x.task_id=t.id AND x.agent=?))",
            );
            values.push(Value::Text(agent.clone()));
            values.push(Value::Text(agent.clone()));
            values.push(Value::Text(agent));
        }
        if !states.is_empty() {
            where_sql.push_str(" AND t.state IN (");
            where_sql.push_str(&vec!["?"; states.len()].join(","));
            where_sql.push(')');
            values.extend(states.into_iter().map(Value::Text));
        }
        if let Some(created_after) = filter.created_after {
            where_sql.push_str(" AND t.created_at>=?");
            values.push(Value::Integer(created_after));
        }
        if let Some(execution) = normalize_ulid(filter.execution_id.as_deref())? {
            where_sql.push_str(" AND t.execution_id=?");
            values.push(Value::Text(execution));
        }

        let conn = self.open_existing()?;
        let total: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM tasks t{where_sql}"),
                params_from_iter(values.iter()),
                |row| row.get(0),
            )
            .map_err(map_db_error)?;

        let sql = format!(
            "SELECT t.{}, d.{}
             FROM tasks t
             LEFT JOIN dispatches d ON d.id=(
               SELECT id FROM dispatches WHERE task_id=t.id
               ORDER BY created_at DESC, id DESC LIMIT 1
             ){}
             ORDER BY t.created_at DESC, t.id DESC LIMIT ? OFFSET ?",
            TASK_COLS.replace(',', ",t."),
            DISPATCH_COLS.replace(',', ",d."),
            where_sql
        );
        let mut stmt = conn.prepare(&sql).map_err(map_db_error)?;
        values.push(Value::Integer(limit as i64));
        values.push(Value::Integer(filter.offset as i64));
        let rows = stmt
            .query_map(params_from_iter(values.iter()), |row| {
                let task = Task::from_row(row)?;
                let dispatch_id: Option<String> = row.get(TASK_COL_COUNT)?;
                let dispatch = match dispatch_id {
                    Some(id) => Some(Dispatch {
                        id,
                        task_id: row.get(TASK_COL_COUNT + 1)?,
                        agent: row.get(TASK_COL_COUNT + 2)?,
                        state: row.get(TASK_COL_COUNT + 3)?,
                        created_at: row.get(TASK_COL_COUNT + 4)?,
                        lease_until: row.get(TASK_COL_COUNT + 5)?,
                        finished_at: row.get(TASK_COL_COUNT + 6)?,
                        result: row.get(TASK_COL_COUNT + 7)?,
                        note: row.get(TASK_COL_COUNT + 8)?,
                        runner: row.get(TASK_COL_COUNT + 9)?,
                        runner_pid: row.get(TASK_COL_COUNT + 10)?,
                        runner_pgid: row.get(TASK_COL_COUNT + 11)?,
                        timeout_secs: row.get(TASK_COL_COUNT + 12)?,
                        timeout_grace_secs: row.get(TASK_COL_COUNT + 13)?,
                        hard_timeout_secs: row.get(TASK_COL_COUNT + 14)?,
                        log_path: row.get(TASK_COL_COUNT + 15)?,
                    }),
                    None => None,
                };
                Ok(TaskView::from_task(&task, dispatch.as_ref()))
            })
            .map_err(map_db_error)?;
        let mut tasks = Vec::new();
        for row in rows {
            tasks.push(row.map_err(map_db_error)?);
        }
        Ok(TaskListPage { tasks, total })
    }

    pub fn task_id_for_dispatch(&self, dispatch_id: &str) -> Result<String, BusError> {
        let dispatch_id = validate_ulid(dispatch_id)?;
        let conn = self.open_existing()?;
        let task_id: Option<String> = conn
            .query_row(
                "SELECT task_id FROM dispatches WHERE id=?1",
                params![dispatch_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_db_error)?;
        task_id.ok_or(BusError::NotFound(dispatch_id))
    }

    pub fn task_and_dispatch(&self, dispatch_id: &str) -> Result<(Task, Dispatch), BusError> {
        let dispatch_id = validate_ulid(dispatch_id)?;
        let conn = self.open_existing()?;
        let dispatch: Option<Dispatch> = conn
            .query_row(
                &format!("SELECT {DISPATCH_COLS} FROM dispatches WHERE id=?1"),
                params![dispatch_id],
                Dispatch::from_row,
            )
            .optional()
            .map_err(map_db_error)?;
        let dispatch = dispatch.ok_or_else(|| BusError::NotFound(dispatch_id.clone()))?;
        let task: Option<Task> = conn
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![&dispatch.task_id],
                Task::from_row,
            )
            .optional()
            .map_err(map_db_error)?;
        let task = task.ok_or_else(|| BusError::NotFound(dispatch.task_id.clone()))?;
        Ok((task, dispatch))
    }

    pub fn task_show(&self, task_id: &str) -> Result<TaskShow, BusError> {
        let task_id = validate_ulid(task_id)?;
        let conn = self.open_existing()?;
        let task: Option<Task> = conn
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {DISPATCH_COLS} FROM dispatches WHERE task_id=?1 ORDER BY created_at ASC"
            ))
            .map_err(map_db_error)?;
        let rows = stmt
            .query_map(params![task_id], Dispatch::from_row)
            .map_err(map_db_error)?;
        let mut dispatches = Vec::new();
        for row in rows {
            dispatches.push(row.map_err(map_db_error)?);
        }
        let latest = dispatches.last();
        let mut msg_stmt = conn
            .prepare(&format!(
                "SELECT {MSG_COLS} FROM messages WHERE task_id=?1 ORDER BY seq ASC LIMIT 1000"
            ))
            .map_err(map_db_error)?;
        let msg_rows = msg_stmt
            .query_map(params![task_id], Message::from_row)
            .map_err(map_db_error)?;
        let mut messages = Vec::new();
        for row in msg_rows {
            messages.push(row.map_err(map_db_error)?);
        }
        Ok(TaskShow {
            task: TaskView::from_task(&task, latest),
            dispatches: dispatches.iter().map(DispatchView::from).collect(),
            messages: messages.iter().map(MessageView::from).collect(),
        })
    }

    pub fn dispatch(&self, dispatch_id: &str) -> Result<Option<Dispatch>, BusError> {
        let dispatch_id = validate_ulid(dispatch_id)?;
        let conn = self.open_existing()?;
        let dispatch: Option<Dispatch> = conn
            .query_row(
                &format!("SELECT {DISPATCH_COLS} FROM dispatches WHERE id=?1"),
                params![dispatch_id],
                Dispatch::from_row,
            )
            .optional()?;
        Ok(dispatch)
    }

    pub fn active_dispatch_for_task(&self, task_id: &str) -> Result<Option<Dispatch>, BusError> {
        let task_id = validate_ulid(task_id)?;
        let conn = self.open_existing()?;
        let dispatch: Option<Dispatch> = conn
            .query_row(
                &format!(
                    "SELECT {DISPATCH_COLS} FROM dispatches
                     WHERE task_id=?1 AND state='dispatched'
                     ORDER BY created_at DESC LIMIT 1"
                ),
                params![task_id],
                Dispatch::from_row,
            )
            .optional()?;
        Ok(dispatch)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn set_dispatch_runner(
        &self,
        dispatch_id: &str,
        runner: &str,
        pid: Option<u32>,
        pgid: Option<u32>,
        timeout_secs: Option<u64>,
        timeout_grace_secs: Option<u64>,
        hard_timeout_secs: Option<u64>,
        log_path: Option<&str>,
    ) -> Result<(), BusError> {
        let dispatch_id = validate_ulid(dispatch_id)?;
        let timeout_secs = timeout_secs.map(|secs| secs as i64);
        let timeout_grace_secs = timeout_grace_secs.map(|secs| secs as i64);
        let hard_timeout_secs = hard_timeout_secs.map(|secs| secs as i64);
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE dispatches
             SET runner=?1, runner_pid=?2, runner_pgid=?3, timeout_secs=?4,
                 timeout_grace_secs=?5, hard_timeout_secs=?6, log_path=?7
             WHERE id=?8",
            params![
                runner,
                pid.map(|value| value as i64),
                pgid.map(|value| value as i64),
                timeout_secs,
                timeout_grace_secs,
                hard_timeout_secs,
                log_path,
                dispatch_id
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Reserve the single runner slot for a dispatch. The `task create`
    /// supervisor is already recorded by pid; a manual `task claim` has none.
    /// The first process wins, so two `task exec` calls cannot spawn two
    /// runners for the same dispatch.
    pub fn claim_runner_slot(&self, dispatch_id: &str, pid: u32) -> Result<bool, BusError> {
        let dispatch_id = validate_ulid(dispatch_id)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE dispatches SET runner_pid=?1
             WHERE id=?2 AND state='dispatched'
               AND (runner_pid IS NULL OR runner_pid=?1)",
            params![pid as i64, dispatch_id],
        )?;
        tx.commit()?;
        Ok(changed == 1)
    }

    pub fn set_task_run_state(
        &self,
        task_id: &str,
        reason: Option<&str>,
        error: Option<&str>,
    ) -> Result<(), BusError> {
        let task_id = validate_ulid(task_id)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE tasks SET last_run_reason=?1, last_error=?2, updated_at=?3 WHERE id=?4",
            params![reason, error, now_ms(), task_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn reap_expired_dispatches(&self) -> Result<usize, BusError> {
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count = Self::reap_expired_in_tx(&tx, now_ms())?;
        tx.commit()?;
        Ok(count)
    }

    fn reap_expired_in_tx(tx: &rusqlite::Transaction<'_>, now: i64) -> Result<usize, BusError> {
        let hard_expired: Vec<(String, String, Option<i64>, i64, i64)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT id,task_id,runner_pgid,hard_timeout_secs,
                            COALESCE(timeout_grace_secs,0)
                     FROM dispatches
                     WHERE state='dispatched' AND hard_timeout_secs IS NOT NULL
                       AND created_at + (hard_timeout_secs
                                         + COALESCE(timeout_grace_secs,0) + 2) * 1000 <= ?1",
                )
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map(params![now], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                })
                .map_err(map_db_error)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_db_error)?);
            }
            out
        };
        for (dispatch_id, task_id, runner_pgid, hard_timeout_secs, grace_secs) in &hard_expired {
            if let Some(pgid) = runner_pgid {
                terminate_process_group(*pgid);
            }
            let reason = format!(
                "runner hard-timeout={hard_timeout_secs}s grace={grace_secs}s exceeded; killed by reaper"
            );
            tx.execute(
                "UPDATE dispatches SET state='abandoned', finished_at=?1, note=?2
                 WHERE id=?3 AND state='dispatched'",
                params![now, reason, dispatch_id],
            )?;
            tx.execute(
                "UPDATE tasks SET state='failed', result=?1, last_run_reason='failed', last_error=?1, updated_at=?2
                 WHERE id=?3 AND state='dispatched'",
                params![reason, now, task_id],
            )?;
        }

        // Soft deadlines are advisory: mark overdue but never kill here.
        tx.execute(
            "UPDATE tasks SET last_run_reason='overdue',
                 last_error='soft deadline exceeded; runner still running',
                 updated_at=?1
             WHERE state='dispatched'
               AND id IN (
                 SELECT task_id FROM dispatches
                 WHERE state='dispatched' AND timeout_secs IS NOT NULL
                   AND created_at + timeout_secs * 1000 <= ?1
               )",
            params![now],
        )?;

        let expired: Vec<(String, String, Option<i64>)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT id,task_id,runner_pgid FROM dispatches
                     WHERE state='dispatched' AND lease_until <= ?1",
                )
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map(params![now], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .map_err(map_db_error)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_db_error)?);
            }
            out
        };
        let mut count = hard_expired.len();
        for (dispatch_id, task_id, runner_pgid) in expired {
            let reaped = match runner_pgid {
                Some(pgid) => terminate_process_group(pgid),
                None => true,
            };
            if !reaped {
                // The caller is inside the runner's own process group (or the
                // kill was denied). Requeueing now would start a second runner
                // while the first one is still alive. Leave it dispatched.
                continue;
            }
            count += 1;
            tx.execute(
                "UPDATE dispatches SET state='abandoned', finished_at=?1, note='lease expired'
                 WHERE id=?2 AND state='dispatched'",
                params![now, dispatch_id],
            )?;
            let attempts: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM dispatches WHERE task_id=?1",
                    params![task_id],
                    |row| row.get(0),
                )
                .map_err(map_db_error)?;
            if attempts >= MAX_ATTEMPTS {
                tx.execute(
                    "UPDATE tasks SET state='failed', result='max attempts', last_run_reason='failed', last_error='max attempts', updated_at=?1
                     WHERE id=?2 AND state='dispatched'",
                    params![now, task_id],
                )?;
            } else {
                tx.execute(
                    "UPDATE tasks SET state='ready', last_run_reason='lease_expired', last_error='dispatch lease expired; task requeued', updated_at=?1
                     WHERE id=?2 AND state='dispatched'",
                    params![now, task_id],
                )?;
            }
        }
        Ok(count)
    }

    pub fn task_claim(&self, query: &TaskClaimQuery) -> Result<Vec<TaskClaim>, BusError> {
        let agent = validate_agent(&query.agent)?;
        let limit = validate_limit(query.limit)?;
        let lease = validate_lease(query.lease_secs)?;
        let wait = validate_wait(query.wait_secs)?;
        let deadline = Instant::now() + Duration::from_secs(wait);
        loop {
            match self.try_task_claim(&agent, limit, lease, None, None) {
                Ok(claims) if !claims.is_empty() => return Ok(claims),
                Ok(_) => {
                    if wait == 0 || Instant::now() >= deadline {
                        return Ok(Vec::new());
                    }
                    sleep_jitter();
                }
                Err(BusError::Busy) => {
                    if wait == 0 || Instant::now() >= deadline {
                        return Err(BusError::Busy);
                    }
                    sleep_jitter();
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub fn task_claim_one(
        &self,
        task_id: &str,
        agent: &str,
        lease_secs: u64,
    ) -> Result<TaskClaim, BusError> {
        let task_id = validate_ulid(task_id)?;
        let agent = validate_agent(agent)?;
        let lease = validate_lease(lease_secs)?;
        let claims = self.try_task_claim(&agent, 1, lease, Some(&task_id), None)?;
        claims
            .into_iter()
            .next()
            .ok_or_else(|| BusError::Invalid(format!("task is not claimable: {task_id}")))
    }

    pub fn task_claim_one_limited(
        &self,
        task_id: &str,
        agent: &str,
        lease_secs: u64,
        max_agent: u32,
        max_total: u32,
    ) -> Result<TaskClaim, BusError> {
        let task_id = validate_ulid(task_id)?;
        let agent = validate_agent(agent)?;
        let lease = validate_lease(lease_secs)?;
        let claims = self.try_task_claim(
            &agent,
            1,
            lease,
            Some(&task_id),
            Some((max_agent, max_total)),
        )?;
        claims
            .into_iter()
            .next()
            .ok_or_else(|| BusError::Invalid(format!("task is not claimable: {task_id}")))
    }

    fn try_task_claim(
        &self,
        agent: &str,
        limit: u32,
        lease: u64,
        only_task: Option<&str>,
        limits: Option<(u32, u32)>,
    ) -> Result<Vec<TaskClaim>, BusError> {
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = now_ms();
        let lease_until = now + lease as i64 * 1000;
        Self::reap_expired_in_tx(&tx, now)?;

        if let Some((max_agent, max_total)) = limits {
            let active_agent: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM dispatches WHERE state='dispatched' AND agent=?1",
                    params![agent],
                    |row| row.get(0),
                )
                .map_err(map_db_error)?;
            if max_agent > 0 && active_agent >= max_agent as i64 {
                return Err(BusError::ConcurrencyLimit(format!(
                    "agent {agent} has {active_agent} active runners (max {max_agent})"
                )));
            }
            let active_total: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM dispatches WHERE state='dispatched'",
                    [],
                    |row| row.get(0),
                )
                .map_err(map_db_error)?;
            if max_total > 0 && active_total >= max_total as i64 {
                return Err(BusError::ConcurrencyLimit(format!(
                    "database has {active_total} active runners (max {max_total})"
                )));
            }
        }

        let selected: Vec<Task> = {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT {TASK_COLS} FROM tasks t
                     WHERE t.state='ready'
                       AND (t.owner IS NULL OR t.owner=?1)
                       AND (?3 IS NULL OR t.id=?3)
                       AND NOT EXISTS(
                         SELECT 1 FROM dispatches d WHERE d.task_id=t.id AND d.state='dispatched'
                       )
                     ORDER BY t.priority DESC,
                       CASE WHEN t.due_at IS NULL THEN 1 ELSE 0 END,
                       t.due_at ASC,
                       t.created_at ASC, t.id ASC LIMIT ?2"
                ))
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map(params![agent, limit, only_task], Task::from_row)
                .map_err(map_db_error)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_db_error)?);
            }
            out
        };

        let mut claims = Vec::new();
        for mut task in selected {
            let dispatch_id = Ulid::generate().to_string();
            tx.execute(
                "INSERT INTO dispatches
                 (id,task_id,agent,state,created_at,lease_until,timeout_secs,timeout_grace_secs,hard_timeout_secs)
                 VALUES (?1,?2,?3,'dispatched',?4,?5,?6,?7,?8)",
                params![
                    dispatch_id,
                    task.id,
                    agent,
                    now,
                    lease_until,
                    task.timeout_secs,
                    task.timeout_grace_secs,
                    task.hard_timeout_secs
                ],
            )?;
            tx.execute(
                "UPDATE tasks SET state='dispatched', last_run_reason='dispatched', last_error=NULL, updated_at=?1 WHERE id=?2",
                params![now, task.id],
            )?;
            task.state = "dispatched".into();
            task.updated_at = now;
            let dispatch = Dispatch {
                id: dispatch_id.clone(),
                task_id: task.id.clone(),
                agent: agent.to_string(),
                state: "dispatched".into(),
                created_at: now,
                lease_until,
                finished_at: None,
                result: None,
                note: None,
                runner: task.runner.clone(),
                runner_pid: None,
                runner_pgid: None,
                timeout_secs: task.timeout_secs,
                timeout_grace_secs: task.timeout_grace_secs,
                hard_timeout_secs: task.hard_timeout_secs,
                log_path: None,
            };
            claims.push(TaskClaim {
                task: TaskView::from_task(&task, Some(&dispatch)),
                dispatch_id,
                lease_until: format_time(lease_until),
            });
        }
        tx.commit()?;
        Ok(claims)
    }

    pub fn touch(&self, id: &str, agent: &str, lease_secs: u64) -> Result<TouchOutcome, BusError> {
        let id = validate_ulid(id)?;
        let agent = validate_agent(agent)?;
        let lease = validate_lease(lease_secs)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let msg: Option<Message> = tx
            .query_row(
                &format!("SELECT {MSG_COLS} FROM messages WHERE id=?1"),
                params![id],
                Message::from_row,
            )
            .optional()?;
        let msg = msg.ok_or_else(|| BusError::NotFound(id.clone()))?;
        match msg.state.as_str() {
            "acked" if msg.claimed_by.as_deref() == Some(agent.as_str()) => {
                let lease_until = msg.lease_until.unwrap_or_else(now_ms);
                tx.commit()?;
                Ok(TouchOutcome {
                    id,
                    lease_until: format_time(lease_until),
                    already: true,
                })
            }
            "acked" => Err(BusError::ClaimedByOther(id)),
            "claimed" => {
                if msg.claimed_by.as_deref() != Some(agent.as_str()) {
                    return Err(BusError::ClaimedByOther(id));
                }
                if msg.lease_until.unwrap_or(0) < now_ms() {
                    return Err(BusError::LeaseExpired(id));
                }
                let lease_until = now_ms() + lease as i64 * 1000;
                tx.execute(
                    "UPDATE messages SET lease_until=?1 WHERE id=?2 AND state='claimed' AND claimed_by=?3",
                    params![lease_until, id, agent],
                )?;
                tx.commit()?;
                Ok(TouchOutcome {
                    id,
                    lease_until: format_time(lease_until),
                    already: false,
                })
            }
            "pending" => Err(BusError::NotClaimed(id)),
            _ => Err(BusError::Invalid(format!("message state: {}", msg.state))),
        }
    }

    pub fn task_heartbeat(
        &self,
        task_id: &str,
        agent: &str,
        dispatch_id: &str,
        lease_secs: u64,
    ) -> Result<HeartbeatOutcome, BusError> {
        let task_id = validate_ulid(task_id)?;
        let dispatch_id = validate_ulid(dispatch_id)?;
        let agent = validate_agent(agent)?;
        let lease = validate_lease(lease_secs)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        if task.state != "dispatched" {
            return Err(BusError::TaskState(task.state));
        }
        let dispatch: Option<Dispatch> = tx
            .query_row(
                &format!("SELECT {DISPATCH_COLS} FROM dispatches WHERE id=?1"),
                params![dispatch_id],
                Dispatch::from_row,
            )
            .optional()?;
        let dispatch = dispatch.ok_or_else(|| BusError::NotFound(dispatch_id.clone()))?;
        if dispatch.task_id != task.id || dispatch.state != "dispatched" {
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if dispatch.agent != agent {
            return Err(BusError::ClaimedByOther(dispatch_id));
        }
        if dispatch.lease_until < now_ms() {
            return Err(BusError::LeaseExpired(dispatch_id));
        }
        let now = now_ms();
        let lease_until = now + lease as i64 * 1000;
        tx.execute(
            "UPDATE dispatches SET lease_until=?1 WHERE id=?2 AND state='dispatched'",
            params![lease_until, dispatch_id],
        )?;
        tx.execute(
            "UPDATE tasks SET updated_at=?1 WHERE id=?2",
            params![now, task_id],
        )?;
        tx.commit()?;
        Ok(HeartbeatOutcome {
            task_id,
            dispatch_id,
            lease_until: format_time(lease_until),
        })
    }

    pub fn task_retry(&self, task_id: &str, agent: &str) -> Result<TaskOutcome, BusError> {
        let task_id = validate_ulid(task_id)?;
        let agent = validate_agent(agent)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        if task.created_by != agent && task.owner.as_deref() != Some(agent.as_str()) {
            return Err(BusError::NotOwner(task_id));
        }
        match task.state.as_str() {
            "ready" => {
                tx.commit()?;
                Ok(TaskOutcome {
                    id: task_id,
                    state: "ready".into(),
                    dispatch_id: None,
                    already: true,
                })
            }
            "blocked" | "failed" => {
                tx.execute(
                    "UPDATE tasks SET state='ready', result=NULL, last_run_reason='ready', last_error=NULL, updated_at=?1 WHERE id=?2",
                    params![now_ms(), task_id],
                )?;
                tx.commit()?;
                Ok(TaskOutcome {
                    id: task_id,
                    state: "ready".into(),
                    dispatch_id: None,
                    already: false,
                })
            }
            _ => Err(BusError::TaskState(task.state)),
        }
    }

    pub fn task_assign(
        &self,
        task_id: &str,
        agent: &str,
        owner: Option<&str>,
        clear: bool,
    ) -> Result<TaskView, BusError> {
        let task_id = validate_ulid(task_id)?;
        let agent = validate_agent(agent)?;
        if owner.is_some() && clear {
            return Err(BusError::Usage(
                "--owner and --clear-owner are mutually exclusive".into(),
            ));
        }
        if owner.is_none() && !clear {
            return Err(BusError::Usage(
                "task assign requires --owner <agent> or --clear-owner".into(),
            ));
        }
        let new_owner = match owner {
            Some(owner) => Some(validate_agent(owner)?),
            None => None,
        };
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let mut task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        if task.created_by != agent && task.owner.as_deref() != Some(agent.as_str()) {
            return Err(BusError::NotOwner(task_id));
        }
        if task.state == "dispatched" {
            return Err(BusError::TaskState(task.state));
        }
        tx.execute(
            "UPDATE tasks SET owner=?1, updated_at=?2 WHERE id=?3",
            params![new_owner, now_ms(), task_id],
        )?;
        task.owner = new_owner;
        task.updated_at = now_ms();
        tx.commit()?;
        Ok(TaskView::from_task(&task, None))
    }

    pub fn task_done(&self, req: &TaskDoneReq) -> Result<TaskOutcome, BusError> {
        let task_id = validate_ulid(&req.task_id)?;
        let dispatch_id = validate_ulid(&req.dispatch_id)?;
        let agent = validate_agent(&req.agent)?;
        let result = validate_optional_text(req.result.as_deref(), "result", MAX_BODY_BYTES)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        let dispatch: Option<Dispatch> = tx
            .query_row(
                &format!("SELECT {DISPATCH_COLS} FROM dispatches WHERE id=?1"),
                params![dispatch_id],
                Dispatch::from_row,
            )
            .optional()?;
        let dispatch = dispatch.ok_or_else(|| BusError::NotFound(dispatch_id.clone()))?;
        if dispatch.task_id != task.id {
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if task.state == "completed" {
            if dispatch.state == "completed" {
                if dispatch.agent != agent {
                    return Err(BusError::ClaimedByOther(dispatch_id));
                }
                tx.commit()?;
                return Ok(TaskOutcome {
                    id: task_id,
                    state: "completed".into(),
                    dispatch_id: Some(dispatch_id),
                    already: true,
                });
            }
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if task.state != "dispatched" {
            return Err(BusError::TaskState(task.state.clone()));
        }
        if dispatch.task_id != task.id || dispatch.state != "dispatched" {
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if dispatch.agent != agent {
            return Err(BusError::ClaimedByOther(dispatch_id));
        }
        if dispatch.lease_until < now_ms() {
            return Err(BusError::LeaseExpired(dispatch_id));
        }
        let now = now_ms();
        tx.execute(
            "UPDATE dispatches SET state='completed', finished_at=?1, result=?2 WHERE id=?3",
            params![now, result, dispatch_id],
        )?;
        tx.execute(
            "UPDATE tasks SET state='completed', result=?1, last_run_reason='completed', last_error=NULL, updated_at=?2 WHERE id=?3",
            params![result, now, task_id],
        )?;
        tx.commit()?;
        Ok(TaskOutcome {
            id: task_id,
            state: "completed".into(),
            dispatch_id: Some(dispatch_id),
            already: false,
        })
    }

    /// Force a dispatched task to failed without lease/agent checks.
    /// Used after a runner process has been killed.
    pub fn task_abort_dispatch(
        &self,
        dispatch_id: &str,
        reason: &str,
    ) -> Result<Option<String>, BusError> {
        let dispatch_id = validate_ulid(dispatch_id)?;
        let reason = validate_optional_text(Some(reason), "reason", 2000)?
            .unwrap_or_else(|| "runner killed".into());
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row: Option<(String, String, String)> = tx
            .query_row(
                "SELECT d.task_id, d.state, t.state
                 FROM dispatches d JOIN tasks t ON t.id=d.task_id
                 WHERE d.id=?1",
                params![dispatch_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((task_id, dispatch_state, task_state)) = row else {
            return Err(BusError::NotFound(dispatch_id));
        };
        if task_state != "dispatched" || dispatch_state != "dispatched" {
            tx.commit()?;
            return Ok(None);
        }
        // An old/abandoned dispatch must not abort a newer attempt. Only the
        // dispatch that is actually active for this task may fail it.
        let active: Option<String> = tx
            .query_row(
                "SELECT id FROM dispatches
                 WHERE task_id=?1 AND state='dispatched'
                 ORDER BY created_at DESC LIMIT 1",
                params![task_id],
                |row| row.get(0),
            )
            .optional()?;
        if active.as_deref() != Some(dispatch_id.as_str()) {
            tx.commit()?;
            return Ok(None);
        }
        let now = now_ms();
        tx.execute(
            "UPDATE dispatches SET state='failed', finished_at=?1, note=?2
             WHERE id=?3 AND state='dispatched'",
            params![now, reason, dispatch_id],
        )?;
        tx.execute(
            "UPDATE tasks SET state='failed', result=?1, last_run_reason='failed', last_error=?1, updated_at=?2
             WHERE id=?3 AND state='dispatched'",
            params![reason, now, task_id],
        )?;
        tx.commit()?;
        Ok(Some(task_id))
    }

    pub fn task_fail(
        &self,
        task_id: &str,
        agent: &str,
        dispatch_id: &str,
        reason: Option<&str>,
    ) -> Result<TaskOutcome, BusError> {
        self.task_fail_inner(task_id, agent, dispatch_id, reason, false)
    }

    /// Fail a dispatch from the CLI; also stops the runner process group when
    /// the caller is an external coordinator (self-kill is skipped).
    pub fn task_fail_with_kill(
        &self,
        task_id: &str,
        agent: &str,
        dispatch_id: &str,
        reason: Option<&str>,
    ) -> Result<TaskOutcome, BusError> {
        self.task_fail_inner(task_id, agent, dispatch_id, reason, true)
    }

    fn task_fail_inner(
        &self,
        task_id: &str,
        agent: &str,
        dispatch_id: &str,
        reason: Option<&str>,
        kill_runner: bool,
    ) -> Result<TaskOutcome, BusError> {
        let task_id = validate_ulid(task_id)?;
        let dispatch_id = validate_ulid(dispatch_id)?;
        let agent = validate_agent(agent)?;
        // Runner failure results include the captured output tail (up to 16 KiB);
        // use the same limit as task results so a long tail cannot prevent the
        // task from transitioning to failed.
        let reason = validate_optional_text(reason, "reason", MAX_BODY_BYTES)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        let dispatch: Option<Dispatch> = tx
            .query_row(
                &format!("SELECT {DISPATCH_COLS} FROM dispatches WHERE id=?1"),
                params![dispatch_id],
                Dispatch::from_row,
            )
            .optional()?;
        let dispatch = dispatch.ok_or_else(|| BusError::NotFound(dispatch_id.clone()))?;
        if dispatch.task_id != task.id {
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if task.state == "failed" && dispatch.state == "failed" {
            if dispatch.agent != agent {
                return Err(BusError::ClaimedByOther(dispatch_id));
            }
            tx.commit()?;
            return Ok(TaskOutcome {
                id: task_id,
                state: "failed".into(),
                dispatch_id: Some(dispatch_id),
                already: true,
            });
        }
        if task.state != "dispatched" {
            return Err(BusError::TaskState(task.state.clone()));
        }
        if dispatch.task_id != task.id || dispatch.state != "dispatched" {
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if dispatch.agent != agent {
            return Err(BusError::ClaimedByOther(dispatch_id));
        }
        if dispatch.lease_until < now_ms() {
            return Err(BusError::LeaseExpired(dispatch_id));
        }
        if kill_runner && let Some(pgid) = dispatch.runner_pgid {
            terminate_process_group(pgid);
        }
        let now = now_ms();
        tx.execute(
            "UPDATE dispatches SET state='failed', finished_at=?1, note=?2 WHERE id=?3",
            params![now, reason, dispatch_id],
        )?;
        tx.execute(
            "UPDATE tasks SET state='failed', result=?1, last_run_reason='failed', last_error=?1, updated_at=?2 WHERE id=?3",
            params![reason, now, task_id],
        )?;
        tx.commit()?;
        Ok(TaskOutcome {
            id: task_id,
            state: "failed".into(),
            dispatch_id: Some(dispatch_id),
            already: false,
        })
    }

    pub fn task_release(&self, req: &TaskReleaseReq) -> Result<TaskOutcome, BusError> {
        let task_id = validate_ulid(&req.task_id)?;
        let dispatch_id = validate_ulid(&req.dispatch_id)?;
        let agent = validate_agent(&req.agent)?;
        if req.retry && req.blocked {
            return Err(BusError::Usage(
                "--retry and --blocked are mutually exclusive".into(),
            ));
        }
        let reason = validate_optional_text(req.reason.as_deref(), "reason", 2000)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        let dispatch: Option<Dispatch> = tx
            .query_row(
                &format!("SELECT {DISPATCH_COLS} FROM dispatches WHERE id=?1"),
                params![dispatch_id],
                Dispatch::from_row,
            )
            .optional()?;
        let dispatch = dispatch.ok_or_else(|| BusError::NotFound(dispatch_id.clone()))?;
        if task.state != "dispatched" {
            return Err(BusError::TaskState(task.state.clone()));
        }
        if dispatch.task_id != task.id || dispatch.state != "dispatched" {
            return Err(BusError::StaleDispatch(dispatch_id));
        }
        if dispatch.agent != agent {
            return Err(BusError::ClaimedByOther(dispatch_id));
        }
        if dispatch.lease_until < now_ms() {
            return Err(BusError::LeaseExpired(dispatch_id));
        }
        if let Some(pgid) = dispatch.runner_pgid {
            terminate_process_group(pgid);
        }
        let now = now_ms();
        tx.execute(
            "UPDATE dispatches SET state='abandoned', finished_at=?1, note=?2 WHERE id=?3",
            params![now, reason, dispatch_id],
        )?;
        let next_state = if req.retry {
            let attempts: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM dispatches WHERE task_id=?1",
                    params![task_id],
                    |row| row.get(0),
                )
                .map_err(map_db_error)?;
            if attempts >= MAX_ATTEMPTS {
                tx.execute(
                    "UPDATE tasks SET state='failed', result='max attempts', last_run_reason='failed', last_error='max attempts', updated_at=?1
                     WHERE id=?2",
                    params![now, task_id],
                )?;
                "failed"
            } else {
                tx.execute(
                    "UPDATE tasks SET state='ready', last_run_reason='ready', last_error=?1, updated_at=?2 WHERE id=?3",
                    params![reason, now, task_id],
                )?;
                "ready"
            }
        } else {
            tx.execute(
                "UPDATE tasks SET state='blocked', result=?1, last_run_reason='blocked', last_error=?1, updated_at=?2 WHERE id=?3",
                params![reason, now, task_id],
            )?;
            "blocked"
        };
        tx.commit()?;
        Ok(TaskOutcome {
            id: task_id,
            state: next_state.into(),
            dispatch_id: Some(dispatch_id),
            already: false,
        })
    }

    pub fn task_cancel(
        &self,
        task_id: &str,
        agent: &str,
        reason: Option<&str>,
    ) -> Result<TaskOutcome, BusError> {
        let task_id = validate_ulid(task_id)?;
        let agent = validate_agent(agent)?;
        let reason = validate_optional_text(reason, "reason", 2000)?;
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let task: Option<Task> = tx
            .query_row(
                &format!("SELECT {TASK_COLS} FROM tasks WHERE id=?1"),
                params![task_id],
                Task::from_row,
            )
            .optional()?;
        let task = task.ok_or_else(|| BusError::NotFound(task_id.clone()))?;
        if task.created_by != agent && task.owner.as_deref() != Some(agent.as_str()) {
            return Err(BusError::NotOwner(task_id));
        }
        if task.state == "canceled" {
            tx.commit()?;
            return Ok(TaskOutcome {
                id: task_id,
                state: "canceled".into(),
                dispatch_id: None,
                already: true,
            });
        }
        if task.state == "completed" || task.state == "failed" {
            return Err(BusError::TaskState(task.state.clone()));
        }
        let active: Option<(String, Option<i64>)> = tx
            .query_row(
                "SELECT id,runner_pgid FROM dispatches WHERE task_id=?1 AND state='dispatched'",
                params![task_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((dispatch_id, runner_pgid)) = &active {
            if let Some(pgid) = runner_pgid {
                terminate_process_group(*pgid);
            }
            tx.execute(
                "UPDATE dispatches SET state='abandoned', finished_at=?1, note=?2 WHERE id=?3",
                params![now_ms(), reason, dispatch_id],
            )?;
        }
        let now = now_ms();
        tx.execute(
            "UPDATE tasks SET state='canceled', result=?1, last_run_reason='canceled', last_error=?1, updated_at=?2 WHERE id=?3",
            params![reason, now, task_id],
        )?;
        tx.commit()?;
        Ok(TaskOutcome {
            id: task_id,
            state: "canceled".into(),
            dispatch_id: active.map(|(dispatch_id, _)| dispatch_id),
            already: false,
        })
    }

    pub fn group_add(&self, name: &str, agents: &[String]) -> Result<usize, BusError> {
        let name = validate_group_name(name)?;
        if agents.is_empty() {
            return Err(BusError::Usage(
                "group add requires at least one agent".into(),
            ));
        }
        let mut agents_valid = Vec::new();
        for agent in agents {
            agents_valid.push(validate_agent(agent)?);
        }
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = now_ms();
        let mut changed = 0usize;
        for agent in agents_valid {
            changed += tx.execute(
                "INSERT OR IGNORE INTO groups (name,agent,created_at) VALUES (?1,?2,?3)",
                params![name, agent, now],
            )?;
        }
        tx.commit()?;
        Ok(changed)
    }

    pub fn group_remove(&self, name: &str, agents: &[String]) -> Result<usize, BusError> {
        let name = validate_group_name(name)?;
        if agents.is_empty() {
            return Err(BusError::Usage(
                "group remove requires at least one agent".into(),
            ));
        }
        let mut agents_valid = Vec::new();
        for agent in agents {
            agents_valid.push(validate_agent(agent)?);
        }
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut changed = 0usize;
        for agent in agents_valid {
            changed += tx.execute(
                "DELETE FROM groups WHERE name=?1 AND agent=?2",
                params![name, agent],
            )?;
        }
        tx.commit()?;
        Ok(changed)
    }

    pub fn group_list(&self) -> Result<Vec<Group>, BusError> {
        let conn = self.open_existing()?;
        let mut stmt = conn
            .prepare("SELECT name,agent,created_at FROM groups ORDER BY name, agent")
            .map_err(map_db_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(Group {
                    name: row.get(0)?,
                    agent: row.get(1)?,
                    created_at: row.get(2)?,
                })
            })
            .map_err(map_db_error)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(map_db_error)?);
        }
        Ok(out)
    }

    pub fn execution_create(
        &self,
        agent: &str,
        title: &str,
        note: Option<&str>,
    ) -> Result<ExecutionView, BusError> {
        let execution = Execution {
            id: Ulid::generate().to_string(),
            created_at: now_ms(),
            created_by: validate_agent(agent)?,
            title: validate_title(title)?,
            note: validate_optional_text(note, "note", MAX_META_BYTES)?,
        };
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO executions (id,created_at,created_by,title,note) VALUES (?1,?2,?3,?4,?5)",
            params![
                execution.id,
                execution.created_at,
                execution.created_by,
                execution.title,
                execution.note
            ],
        )?;
        tx.commit()?;
        Ok(ExecutionView::from(&execution))
    }

    fn execution(conn: &Connection, id: &str) -> Result<Option<Execution>, BusError> {
        Ok(conn
            .query_row(
                "SELECT id,created_at,created_by,title,note FROM executions WHERE id=?1",
                params![id],
                Execution::from_row,
            )
            .optional()?)
    }

    /// The most recently created execution.
    pub fn latest_execution(&self) -> Result<Option<ExecutionView>, BusError> {
        let conn = self.open_existing()?;
        let latest: Option<Execution> = conn
            .query_row(
                "SELECT id,created_at,created_by,title,note FROM executions
                 ORDER BY created_at DESC, id DESC LIMIT 1",
                [],
                Execution::from_row,
            )
            .optional()?;
        Ok(latest.as_ref().map(ExecutionView::from))
    }

    /// Recent executions, newest first.
    pub fn execution_list(&self, limit: u32) -> Result<Vec<ExecutionRow>, BusError> {
        let limit = validate_limit(limit)?;
        let conn = self.open_existing()?;
        let executions: Vec<Execution> = {
            let mut stmt = conn
                .prepare(
                    "SELECT id,created_at,created_by,title,note FROM executions
                     ORDER BY created_at DESC, id DESC LIMIT ?1",
                )
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map(params![limit], Execution::from_row)
                .map_err(map_db_error)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.map_err(map_db_error)?);
            }
            out
        };
        let mut rows = Vec::new();
        for execution in executions {
            let stats = Self::execution_stats(&conn, &execution)?;
            let finished = stats.is_finished();
            rows.push(ExecutionRow {
                execution: ExecutionView::from(&execution),
                tasks: stats.tasks,
                message_count: stats.message_count,
                agent_count: stats.agent_count,
                finished,
                last_activity_at: stats.last_activity_at.map(format_time),
            });
        }
        Ok(rows)
    }

    /// Tasks by state, message and agent counts, and the newest activity, all
    /// from aggregate queries.
    fn execution_stats(
        conn: &Connection,
        execution: &Execution,
    ) -> Result<ExecutionStats, BusError> {
        let id = execution.id.as_str();
        let mut stats = ExecutionStats {
            tasks: task_state_counts(),
            ..Default::default()
        };
        {
            let mut stmt = conn
                .prepare("SELECT state, COUNT(*) FROM tasks WHERE execution_id=?1 GROUP BY state")
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map(params![id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .map_err(map_db_error)?;
            for row in rows {
                let (state, count) = row?;
                *stats.tasks.entry(state).or_insert(0) += count;
            }
        }
        let (message_count, message_at): (i64, Option<i64>) = conn
            .query_row(
                "SELECT COUNT(*), MAX(created_at) FROM messages WHERE execution_id=?1",
                params![id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(map_db_error)?;
        let task_at: Option<i64> = conn
            .query_row(
                "SELECT MAX(updated_at) FROM tasks WHERE execution_id=?1",
                params![id],
                |row| row.get(0),
            )
            .map_err(map_db_error)?;
        // A task belongs to its owner, or to whoever claimed it when unowned;
        // a message adds its recipient. The agent that opened the batch is the
        // one replies come back to, so it only counts through its own tasks.
        stats.agent_count = conn
            .query_row(
                "SELECT COUNT(*) FROM (
                   SELECT t.execution_id AS batch,
                          COALESCE(t.owner, (
                            SELECT d.agent FROM dispatches d
                            WHERE d.task_id=t.id ORDER BY d.created_at DESC, d.id DESC LIMIT 1
                          )) AS agent
                     FROM tasks t WHERE t.execution_id=?1
                   UNION
                   SELECT m.execution_id, m.to_agent
                     FROM messages m JOIN executions e ON e.id=m.execution_id
                    WHERE m.execution_id=?1 AND m.to_agent <> e.created_by
                 ) WHERE agent IS NOT NULL",
                params![id],
                |row| row.get(0),
            )
            .map_err(map_db_error)?;
        stats.message_count = message_count;
        stats.last_activity_at = [Some(execution.created_at), task_at, message_at]
            .into_iter()
            .flatten()
            .max();
        Ok(stats)
    }

    /// A batch with one line per agent: what its tasks are doing, the task it
    /// is on, and the last message that involved it.
    pub fn execution_summary(&self, id: &str) -> Result<ExecutionSummary, BusError> {
        let id = validate_ulid(id)?;
        let conn = self.open_existing()?;
        let execution =
            Self::execution(&conn, &id)?.ok_or_else(|| BusError::NotFound(id.clone()))?;
        let stats = Self::execution_stats(&conn, &execution)?;
        let tasks = self.task_list_page(&TaskListFilter {
            execution_id: Some(id.clone()),
            limit: MAX_LIMIT,
            ..Default::default()
        })?;
        let messages = self.log(&LogFilter {
            all: true,
            execution_id: Some(id),
            limit: MAX_LIMIT,
            ..Default::default()
        })?;

        let mut agents: BTreeMap<String, ExecutionAgent> = BTreeMap::new();
        let mut activity: BTreeMap<String, i64> = BTreeMap::new();
        // A running task outranks a finished one, whatever its age.
        let rank = |task: &TaskView| {
            (
                task.state == "dispatched",
                parse_time_ms(&task.updated_at).unwrap_or(0),
            )
        };
        for task in &tasks.tasks {
            let Some(owner) = task
                .owner
                .clone()
                .or_else(|| task.dispatch.as_ref().map(|d| d.agent.clone()))
            else {
                continue;
            };
            let entry = execution_agent(&mut agents, &owner);
            *entry.tasks.entry(task.state.clone()).or_insert(0) += 1;
            if entry
                .task
                .as_ref()
                .is_none_or(|current| rank(task) > rank(current))
            {
                entry.task = Some(task.clone());
            }
            if let Some(updated) = parse_time_ms(&task.updated_at) {
                bump_activity(&mut activity, &owner, updated);
            }
        }
        // A recipient is part of the batch, unless it is the agent that opened
        // it: that one is where the replies come back to.
        for message in &messages {
            if message.to_agent == execution.created_by {
                continue;
            }
            let entry = execution_agent(&mut agents, &message.to_agent);
            if entry.last_message.is_none() {
                entry.last_message = Some(MessageView::from(message));
            }
            bump_activity(&mut activity, &message.to_agent, message.created_at);
        }
        // A sender only counts when the batch already involves it. Messages
        // come newest first, so compare by time rather than trusting the order.
        for message in &messages {
            let Some(entry) = agents.get_mut(&message.from_agent) else {
                continue;
            };
            let older = entry
                .last_message
                .as_ref()
                .and_then(|last| parse_time_ms(&last.created_at))
                .is_none_or(|at| message.created_at >= at);
            if older {
                entry.last_message = Some(MessageView::from(message));
            }
            bump_activity(&mut activity, &message.from_agent, message.created_at);
        }
        let agents = agents
            .into_iter()
            .map(|(name, mut entry)| {
                entry.status = agent_status(&entry.tasks).to_string();
                entry.last_activity_at = activity.get(&name).copied().map(format_time);
                entry
            })
            .collect();

        let finished = stats.is_finished();
        Ok(ExecutionSummary {
            execution: ExecutionView::from(&execution),
            tasks: stats.tasks,
            message_count: stats.message_count,
            finished,
            last_activity_at: stats.last_activity_at.map(format_time),
            agents,
        })
    }

    fn take_reply(&self, reply_to: &str, agent: &str) -> Result<Option<Message>, BusError> {
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let msg: Option<Message> = tx
            .query_row(
                &format!(
                    "SELECT {MSG_COLS} FROM messages
                     WHERE reply_to=?1 AND to_agent=?2
                       AND (state='pending'
                            OR (state='claimed' AND claimed_by=?2)
                            OR (state='acked' AND claimed_by=?2))
                     ORDER BY seq ASC LIMIT 1"
                ),
                params![reply_to, agent],
                Message::from_row,
            )
            .optional()?;
        if let Some(mut msg) = msg {
            let now = now_ms();
            tx.execute(
                "UPDATE messages SET state='acked', acked_at=?1, claimed_by=?2, claimed_at=?3,
                 lease_until=NULL WHERE id=?4",
                params![now, agent, now, msg.id],
            )?;
            msg.state = "acked".into();
            msg.acked_at = Some(now);
            msg.claimed_by = Some(agent.to_string());
            msg.claimed_at = Some(now);
            msg.lease_until = None;
            tx.commit()?;
            Ok(Some(msg))
        } else {
            tx.commit()?;
            Ok(None)
        }
    }

    pub fn await_reply(
        &self,
        reply_to: &str,
        agent: &str,
        timeout_secs: u64,
    ) -> Result<Message, BusError> {
        let reply_to = validate_ulid(reply_to)?;
        let agent = validate_agent(agent)?;
        if timeout_secs > 600 {
            return Err(BusError::Invalid("timeout must be 0..=600 seconds".into()));
        }
        let deadline = Instant::now() + Duration::from_secs(timeout_secs);
        loop {
            if let Some(reply) = self.take_reply(&reply_to, &agent)? {
                return Ok(reply);
            }
            if timeout_secs == 0 || Instant::now() >= deadline {
                return Err(BusError::Timeout(reply_to));
            }
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    pub fn request(&self, req: &SendReq, timeout_secs: u64) -> Result<RequestOutcome, BusError> {
        if req.to.starts_with('@') {
            return Err(BusError::Usage(
                "request requires a single agent recipient".into(),
            ));
        }
        let batch = self.send(req)?;
        let warning = batch.warning.clone();
        let request = batch
            .messages
            .into_iter()
            .next()
            .ok_or_else(|| BusError::Invalid("request was not sent".into()))?;
        let reply = self.await_reply(&request.id, &req.agent, timeout_secs)?;
        Ok(RequestOutcome {
            request,
            reply,
            warning,
        })
    }

    pub fn export(&self) -> Result<ExportData, BusError> {
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut executions = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT id,created_at,created_by,title,note FROM executions
                     ORDER BY created_at, id",
                )
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map([], Execution::from_row)
                .map_err(map_db_error)?;
            for row in rows {
                executions.push(row.map_err(map_db_error)?);
            }
        }
        let mut messages = Vec::new();
        {
            let mut stmt = tx
                .prepare(&format!("SELECT {MSG_COLS} FROM messages ORDER BY seq"))
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map([], Message::from_row)
                .map_err(map_db_error)?;
            for row in rows {
                messages.push(row.map_err(map_db_error)?);
            }
        }
        let mut tasks = Vec::new();
        {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT {TASK_COLS} FROM tasks ORDER BY created_at, id"
                ))
                .map_err(map_db_error)?;
            let rows = stmt.query_map([], Task::from_row).map_err(map_db_error)?;
            for row in rows {
                tasks.push(row.map_err(map_db_error)?);
            }
        }
        let mut dispatches = Vec::new();
        {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT {DISPATCH_COLS} FROM dispatches ORDER BY created_at, id"
                ))
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map([], Dispatch::from_row)
                .map_err(map_db_error)?;
            for row in rows {
                dispatches.push(row.map_err(map_db_error)?);
            }
        }
        let mut groups = Vec::new();
        {
            let mut stmt = tx
                .prepare("SELECT name,agent,created_at FROM groups ORDER BY name, agent")
                .map_err(map_db_error)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(Group {
                        name: row.get(0)?,
                        agent: row.get(1)?,
                        created_at: row.get(2)?,
                    })
                })
                .map_err(map_db_error)?;
            for row in rows {
                groups.push(row.map_err(map_db_error)?);
            }
        }
        tx.commit()?;
        Ok(ExportData {
            schema_version: SCHEMA_VERSION,
            messages,
            tasks,
            dispatches,
            groups,
            executions,
        })
    }

    pub fn import(&self, data: &ExportData, force: bool) -> Result<ImportResult, BusError> {
        if data.schema_version > SCHEMA_VERSION {
            return Err(BusError::Invalid(format!(
                "export schema {} is newer than binary schema {}",
                data.schema_version, SCHEMA_VERSION
            )));
        }
        let mut conn = self.open_existing()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: i64 = tx
            .query_row(
                "SELECT (SELECT COUNT(*) FROM messages)
                      + (SELECT COUNT(*) FROM tasks)
                      + (SELECT COUNT(*) FROM dispatches)
                      + (SELECT COUNT(*) FROM groups)
                      + (SELECT COUNT(*) FROM executions)",
                [],
                |row| row.get(0),
            )
            .map_err(map_db_error)?;
        if existing > 0 && !force {
            return Err(BusError::NotEmpty);
        }
        if force {
            tx.execute_batch(
                "DELETE FROM groups; DELETE FROM dispatches; DELETE FROM tasks; DELETE FROM messages; DELETE FROM executions;",
            )?;
        }
        for execution in &data.executions {
            tx.execute(
                "INSERT INTO executions (id,created_at,created_by,title,note)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    execution.id,
                    execution.created_at,
                    execution.created_by,
                    execution.title,
                    execution.note
                ],
            )?;
        }
        for task in &data.tasks {
            tx.execute(
                "INSERT INTO tasks
                 (id,created_at,updated_at,created_by,owner,title,spec,meta,state,result,thread_id,priority,due_at,dedupe_key,model,runner,cwd,lease_secs,timeout_secs,timeout_grace_secs,hard_timeout_secs,last_run_reason,last_error,execution_id)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24)",
                params![
                    task.id,
                    task.created_at,
                    task.updated_at,
                    task.created_by,
                    task.owner,
                    task.title,
                    task.spec,
                    task.meta,
                    task.state,
                    task.result,
                    task.thread_id,
                    task.priority,
                    task.due_at,
                    task.dedupe_key,
                    task.model,
                    task.runner,
                    task.cwd,
                    task.lease_secs,
                    task.timeout_secs,
                    task.timeout_grace_secs,
                    task.hard_timeout_secs,
                    task.last_run_reason,
                    task.last_error,
                    task.execution_id
                ],
            )?;
        }
        for dispatch in &data.dispatches {
            // A live dispatch exported from another machine carries PIDs that
            // are meaningless here. The lease reaper would otherwise kill a
            // local process group that happens to reuse the same PGID.
            let live = dispatch.state == "dispatched";
            let runner_pid = if live { None } else { dispatch.runner_pid };
            let runner_pgid = if live { None } else { dispatch.runner_pgid };
            tx.execute(
                "INSERT INTO dispatches
                 (id,task_id,agent,state,created_at,lease_until,finished_at,result,note,runner,runner_pid,runner_pgid,timeout_secs,timeout_grace_secs,hard_timeout_secs,log_path)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
                params![
                    dispatch.id,
                    dispatch.task_id,
                    dispatch.agent,
                    dispatch.state,
                    dispatch.created_at,
                    dispatch.lease_until,
                    dispatch.finished_at,
                    dispatch.result,
                    dispatch.note,
                    dispatch.runner,
                    runner_pid,
                    runner_pgid,
                    dispatch.timeout_secs,
                    dispatch.timeout_grace_secs,
                    dispatch.hard_timeout_secs,
                    dispatch.log_path
                ],
            )?;
        }
        for message in &data.messages {
            tx.execute(
                "INSERT INTO messages
                 (seq,id,created_at,from_agent,to_agent,thread_id,task_id,reply_to,kind,priority,body,meta,state,claimed_by,claimed_at,lease_until,acked_at,attempts,next_attempt_at,expires_at,dedupe_key,note,execution_id)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)",
                params![
                    message.seq,
                    message.id,
                    message.created_at,
                    message.from_agent,
                    message.to_agent,
                    message.thread_id,
                    message.task_id,
                    message.reply_to,
                    message.kind,
                    message.priority,
                    message.body,
                    message.meta,
                    message.state,
                    message.claimed_by,
                    message.claimed_at,
                    message.lease_until,
                    message.acked_at,
                    message.attempts,
                    message.next_attempt_at,
                    message.expires_at,
                    message.dedupe_key,
                    message.note,
                    message.execution_id
                ],
            )?;
        }
        for group in &data.groups {
            tx.execute(
                "INSERT INTO groups (name,agent,created_at) VALUES (?1,?2,?3)",
                params![group.name, group.agent, group.created_at],
            )?;
        }
        tx.commit()?;
        Ok(ImportResult {
            messages: data.messages.len(),
            tasks: data.tasks.len(),
            dispatches: data.dispatches.len(),
            groups: data.groups.len(),
            executions: data.executions.len(),
        })
    }

    pub fn backup(&self, path: &Path) -> Result<u64, BusError> {
        if path.exists() {
            return Err(BusError::Invalid(format!(
                "backup path already exists: {}",
                path.display()
            )));
        }
        let conn = self.open_existing()?;
        conn.execute("VACUUM INTO ?1", params![path.to_string_lossy()])
            .map_err(map_db_error)?;
        set_mode(path, 0o600)?;
        Ok(fs::metadata(path)?.len())
    }

    pub fn doctor(&self) -> DoctorReport {
        let mut checks = Vec::new();
        let exists = self.path.exists();
        if !exists {
            checks.push(DoctorCheck {
                name: "db".into(),
                ok: Some(false),
                status: "fail".into(),
                detail: Some(format!("missing: {} (run `bus init`)", self.path.display())),
            });
            for name in ["schema", "journal_mode", "integrity", "permissions"] {
                checks.push(DoctorCheck {
                    name: name.into(),
                    ok: None,
                    status: "skip".into(),
                    detail: Some("database missing".into()),
                });
            }
            return report(checks);
        }
        if let Err(e) = check_not_symlink(&self.path) {
            checks.push(DoctorCheck {
                name: "db".into(),
                ok: Some(false),
                status: "fail".into(),
                detail: Some(e.to_string()),
            });
            return report(checks);
        }
        let conn = match self.connect() {
            Ok(c) => {
                checks.push(DoctorCheck {
                    name: "db".into(),
                    ok: Some(true),
                    status: "ok".into(),
                    detail: Some(self.path.display().to_string()),
                });
                c
            }
            Err(e) => {
                checks.push(DoctorCheck {
                    name: "db".into(),
                    ok: Some(false),
                    status: "fail".into(),
                    detail: Some(e.to_string()),
                });
                return report(checks);
            }
        };
        match schema_version(&conn) {
            Ok(v) if v == SCHEMA_VERSION && has_core_tables(&conn).unwrap_or(false) => {
                checks.push(DoctorCheck {
                    name: "schema".into(),
                    ok: Some(true),
                    status: "ok".into(),
                    detail: Some(v.to_string()),
                })
            }
            Ok(v) => checks.push(DoctorCheck {
                name: "schema".into(),
                ok: Some(false),
                status: "fail".into(),
                detail: Some(format!(
                    "version {v}, expected {SCHEMA_VERSION}{}",
                    if has_core_tables(&conn).unwrap_or(false) {
                        ""
                    } else {
                        " (missing core tables)"
                    }
                )),
            }),
            Err(e) => checks.push(DoctorCheck {
                name: "schema".into(),
                ok: Some(false),
                status: "fail".into(),
                detail: Some(e.to_string()),
            }),
        }
        match conn.query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0)) {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => checks.push(DoctorCheck {
                name: "journal_mode".into(),
                ok: Some(true),
                status: "ok".into(),
                detail: Some(mode),
            }),
            Ok(mode) => checks.push(DoctorCheck {
                name: "journal_mode".into(),
                ok: None,
                status: "warn".into(),
                detail: Some(format!("{mode} (expected wal)")),
            }),
            Err(e) => checks.push(DoctorCheck {
                name: "journal_mode".into(),
                ok: None,
                status: "warn".into(),
                detail: Some(e.to_string()),
            }),
        }
        match conn.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0)) {
            Ok(v) if v.eq_ignore_ascii_case("ok") => checks.push(DoctorCheck {
                name: "integrity".into(),
                ok: Some(true),
                status: "ok".into(),
                detail: Some(v),
            }),
            Ok(v) => checks.push(DoctorCheck {
                name: "integrity".into(),
                ok: Some(false),
                status: "fail".into(),
                detail: Some(v),
            }),
            Err(e) => checks.push(DoctorCheck {
                name: "integrity".into(),
                ok: Some(false),
                status: "fail".into(),
                detail: Some(e.to_string()),
            }),
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            match fs::metadata(&self.path) {
                Ok(meta) => {
                    let mode = meta.permissions().mode() & 0o777;
                    if mode & 0o077 == 0 {
                        checks.push(DoctorCheck {
                            name: "permissions".into(),
                            ok: Some(true),
                            status: "ok".into(),
                            detail: Some(format!("{mode:o}")),
                        });
                    } else {
                        checks.push(DoctorCheck {
                            name: "permissions".into(),
                            ok: None,
                            status: "warn".into(),
                            detail: Some(format!("{mode:o} is too open")),
                        });
                    }
                }
                Err(e) => checks.push(DoctorCheck {
                    name: "permissions".into(),
                    ok: None,
                    status: "skip".into(),
                    detail: Some(e.to_string()),
                }),
            }
        }
        report(checks)
    }
}

fn report(checks: Vec<DoctorCheck>) -> DoctorReport {
    let has_fail = checks.iter().any(|c| c.ok == Some(false));
    let all_skip = checks.iter().all(|c| c.ok.is_none());
    let ok = if has_fail {
        Some(false)
    } else if all_skip {
        None
    } else {
        Some(true)
    };
    DoctorReport {
        tool: "bus",
        ok,
        version: env!("CARGO_PKG_VERSION"),
        checks,
    }
}

fn sleep_jitter() {
    let ms = 150 + (now_ms() as u64 % 200);
    std::thread::sleep(Duration::from_millis(ms));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_validation() {
        assert!(validate_agent("omp").is_ok());
        assert!(validate_agent("codex-1").is_ok());
        assert!(validate_agent("Claude").is_err());
        assert!(validate_agent("a b").is_err());
        assert!(validate_agent("").is_err());
    }

    #[test]
    fn kind_validation() {
        assert!(validate_kind("message").is_ok());
        assert!(validate_kind("task_done").is_ok());
        assert!(validate_kind("Task").is_err());
        assert!(validate_kind("a b").is_err());
    }

    #[test]
    fn ulid_validation() {
        let id = Ulid::generate().to_string();
        assert_eq!(validate_ulid(&id).unwrap(), id);
        assert!(validate_ulid("nope").is_err());
    }

    #[test]
    fn process_group_pid_one_is_rejected() {
        // `kill(-1, SIGKILL)` would signal every process this user can reach.
        // Invalid ids must be treated as "nothing to kill", not passed on.
        assert!(terminate_process_group(1));
        assert!(terminate_process_group(0));
        assert!(terminate_process_group(-1));
    }

    #[test]
    fn time_format_is_fixed_width() {
        let s = format_time(1_700_000_000_123);
        assert_eq!(s.len(), 24);
        assert!(s.ends_with(".123Z"));
    }
}
