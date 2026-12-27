use buslet::{
    AckOutcome, BusError, ClaimQuery, DEFAULT_LEASE_SECS, ExecutionAgent, ExecutionSummary,
    GcOptions, LogFilter, Message, MessageView, ReplyReq, SendReq, Store, TaskClaimQuery,
    TaskCreateConfig, TaskCreateReq, TaskDoneReq, TaskListFilter, TaskReleaseReq, TaskView,
    format_opt_time, resolve_db_path, task_is_terminal, validate_meta,
};
use clap::{Args, CommandFactory, Parser, Subcommand, error::ErrorKind};
use serde_json::json;
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

const SKILL_MD: &str = include_str!("../skills/buslet/SKILL.md");

#[derive(Debug, Parser)]
#[command(
    name = "bus",
    version,
    about = "Local SQLite message bus for multiple coding-agent CLIs",
    disable_help_subcommand = true
)]
struct Cli {
    /// Database path (default: ~/.agents/bus/bus.db)
    #[arg(long, global = true)]
    db: Option<PathBuf>,

    /// Machine-readable output; errors are JSON too
    #[arg(long, short = 'j', global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Create the database and schema (idempotent)
    Init,
    /// Send a message
    Send(SendArgs),
    /// Claim messages addressed to an agent
    Inbox(InboxArgs),
    /// Acknowledge a claimed message
    Ack(AckArgs),
    /// Reply to the sender of a message
    Reply(ReplyArgs),
    /// Return a claimed message to the queue, or mark it dead
    Release(ReleaseArgs),
    /// Extend a message claim lease
    Touch(TouchArgs),
    /// Queue counts and per-agent pending counts
    Status(StatusArgs),
    /// Read message history
    Log(LogArgs),
    /// List known agents and their queue counts
    Who,
    /// Follow new messages without claiming them
    Watch(WatchArgs),
    /// Create and manage tasks with dispatch IDs
    Task(TaskArgs),
    /// Inspect active runner processes
    Runner(RunnerArgs),
    /// Create and inspect executions: batches of tasks and messages
    Execution(ExecutionArgs),
    /// Manage broadcast groups
    Group(GroupArgs),
    /// Send a request and wait for a reply
    Request(RequestArgs),
    /// Wait for a reply to a sent message
    Await(AwaitArgs),
    /// Export messages, tasks, dispatches and groups as JSON
    Export(ExportArgs),
    /// Import a previous export
    Import(ImportArgs),
    /// Copy the SQLite database with VACUUM INTO
    Backup(BackupArgs),
    /// Delete old messages, finished tasks and runner logs
    Gc(GcArgs),
    /// Self-check
    Doctor,
    /// Reap expired dispatches and leases (write operation)
    Reap,
    /// Show or install the bundled agent skill
    Skill(SkillArgs),
}

#[derive(Debug, Args)]
#[command(args_conflicts_with_subcommands = true)]
struct SkillArgs {
    #[command(subcommand)]
    command: Option<SkillCommands>,
}

#[derive(Debug, Subcommand)]
enum SkillCommands {
    /// Print the bundled agent skill
    Show,
    /// Install the skill into ~/.agents/skills/buslet and link existing CLIs
    Install(SkillInstallArgs),
    /// Remove the installed skill and its symlinks
    Uninstall(SkillUninstallArgs),
}

#[derive(Debug, Args)]
struct SkillInstallArgs {
    /// Skip symlinking into existing Claude Code / Codex / opencode skill dirs
    #[arg(long = "no-link")]
    no_link: bool,

    /// Directory to write SKILL.md into (default: ~/.agents/skills/buslet)
    #[arg(long)]
    dir: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct SkillUninstallArgs {
    /// Directory the skill was installed into (default: ~/.agents/skills/buslet)
    #[arg(long)]
    dir: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct StatusArgs {
    /// Only show pending/claimed details for this agent
    #[arg(long = "agent")]
    agent: Option<String>,
}

#[derive(Debug, Args)]
struct SendArgs {
    /// Sending agent (alias: --from)
    #[arg(long = "agent", alias = "from")]
    agent: Option<String>,

    /// Recipient agent, @all, or @group:<name>
    #[arg(long)]
    to: String,

    /// Associate the message with a task ULID
    #[arg(long = "task")]
    task: Option<String>,

    /// Message body (mutually exclusive with --body-file)
    #[arg(long, allow_hyphen_values = true)]
    body: Option<String>,

    /// Read body from a file, or "-" for stdin
    #[arg(long = "body-file")]
    body_file: Option<PathBuf>,

    /// JSON object metadata
    #[arg(long, allow_hyphen_values = true)]
    meta: Option<String>,

    /// Read metadata from a file, or "-" for stdin
    #[arg(long = "meta-file")]
    meta_file: Option<PathBuf>,

    /// Thread ULID
    #[arg(long)]
    thread: Option<String>,

    /// Message kind (default: message)
    #[arg(long, default_value = "message")]
    kind: String,

    /// Priority -100..=100
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i64,

    /// Idempotency key scoped to the sender
    #[arg(long = "dedupe-key")]
    dedupe_key: Option<String>,

    /// Expire after N seconds
    #[arg(long = "expires-in")]
    expires_in: Option<u64>,

    /// Batch (execution ULID) this message belongs to
    #[arg(long)]
    execution: Option<String>,
}

#[derive(Debug, Args)]
struct InboxArgs {
    /// Receiving agent (required)
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Only claim messages linked to this task
    #[arg(long = "task")]
    task: Option<String>,

    /// Max messages to claim (1..=1000)
    #[arg(long, default_value_t = 1)]
    limit: u32,

    /// Long-poll up to N seconds (0..=60)
    #[arg(long, default_value_t = 0)]
    wait: u64,

    /// Claim lease in seconds (10..=3600)
    #[arg(long, default_value_t = DEFAULT_LEASE_SECS)]
    lease: u64,

    /// Read pending messages without claiming
    #[arg(long)]
    peek: bool,

    /// Claim messages addressed to another (possibly dead) agent as this agent
    #[arg(long)]
    takeover: Option<String>,
}

#[derive(Debug, Args)]
struct AckArgs {
    /// Message ULID
    id: String,

    /// Owning agent
    #[arg(long = "agent")]
    agent: Option<String>,
}

#[derive(Debug, Args)]
struct ReplyArgs {
    /// Parent message ULID
    id: String,

    /// Replying agent (must be the parent recipient; alias: --from)
    #[arg(long = "agent", alias = "from")]
    agent: Option<String>,

    /// Reply body (mutually exclusive with --body-file)
    #[arg(long, allow_hyphen_values = true)]
    body: Option<String>,

    /// Read body from a file, or "-" for stdin
    #[arg(long = "body-file")]
    body_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct ReleaseArgs {
    /// Message ULID
    id: String,

    /// Owning agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Delay before the message becomes claimable again
    #[arg(long = "retry-in", default_value_t = 0)]
    retry_in: u64,

    /// Mark the message dead instead of requeueing
    #[arg(long)]
    dead: bool,

    /// Optional note stored on the message
    #[arg(long)]
    reason: Option<String>,
}

#[derive(Debug, Args)]
struct LogArgs {
    /// Scope to messages sent or received by this agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Explicitly read all agents' messages
    #[arg(long)]
    all: bool,

    /// Filter by thread ULID
    #[arg(long)]
    thread: Option<String>,

    /// Filter by task ULID
    #[arg(long = "task")]
    task: Option<String>,

    /// Filter by batch (execution ULID)
    #[arg(long)]
    execution: Option<String>,

    /// Filter by sender
    #[arg(long)]
    from: Option<String>,

    /// Filter by recipient
    #[arg(long)]
    to: Option<String>,

    /// Filter by state
    #[arg(long)]
    state: Option<String>,

    /// Max rows (1..=1000)
    #[arg(long, default_value_t = 20)]
    limit: u32,

    /// Do not truncate bodies in human output
    #[arg(long)]
    full: bool,
}

#[derive(Debug, Args)]
struct WatchArgs {
    /// Scope to messages sent or received by this agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Filter by thread ULID
    #[arg(long)]
    thread: Option<String>,

    /// Filter by task ULID
    #[arg(long = "task")]
    task: Option<String>,

    /// Start after this seq (default: current tail; 0 with --once)
    #[arg(long)]
    since: Option<i64>,

    /// Poll interval in milliseconds (100..=60000)
    #[arg(long = "interval-ms", default_value_t = 500)]
    interval_ms: u64,

    /// Print current messages once and exit
    #[arg(long)]
    once: bool,
}

#[derive(Debug, Args)]
struct TaskArgs {
    #[command(subcommand)]
    command: TaskCommands,
}

#[derive(Debug, Args)]
struct RunnerArgs {
    #[command(subcommand)]
    command: RunnerCommands,
}

#[derive(Debug, Subcommand)]
enum RunnerCommands {
    /// List runners, dead dispatched tasks, and orphans (Linux /proc)
    List,
    /// Kill active runners (all, or one dispatch)
    Kill(RunnerKillArgs),
}

#[derive(Debug, Args)]
struct RunnerKillArgs {
    /// Dispatch ULID (or use --all)
    dispatch: Option<String>,

    /// Kill all live runners for this DB
    #[arg(long)]
    all: bool,

    /// Show what would be killed without sending signals
    #[arg(long = "dry-run")]
    dry_run: bool,

    /// Seconds to wait for SIGTERM before SIGKILL
    #[arg(long, default_value_t = 2)]
    grace: u64,
}

#[derive(Debug, Args)]
struct ExecutionArgs {
    #[command(subcommand)]
    command: ExecutionCommands,
}

#[derive(Debug, Subcommand)]
enum ExecutionCommands {
    /// Start a new batch of tasks and messages
    Create(ExecutionCreateArgs),
    /// Show one batch, the latest when no ID is given
    Show(ExecutionShowArgs),
    /// List recent batches
    List(ExecutionListArgs),
}

#[derive(Debug, Args)]
struct ExecutionCreateArgs {
    /// Creating agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Title
    #[arg(long)]
    title: String,

    /// Optional note
    #[arg(long)]
    note: Option<String>,
}

#[derive(Debug, Args)]
struct ExecutionShowArgs {
    /// Execution ULID (default: the latest)
    id: Option<String>,
}

#[derive(Debug, Args)]
struct ExecutionListArgs {
    /// Max rows (1..=1000)
    #[arg(long, default_value_t = 20)]
    limit: u32,
}

#[derive(Debug, Subcommand)]
enum TaskCommands {
    /// Create a ready task (queued; use --run to start a runner)
    Create(Box<TaskCreateArgs>),
    /// List tasks
    List(TaskListArgs),
    /// Show a task and its dispatches
    Show(TaskShowArgs),
    /// Claim ready tasks and create dispatches
    Claim(TaskClaimArgs),
    /// Execute a dispatched task with a runner
    Exec(TaskExecArgs),
    /// Extend an active dispatch lease
    Heartbeat(TaskHeartbeatArgs),
    /// Reopen a blocked/failed task
    Retry(TaskRetryArgs),
    /// Change or clear a task owner
    Assign(TaskAssignArgs),
    /// Complete a task with a dispatch ID
    Done(TaskDoneArgs),
    /// Fail a task with a dispatch ID
    Fail(TaskFailArgs),
    /// Release a dispatch; retry or block the task
    Release(TaskReleaseArgs),
    /// Cancel a task
    Cancel(TaskCancelArgs),
    /// Start (or resume) a ready task with its persisted runner config
    Run(TaskRunArgs),
    /// Wait for one or more tasks to reach a terminal state
    Await(TaskAwaitArgs),
    /// Show a task result and optional log tail
    Result(TaskResultArgs),
    /// Read a task runner log
    Log(TaskLogArgs),
}

#[derive(Debug, Args)]
struct TaskCreateArgs {
    /// Creating agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Restrict claims to this agent
    #[arg(long)]
    owner: Option<String>,

    /// Task title
    #[arg(long)]
    title: String,

    /// Model hint for the worker (e.g. provider/model)
    #[arg(long)]
    model: Option<String>,

    /// Task specification (mutually exclusive with --body-file)
    #[arg(long = "body", allow_hyphen_values = true)]
    body: Option<String>,

    /// Read specification from a file, or "-" for stdin
    #[arg(long = "body-file")]
    body_file: Option<PathBuf>,

    /// JSON object metadata
    #[arg(long, allow_hyphen_values = true)]
    meta: Option<String>,

    /// Read metadata from a file, or "-" for stdin
    #[arg(long = "meta-file")]
    meta_file: Option<PathBuf>,

    /// Optional message thread ULID
    #[arg(long)]
    thread: Option<String>,

    /// Task priority -100..=100
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i64,

    /// Due in N seconds
    #[arg(long = "due-in")]
    due_in: Option<u64>,

    /// Idempotency key scoped to the creator
    #[arg(long = "dedupe-key")]
    dedupe_key: Option<String>,

    /// Batch (execution ULID) this task belongs to
    #[arg(long)]
    execution: Option<String>,

    /// Start a runner immediately after creating the task
    #[arg(long = "run", conflicts_with = "no_run")]
    run: bool,

    /// Acknowledge that task title/spec is trusted to send to a runner
    #[arg(long = "trusted")]
    trusted: bool,

    /// Do not start a runner (default; kept for compatibility)
    #[arg(long = "no-run")]
    no_run: bool,

    /// Runner CLI: opencode|claude|codex|none
    #[arg(long, default_value = "opencode")]
    runner: String,

    /// Runner working directory (default: current directory)
    #[arg(long)]
    cwd: Option<PathBuf>,

    /// Runner dispatch lease seconds
    #[arg(long, default_value_t = DEFAULT_LEASE_SECS)]
    lease: u64,

    /// Max active runners per agent (0 = unlimited; default: env or 16)
    #[arg(long = "max-running")]
    max_running: Option<u32>,

    /// Max active runners for this DB (0 = unlimited; default: env or 32)
    #[arg(long = "max-total")]
    max_total: Option<u32>,

    /// Soft deadline; marks overdue but does not kill
    #[arg(long)]
    timeout: Option<u64>,

    /// Extra seconds after --hard-timeout before SIGTERM
    #[arg(long = "timeout-grace")]
    timeout_grace: Option<u64>,

    /// Hard wall-clock cap; at this point SIGTERM, then SIGKILL
    #[arg(long = "hard-timeout")]
    hard_timeout: Option<u64>,
}

#[derive(Debug, Args)]
struct TaskExecArgs {
    /// Dispatch ULID returned by `task claim` or `task create`
    dispatch: String,

    /// Acknowledge that task title/spec is trusted to send to a runner
    #[arg(long = "trusted")]
    trusted: bool,

    /// Runner agent (must match the dispatch owner)
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Runner CLI: opencode|claude|codex
    #[arg(long, default_value = "opencode")]
    runner: String,

    /// Runner working directory (default: current directory)
    #[arg(long)]
    cwd: Option<PathBuf>,

    /// Dispatch lease seconds
    #[arg(long, default_value_t = DEFAULT_LEASE_SECS)]
    lease: u64,

    /// Log path used for the task result summary
    #[arg(long)]
    log: Option<PathBuf>,

    /// Soft deadline; marks overdue but does not kill
    #[arg(long)]
    timeout: Option<u64>,

    /// Extra seconds after --hard-timeout before SIGTERM
    #[arg(long = "timeout-grace")]
    timeout_grace: Option<u64>,

    /// Hard wall-clock cap; at this point SIGTERM, then SIGKILL
    #[arg(long = "hard-timeout")]
    hard_timeout: Option<u64>,
}

#[derive(Debug, Args)]
struct TaskListArgs {
    /// Filter by owner/creator/dispatch agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Filter by task state (repeat to match several states)
    #[arg(long)]
    state: Vec<String>,

    /// Only in-flight tasks (ready or dispatched)
    #[arg(long, conflicts_with = "state")]
    active: bool,

    /// Only tasks created in the last N, e.g. 30s, 5m, 2h, 3d (a bare number is seconds)
    #[arg(long)]
    since: Option<String>,

    /// Only tasks of this batch (execution ULID)
    #[arg(long)]
    execution: Option<String>,

    /// Max rows (1..=1000)
    #[arg(long, default_value_t = 20)]
    limit: u32,

    /// Skip this many rows
    #[arg(long, default_value_t = 0)]
    offset: u32,

    /// Omit task specs from output
    #[arg(long)]
    compact: bool,
}

#[derive(Debug, Args)]
struct TaskShowArgs {
    /// Task ULID
    id: String,
}

#[derive(Debug, Args)]
struct TaskClaimArgs {
    /// Claiming agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Max tasks to claim (1..=1000)
    #[arg(long, default_value_t = 1)]
    limit: u32,

    /// Dispatch lease in seconds (10..=3600)
    #[arg(long, default_value_t = DEFAULT_LEASE_SECS)]
    lease: u64,

    /// Long-poll up to N seconds (0..=60)
    #[arg(long, default_value_t = 0)]
    wait: u64,
}

#[derive(Debug, Args)]
struct TaskHeartbeatArgs {
    /// Task ULID or dispatch ULID
    id: String,

    /// Owning agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Dispatch ULID (optional when <ID> is a task or dispatch ULID)
    #[arg(long)]
    dispatch: Option<String>,

    /// New lease in seconds (10..=3600)
    #[arg(long, default_value_t = DEFAULT_LEASE_SECS)]
    lease: u64,
}

#[derive(Debug, Args)]
struct TaskRetryArgs {
    /// Task ULID
    id: String,

    /// Creator or owner
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Start a runner immediately after reopening
    #[arg(long)]
    run: bool,

    /// Acknowledge that task title/spec is trusted to send to a runner
    #[arg(long = "trusted")]
    trusted: bool,
}

#[derive(Debug, Args)]
struct TaskAssignArgs {
    /// Task ULID
    id: String,

    /// Creator or current owner
    #[arg(long = "agent")]
    agent: Option<String>,

    /// New owner
    #[arg(long)]
    owner: Option<String>,

    /// Clear the owner
    #[arg(long = "clear-owner")]
    clear_owner: bool,
}

#[derive(Debug, Args)]
struct TaskDoneArgs {
    /// Task ULID or dispatch ULID
    id: String,

    /// Completing agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Dispatch ULID returned by `task claim` (optional when <ID> is a task or dispatch ULID)
    #[arg(long)]
    dispatch: Option<String>,

    /// Result text (alias: --result; mutually exclusive with --body-file)
    #[arg(long = "body", alias = "result", allow_hyphen_values = true)]
    body: Option<String>,

    /// Read result from a file, or "-" for stdin
    #[arg(long = "body-file")]
    body_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct TaskFailArgs {
    /// Task ULID or dispatch ULID
    id: String,

    /// Failing agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Dispatch ULID (optional when <ID> is a task or dispatch ULID)
    #[arg(long)]
    dispatch: Option<String>,

    /// Failure reason (alias: --note)
    #[arg(long, alias = "note")]
    reason: Option<String>,
}

#[derive(Debug, Args)]
struct TaskReleaseArgs {
    /// Task ULID or dispatch ULID
    id: String,

    /// Releasing agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Dispatch ULID (optional when <ID> is a task or dispatch ULID)
    #[arg(long)]
    dispatch: Option<String>,

    /// Put the task back in the ready queue
    #[arg(long)]
    retry: bool,

    /// Mark the task blocked
    #[arg(long)]
    blocked: bool,

    /// Optional note (alias: --note)
    #[arg(long, alias = "note")]
    reason: Option<String>,
}

#[derive(Debug, Args)]
struct TaskCancelArgs {
    /// Task ULID
    id: String,

    /// Canceling agent (creator or owner)
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Optional note (alias: --note)
    #[arg(long, alias = "note")]
    reason: Option<String>,
}

#[derive(Debug, Args)]
struct TaskRunArgs {
    /// Task ULID (omit with --ready)
    id: Option<String>,

    /// Start all ready tasks for this agent/owner
    #[arg(long)]
    ready: bool,

    /// Acknowledge that task title/spec is trusted to send to a runner
    #[arg(long = "trusted")]
    trusted: bool,

    /// Owning agent (defaults to the task owner or creator)
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Runner CLI: opencode|claude|codex
    #[arg(long)]
    runner: Option<String>,

    /// Runner working directory (defaults to the task/persisted cwd)
    #[arg(long)]
    cwd: Option<PathBuf>,

    /// Dispatch lease seconds
    #[arg(long)]
    lease: Option<u64>,

    /// Soft deadline; marks overdue but does not kill
    #[arg(long)]
    timeout: Option<u64>,

    /// Extra seconds after --hard-timeout before SIGTERM
    #[arg(long = "timeout-grace")]
    timeout_grace: Option<u64>,

    /// Hard wall-clock cap; at this point SIGTERM, then SIGKILL
    #[arg(long = "hard-timeout")]
    hard_timeout: Option<u64>,

    /// Max tasks to start with --ready (1..=1000)
    #[arg(long, default_value_t = 1)]
    limit: u32,

    /// Max active runners per agent (0 = unlimited; default: env or 16)
    #[arg(long = "max-running")]
    max_running: Option<u32>,

    /// Max active runners for this DB (0 = unlimited; default: env or 32)
    #[arg(long = "max-total")]
    max_total: Option<u32>,
}

#[derive(Debug, Args)]
struct TaskAwaitArgs {
    /// Task ULIDs
    #[arg(required = true)]
    ids: Vec<String>,

    /// Wait timeout in seconds (0..=86400)
    #[arg(long, default_value_t = 300)]
    timeout: u64,

    /// Poll interval in milliseconds (100..=60000)
    #[arg(long = "interval-ms", default_value_t = 500)]
    interval_ms: u64,

    /// Fail immediately (NOT_STARTED) when an awaited task was never dispatched,
    /// instead of waiting for the timeout
    #[arg(long)]
    require_started: bool,
}

#[derive(Debug, Args)]
struct TaskResultArgs {
    /// Task ULID
    id: String,

    /// Include this many log lines (0 disables)
    #[arg(long, default_value_t = 40)]
    tail: usize,
}

#[derive(Debug, Args)]
struct TaskLogArgs {
    /// Task ULID
    id: String,

    /// Number of trailing lines
    #[arg(long, default_value_t = 100)]
    tail: usize,

    /// Follow appended output, exiting once the task reaches a terminal state
    #[arg(long, short = 'f')]
    follow: bool,

    /// Do not strip ANSI escape sequences
    #[arg(long)]
    raw: bool,
}

#[derive(Debug, Args)]
struct TouchArgs {
    /// Message ULID
    id: String,

    /// Claiming agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// New lease in seconds (10..=3600)
    #[arg(long, default_value_t = DEFAULT_LEASE_SECS)]
    lease: u64,
}

#[derive(Debug, Args)]
struct GroupArgs {
    #[command(subcommand)]
    command: GroupCommands,
}

#[derive(Debug, Subcommand)]
enum GroupCommands {
    /// Add agents to a group
    Add(GroupMutateArgs),
    /// Remove agents from a group
    Remove(GroupMutateArgs),
    /// List groups and members
    List,
}

#[derive(Debug, Args)]
struct GroupMutateArgs {
    /// Group name
    name: String,

    /// Agents
    #[arg(required = true)]
    agents: Vec<String>,
}

#[derive(Debug, Args)]
struct RequestArgs {
    /// Requesting agent
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Target agent
    #[arg(long)]
    to: String,

    /// Request body (mutually exclusive with --body-file)
    #[arg(long = "body", allow_hyphen_values = true)]
    body: Option<String>,

    /// Read body from a file, or "-" for stdin
    #[arg(long = "body-file")]
    body_file: Option<PathBuf>,

    /// JSON object metadata
    #[arg(long, allow_hyphen_values = true)]
    meta: Option<String>,

    /// Message kind
    #[arg(long, default_value = "request")]
    kind: String,

    /// Associate the request with a task ULID
    #[arg(long = "task")]
    task: Option<String>,

    /// Priority -100..=100
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i64,

    /// Batch (execution ULID) this request belongs to
    #[arg(long)]
    execution: Option<String>,

    /// Wait timeout in seconds (0..=600)
    #[arg(long, default_value_t = 300)]
    timeout: u64,
}

#[derive(Debug, Args)]
struct AwaitArgs {
    /// Request message ULID
    id: String,

    /// Agent that sent the request
    #[arg(long = "agent")]
    agent: Option<String>,

    /// Wait timeout in seconds (0..=600)
    #[arg(long, default_value_t = 300)]
    timeout: u64,
}

#[derive(Debug, Args)]
struct ExportArgs {
    /// Write JSON to this path instead of stdout
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct ImportArgs {
    /// Path to an export JSON file
    path: PathBuf,

    /// Replace existing rows
    #[arg(long)]
    force: bool,
}

#[derive(Debug, Args)]
struct BackupArgs {
    /// Destination database file (must not exist)
    path: PathBuf,
}

#[derive(Debug, Args)]
struct GcArgs {
    /// Delete acknowledged messages older than N days
    #[arg(long = "older-than-days", default_value_t = 30)]
    older_than_days: u64,

    /// Also delete pending messages older than N days (0 disables)
    #[arg(long = "pending-older-than-days", default_value_t = 0)]
    pending_older_than_days: u64,

    /// Also delete finished tasks and their dispatches, last updated more than
    /// N days ago (0 disables); a deleted task frees its --dedupe-key
    #[arg(long = "tasks-older-than-days", default_value_t = 0)]
    tasks_older_than_days: u64,

    /// Delete runner logs of finished tasks older than N days (0 disables)
    #[arg(long = "logs-older-than-days", default_value_t = 30)]
    logs_older_than_days: u64,

    /// Count only, do not delete
    #[arg(long)]
    dry_run: bool,

    /// Run WAL checkpoint and VACUUM after deleting
    #[arg(long)]
    vacuum: bool,
}

fn main() {
    #[cfg(unix)]
    unsafe {
        libc::umask(0o077);
    }

    let args: Vec<String> = std::env::args().collect();
    let cli = match Cli::try_parse_from(&args) {
        Ok(cli) => cli,
        Err(err) => {
            let wants_json = args.iter().any(|a| a == "--json" || a == "-j");
            if matches!(
                err.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) {
                let _ = err.print();
                std::process::exit(0);
            }
            if wants_json {
                print_json(&json!({
                    "ok": false,
                    "error": {
                        "code": "USAGE",
                        "message": err.to_string(),
                        "retryable": false
                    }
                }));
            } else {
                let _ = err.print();
            }
            std::process::exit(2);
        }
    };

    // Use the parsed flag, not a raw argv scan: `--body -j` is a message
    // value, not a request for JSON output.
    let json_mode = cli.json;
    if let Err(err) = run(cli, json_mode) {
        if json_mode {
            print_json(&json!({
                "ok": false,
                "error": {
                    "code": err.code(),
                    "message": err.to_string(),
                    "retryable": err.retryable()
                }
            }));
        } else {
            eprintln!("bus: {err}");
        }
        std::process::exit(err.exit_code());
    }
}

fn run(cli: Cli, wants_json: bool) -> Result<(), BusError> {
    let db = resolve_db_path(cli.db.as_deref())?;
    let store = Store::new(db);
    let json_mode = cli.json || wants_json;

    match cli.command {
        Commands::Init => {
            let outcome = store.init()?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "db": store.path().display().to_string(),
                    "created": outcome.created,
                    "migrated": outcome.migrated,
                    "schema_version": outcome.schema_version
                }));
            } else if outcome.created {
                println!("initialized {}", store.path().display());
            } else if outcome.migrated {
                println!(
                    "migrated {} to schema {}",
                    store.path().display(),
                    outcome.schema_version
                );
            } else {
                println!("already initialized {}", store.path().display());
            }
        }
        Commands::Send(args) => {
            if args.body_file.as_deref() == Some(std::path::Path::new("-"))
                && args.meta_file.as_deref() == Some(std::path::Path::new("-"))
            {
                return Err(BusError::Usage(
                    "only one of --body-file and --meta-file may use stdin".into(),
                ));
            }
            let agent = required_agent(args.agent)?;
            let body = read_body(args.body, args.body_file)?;
            let meta = read_meta(args.meta, args.meta_file)?;
            let batch = store.send(&SendReq {
                agent,
                to: args.to,
                body,
                thread_id: args.thread,
                task_id: args.task,
                kind: args.kind,
                priority: args.priority,
                meta,
                dedupe_key: args.dedupe_key,
                expires_in: args.expires_in,
                execution_id: args.execution,
            })?;
            if json_mode {
                let count = batch.messages.len();
                let first = batch.messages.first().map(|m| {
                    json!({
                        "id": m.id,
                        "seq": m.seq,
                        "to_agent": m.to_agent,
                        "thread_id": m.thread_id,
                        "already": m.already
                    })
                });
                let mut out = json!({
                    "ok": true,
                    "count": count,
                    "messages": batch.messages.clone()
                });
                if let Some(warning) = &batch.warning
                    && let Some(obj) = out.as_object_mut()
                {
                    obj.insert("warning".into(), json!(warning));
                }
                if count == 1
                    && let (Some(first), Some(obj)) = (first, out.as_object_mut())
                {
                    for (key, value) in first.as_object().unwrap() {
                        obj.insert(key.clone(), value.clone());
                    }
                }
                print_json(&out);
            } else if batch.messages.len() == 1 {
                let sent = &batch.messages[0];
                if sent.already {
                    println!("already sent {}", sent.id);
                } else {
                    println!("sent {} -> {}", sent.id, sent.to_agent);
                }
            } else {
                println!("sent {} messages", batch.messages.len());
                for sent in &batch.messages {
                    println!("  {} -> {}", sent.id, sent.to_agent);
                }
            }
            if let Some(warning) = &batch.warning {
                eprintln!("bus: warning: {warning}");
            }
        }
        Commands::Inbox(args) => {
            let agent = required_agent(args.agent)?;
            let messages = store.claim_for(
                &ClaimQuery {
                    agent,
                    limit: args.limit,
                    lease_secs: args.lease,
                    wait_secs: args.wait,
                    peek: args.peek,
                    task_id: args.task,
                },
                args.takeover.as_deref(),
            )?;
            if json_mode {
                let views: Vec<MessageView> = messages.iter().map(MessageView::from).collect();
                print_json(&json!({
                    "ok": true,
                    "count": views.len(),
                    "messages": views
                }));
            } else if messages.is_empty() {
                println!("no messages");
            } else {
                for message in &messages {
                    print_message(message);
                }
            }
        }
        Commands::Ack(args) => {
            let agent = required_agent(args.agent)?;
            let outcome = store.ack(&args.id, &agent)?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "id": outcome.id,
                    "state": outcome.state,
                    "already": outcome.already
                }));
            } else if outcome.already {
                println!("already acked {}", outcome.id);
            } else {
                println!("acked {}", outcome.id);
            }
        }
        Commands::Reply(args) => {
            let agent = required_agent(args.agent)?;
            let body = read_body(args.body, args.body_file)?;
            let sent = store.reply(&ReplyReq {
                parent_id: args.id,
                agent,
                body,
            })?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "id": sent.id,
                    "seq": sent.seq,
                    "to_agent": sent.to_agent,
                    "thread_id": sent.thread_id,
                    "already": sent.already
                }));
            } else if sent.already {
                println!("already replied {}", sent.id);
            } else {
                println!("replied {}", sent.id);
            }
        }
        Commands::Release(args) => {
            let agent = required_agent(args.agent)?;
            let outcome = store.release(
                &args.id,
                &agent,
                args.retry_in,
                args.dead,
                args.reason.as_deref(),
            )?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "id": outcome.id,
                    "state": outcome.state,
                    "attempts": outcome.attempts,
                    "already": outcome.already
                }));
            } else {
                println!("{} {}", outcome.state, outcome.id);
            }
        }
        Commands::Touch(args) => {
            let agent = required_agent(args.agent)?;
            let outcome = store.touch(&args.id, &agent, args.lease)?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "id": outcome.id,
                    "lease_until": outcome.lease_until,
                    "already": outcome.already
                }));
            } else if outcome.already {
                println!("already acked {}", outcome.id);
            } else {
                println!("touched {} lease_until={}", outcome.id, outcome.lease_until);
            }
        }
        Commands::Status(args) => {
            let status = store.status_for_agent(args.agent.as_deref())?;
            let dispatched_without_process = runner_snapshot(&store)
                .map(|rows| {
                    rows.iter()
                        .filter(|row| !row.orphan && !runner_row_alive(row))
                        .count()
                })
                .unwrap_or(0);
            let claimed_by_agent: serde_json::Map<String, serde_json::Value> = status
                .claimed_by_agent
                .iter()
                .map(|(agent, info)| {
                    (
                        agent.clone(),
                        json!({
                            "count": info.count,
                            "oldest_lease_until": format_opt_time(info.oldest_lease_until)
                        }),
                    )
                })
                .collect();
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "db": status.db,
                    "schema_version": status.schema_version,
                    "counts": status.counts,
                    "pending_by_agent": status.pending_by_agent,
                    "oldest_pending_at": format_opt_time(status.oldest_pending_at),
                    "task_counts": status.task_counts,
                    "claimed_by_agent": claimed_by_agent,
                    "dispatched_without_process": dispatched_without_process
                }));
            } else {
                println!("db: {}", status.db);
                println!("schema: {}", status.schema_version);
                for (state, count) in &status.counts {
                    println!("{state}: {count}");
                }
                if status.pending_by_agent.is_empty() {
                    println!("pending_by_agent: (none)");
                } else {
                    for (agent, count) in &status.pending_by_agent {
                        println!("pending {agent}: {count}");
                    }
                }
                if let Some(ts) = status.oldest_pending_at {
                    println!("oldest_pending_at: {}", buslet::format_time(ts));
                }
                println!("tasks:");
                for (state, count) in &status.task_counts {
                    println!("  {state}: {count}");
                }
                println!("dispatched_without_process: {dispatched_without_process}");
                if status.claimed_by_agent.is_empty() {
                    println!("claimed_by_agent: (none)");
                } else {
                    for (agent, info) in &status.claimed_by_agent {
                        println!(
                            "claimed {agent}: {} oldest_lease_until={}",
                            info.count,
                            info.oldest_lease_until
                                .map(buslet::format_time)
                                .unwrap_or_else(|| "-".into())
                        );
                    }
                }
            }
        }
        Commands::Log(mut args) => {
            if args.agent.is_some() && args.all {
                return Err(BusError::Usage(
                    "--agent and --all are mutually exclusive".into(),
                ));
            }
            if args.agent.is_none() && !args.all {
                if args.thread.is_some() || args.execution.is_some() {
                    args.all = true;
                } else {
                    return Err(BusError::Usage(
                        "log requires --agent <name>, --all, --thread <ulid> or --execution <ulid>"
                            .into(),
                    ));
                }
            }
            let messages = store.log(&LogFilter {
                agent: args.agent,
                all: args.all,
                thread: args.thread,
                task_id: args.task,
                from: args.from,
                to: args.to,
                state: args.state,
                execution_id: args.execution,
                limit: args.limit,
            })?;
            if json_mode {
                let views: Vec<MessageView> = messages.iter().map(MessageView::from).collect();
                print_json(&json!({
                    "ok": true,
                    "count": views.len(),
                    "messages": views
                }));
            } else if messages.is_empty() {
                println!("no messages");
            } else {
                for message in &messages {
                    print_log_message(message, args.full);
                }
            }
        }
        Commands::Who => {
            let rows = store.who()?;
            if json_mode {
                let agents: Vec<serde_json::Value> = rows
                    .iter()
                    .map(|row| {
                        json!({
                            "agent": row.agent,
                            "sent": row.sent,
                            "received": row.received,
                            "pending": row.pending,
                            "claimed": row.claimed,
                            "last_at": format_opt_time(row.last_at)
                        })
                    })
                    .collect();
                print_json(&json!({
                    "ok": true,
                    "count": agents.len(),
                    "agents": agents
                }));
            } else if rows.is_empty() {
                println!("no agents");
            } else {
                println!(
                    "{:<20} {:>5} {:>8} {:>7} {:>7}  LAST",
                    "AGENT", "SENT", "RECEIVED", "PENDING", "CLAIMED"
                );
                for row in &rows {
                    println!(
                        "{:<20} {:>5} {:>8} {:>7} {:>7}  {}",
                        row.agent,
                        row.sent,
                        row.received,
                        row.pending,
                        row.claimed,
                        row.last_at
                            .map(buslet::format_time)
                            .unwrap_or_else(|| "-".into())
                    );
                }
            }
        }
        Commands::Watch(args) => {
            if !(100..=60_000).contains(&args.interval_ms) {
                return Err(BusError::Usage("--interval-ms must be 100..=60000".into()));
            }
            if let Some(since) = args.since
                && since < 0
            {
                return Err(BusError::Usage("--since must be >= 0".into()));
            }
            let mut last = match args.since {
                Some(since) => since,
                None if args.once => 0,
                None => store.max_seq()?,
            };
            if !args.once && !json_mode {
                eprintln!(
                    "bus: watching for new messages after seq {last} (use --since 0 to include history)"
                );
            }
            let mut shown = 0usize;
            loop {
                let messages = store.messages_since(
                    args.agent.as_deref(),
                    args.thread.as_deref(),
                    args.task.as_deref(),
                    last,
                    1000,
                )?;
                for message in &messages {
                    last = message.seq;
                    shown += 1;
                    if json_mode {
                        println!("{}", serde_json::to_string(&MessageView::from(message))?);
                    } else {
                        print_watch_message(message);
                    }
                }
                if args.once {
                    if !json_mode && shown == 0 {
                        println!("no messages");
                    }
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(args.interval_ms));
            }
        }
        Commands::Reap => {
            let reaped = store.reap_expired_dispatches()?;
            if json_mode {
                print_json(&json!({"ok": true, "reaped": reaped}));
            } else {
                println!("reaped {reaped}");
            }
        }
        Commands::Skill(args) => match args.command {
            Some(SkillCommands::Install(args)) => {
                let home = PathBuf::from(
                    std::env::var_os("HOME").ok_or(BusError::Invalid("HOME is not set".into()))?,
                );
                let dest_dir = args
                    .dir
                    .unwrap_or_else(|| home.join(".agents/skills/buslet"));
                fs::create_dir_all(&dest_dir)?;
                let path = dest_dir.join("SKILL.md");
                fs::write(&path, SKILL_MD)?;
                let mut links = Vec::new();
                let mut skipped = Vec::new();
                if !args.no_link {
                    for cli_dir in [
                        home.join(".claude/skills"),
                        home.join(".codex/skills"),
                        home.join(".config/opencode/skills"),
                    ] {
                        if !cli_dir.is_dir() {
                            continue;
                        }
                        let target = cli_dir.join("buslet");
                        if target.is_symlink() {
                            let _ = fs::remove_file(&target);
                        } else if target.exists() {
                            skipped.push(target.display().to_string());
                            continue;
                        }
                        #[cfg(unix)]
                        {
                            std::os::unix::fs::symlink(&dest_dir, &target)?;
                            links.push(target.display().to_string());
                        }
                        #[cfg(not(unix))]
                        {
                            let _ = target;
                        }
                    }
                }
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "path": path.display().to_string(),
                        "links": links,
                        "skipped": skipped
                    }));
                } else {
                    println!("installed {}", path.display());
                    for link in &links {
                        println!("linked {link} -> {}", dest_dir.display());
                    }
                    for item in &skipped {
                        println!("skip {item} (exists and is not a symlink)");
                    }
                }
            }
            Some(SkillCommands::Uninstall(args)) => {
                let home = PathBuf::from(
                    std::env::var_os("HOME").ok_or(BusError::Invalid("HOME is not set".into()))?,
                );
                let dest_dir = args
                    .dir
                    .unwrap_or_else(|| home.join(".agents/skills/buslet"));
                let dest_canon = fs::canonicalize(&dest_dir).ok();
                let mut unlinked = Vec::new();
                let mut skipped = Vec::new();
                for cli_dir in [
                    home.join(".claude/skills"),
                    home.join(".codex/skills"),
                    home.join(".config/opencode/skills"),
                ] {
                    let target = cli_dir.join("buslet");
                    if target.is_symlink() {
                        let link_target = fs::read_link(&target)?;
                        let resolved = if link_target.is_absolute() {
                            link_target.clone()
                        } else {
                            cli_dir.join(&link_target)
                        };
                        let matches = link_target == dest_dir
                            || fs::canonicalize(&resolved).ok() == dest_canon
                            || resolved == dest_dir;
                        if matches {
                            fs::remove_file(&target)?;
                            unlinked.push(target.display().to_string());
                        } else {
                            skipped.push(target.display().to_string());
                        }
                    } else if target.exists() {
                        skipped.push(target.display().to_string());
                    }
                }
                let path = dest_dir.join("SKILL.md");
                let removed = if path.exists() {
                    fs::remove_file(&path)?;
                    true
                } else {
                    false
                };
                if dest_dir.is_dir()
                    && fs::read_dir(&dest_dir)
                        .map(|mut entries| entries.next().is_none())
                        .unwrap_or(false)
                {
                    let _ = fs::remove_dir(&dest_dir);
                }
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "path": path.display().to_string(),
                        "removed": removed,
                        "unlinked": unlinked,
                        "skipped": skipped
                    }));
                } else if removed {
                    println!("removed {}", path.display());
                    for link in &unlinked {
                        println!("unlinked {link}");
                    }
                    for item in &skipped {
                        println!("skip {item} (not a buslet skill symlink)");
                    }
                } else {
                    println!("not installed: {}", path.display());
                    for link in &unlinked {
                        println!("unlinked {link}");
                    }
                    for item in &skipped {
                        println!("skip {item} (not a buslet skill symlink)");
                    }
                }
            }
            _ => {
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "name": "buslet",
                        "content": SKILL_MD
                    }));
                } else {
                    print!("{SKILL_MD}");
                }
            }
        },
        Commands::Task(args) => match args.command {
            TaskCommands::Create(args) => {
                let args = *args;
                if args.body_file.as_deref() == Some(std::path::Path::new("-"))
                    && args.meta_file.as_deref() == Some(std::path::Path::new("-"))
                {
                    return Err(BusError::Usage(
                        "only one of --body-file and --meta-file may use stdin".into(),
                    ));
                }
                let runner = args.runner;
                validate_runner(&runner)?;
                if args.run {
                    require_trusted(args.trusted)?;
                }
                let max_running = args
                    .max_running
                    .unwrap_or_else(|| env_limit("BUS_MAX_RUNNERS_PER_AGENT", 16));
                let max_total = args
                    .max_total
                    .unwrap_or_else(|| env_limit("BUS_MAX_RUNNERS", 32));
                let should_run = args.run
                    && !args.no_run
                    && runner != "none"
                    && std::env::var_os("BUS_NO_RUN").is_none();
                let run_cwd = match args.cwd {
                    Some(cwd) => Some(resolve_runner_cwd(Some(cwd))?),
                    None => None,
                };
                let task_cwd = run_cwd.clone().or_else(|| std::env::current_dir().ok());
                let (timeout_soft, timeout_hard, timeout_grace) = resolve_timeout_config(
                    args.timeout,
                    args.hard_timeout,
                    args.timeout_grace,
                    None,
                    None,
                    None,
                )?;
                let agent = required_agent(args.agent)?;
                let spec = read_optional_body(args.body, args.body_file)?;
                let meta = read_meta(args.meta, args.meta_file)?;
                let task = store.task_create_with_config(
                    &TaskCreateReq {
                        created_by: agent,
                        owner: args.owner,
                        title: args.title,
                        spec,
                        meta,
                        thread_id: args.thread,
                        priority: args.priority,
                        due_in: args.due_in,
                        dedupe_key: args.dedupe_key,
                        model: args.model,
                        execution_id: args.execution,
                    },
                    &TaskCreateConfig {
                        runner: Some(runner.clone()),
                        cwd: task_cwd.as_ref().map(|path| path.display().to_string()),
                        lease_secs: Some(args.lease),
                        timeout_secs: timeout_soft,
                        timeout_grace_secs: timeout_grace,
                        hard_timeout_secs: timeout_hard,
                    },
                )?;
                let run = if task.already {
                    let existing = &task.task;
                    let resumable = should_run && existing.state == "ready";
                    if resumable {
                        let existing_runner =
                            existing.runner.clone().unwrap_or_else(|| runner.clone());
                        let existing_cwd = existing
                            .cwd
                            .as_ref()
                            .map(PathBuf::from)
                            .or_else(|| run_cwd.clone())
                            .unwrap_or_else(|| {
                                std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
                            });
                        let existing_lease = existing
                            .lease_secs
                            .map(|secs| secs as u64)
                            .unwrap_or(args.lease);
                        let (existing_timeout, existing_hard, existing_timeout_grace) =
                            resolve_timeout_config(
                                args.timeout,
                                args.hard_timeout,
                                args.timeout_grace,
                                existing.timeout_secs.map(|secs| secs as u64),
                                existing.hard_timeout_secs.map(|secs| secs as u64),
                                existing.timeout_grace_secs.map(|secs| secs as u64),
                            )?;
                        match start_task_runner(
                            &store,
                            existing,
                            None,
                            &existing_runner,
                            &existing_cwd,
                            existing_lease,
                            existing_timeout,
                            existing_hard,
                            existing_timeout_grace,
                            max_running,
                            max_total,
                        ) {
                            Ok(run) => run,
                            Err(BusError::ConcurrencyLimit(message)) => {
                                let _ = store.set_task_run_state(
                                    &existing.id,
                                    Some("concurrency_limit"),
                                    Some(&message),
                                );
                                json!({
                                    "started": false,
                                    "reason": "concurrency_limit",
                                    "error": message,
                                    "limits": {"per_agent": max_running, "total": max_total}
                                })
                            }
                            Err(error) => {
                                let _ = store.set_task_run_state(
                                    &existing.id,
                                    Some("runner_start_failed"),
                                    Some(&error.to_string()),
                                );
                                json!({"started": false, "error": error.to_string()})
                            }
                        }
                    } else {
                        json!({"started": false, "reason": "already_exists"})
                    }
                } else if !should_run {
                    let reason = if !args.run || args.no_run {
                        "no_run"
                    } else if runner == "none" {
                        "runner_none"
                    } else {
                        "env_no_run"
                    };
                    let _ = store.set_task_run_state(&task.task.id, Some(reason), None);
                    json!({"started": false, "reason": reason})
                } else {
                    let cwd = run_cwd
                        .clone()
                        .map(Ok)
                        .unwrap_or_else(|| resolve_runner_cwd(None))?;
                    match start_task_runner(
                        &store,
                        &task.task,
                        None,
                        &runner,
                        &cwd,
                        args.lease,
                        timeout_soft,
                        timeout_hard,
                        timeout_grace,
                        max_running,
                        max_total,
                    ) {
                        Ok(run) => run,
                        Err(BusError::ConcurrencyLimit(message)) => {
                            let _ = store.set_task_run_state(
                                &task.task.id,
                                Some("concurrency_limit"),
                                Some(&message),
                            );
                            json!({
                                "started": false,
                                "reason": "concurrency_limit",
                                "error": message,
                                "limits": {"per_agent": max_running, "total": max_total}
                            })
                        }
                        Err(error) => {
                            let _ = store.set_task_run_state(
                                &task.task.id,
                                Some("runner_start_failed"),
                                Some(&error.to_string()),
                            );
                            json!({"started": false, "error": error.to_string()})
                        }
                    }
                };
                let task_view = store
                    .task_show(&task.task.id)
                    .map(|show| show.task)
                    .unwrap_or_else(|_| task.task.clone());
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "task": task_view,
                        "already": task.already,
                        "run": run
                    }));
                } else if task.already {
                    println!("already created task {}", task_view.id);
                    if run["started"].as_bool() == Some(true) {
                        println!(
                            "started {} pid={} dispatch={} log={}",
                            run["runner"].as_str().unwrap_or("-"),
                            run["pid"],
                            run["dispatch_id"].as_str().unwrap_or("-"),
                            run["log"].as_str().unwrap_or("-")
                        );
                    }
                } else {
                    println!("created task {} ({})", task_view.id, task_view.state);
                    if run["started"].as_bool() == Some(true) {
                        println!(
                            "started {} pid={} dispatch={} log={}",
                            run["runner"].as_str().unwrap_or("-"),
                            run["pid"],
                            run["dispatch_id"].as_str().unwrap_or("-"),
                            run["log"].as_str().unwrap_or("-")
                        );
                    } else if let Some(error) = run["error"].as_str() {
                        eprintln!("bus: warning: runner not started: {error}");
                    } else {
                        println!(
                            "queued (start with: bus task run {} --trusted)",
                            task_view.id
                        );
                    }
                }
            }
            TaskCommands::Exec(args) => {
                require_trusted(args.trusted)?;
                let agent = required_agent(args.agent)?;
                validate_runner(&args.runner)?;
                if args.runner == "none" {
                    return Err(BusError::Usage(
                        "runner none cannot be executed; use opencode|claude|codex".into(),
                    ));
                }
                let cwd = resolve_runner_cwd(args.cwd)?;
                run_task_with_runner(
                    &store,
                    &args.dispatch,
                    &agent,
                    &args.runner,
                    &cwd,
                    args.lease,
                    args.log.as_deref(),
                    args.timeout,
                    args.hard_timeout,
                    args.timeout_grace,
                )?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "dispatch_id": args.dispatch,
                        "state": "completed"
                    }));
                } else {
                    println!("executed {}", args.dispatch);
                }
            }
            TaskCommands::List(args) => {
                let created_after = match &args.since {
                    Some(since) => Some(buslet::now_ms() - parse_since(since)? as i64 * 1000),
                    None => None,
                };
                let states = if args.active {
                    vec!["ready".to_string(), "dispatched".to_string()]
                } else {
                    args.state
                };
                let page = store.task_list_page(&TaskListFilter {
                    agent: args.agent,
                    states,
                    created_after,
                    execution_id: args.execution,
                    limit: args.limit,
                    offset: args.offset,
                })?;
                let processes = scan_runner_processes(&store);
                let mut task_values: Vec<serde_json::Value> = page
                    .tasks
                    .iter()
                    .map(|task| enrich_task_json(task, &processes))
                    .collect();
                if args.compact {
                    for value in &mut task_values {
                        if let Some(obj) = value.as_object_mut() {
                            obj.remove("spec");
                            obj.remove("result");
                            obj.remove("last_error");
                            obj.remove("meta");
                            // The latest dispatch keeps its own copy of the
                            // result/note; leaving those in keeps the payload.
                            if let Some(dispatch) = obj
                                .get_mut("dispatch")
                                .and_then(serde_json::Value::as_object_mut)
                            {
                                dispatch.remove("result");
                                dispatch.remove("note");
                            }
                        }
                    }
                }
                let has_more = (args.offset as i64 + page.tasks.len() as i64) < page.total;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "count": page.tasks.len(),
                        "total": page.total,
                        "offset": args.offset,
                        "has_more": has_more,
                        "next_offset": if has_more { Some(args.offset + page.tasks.len() as u32) } else { None },
                        "tasks": task_values
                    }));
                } else if page.tasks.is_empty() {
                    println!("no tasks (total {})", page.total);
                } else {
                    for task in &page.tasks {
                        print_task_line(task);
                    }
                    println!(
                        "total={} offset={} shown={} has_more={}",
                        page.total,
                        args.offset,
                        page.tasks.len(),
                        has_more
                    );
                }
            }
            TaskCommands::Show(args) => {
                let show = store.task_show(&args.id)?;
                let processes = scan_runner_processes(&store);
                let task_value = enrich_task_json(&show.task, &processes);
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "task": task_value,
                        "dispatches": show.dispatches,
                        "messages": show.messages
                    }));
                } else {
                    print_task_detail(&show.task);
                    if let Some(dispatch) = &show.task.dispatch {
                        let alive = dispatch_runner_alive(dispatch, processes.get(&dispatch.id));
                        println!(
                            "alive: {} lease_until: {} log: {}",
                            alive,
                            dispatch.lease_until,
                            dispatch.log_path.as_deref().unwrap_or("-")
                        );
                    }
                    if show.dispatches.is_empty() {
                        println!("dispatches: none");
                    } else {
                        println!("dispatches:");
                        for dispatch in &show.dispatches {
                            println!(
                                "  {} {} {} lease_until={} {}",
                                dispatch.id,
                                escape_control(&dispatch.agent),
                                dispatch.state,
                                dispatch.lease_until,
                                escape_control(dispatch.note.as_deref().unwrap_or(""))
                            );
                        }
                    }
                    if show.messages.is_empty() {
                        println!("messages: none");
                    } else {
                        println!("messages:");
                        for message in &show.messages {
                            println!(
                                "  [{}] {} {} -> {} {} task={}",
                                message.seq,
                                escape_control(&message.id),
                                escape_control(&message.from_agent),
                                escape_control(&message.to_agent),
                                message.state,
                                message.task_id.as_deref().unwrap_or("-")
                            );
                        }
                    }
                }
            }
            TaskCommands::Claim(args) => {
                let agent = required_agent(args.agent)?;
                let claims = store.task_claim(&TaskClaimQuery {
                    agent,
                    limit: args.limit,
                    lease_secs: args.lease,
                    wait_secs: args.wait,
                })?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "count": claims.len(),
                        "claims": claims
                    }));
                } else if claims.is_empty() {
                    println!("no tasks");
                } else {
                    for claim in &claims {
                        println!(
                            "claimed task {} dispatch {} lease_until={}",
                            claim.task.id, claim.dispatch_id, claim.lease_until
                        );
                    }
                }
            }
            TaskCommands::Heartbeat(args) => {
                let agent = required_agent(args.agent)?;
                let (task_id, dispatch_id) = resolve_task_dispatch(&store, args.id, args.dispatch)?;
                let outcome = store.task_heartbeat(&task_id, &agent, &dispatch_id, args.lease)?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "task_id": outcome.task_id,
                        "dispatch_id": outcome.dispatch_id,
                        "lease_until": outcome.lease_until
                    }));
                } else {
                    println!(
                        "heartbeat {} dispatch {} lease_until={}",
                        outcome.task_id, outcome.dispatch_id, outcome.lease_until
                    );
                }
            }
            TaskCommands::Retry(args) => {
                if args.run {
                    require_trusted(args.trusted)?;
                }
                let agent = required_agent(args.agent)?;
                let outcome = store.task_retry(&args.id, &agent)?;
                let mut run = json!({"started": false, "reason": "not_requested"});
                if args.run && outcome.state == "ready" {
                    let show = store.task_show(&outcome.id)?;
                    let task = show.task;
                    let runner = task
                        .runner
                        .clone()
                        .unwrap_or_else(|| "opencode".to_string());
                    if runner == "none" {
                        run = json!({"started": false, "reason": "runner_none"});
                    } else {
                        let cwd = task.cwd.as_ref().map(PathBuf::from).unwrap_or_else(|| {
                            std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
                        });
                        let lease = task
                            .lease_secs
                            .map(|secs| secs as u64)
                            .unwrap_or(DEFAULT_LEASE_SECS);
                        let timeout = task.timeout_secs.map(|secs| secs as u64);
                        let hard_timeout = task.hard_timeout_secs.map(|secs| secs as u64);
                        let timeout_grace = task.timeout_grace_secs.map(|secs| secs as u64);
                        let max_running = env_limit("BUS_MAX_RUNNERS_PER_AGENT", 16);
                        let max_total = env_limit("BUS_MAX_RUNNERS", 32);
                        match start_task_runner(
                            &store,
                            &task,
                            None,
                            &runner,
                            &cwd,
                            lease,
                            timeout,
                            hard_timeout,
                            timeout_grace,
                            max_running,
                            max_total,
                        ) {
                            Ok(value) => run = value,
                            Err(error) => {
                                let _ = store.set_task_run_state(
                                    &task.id,
                                    Some("runner_start_failed"),
                                    Some(&error.to_string()),
                                );
                                run = json!({"started": false, "error": error.to_string()});
                            }
                        }
                    }
                }
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "id": outcome.id,
                        "state": outcome.state,
                        "already": outcome.already,
                        "run": run
                    }));
                } else if outcome.already {
                    println!("already ready {}", outcome.id);
                } else {
                    println!("retry ready {}", outcome.id);
                }
                if run["started"].as_bool() == Some(true) {
                    println!(
                        "started {} pid={} dispatch={}",
                        run["runner"].as_str().unwrap_or("-"),
                        run["pid"],
                        run["dispatch_id"].as_str().unwrap_or("-")
                    );
                } else if let Some(error) = run["error"].as_str() {
                    eprintln!("bus: warning: runner not started: {error}");
                }
            }
            TaskCommands::Assign(args) => {
                let agent = required_agent(args.agent)?;
                let task =
                    store.task_assign(&args.id, &agent, args.owner.as_deref(), args.clear_owner)?;
                if json_mode {
                    print_json(&json!({"ok": true, "task": task}));
                } else {
                    println!(
                        "assigned {} owner={}",
                        task.id,
                        task.owner.as_deref().unwrap_or("-")
                    );
                }
            }
            TaskCommands::Done(args) => {
                let agent = required_agent(args.agent)?;
                let result = read_optional_body(args.body, args.body_file)?;
                let (task_id, dispatch_id) = resolve_task_dispatch(&store, args.id, args.dispatch)?;
                let outcome = store.task_done(&TaskDoneReq {
                    task_id,
                    agent,
                    dispatch_id,
                    result,
                })?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "id": outcome.id,
                        "state": outcome.state,
                        "dispatch_id": outcome.dispatch_id,
                        "already": outcome.already
                    }));
                } else if outcome.already {
                    println!("already completed {}", outcome.id);
                } else {
                    println!("completed {}", outcome.id);
                }
            }
            TaskCommands::Fail(args) => {
                let agent = required_agent(args.agent)?;
                let (task_id, dispatch_id) = resolve_task_dispatch(&store, args.id, args.dispatch)?;
                let outcome = store.task_fail_with_kill(
                    &task_id,
                    &agent,
                    &dispatch_id,
                    args.reason.as_deref(),
                )?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "id": outcome.id,
                        "state": outcome.state,
                        "dispatch_id": outcome.dispatch_id,
                        "already": outcome.already
                    }));
                } else if outcome.already {
                    println!("already failed {}", outcome.id);
                } else {
                    println!("failed {}", outcome.id);
                }
            }
            TaskCommands::Release(args) => {
                let agent = required_agent(args.agent)?;
                let (task_id, dispatch_id) = resolve_task_dispatch(&store, args.id, args.dispatch)?;
                let outcome = store.task_release(&TaskReleaseReq {
                    task_id,
                    agent,
                    dispatch_id,
                    retry: args.retry,
                    blocked: args.blocked,
                    reason: args.reason,
                })?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "id": outcome.id,
                        "state": outcome.state,
                        "dispatch_id": outcome.dispatch_id,
                        "already": outcome.already
                    }));
                } else {
                    println!("{} {}", outcome.state, outcome.id);
                }
            }
            TaskCommands::Cancel(args) => {
                let agent = required_agent(args.agent)?;
                let outcome = store.task_cancel(&args.id, &agent, args.reason.as_deref())?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "id": outcome.id,
                        "state": outcome.state,
                        "dispatch_id": outcome.dispatch_id,
                        "already": outcome.already
                    }));
                } else if outcome.already {
                    println!("already canceled {}", outcome.id);
                } else {
                    println!("canceled {}", outcome.id);
                }
            }
            TaskCommands::Run(args) => {
                if args.id.is_some() && args.ready {
                    return Err(BusError::Usage(
                        "task run <id> and --ready are mutually exclusive".into(),
                    ));
                }
                require_trusted(args.trusted)?;
                let max_running = args
                    .max_running
                    .unwrap_or_else(|| env_limit("BUS_MAX_RUNNERS_PER_AGENT", 16));
                let max_total = args
                    .max_total
                    .unwrap_or_else(|| env_limit("BUS_MAX_RUNNERS", 32));
                if let Some(id) = args.id {
                    let run = run_one_task(
                        &store,
                        &id,
                        args.agent,
                        args.runner,
                        args.cwd,
                        args.lease,
                        args.timeout,
                        args.hard_timeout,
                        args.timeout_grace,
                        max_running,
                        max_total,
                    )?;
                    if json_mode {
                        print_json(&json!({"ok": true, "run": run}));
                    } else {
                        println!(
                            "started {} pid={} dispatch={}",
                            run["runner"].as_str().unwrap_or("-"),
                            run["pid"],
                            run["dispatch_id"].as_str().unwrap_or("-")
                        );
                    }
                } else if args.ready {
                    let page = store.task_list_page(&TaskListFilter {
                        agent: args.agent,
                        states: vec!["ready".into()],
                        created_after: None,
                        execution_id: None,
                        limit: args.limit,
                        offset: 0,
                    })?;
                    let mut runs = Vec::new();
                    for task in &page.tasks {
                        match run_one_task(
                            &store,
                            &task.id,
                            None,
                            args.runner.clone(),
                            args.cwd.clone(),
                            args.lease,
                            args.timeout,
                            args.hard_timeout,
                            args.timeout_grace,
                            max_running,
                            max_total,
                        ) {
                            Ok(run) => runs.push(json!({"task_id": task.id, "run": run})),
                            Err(error) => {
                                runs.push(json!({"task_id": task.id, "error": error.to_string()}))
                            }
                        }
                    }
                    if json_mode {
                        print_json(&json!({
                            "ok": true,
                            "count": runs.len(),
                            "runs": runs
                        }));
                    } else if runs.is_empty() {
                        println!("no ready tasks");
                    } else {
                        for run in &runs {
                            println!(
                                "{} {}",
                                run["task_id"].as_str().unwrap_or("-"),
                                run["error"]
                                    .as_str()
                                    .map(|e| format!("error: {e}"))
                                    .or_else(|| run["run"]["dispatch_id"]
                                        .as_str()
                                        .map(|d| format!("dispatch {d}")))
                                    .unwrap_or_else(|| "started".into())
                            );
                        }
                    }
                } else {
                    return Err(BusError::Usage("task run requires <id> or --ready".into()));
                }
            }
            TaskCommands::Await(args) => {
                let (out, timed_out) = await_tasks(
                    &store,
                    &args.ids,
                    args.timeout,
                    args.interval_ms,
                    args.require_started,
                )?;
                if json_mode {
                    if timed_out {
                        print_json(&json!({
                            "ok": false,
                            "error": {
                                "code": "TIMEOUT",
                                "message": format!("timed out waiting for {:?}", args.ids),
                                "retryable": false
                            },
                            "timed_out": true,
                            "tasks": out["tasks"]
                        }));
                    } else {
                        print_json(&out);
                    }
                } else {
                    for task in out["tasks"].as_array().into_iter().flatten() {
                        println!(
                            "{} {}",
                            task["id"].as_str().unwrap_or("-"),
                            task["state"].as_str().unwrap_or("-")
                        );
                    }
                    if timed_out {
                        println!("timed out");
                    }
                }
                if timed_out {
                    std::process::exit(4);
                }
            }
            TaskCommands::Result(args) => {
                let show = store.task_show(&args.id)?;
                let log = task_log_text(&store, &show.task, args.tail, false)
                    .unwrap_or_else(|_| json!({}));
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "task_id": show.task.id,
                        "state": show.task.state,
                        "result": show.task.result,
                        "log": log
                    }));
                } else {
                    println!("state: {}", show.task.state);
                    let tail = log["tail"].as_str().unwrap_or("");
                    let has_tail = !tail.is_empty();
                    if let Some(result) = &show.task.result {
                        // The result embeds the runner output tail; avoid
                        // printing the same lines twice when a log tail is shown.
                        let display = if has_tail {
                            result
                                .split_once("\n--- output tail ---\n")
                                .map(|(prefix, _)| prefix)
                                .unwrap_or(result.as_str())
                        } else {
                            result.as_str()
                        };
                        println!("result:\n{}", escape_control(display));
                    } else {
                        println!("result: (none)");
                    }
                    if has_tail {
                        println!("log tail:\n{tail}");
                    }
                }
            }
            TaskCommands::Log(args) => {
                if args.follow {
                    if json_mode {
                        return Err(BusError::Usage(
                            "--follow cannot be combined with --json; use a snapshot with --json or plain --follow"
                                .into(),
                        ));
                    }
                    print_task_log_follow(&store, &args.id, args.tail, args.raw)?;
                } else {
                    let show = store.task_show(&args.id)?;
                    let log = task_log_text(&store, &show.task, args.tail, args.raw)?;
                    if json_mode {
                        print_json(&json!({"ok": true, "task_id": show.task.id, "log": log}));
                    } else {
                        println!("{}", log["tail"].as_str().unwrap_or(""));
                    }
                }
            }
        },
        Commands::Runner(args) => match args.command {
            RunnerCommands::List => {
                let rows = runner_snapshot(&store)?;
                let runners: Vec<_> = rows.iter().map(runner_row_json).collect();
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "count": runners.len(),
                        "runners": runners
                    }));
                } else if rows.is_empty() {
                    println!("no active runners");
                } else {
                    for row in &rows {
                        let pid = row
                            .process
                            .as_ref()
                            .map(|p| p.pid.to_string())
                            .or_else(|| row.dispatch.runner_pid.map(|pid| pid.to_string()))
                            .unwrap_or_else(|| "-".into());
                        println!(
                            "task {} {} dispatch {} agent={} model={} runner={} pid={} alive={} orphan={} lease_until={} log={}",
                            row.task_id,
                            row.task_state,
                            row.dispatch.id,
                            escape_control(&row.dispatch.agent),
                            escape_control(row.model.as_deref().unwrap_or("-")),
                            escape_control(
                                row.process
                                    .as_ref()
                                    .map(|p| p.runner.as_str())
                                    .or(row.dispatch.runner.as_deref())
                                    .unwrap_or("-")
                            ),
                            pid,
                            runner_row_alive(row),
                            row.orphan,
                            row.dispatch.lease_until,
                            escape_control(
                                row.process
                                    .as_ref()
                                    .and_then(|p| p.log.as_deref())
                                    .or(row.dispatch.log_path.as_deref())
                                    .unwrap_or("-")
                            )
                        );
                    }
                }
            }
            RunnerCommands::Kill(args) => {
                if args.dispatch.is_none() && !args.all {
                    return Err(BusError::Usage(
                        "runner kill requires <dispatch> or --all".into(),
                    ));
                }
                if args.dispatch.is_some() && args.all {
                    return Err(BusError::Usage(
                        "--all and <dispatch> are mutually exclusive".into(),
                    ));
                }
                if args.grace > 30 {
                    return Err(BusError::Invalid("grace must be 0..=30 seconds".into()));
                }
                let mut rows = runner_snapshot(&store)?;
                if let Some(wanted) = args.dispatch.as_deref() {
                    // A single-dispatch kill must never fall through to the
                    // whole snapshot: that would stop every live runner.
                    if let Some(position) = rows.iter().position(|row| row.dispatch.id == wanted) {
                        let row = rows.remove(position);
                        rows.clear();
                        rows.push(row);
                    } else if let Some(dispatch) = store.dispatch(wanted)? {
                        let show = store.task_show(&dispatch.task_id)?;
                        rows.clear();
                        rows.push(RunnerRow {
                            task_id: show.task.id.clone(),
                            title: show.task.title.clone(),
                            task_state: show.task.state.clone(),
                            model: show.task.model.clone(),
                            orphan: false,
                            dispatch: buslet::DispatchView::from(&dispatch),
                            process: None,
                        });
                    } else {
                        return Err(BusError::NotFound(wanted.to_string()));
                    }
                }
                if args.dry_run {
                    let runners: Vec<_> = rows.iter().map(runner_row_json).collect();
                    if json_mode {
                        print_json(&json!({
                            "ok": true,
                            "dry_run": true,
                            "count": runners.len(),
                            "runners": runners
                        }));
                    } else if rows.is_empty() {
                        println!("no active runners");
                    } else {
                        for row in &rows {
                            println!(
                                "would kill dispatch={} task={} agent={} pid={}",
                                row.dispatch.id,
                                row.task_id,
                                row.dispatch.agent,
                                row.process
                                    .as_ref()
                                    .map(|p| p.pid.to_string())
                                    .or_else(|| row.dispatch.runner_pid.map(|pid| pid.to_string()))
                                    .unwrap_or_else(|| "-".into())
                            );
                        }
                    }
                    return Ok(());
                }
                let mut killed = Vec::new();
                for row in &rows {
                    let persisted_pgid = row
                        .dispatch
                        .runner_pgid
                        .and_then(|pgid| u32::try_from(pgid).ok())
                        .filter(|pgid| *pgid > 1);
                    let process_pid = row.process.as_ref().map(|process| process.pid);
                    let suspected_alive = process_pid.is_some() || persisted_pgid.is_some();
                    // Mark the task failed before signalling the process. This
                    // gives the kill reason a stable result and prevents the
                    // supervisor's exit handler from overwriting it.
                    let abort = store.task_abort_dispatch(
                        &row.dispatch.id,
                        if suspected_alive {
                            "killed by bus runner kill"
                        } else {
                            "runner process not running"
                        },
                    );
                    let (task_aborted, abort_error) = match abort {
                        Ok(task_id) => (task_id.is_some(), None),
                        Err(error) => (false, Some(error.to_string())),
                    };
                    let mut pids = Vec::new();
                    // Only trust the persisted PGID while this dispatch is
                    // still the active one. For an orphan/old dispatch, kill
                    // only the pid verified by the /proc scan.
                    if task_aborted && let Some(pgid) = persisted_pgid {
                        pids.push(pgid);
                    }
                    if let Some(pid) = process_pid
                        && !pids.contains(&pid)
                    {
                        pids.push(pid);
                    }
                    let mut signal = "NONE";
                    let mut error = None;
                    for pid in &pids {
                        match kill_runner(*pid, args.grace) {
                            Ok("KILL") => signal = "KILL",
                            Ok("TERM") if signal != "KILL" => signal = "TERM",
                            Ok(_) => {}
                            Err(err) => {
                                signal = "ERROR";
                                error = Some(err.to_string());
                            }
                        }
                    }
                    let alive_after = pids.iter().any(|pid| group_or_pid_alive(*pid));
                    killed.push(json!({
                        "task_id": row.task_id,
                        "dispatch_id": row.dispatch.id,
                        "agent": row.dispatch.agent,
                        "runner": row.process.as_ref().map(|p| p.runner.clone()).or_else(|| row.dispatch.runner.clone()),
                        "pid": pids.first(),
                        "pids": pids,
                        "alive": alive_after,
                        "signal": signal,
                        "task_aborted": task_aborted,
                        "error": error,
                        "abort_error": abort_error
                    }));
                }
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "dry_run": false,
                        "count": killed.len(),
                        "killed": killed
                    }));
                } else if killed.is_empty() {
                    println!("no active runners");
                } else {
                    for kill in &killed {
                        println!(
                            "{} dispatch={} task={} signal={}",
                            kill["alive"].as_bool().unwrap_or(false),
                            kill["dispatch_id"].as_str().unwrap_or("-"),
                            kill["task_id"].as_str().unwrap_or("-"),
                            kill["signal"].as_str().unwrap_or("-")
                        );
                    }
                }
            }
        },
        Commands::Execution(args) => match args.command {
            ExecutionCommands::Create(args) => {
                let agent = required_agent(args.agent)?;
                let execution =
                    store.execution_create(&agent, &args.title, args.note.as_deref())?;
                if json_mode {
                    print_json(&json!({ "ok": true, "execution": execution }));
                } else {
                    println!("created execution {}", execution.id);
                }
            }
            ExecutionCommands::Show(args) => {
                // Without an ID, show the batch the caller most likely means:
                // the newest one.
                let id = match args.id {
                    Some(id) => id,
                    None => {
                        store
                            .latest_execution()?
                            .ok_or_else(|| {
                                BusError::NotFound(
                                    "no execution yet (start one with `bus execution create`)"
                                        .into(),
                                )
                            })?
                            .id
                    }
                };
                let summary = store.execution_summary(&id)?;
                let processes = scan_runner_processes(&store);
                let agents: Vec<serde_json::Value> = summary
                    .agents
                    .iter()
                    .map(|agent| execution_agent_json(agent, &processes))
                    .collect();
                if json_mode {
                    let task_count: i64 = summary.tasks.values().sum();
                    print_json(&json!({
                        "ok": true,
                        "execution": summary.execution,
                        "tasks": summary.tasks,
                        "task_count": task_count,
                        "agents": agents,
                        "agent_count": summary.agents.len(),
                        "messages": summary.message_count,
                        "finished": summary.finished,
                        "last_activity_at": summary.last_activity_at,
                    }));
                } else {
                    print_execution_summary(&summary, &agents);
                }
            }
            ExecutionCommands::List(args) => {
                let rows = store.execution_list(args.limit)?;
                if json_mode {
                    let executions: Vec<serde_json::Value> = rows
                        .iter()
                        .map(|row| {
                            json!({
                                "id": row.execution.id,
                                "title": row.execution.title,
                                "created_at": row.execution.created_at,
                                "created_by": row.execution.created_by,
                                "note": row.execution.note,
                                "tasks": row.tasks,
                                "task_count": row.tasks.values().sum::<i64>(),
                                "agents": row.agent_count,
                                "messages": row.message_count,
                                "finished": row.finished,
                                "last_activity_at": row.last_activity_at,
                            })
                        })
                        .collect();
                    print_json(&json!({
                        "ok": true,
                        "count": rows.len(),
                        "executions": executions
                    }));
                } else if rows.is_empty() {
                    println!("no executions");
                } else {
                    println!(
                        "{:<28} {:<9} {:>6} {:>7} {:<8} {:<9} TITLE",
                        "EXECUTION", "CREATED", "AGENTS", "TASKS", "STATE", "ACTIVITY"
                    );
                    for row in &rows {
                        let total = row.tasks.values().sum::<i64>();
                        let open = row.tasks.get("ready").copied().unwrap_or(0)
                            + row.tasks.get("dispatched").copied().unwrap_or(0);
                        println!(
                            "{:<28} {:<9} {:>6} {:>7} {:<8} {:<9} {}",
                            row.execution.id,
                            ago_ms(time_ms(&row.execution.created_at)),
                            row.agent_count,
                            format!("{}/{}", total - open, total),
                            if row.finished { "finished" } else { "running" },
                            ago_ms(row.last_activity_at.as_deref().and_then(time_ms)),
                            one_line(&row.execution.title, 60)
                        );
                    }
                }
            }
        },
        Commands::Group(args) => match args.command {
            GroupCommands::Add(args) => {
                let changed = store.group_add(&args.name, &args.agents)?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "group": args.name,
                        "added": changed
                    }));
                } else {
                    println!("group {}: added {}", args.name, changed);
                }
            }
            GroupCommands::Remove(args) => {
                let changed = store.group_remove(&args.name, &args.agents)?;
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "group": args.name,
                        "removed": changed
                    }));
                } else {
                    println!("group {}: removed {}", args.name, changed);
                }
            }
            GroupCommands::List => {
                let groups = store.group_list()?;
                if json_mode {
                    let rows: Vec<serde_json::Value> = groups
                        .iter()
                        .map(|group| {
                            json!({
                                "name": group.name,
                                "agent": group.agent,
                                "created_at": buslet::format_time(group.created_at)
                            })
                        })
                        .collect();
                    print_json(&json!({
                        "ok": true,
                        "count": rows.len(),
                        "groups": rows
                    }));
                } else if groups.is_empty() {
                    println!("no groups");
                } else {
                    for group in &groups {
                        println!("{} {}", group.name, group.agent);
                    }
                }
            }
        },
        Commands::Request(args) => {
            let agent = required_agent(args.agent)?;
            let body = read_body(args.body, args.body_file)?;
            let meta = read_meta(args.meta, None)?;
            let outcome = store.request(
                &SendReq {
                    agent,
                    to: args.to,
                    body,
                    thread_id: None,
                    task_id: args.task,
                    kind: args.kind,
                    priority: args.priority,
                    meta,
                    dedupe_key: None,
                    expires_in: None,
                    execution_id: args.execution,
                },
                args.timeout,
            )?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "request": outcome.request,
                    "reply": MessageView::from(&outcome.reply),
                    "warning": outcome.warning
                }));
            } else {
                println!("request {}", outcome.request.id);
                println!("reply {}:", outcome.reply.id);
                println!("{}", escape_control(&outcome.reply.body));
                if let Some(warning) = &outcome.warning {
                    eprintln!("bus: warning: {warning}");
                }
            }
        }
        Commands::Await(args) => {
            let agent = required_agent(args.agent)?;
            let reply = store.await_reply(&args.id, &agent, args.timeout)?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "reply": MessageView::from(&reply)
                }));
            } else {
                println!("reply {} from {}", reply.id, reply.from_agent);
                println!("{}", escape_control(&reply.body));
            }
        }
        Commands::Export(args) => {
            let data = store.export()?;
            let text = serde_json::to_string_pretty(&data)?;
            if let Some(path) = args.output {
                std::fs::write(&path, &text)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mut perms = std::fs::metadata(&path)?.permissions();
                    perms.set_mode(0o600);
                    std::fs::set_permissions(&path, perms)?;
                }
                if json_mode {
                    print_json(&json!({
                        "ok": true,
                        "path": path.display().to_string(),
                        "bytes": text.len()
                    }));
                } else {
                    println!("exported {} bytes to {}", text.len(), path.display());
                }
            } else {
                println!("{text}");
            }
        }
        Commands::Import(args) => {
            let raw = std::fs::read_to_string(&args.path)?;
            let data: buslet::ExportData = serde_json::from_str(&raw)?;
            let result = store.import(&data, args.force)?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "messages": result.messages,
                    "tasks": result.tasks,
                    "dispatches": result.dispatches,
                    "groups": result.groups,
                    "executions": result.executions
                }));
            } else {
                println!(
                    "imported messages={} tasks={} dispatches={} groups={} executions={}",
                    result.messages,
                    result.tasks,
                    result.dispatches,
                    result.groups,
                    result.executions
                );
            }
        }
        Commands::Backup(args) => {
            let bytes = store.backup(&args.path)?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "path": args.path.display().to_string(),
                    "bytes": bytes
                }));
            } else {
                println!("backup {} ({} bytes)", args.path.display(), bytes);
            }
        }
        Commands::Gc(args) => {
            let result = store.gc_with_options(&GcOptions {
                older_than_days: args.older_than_days,
                pending_older_than_days: args.pending_older_than_days,
                tasks_older_than_days: args.tasks_older_than_days,
                logs_older_than_days: args.logs_older_than_days,
                dry_run: args.dry_run,
                vacuum: args.vacuum,
            })?;
            if json_mode {
                print_json(&json!({
                    "ok": true,
                    "acked_deleted": result.acked_deleted,
                    "dead_deleted": result.dead_deleted,
                    "pending_deleted": result.pending_deleted,
                    "tasks_deleted": result.tasks_deleted,
                    "logs_deleted": result.logs_deleted,
                    "dry_run": result.dry_run,
                    "vacuumed": result.vacuumed
                }));
            } else {
                let verb = if result.dry_run {
                    "would delete"
                } else {
                    "deleted"
                };
                println!(
                    "{verb} acked={} dead={} pending={} tasks={} logs={} vacuumed={}",
                    result.acked_deleted,
                    result.dead_deleted,
                    result.pending_deleted,
                    result.tasks_deleted,
                    result.logs_deleted,
                    result.vacuumed
                );
            }
        }
        Commands::Doctor => {
            let report = store.doctor();
            if json_mode {
                print_json(&serde_json::to_value(&report)?);
            } else {
                println!(
                    "bus {} — {}",
                    report.version,
                    match report.ok {
                        Some(true) => "ok",
                        Some(false) => "FAILED",
                        None => "unknown",
                    }
                );
                for check in &report.checks {
                    println!(
                        "  {:<12} {:<5} {}",
                        check.name,
                        check.status,
                        check.detail.as_deref().unwrap_or("")
                    );
                }
            }
            if report.ok == Some(false) {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}

fn env_limit(name: &str, default: u32) -> u32 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(default)
}

/// Parse a `--since` window: `30s`, `5m`, `2h`, `3d`, or a bare number of seconds.
fn parse_since(value: &str) -> Result<u64, BusError> {
    const MAX: u64 = 86_400 * 3_650;
    let invalid = || {
        BusError::Invalid(
            "--since must be a duration such as 30s, 5m, 2h or 3d (a bare number is seconds, \
             at most 3650d)"
                .into(),
        )
    };
    let value = value.trim();
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let multiplier = match unit {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        _ => return Err(invalid()),
    };
    number
        .parse::<u64>()
        .ok()
        .filter(|seconds| *seconds > 0)
        .and_then(|seconds| seconds.checked_mul(multiplier))
        .filter(|seconds| *seconds <= MAX)
        .ok_or_else(invalid)
}

type TimeoutConfig = (Option<u64>, Option<u64>, Option<u64>);

fn resolve_timeout_config(
    soft_arg: Option<u64>,
    hard_arg: Option<u64>,
    grace_arg: Option<u64>,
    default_soft: Option<u64>,
    default_hard: Option<u64>,
    default_grace: Option<u64>,
) -> Result<TimeoutConfig, BusError> {
    let soft = match soft_arg {
        Some(0) => None,
        Some(value) => Some(value),
        None => default_soft,
    };
    let hard = match hard_arg {
        Some(0) => None,
        Some(value) => Some(value),
        None => default_hard,
    };
    if let (Some(soft), Some(hard)) = (soft, hard)
        && hard < soft
    {
        return Err(BusError::Invalid(
            "hard-timeout must be >= timeout (soft deadline)".into(),
        ));
    }
    let grace = if hard.is_some() {
        grace_arg.or(default_grace)
    } else {
        if grace_arg.is_some() {
            return Err(BusError::Usage(
                "--timeout-grace requires --hard-timeout".into(),
            ));
        }
        None
    };
    if let Some(grace) = grace
        && grace > 86_400
    {
        return Err(BusError::Invalid(
            "timeout-grace must be 0..=86400 seconds".into(),
        ));
    }
    Ok((soft, hard, grace))
}

fn validate_runner(runner: &str) -> Result<(), BusError> {
    match runner {
        "opencode" | "claude" | "codex" | "none" => Ok(()),
        other => Err(BusError::Usage(format!(
            "unknown runner {other}; use opencode|claude|codex|none"
        ))),
    }
}

fn validate_runner_lease(lease: u64) -> Result<(), BusError> {
    if !(10..=3600).contains(&lease) {
        return Err(BusError::Invalid(
            "runner lease must be 10..=3600 seconds".into(),
        ));
    }
    Ok(())
}

fn runner_bin(runner: &str) -> String {
    let env_name = match runner {
        "opencode" => "BUS_OPENCODE_BIN",
        "claude" => "BUS_CLAUDE_BIN",
        "codex" => "BUS_CODEX_BIN",
        _ => return runner.to_string(),
    };
    std::env::var(env_name).unwrap_or_else(|_| runner.to_string())
}

fn resolve_runner_cwd(cwd: Option<PathBuf>) -> Result<PathBuf, BusError> {
    let dir = match cwd {
        Some(path) => path,
        None => std::env::current_dir()
            .map_err(|e| BusError::Invalid(format!("cannot resolve current directory: {e}")))?,
    };
    let canonical = fs::canonicalize(&dir)
        .map_err(|e| BusError::Invalid(format!("runner cwd {}: {e}", dir.display())))?;
    if !canonical.is_dir() {
        return Err(BusError::Invalid(format!(
            "runner cwd is not a directory: {}",
            canonical.display()
        )));
    }
    Ok(canonical)
}

fn task_log_path(store: &Store, task_id: &str) -> Result<PathBuf, BusError> {
    let dir = store.logs_dir();
    fs::create_dir_all(&dir)
        .map_err(|e| BusError::Invalid(format!("create log directory {}: {e}", dir.display())))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
    }
    let dir = fs::canonicalize(&dir).unwrap_or(dir);
    Ok(dir.join(format!("{task_id}.log")))
}

fn open_task_log(path: &Path) -> Result<std::fs::File, BusError> {
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .map_err(|e| BusError::Invalid(format!("open log {}: {e}", path.display())))
}

fn task_prompt(task: &TaskView, dispatch_id: &str) -> String {
    let spec = task.spec.as_deref().unwrap_or("").trim();
    let header = format!(
        "Task: {}\nTask ID: {}\nDispatch ID: {}\n",
        task.title, task.id, dispatch_id
    );
    if spec.is_empty() {
        format!("{header}\nWhen done, return a concise summary.")
    } else {
        format!("{header}\n{spec}\n\nWhen done, return a concise summary.")
    }
}

fn build_runner_command(
    runner: &str,
    task: &TaskView,
    cwd: &Path,
) -> Result<(Command, String), BusError> {
    let prompt = task_prompt(
        task,
        task.dispatch.as_ref().map(|d| d.id.as_str()).unwrap_or("-"),
    );
    let mut command = Command::new(runner_bin(runner));
    command.current_dir(cwd).stdin(Stdio::piped());
    match runner {
        "opencode" => {
            command.args(["run", "--standalone", "--auto"]);
            if let Some(model) = task.model.as_deref() {
                command.arg("--model").arg(model);
            }
            // The title stays in the stdin prompt: argv is visible via ps and
            // /proc/<pid>/cmdline, so it must not carry task content.
        }
        "claude" => {
            command.arg("-p");
            if let Some(model) = task.model.as_deref() {
                command.arg("--model").arg(model);
            }
        }
        "codex" => {
            command.arg("exec");
            if let Some(model) = task.model.as_deref() {
                command.arg("--model").arg(model);
            }
            command.arg("--cd").arg(cwd);
            command.arg("-");
        }
        other => {
            return Err(BusError::Usage(format!(
                "runner {other} cannot be executed; use opencode|claude|codex"
            )));
        }
    }
    Ok((command, prompt))
}

fn release_claim(store: &Store, task_id: &str, agent: &str, dispatch_id: &str) {
    let _ = store.task_release(&TaskReleaseReq {
        task_id: task_id.to_string(),
        agent: agent.to_string(),
        dispatch_id: dispatch_id.to_string(),
        retry: true,
        blocked: false,
        reason: Some("runner failed to start".into()),
    });
}

#[allow(clippy::too_many_arguments)]
fn start_task_runner(
    store: &Store,
    task: &TaskView,
    agent_override: Option<&str>,
    runner: &str,
    cwd: &Path,
    lease: u64,
    timeout: Option<u64>,
    hard_timeout: Option<u64>,
    timeout_grace: Option<u64>,
    max_agent: u32,
    max_total: u32,
) -> Result<serde_json::Value, BusError> {
    validate_runner_lease(lease)?;
    validate_runner(runner)?;
    if runner == "none" {
        return Err(BusError::Usage(
            "runner none cannot be started; use opencode|claude|codex".into(),
        ));
    }
    if let Some(secs) = timeout
        && secs > 86_400
    {
        return Err(BusError::Invalid(
            "timeout must be 0..=86400 seconds".into(),
        ));
    }
    if let Some(secs) = hard_timeout
        && (secs == 0 || secs > 86_400)
    {
        return Err(BusError::Invalid(
            "hard-timeout must be 1..=86400 seconds".into(),
        ));
    }
    if let Some(secs) = timeout_grace
        && secs > 86_400
    {
        return Err(BusError::Invalid(
            "timeout-grace must be 0..=86400 seconds".into(),
        ));
    }
    if let (Some(soft), Some(hard)) = (timeout, hard_timeout)
        && hard < soft
    {
        return Err(BusError::Invalid(
            "hard-timeout must be >= timeout (soft deadline)".into(),
        ));
    }
    // Legacy rows may have a grace without a hard deadline; grace only applies
    // to the hard kill path now.
    let timeout_grace = if hard_timeout.is_some() {
        timeout_grace
    } else {
        None
    };
    let exe = std::env::current_exe()
        .map_err(|e| BusError::Invalid(format!("cannot locate bus binary: {e}")))?;
    let run_agent = agent_override
        .map(str::to_string)
        .or_else(|| task.owner.clone())
        .unwrap_or_else(|| task.created_by.clone());
    let claim = store.task_claim_one_limited(&task.id, &run_agent, lease, max_agent, max_total)?;
    let log = match task_log_path(store, &task.id) {
        Ok(path) => path,
        Err(e) => {
            release_claim(store, &task.id, &run_agent, &claim.dispatch_id);
            return Err(e);
        }
    };
    // The supervisor's stdout is only its `executed` line: keep it out of the
    // log so the log ends with the runner's own output. Its stderr (heartbeat
    // warnings, the failure reason) is part of the record and stays.
    let stderr = match open_task_log(&log) {
        Ok(file) => file,
        Err(e) => {
            release_claim(store, &task.id, &run_agent, &claim.dispatch_id);
            return Err(e);
        }
    };
    let mut command = Command::new(exe);
    command
        .arg("--db")
        .arg(store.path())
        .arg("task")
        .arg("exec")
        .arg(&claim.dispatch_id)
        .arg("--trusted")
        .arg("--agent")
        .arg(&run_agent)
        .arg("--runner")
        .arg(runner)
        .arg("--cwd")
        .arg(cwd)
        .arg("--lease")
        .arg(lease.to_string())
        .arg("--log")
        .arg(&log)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr);
    if let Some(secs) = timeout {
        command.arg("--timeout").arg(secs.to_string());
    }
    if let Some(secs) = hard_timeout {
        command.arg("--hard-timeout").arg(secs.to_string());
    }
    if let Some(secs) = timeout_grace {
        command.arg("--timeout-grace").arg(secs.to_string());
    }
    #[cfg(unix)]
    unsafe {
        use std::os::unix::process::CommandExt;
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let child = match command.spawn() {
        Ok(child) => child,
        Err(e) => {
            release_claim(store, &task.id, &run_agent, &claim.dispatch_id);
            let _ = store.set_task_run_state(
                &task.id,
                Some("runner_start_failed"),
                Some(&e.to_string()),
            );
            return Err(BusError::Invalid(format!("spawn runner: {e}")));
        }
    };
    if let Err(error) = store.set_dispatch_runner(
        &claim.dispatch_id,
        runner,
        Some(child.id()),
        Some(child.id()),
        timeout,
        timeout_grace,
        hard_timeout,
        Some(&log.display().to_string()),
    ) {
        let _ = kill_runner(child.id(), 2);
        // Give the task back to the queue: left alone it stays `dispatched`
        // with no runner until the lease expires. This also stops a runner the
        // supervisor managed to start and record before it was killed.
        release_claim(store, &task.id, &run_agent, &claim.dispatch_id);
        let _ = store.set_task_run_state(
            &task.id,
            Some("runner_start_failed"),
            Some(&error.to_string()),
        );
        return Err(error);
    }
    let _ = store.set_task_run_state(&task.id, Some("started"), None);
    Ok(json!({
        "started": true,
        "runner": runner,
        "agent": run_agent,
        "dispatch_id": claim.dispatch_id,
        "pid": child.id(),
        "log": log.display().to_string(),
        "timeout": timeout,
        "hard_timeout": hard_timeout,
        "timeout_grace": timeout_grace,
        "limits": {"per_agent": max_agent, "total": max_total}
    }))
}

fn read_log_tail(path: &Path, max_bytes: usize) -> String {
    let Ok(mut file) = fs::File::open(path) else {
        return String::new();
    };
    let Ok(len) = file.metadata().map(|meta| meta.len()) else {
        return String::new();
    };
    let start = len.saturating_sub(max_bytes as u64);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut raw = Vec::with_capacity(max_bytes.min(len as usize));
    if file.take(max_bytes as u64).read_to_end(&mut raw).is_err() {
        return String::new();
    }
    let text = String::from_utf8_lossy(&raw).into_owned();
    strip_ansi(&text)
}

fn strip_ansi(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    // CSI: parameters/intermediates, then one final byte.
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    // OSC: terminated by BEL or ST (ESC \).
                    while let Some(next) = chars.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some('P' | 'X' | '^' | '_') => {
                    chars.next();
                    // DCS/SOS/PM/APC: terminated by ST (ESC \).
                    while let Some(next) = chars.next() {
                        if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
            continue;
        }
        if ch.is_control() && ch != '\n' && ch != '\t' {
            continue;
        }
        out.push(ch);
    }
    out
}

fn tail_lines(text: &str, lines: usize) -> String {
    if lines == 0 {
        return String::new();
    }
    let mut collected: Vec<&str> = text.lines().collect();
    if collected.len() > lines {
        collected = collected.split_off(collected.len() - lines);
    }
    collected.join("\n")
}

#[allow(clippy::too_many_arguments)]
fn run_one_task(
    store: &Store,
    task_id: &str,
    agent_override: Option<String>,
    runner_override: Option<String>,
    cwd_override: Option<PathBuf>,
    lease_override: Option<u64>,
    timeout_override: Option<u64>,
    hard_timeout_override: Option<u64>,
    timeout_grace_override: Option<u64>,
    max_running: u32,
    max_total: u32,
) -> Result<serde_json::Value, BusError> {
    let show = store.task_show(task_id)?;
    let task = show.task;
    if task.state != "ready" {
        return Err(BusError::TaskState(task.state));
    }
    let agent = agent_override
        .or_else(|| task.owner.clone())
        .unwrap_or_else(|| task.created_by.clone());
    let runner = runner_override
        .or_else(|| task.runner.clone())
        .unwrap_or_else(|| "opencode".to_string());
    validate_runner(&runner)?;
    if runner == "none" {
        return Err(BusError::Usage(
            "runner none cannot be started; use opencode|claude|codex".into(),
        ));
    }
    let cwd = match cwd_override {
        Some(path) => resolve_runner_cwd(Some(path))?,
        None => match task.cwd.as_ref() {
            Some(path) => resolve_runner_cwd(Some(PathBuf::from(path)))?,
            None => resolve_runner_cwd(None)?,
        },
    };
    let lease = lease_override
        .or_else(|| task.lease_secs.map(|secs| secs as u64))
        .unwrap_or(DEFAULT_LEASE_SECS);
    let (timeout, hard_timeout, timeout_grace) = resolve_timeout_config(
        timeout_override,
        hard_timeout_override,
        timeout_grace_override,
        task.timeout_secs.map(|secs| secs as u64),
        task.hard_timeout_secs.map(|secs| secs as u64),
        task.timeout_grace_secs.map(|secs| secs as u64),
    )?;
    start_task_runner(
        store,
        &task,
        Some(agent.as_str()),
        &runner,
        &cwd,
        lease,
        timeout,
        hard_timeout,
        timeout_grace,
        max_running,
        max_total,
    )
    .inspect_err(|error| {
        let _ = store.set_task_run_state(
            &task.id,
            Some("runner_start_failed"),
            Some(&error.to_string()),
        );
    })
}

fn await_tasks(
    store: &Store,
    ids: &[String],
    timeout_secs: u64,
    interval_ms: u64,
    require_started: bool,
) -> Result<(serde_json::Value, bool), BusError> {
    if timeout_secs > 86_400 {
        return Err(BusError::Invalid(
            "timeout must be 0..=86400 seconds".into(),
        ));
    }
    if !(100..=60_000).contains(&interval_ms) {
        return Err(BusError::Usage("--interval-ms must be 100..=60000".into()));
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(timeout_secs);
    loop {
        let processes = scan_runner_processes(store);
        let mut values = Vec::new();
        let mut all_terminal = true;
        let mut not_started = Vec::new();
        for id in ids {
            let show = store.task_show(id)?;
            let terminal = matches!(
                show.task.state.as_str(),
                "completed" | "failed" | "canceled" | "blocked"
            );
            all_terminal &= terminal;
            // A task without any dispatch has never been started, so nothing
            // will finish it until someone runs it. Waiting is only pointless
            // when the caller asked for a runner (--require-started); queued
            // tasks may legitimately be picked up by another worker.
            if require_started && !terminal && show.task.dispatch.is_none() {
                not_started.push(id.as_str());
            }
            values.push(enrich_task_json(&show.task, &processes));
        }
        if all_terminal {
            return Ok((
                json!({"ok": true, "timed_out": false, "tasks": values}),
                false,
            ));
        }
        if !not_started.is_empty() {
            return Err(BusError::NotStarted(not_started.join(", ")));
        }
        if timeout_secs == 0 || std::time::Instant::now() >= deadline {
            return Ok((
                json!({"ok": true, "timed_out": true, "tasks": values}),
                true,
            ));
        }
        std::thread::sleep(Duration::from_millis(interval_ms));
    }
}

fn task_log_path_from_show(store: &Store, task: &TaskView) -> Option<PathBuf> {
    task.dispatch
        .as_ref()
        .and_then(|dispatch| dispatch.log_path.clone())
        .map(PathBuf::from)
        .or_else(|| task_log_path(store, &task.id).ok())
}

fn task_log_text(
    store: &Store,
    task: &TaskView,
    tail: usize,
    raw: bool,
) -> Result<serde_json::Value, BusError> {
    let path =
        task_log_path_from_show(store, task).ok_or_else(|| BusError::NoLog(task.id.clone()))?;
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(_) => return Err(BusError::NoLog(task.id.clone())),
    };
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let text = if raw { text } else { strip_ansi(&text) };
    let tail = tail_lines(&text, tail);
    Ok(json!({
        "log": path.display().to_string(),
        "tail": tail,
        "lines": tail.lines().count()
    }))
}

fn print_task_log_follow(
    store: &Store,
    task_id: &str,
    initial_tail: usize,
    raw: bool,
) -> Result<(), BusError> {
    let show = store.task_show(task_id)?;
    let path = task_log_path_from_show(store, &show.task)
        .ok_or_else(|| BusError::NoLog(task_id.to_string()))?;
    let mut offset = 0u64;
    if let Ok(meta) = fs::metadata(&path) {
        offset = meta.len();
        if initial_tail > 0 {
            let bytes = fs::read(&path)?;
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let text = if raw { text } else { strip_ansi(&text) };
            let tail = tail_lines(&text, initial_tail);
            if !tail.is_empty() {
                print!("{tail}");
                if !tail.ends_with('\n') {
                    println!();
                }
                let _ = std::io::stdout().flush();
            }
        }
    } else if task_is_terminal(&show.task.state) {
        return Err(BusError::NoLog(task_id.to_string()));
    }
    eprintln!(
        "bus: following {} (exits when the task finishes; Ctrl-C to stop)",
        path.display()
    );

    let mut pending: Vec<u8> = Vec::new();
    let mut terminal_since: Option<std::time::Instant> = None;
    loop {
        let show = store.task_show(task_id)?;
        let terminal = task_is_terminal(&show.task.state);
        let mut got_data = false;
        if let Ok(meta) = fs::metadata(&path) {
            let len = meta.len();
            if len < offset {
                offset = 0;
                pending.clear();
            }
            if len > offset {
                let mut file = fs::File::open(&path)?;
                file.seek(SeekFrom::Start(offset))?;
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                offset += bytes.len() as u64;
                pending.extend_from_slice(&bytes);
                got_data = true;
                loop {
                    match std::str::from_utf8(&pending) {
                        Ok(text) => {
                            let processed = if raw {
                                text.to_string()
                            } else {
                                strip_ansi(text)
                            };
                            print!("{processed}");
                            pending.clear();
                            break;
                        }
                        Err(err) => {
                            let valid = err.valid_up_to();
                            if valid > 0 {
                                let text = std::str::from_utf8(&pending[..valid]).unwrap_or("");
                                let processed = if raw {
                                    text.to_string()
                                } else {
                                    strip_ansi(text)
                                };
                                print!("{processed}");
                                pending.drain(..valid);
                            } else if let Some(invalid) = err.error_len() {
                                let lossy = String::from_utf8_lossy(&pending[..valid + invalid])
                                    .into_owned();
                                let processed = if raw { lossy } else { strip_ansi(&lossy) };
                                print!("{processed}");
                                pending.drain(..valid + invalid);
                            } else {
                                break;
                            }
                        }
                    }
                }
                let _ = std::io::stdout().flush();
            }
        }
        if terminal {
            let since = *terminal_since.get_or_insert_with(std::time::Instant::now);
            if since.elapsed() >= Duration::from_millis(250) && !got_data {
                break;
            }
        } else {
            terminal_since = None;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !pending.is_empty() {
        let trailing = String::from_utf8_lossy(&pending);
        let processed = if raw {
            trailing.into_owned()
        } else {
            strip_ansi(&trailing)
        };
        print!("{processed}");
    }
    let _ = std::io::stdout().flush();
    Ok(())
}

fn time_ms(value: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|time| time.timestamp_millis())
}

/// Soft and hard deadlines of a dispatch in epoch milliseconds, counted from
/// when it was created.
fn dispatch_deadlines(dispatch: &buslet::DispatchView, now: i64) -> (Option<i64>, Option<i64>) {
    let created = time_ms(&dispatch.created_at).unwrap_or(now);
    (
        dispatch.timeout_secs.map(|secs| created + secs * 1000),
        dispatch.hard_timeout_secs.map(|secs| created + secs * 1000),
    )
}

/// The last non-empty line of a runner log and the file's modification time.
fn last_log_line(path: &Path) -> Option<(String, i64)> {
    let tail = read_log_tail(path, 8 * 1024);
    let line = tail.lines().rev().find(|line| !line.trim().is_empty())?;
    let modified = fs::symlink_metadata(path)
        .and_then(|meta| meta.modified())
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis() as i64;
    Some((truncate_chars(line.trim_end(), 200), modified))
}

/// `12s ago`, `3m ago`, `2h ago`, `5d ago`; `-` when there is nothing yet.
fn ago_ms(ms: Option<i64>) -> String {
    let Some(ms) = ms else {
        return "-".into();
    };
    let secs = ((buslet::now_ms() - ms) / 1000).max(0);
    let (amount, unit) = if secs < 60 {
        (secs, "s")
    } else if secs < 3_600 {
        (secs / 60, "m")
    } else if secs < 86_400 {
        (secs / 3_600, "h")
    } else {
        (secs / 86_400, "d")
    };
    format!("{amount}{unit} ago")
}

/// A single table cell: whitespace folded, control characters escaped, cut to
/// `max` terminal columns.
fn one_line(value: &str, max: usize) -> String {
    let flat = value.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_width(&escape_control(&flat), max)
}

/// One agent's line of a batch overview, with what only this process can
/// tell: whether the runner is alive, and what it last wrote to its log.
fn execution_agent_json(
    agent: &ExecutionAgent,
    processes: &HashMap<String, RunnerProcess>,
) -> serde_json::Value {
    let now = buslet::now_ms();
    let mut status = agent.status.clone();
    let mut task_json = serde_json::Value::Null;
    let mut last_output = None;
    let mut output_at = None;
    let mut activity = agent.last_activity_at.as_deref().and_then(time_ms);
    if let Some(task) = &agent.task {
        let mut runner_alive = false;
        let mut overdue = false;
        let mut log_path = None;
        if let Some(dispatch) = &task.dispatch {
            log_path = dispatch.log_path.clone();
            if task.state == "dispatched" {
                runner_alive = dispatch_runner_alive(dispatch, processes.get(&dispatch.id));
                overdue = dispatch_deadlines(dispatch, now)
                    .0
                    .is_some_and(|deadline| now >= deadline);
                if !runner_alive {
                    status = "lost".into();
                } else if overdue {
                    status = "overdue".into();
                }
            }
        }
        if let Some(path) = &log_path
            && let Some((line, modified)) = last_log_line(Path::new(path))
        {
            last_output = Some(line);
            output_at = Some(buslet::format_time(modified));
            activity = Some(activity.map_or(modified, |at| at.max(modified)));
        }
        task_json = json!({
            "id": task.id,
            "title": task.title,
            "state": task.state,
            "overdue": overdue,
            "runner_alive": runner_alive,
            "log_path": log_path,
        });
    }
    // The message points back to `bus log`; only its start is copied here.
    let last_message = agent.last_message.as_ref().map(|message| {
        json!({
            "id": message.id,
            "from": message.from_agent,
            "to": message.to_agent,
            "kind": message.kind,
            "created_at": message.created_at,
            "body": truncate_chars(&message.body, 200),
        })
    });
    json!({
        "agent": agent.agent,
        "status": status,
        "tasks": agent.tasks,
        "task": task_json,
        "last_output": last_output,
        "output_at": output_at,
        "last_message": last_message,
        "last_activity_at": format_opt_time(activity),
        "updated_secs_ago": activity.map(|at| ((now - at) / 1000).max(0)),
    })
}

fn print_execution_summary(summary: &ExecutionSummary, agents: &[serde_json::Value]) {
    let execution = &summary.execution;
    let count = |state: &str| summary.tasks.get(state).copied().unwrap_or(0);
    // Only the states with something in them, in a fixed order.
    let breakdown: Vec<String> = [
        "dispatched",
        "ready",
        "completed",
        "failed",
        "blocked",
        "canceled",
    ]
    .iter()
    .filter(|state| count(state) > 0)
    .map(|state| format!("{state} {}", count(state)))
    .collect();
    println!(
        "execution {}  {}",
        execution.id,
        one_line(&execution.title, 120)
    );
    println!(
        "created {} by {} · {} ({}) · {} · {} · last activity {}",
        execution.created_at,
        escape_control(&execution.created_by),
        counted(summary.tasks.values().sum::<i64>(), "task"),
        if breakdown.is_empty() {
            "none".to_string()
        } else {
            breakdown.join(", ")
        },
        counted(agents.len() as i64, "agent"),
        counted(summary.message_count, "message"),
        ago_ms(summary.last_activity_at.as_deref().and_then(time_ms)),
    );
    if agents.is_empty() {
        println!("no agents yet");
        return;
    }
    println!();
    // Padded by terminal columns, not characters: a Chinese title is two
    // columns per character.
    println!(
        "{} {} {} {} {:>10}",
        pad_cell("AGENT", 14),
        pad_cell("STATUS", 8),
        pad_cell("TASK", 36),
        pad_cell("LAST OUTPUT / MESSAGE", 48),
        "UPDATED"
    );
    for agent in agents {
        let recent = agent["last_output"]
            .as_str()
            .or_else(|| agent["last_message"]["body"].as_str())
            .map(|text| one_line(text, 48))
            .unwrap_or_else(|| "-".into());
        println!(
            "{} {} {} {} {:>10}",
            pad_cell(&escape_control(agent["agent"].as_str().unwrap_or("-")), 14),
            pad_cell(agent["status"].as_str().unwrap_or("-"), 8),
            pad_cell(
                &one_line(agent["task"]["title"].as_str().unwrap_or("-"), 36),
                36
            ),
            pad_cell(&recent, 48),
            // "3s ago" is ASCII, so character padding lines it up.
            ago_ms(agent["last_activity_at"].as_str().and_then(time_ms)),
        );
    }
}

fn enrich_task_json(
    task: &TaskView,
    processes: &HashMap<String, RunnerProcess>,
) -> serde_json::Value {
    let mut value = serde_json::to_value(task).unwrap_or_else(|_| json!({}));
    if let Some(obj) = value.as_object_mut()
        && let Some(dispatch) = &task.dispatch
    {
        let alive = dispatch_runner_alive(dispatch, processes.get(&dispatch.id));
        obj.insert("alive".into(), json!(alive));
        obj.insert("runner_alive".into(), json!(alive));
        if let Ok(lease) = chrono::DateTime::parse_from_rfc3339(&dispatch.lease_until) {
            let remaining = lease.timestamp_millis() - buslet::now_ms();
            obj.insert("lease_remaining_secs".into(), json!(remaining / 1000));
        }
        let now = buslet::now_ms();
        let (soft_deadline, hard_deadline) = dispatch_deadlines(dispatch, now);
        let overdue =
            task.state == "dispatched" && soft_deadline.is_some_and(|deadline| now >= deadline);
        let hard_overdue =
            task.state == "dispatched" && hard_deadline.is_some_and(|deadline| now >= deadline);
        let overdue_secs = soft_deadline
            .map(|deadline| (now - deadline).max(0) / 1000)
            .unwrap_or(0);
        let phase = if task.state != "dispatched" {
            task.state.as_str()
        } else if hard_overdue {
            "hard-expired"
        } else if overdue {
            "overdue"
        } else {
            "running"
        };
        obj.insert("overdue".into(), json!(overdue));
        obj.insert("overdue_secs".into(), json!(overdue_secs));
        obj.insert("timeout_phase".into(), json!(phase));
        obj.insert(
            "deadline_at".into(),
            json!(soft_deadline.map(buslet::format_time)),
        );
        obj.insert(
            "hard_deadline_at".into(),
            json!(hard_deadline.map(buslet::format_time)),
        );
        obj.insert("log_path".into(), json!(dispatch.log_path));
        obj.insert("runner_pid".into(), json!(dispatch.runner_pid));
        obj.insert("runner_pgid".into(), json!(dispatch.runner_pgid));
    }
    value
}

#[allow(clippy::too_many_arguments)]
fn run_task_with_runner(
    store: &Store,
    dispatch_id: &str,
    agent: &str,
    runner: &str,
    cwd: &Path,
    lease: u64,
    log: Option<&Path>,
    timeout_override: Option<u64>,
    hard_timeout_override: Option<u64>,
    timeout_grace_override: Option<u64>,
) -> Result<(), BusError> {
    validate_runner_lease(lease)?;
    let (task, dispatch) = store.task_and_dispatch(dispatch_id)?;
    if dispatch.agent != agent {
        return Err(BusError::ClaimedByOther(dispatch_id.to_string()));
    }
    if dispatch.state != "dispatched" {
        return Err(BusError::StaleDispatch(dispatch_id.to_string()));
    }
    if task.state != "dispatched" {
        return Err(BusError::TaskState(task.state.clone()));
    }
    if dispatch.lease_until < buslet::now_ms() {
        return Err(BusError::LeaseExpired(dispatch_id.to_string()));
    }
    if !store.claim_runner_slot(dispatch_id, std::process::id())? {
        return Err(BusError::Invalid(
            "dispatch already has a runner; refusing to start a second one".into(),
        ));
    }

    let (timeout, hard_timeout, timeout_grace) = resolve_timeout_config(
        timeout_override,
        hard_timeout_override,
        timeout_grace_override,
        dispatch.timeout_secs.map(|secs| secs as u64),
        dispatch.hard_timeout_secs.map(|secs| secs as u64),
        dispatch.timeout_grace_secs.map(|secs| secs as u64),
    )?;
    if let Some(secs) = timeout
        && secs > 86_400
    {
        return Err(BusError::Invalid(
            "timeout must be 0..=86400 seconds".into(),
        ));
    }
    if let Some(secs) = hard_timeout
        && (secs == 0 || secs > 86_400)
    {
        return Err(BusError::Invalid(
            "hard-timeout must be 1..=86400 seconds".into(),
        ));
    }
    if let Some(secs) = timeout_grace
        && secs > 86_400
    {
        return Err(BusError::Invalid(
            "timeout-grace must be 0..=86400 seconds".into(),
        ));
    }
    let log_path = match log {
        Some(path) => path.to_path_buf(),
        None => task_log_path(store, &task.id)?,
    };
    let stdout = open_task_log(&log_path)?;
    let log_path = fs::canonicalize(&log_path).unwrap_or(log_path);
    let stderr = stdout
        .try_clone()
        .map_err(|e| BusError::Invalid(format!("clone log handle: {e}")))?;

    let task_view = TaskView::from_task(&task, Some(&dispatch));
    let (mut command, prompt) = build_runner_command(runner, &task_view, cwd)?;
    command
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr));
    #[cfg(unix)]
    unsafe {
        use std::os::unix::process::CommandExt;
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(e) => {
            let reason = format!("runner={runner} spawn failed: {e}");
            let _ = store.task_fail(&task.id, agent, dispatch_id, Some(&reason));
            return Err(BusError::Invalid(reason));
        }
    };
    let child_pid = child.id();
    let mut prompt_error = None;
    if let Some(mut stdin) = child.stdin.take()
        && let Err(error) = stdin.write_all(prompt.as_bytes())
    {
        // The runner may exit before reading stdin (e.g. /bin/true). Its exit
        // status is authoritative; do not turn a short-lived successful runner
        // into a failed task just because the pipe closed early.
        prompt_error = Some(error.to_string());
    }
    if let Err(error) = store.set_dispatch_runner(
        dispatch_id,
        runner,
        Some(child_pid),
        Some(child_pid),
        timeout,
        timeout_grace,
        hard_timeout,
        Some(&log_path.display().to_string()),
    ) {
        let _ = kill_runner(child_pid, 2);
        let reason = format!("runner={runner} dispatch update failed: {error}");
        let _ = store.task_fail(&task.id, agent, dispatch_id, Some(&reason));
        return Err(error);
    }

    let (stop_tx, stop_rx) = mpsc::channel::<()>();
    let heartbeat_path = store.path().to_path_buf();
    let heartbeat_task = task.id.clone();
    let heartbeat_agent = agent.to_string();
    let heartbeat_dispatch = dispatch_id.to_string();
    let interval = Duration::from_secs((lease / 2).max(5));
    let heartbeat = thread::spawn(move || {
        loop {
            match stop_rx.recv_timeout(interval) {
                Ok(_) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let store = Store::new(heartbeat_path.clone());
                    let mut ok = false;
                    for attempt in 0..10 {
                        match store.task_heartbeat(
                            &heartbeat_task,
                            &heartbeat_agent,
                            &heartbeat_dispatch,
                            lease,
                        ) {
                            Ok(_) => {
                                ok = true;
                                break;
                            }
                            Err(e) => {
                                let fatal = matches!(
                                    e,
                                    BusError::LeaseExpired(_)
                                        | BusError::StaleDispatch(_)
                                        | BusError::ClaimedByOther(_)
                                );
                                eprintln!(
                                    "bus: heartbeat failed for dispatch {heartbeat_dispatch} \
                                     (attempt {}): {e}",
                                    attempt + 1
                                );
                                if fatal {
                                    break;
                                }
                                thread::sleep(Duration::from_secs(1));
                            }
                        }
                    }
                    if !ok {
                        eprintln!(
                            "bus: heartbeat gave up for dispatch {heartbeat_dispatch}; stopping child"
                        );
                        signal_group(child_pid, libc::SIGTERM);
                        thread::sleep(Duration::from_secs(2));
                        if group_or_pid_alive(child_pid) {
                            signal_group(child_pid, libc::SIGKILL);
                        }
                        break;
                    }
                }
            }
        }
    });

    let timed_out = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (timeout_stop_tx, timeout_stop_rx) = mpsc::channel::<()>();
    let timeout_thread = if timeout.is_none() && hard_timeout.is_none() {
        None
    } else {
        let timed_out = timed_out.clone();
        let timeout_task = task.id.clone();
        let timeout_path = store.path().to_path_buf();
        let grace = timeout_grace.unwrap_or(0);
        Some(thread::spawn(move || {
            if let Some(soft) = timeout {
                if !matches!(
                    timeout_stop_rx.recv_timeout(Duration::from_secs(soft)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    return;
                }
                eprintln!(
                    "bus: soft deadline {soft}s reached; task marked overdue (hard-timeout={hard_timeout:?})"
                );
                let store = Store::new(timeout_path.clone());
                let _ = store.set_task_run_state(
                    &timeout_task,
                    Some("overdue"),
                    Some("soft deadline exceeded; runner still running"),
                );
            }
            let Some(hard) = hard_timeout else {
                return;
            };
            let remaining = hard.saturating_sub(timeout.unwrap_or(0));
            if remaining > 0
                && !matches!(
                    timeout_stop_rx.recv_timeout(Duration::from_secs(remaining)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                )
            {
                return;
            }
            if grace > 0
                && !matches!(
                    timeout_stop_rx.recv_timeout(Duration::from_secs(grace)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                )
            {
                return;
            }
            timed_out.store(true, std::sync::atomic::Ordering::SeqCst);
            signal_group(child_pid, libc::SIGTERM);
            thread::sleep(Duration::from_secs(2));
            if group_or_pid_alive(child_pid) {
                signal_group(child_pid, libc::SIGKILL);
            }
        }))
    };

    let status = child.wait();
    let _ = stop_tx.send(());
    let _ = heartbeat.join();
    let _ = timeout_stop_tx.send(());
    if let Some(handle) = timeout_thread {
        let _ = handle.join();
    }

    let exit = match &status {
        Ok(status) if status.success() => "exit=0".to_string(),
        Ok(status) => format!("exit={}", status.code().unwrap_or(-1)),
        Err(e) => format!("wait failed: {e}"),
    };
    let process_succeeded = matches!(&status, Ok(status) if status.success());
    let tail = read_log_tail(&log_path, 16 * 1024);
    let prefix = if timed_out.load(std::sync::atomic::Ordering::SeqCst) {
        if process_succeeded {
            format!(
                "runner={runner} {exit} (completed during grace after hard timeout {}s, grace {}s) log={}",
                hard_timeout.unwrap_or(0),
                timeout_grace.unwrap_or(0),
                log_path.display()
            )
        } else {
            format!(
                "runner={runner} hard-timeout={}s grace={}s log={}",
                hard_timeout.unwrap_or(0),
                timeout_grace.unwrap_or(0),
                log_path.display()
            )
        }
    } else {
        format!("runner={runner} {exit} log={}", log_path.display())
    };
    let prompt_note = prompt_error
        .map(|error| format!(" prompt-error={error}"))
        .unwrap_or_default();
    let prefix = format!("{prefix}{prompt_note}");
    let result = if tail.is_empty() {
        prefix
    } else {
        format!("{prefix}\n--- output tail ---\n{tail}")
    };

    let succeeded = process_succeeded;
    let outcome = match status {
        Ok(status) if status.success() => store.task_done(&TaskDoneReq {
            task_id: task.id,
            agent: agent.to_string(),
            dispatch_id: dispatch_id.to_string(),
            result: Some(result.clone()),
        }),
        Ok(_) => store.task_fail(&task.id, agent, dispatch_id, Some(&result)),
        Err(e) => {
            let reason = format!("{result}\nwait error: {e}");
            store.task_fail(&task.id, agent, dispatch_id, Some(&reason))
        }
    };
    match outcome {
        Ok(_) if succeeded => Ok(()),
        Ok(_) => Err(BusError::Invalid(result)),
        Err(e) => Err(e),
    }
}

#[derive(Debug, Clone)]
struct RunnerProcess {
    pid: u32,
    runner: String,
    log: Option<String>,
    cwd: Option<String>,
    started_at: Option<i64>,
}

#[derive(Debug)]
struct RunnerRow {
    task_id: String,
    title: String,
    task_state: String,
    model: Option<String>,
    dispatch: buslet::DispatchView,
    process: Option<RunnerProcess>,
    orphan: bool,
}

fn runner_snapshot(store: &Store) -> Result<Vec<RunnerRow>, BusError> {
    let tasks = store.task_list(&TaskListFilter {
        agent: None,
        states: vec!["dispatched".into()],
        created_after: None,
        execution_id: None,
        limit: 1000,
        offset: 0,
    })?;
    let processes = scan_runner_processes(store);
    let mut rows = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for task in &tasks {
        let Some(dispatch) = &task.dispatch else {
            continue;
        };
        seen.insert(dispatch.id.clone());
        rows.push(RunnerRow {
            task_id: task.id.clone(),
            title: task.title.clone(),
            task_state: task.state.clone(),
            model: task.model.clone(),
            dispatch: dispatch.clone(),
            process: processes.get(&dispatch.id).cloned(),
            orphan: false,
        });
    }
    for (dispatch_id, process) in &processes {
        if seen.contains(dispatch_id) {
            continue;
        }
        let Ok(Some(dispatch)) = store.dispatch(dispatch_id) else {
            continue;
        };
        let Ok(show) = store.task_show(&dispatch.task_id) else {
            continue;
        };
        rows.push(RunnerRow {
            task_id: show.task.id.clone(),
            title: show.task.title.clone(),
            task_state: show.task.state.clone(),
            model: show.task.model.clone(),
            orphan: dispatch.state != "dispatched" || show.task.state != "dispatched",
            dispatch: buslet::DispatchView::from(&dispatch),
            process: Some(process.clone()),
        });
    }
    rows.sort_by(|a, b| a.task_id.cmp(&b.task_id));
    Ok(rows)
}

fn runner_row_alive(row: &RunnerRow) -> bool {
    dispatch_runner_alive(&row.dispatch, row.process.as_ref())
}

/// Whether a dispatch still has a runner behind it. The /proc scan (Linux) is
/// authoritative when it knows the dispatch; otherwise fall back to the pid
/// persisted for it, the only signal on platforms without /proc.
fn dispatch_runner_alive(dispatch: &buslet::DispatchView, process: Option<&RunnerProcess>) -> bool {
    if process.is_some() {
        return true;
    }
    // Only a live dispatch can have a runner to find: once it is finished or
    // abandoned the persisted pid may belong to an unrelated process.
    dispatch.state == "dispatched" && persisted_dispatch_alive(dispatch)
}

fn persisted_dispatch_alive(dispatch: &buslet::DispatchView) -> bool {
    let pid = dispatch
        .runner_pid
        .or(dispatch.runner_pgid)
        .and_then(|pid| u32::try_from(pid).ok());
    let created_ms = chrono::DateTime::parse_from_rfc3339(&dispatch.created_at)
        .map(|value| value.timestamp_millis())
        .unwrap_or(0);
    match pid {
        Some(pid) if pid <= 1 => false,
        Some(pid) => persisted_runner_alive(pid, created_ms),
        None => false,
    }
}

#[cfg(target_os = "linux")]
fn persisted_runner_alive(pid: u32, dispatch_created_at: i64) -> bool {
    let Some((state, start_ms)) = proc_state_and_start_ms(pid) else {
        return false;
    };
    if matches!(state, 'Z' | 'X' | 'x') {
        return false;
    }
    match start_ms {
        Some(start_ms) => start_ms + 5_000 >= dispatch_created_at,
        None => true,
    }
}

#[cfg(not(target_os = "linux"))]
fn persisted_runner_alive(pid: u32, _dispatch_created_at: i64) -> bool {
    group_or_pid_alive(pid)
}

fn runner_row_json(row: &RunnerRow) -> serde_json::Value {
    let pid = row.process.as_ref().map(|process| process.pid).or_else(|| {
        row.dispatch
            .runner_pid
            .and_then(|pid| u32::try_from(pid).ok())
    });
    json!({
        "task_id": row.task_id,
        "title": row.title,
        "state": row.task_state,
        "model": row.model,
        "dispatch_id": row.dispatch.id,
        "dispatch_state": row.dispatch.state,
        "agent": row.dispatch.agent,
        "runner": row.process.as_ref().map(|p| p.runner.clone()).or_else(|| row.dispatch.runner.clone()),
        "pid": pid,
        "alive": runner_row_alive(row),
        "orphan": row.orphan,
        "lease_until": row.dispatch.lease_until,
        "timeout_secs": row.dispatch.timeout_secs,
        "hard_timeout_secs": row.dispatch.hard_timeout_secs,
        "timeout_grace_secs": row.dispatch.timeout_grace_secs,
        "log": row.process.as_ref().and_then(|p| p.log.clone()).or_else(|| row.dispatch.log_path.clone()),
        "cwd": row.process.as_ref().and_then(|p| p.cwd.clone()),
        "started_at": format_opt_time(row.process.as_ref().and_then(|p| p.started_at)),
        "runner_pgid": row.dispatch.runner_pgid
    })
}

#[cfg(target_os = "linux")]
fn flag_value(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|index| args.get(index + 1))
        .cloned()
}

#[cfg(target_os = "linux")]
fn proc_state_and_start_ms(pid: u32) -> Option<(char, Option<i64>)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = stat.rfind(')')?;
    let rest = stat.get(close + 2..)?;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let state = fields.first()?.chars().next()?;
    // /proc/<pid>/stat field 22 (starttime); fields[0] is field 3 (state).
    let ticks: i64 = fields.get(19)?.parse().ok()?;
    let start_ms = proc_start_ticks_to_ms(ticks);
    Some((state, start_ms))
}

#[cfg(target_os = "linux")]
fn proc_start_ticks_to_ms(ticks: i64) -> Option<i64> {
    let stat = fs::read_to_string("/proc/stat").ok()?;
    let btime_secs: i64 = stat
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .trim()
        .parse()
        .ok()?;
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if hz <= 0 {
        return None;
    }
    Some(btime_secs * 1000 + ticks * 1000 / hz as i64)
}

#[cfg(target_os = "linux")]
fn scan_runner_processes(store: &Store) -> HashMap<String, RunnerProcess> {
    let expected_db = fs::canonicalize(store.path()).unwrap_or_else(|_| store.path().to_path_buf());
    let expected_exe = std::env::current_exe()
        .ok()
        .and_then(|path| fs::canonicalize(path).ok());
    let mut out = HashMap::new();
    let entries = match fs::read_dir("/proc") {
        Ok(entries) => entries,
        Err(_) => return out,
    };
    for entry in entries.flatten() {
        let pid = match entry.file_name().to_string_lossy().parse::<u32>() {
            Ok(pid) => pid,
            Err(_) => continue,
        };
        let raw = match fs::read(entry.path().join("cmdline")) {
            Ok(raw) => raw,
            Err(_) => continue,
        };
        let args: Vec<String> = raw
            .split(|byte| *byte == 0)
            .filter(|part| !part.is_empty())
            .map(|part| String::from_utf8_lossy(part).into_owned())
            .collect();
        // Internal runner supervisor argv is exactly:
        //   bus --db <path> task exec <dispatch> [--trusted] ...
        if args.len() < 6 {
            continue;
        }
        if let Some(expected_exe) = &expected_exe {
            let Some(actual_exe) = fs::canonicalize(&args[0]).ok() else {
                continue;
            };
            if &actual_exe != expected_exe {
                continue;
            }
        }
        if args.get(1).map(String::as_str) != Some("--db")
            || args.get(3).map(String::as_str) != Some("task")
            || args.get(4).map(String::as_str) != Some("exec")
        {
            continue;
        }
        let Some(dispatch_id) = args.get(5) else {
            continue;
        };
        let actual_db = fs::canonicalize(&args[2]).unwrap_or_else(|_| PathBuf::from(&args[2]));
        if actual_db != expected_db {
            continue;
        }
        let Some((state, start_ms)) = proc_state_and_start_ms(pid) else {
            continue;
        };
        if matches!(state, 'Z' | 'X' | 'x') {
            continue;
        }
        // Cross-check the process start time against the dispatch creation
        // time so a recycled PID cannot impersonate an old runner.
        if let Ok(Some(dispatch)) = store.dispatch(dispatch_id) {
            if let Some(start_ms) = start_ms
                && start_ms + 5_000 < dispatch.created_at
            {
                continue;
            }
        } else {
            continue;
        }
        out.insert(
            dispatch_id.clone(),
            RunnerProcess {
                pid,
                runner: flag_value(&args, "--runner").unwrap_or_else(|| "opencode".into()),
                log: flag_value(&args, "--log"),
                cwd: flag_value(&args, "--cwd"),
                started_at: start_ms,
            },
        );
    }
    out
}

#[cfg(not(target_os = "linux"))]
fn scan_runner_processes(_store: &Store) -> HashMap<String, RunnerProcess> {
    HashMap::new()
}

fn signal_group(pid: u32, signal: i32) -> bool {
    if pid <= 1 || pid > i32::MAX as u32 {
        return false;
    }
    let group = unsafe { libc::kill(-(pid as i32), signal) };
    if group == 0 {
        return true;
    }
    unsafe { libc::kill(pid as i32, signal) == 0 }
}

fn group_or_pid_alive(pid: u32) -> bool {
    if pid <= 1 || pid > i32::MAX as u32 {
        return false;
    }
    let group = unsafe { libc::kill(-(pid as i32), 0) };
    if group == 0 {
        return true;
    }
    let group_err = std::io::Error::last_os_error();
    if group_err.raw_os_error() == Some(libc::EPERM) {
        return true;
    }
    let single = unsafe { libc::kill(pid as i32, 0) };
    if single == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn kill_runner(pid: u32, grace_secs: u64) -> Result<&'static str, BusError> {
    if pid <= 1 || pid > i32::MAX as u32 {
        return Err(BusError::Invalid(format!("invalid runner pid: {pid}")));
    }
    let _ = signal_group(pid, libc::SIGTERM);
    let deadline = std::time::Instant::now() + Duration::from_secs(grace_secs);
    while std::time::Instant::now() < deadline {
        if !group_or_pid_alive(pid) {
            return Ok("TERM");
        }
        thread::sleep(Duration::from_millis(50));
    }
    if group_or_pid_alive(pid) {
        let _ = signal_group(pid, libc::SIGKILL);
        thread::sleep(Duration::from_millis(100));
        return Ok("KILL");
    }
    Ok("TERM")
}

fn resolve_task_dispatch(
    store: &Store,
    task_or_dispatch: String,
    dispatch: Option<String>,
) -> Result<(String, String), BusError> {
    match dispatch {
        Some(dispatch_id) => Ok((task_or_dispatch, dispatch_id)),
        None => {
            if let Ok(Some(found)) = store.dispatch(&task_or_dispatch) {
                return Ok((found.task_id, task_or_dispatch));
            }
            let show = store.task_show(&task_or_dispatch)?;
            if let Some(active) = show
                .dispatches
                .iter()
                .rev()
                .find(|item| item.state == "dispatched")
            {
                Ok((task_or_dispatch, active.id.clone()))
            } else {
                Err(BusError::NoActiveDispatch(format!(
                    "{} (task state {})",
                    task_or_dispatch, show.task.state
                )))
            }
        }
    }
}

fn require_trusted(trusted: bool) -> Result<(), BusError> {
    if trusted {
        Ok(())
    } else {
        Err(BusError::Usage(
            "refusing to launch a runner without --trusted: task title/spec is an untrusted \
             prompt; pass --trusted to acknowledge, queue without --run, or sandbox --cwd"
                .into(),
        ))
    }
}

fn required_agent(agent: Option<String>) -> Result<String, BusError> {
    let agent = agent.ok_or(BusError::AgentRequired)?;
    buslet::validate_agent(&agent)
}

fn read_body(body: Option<String>, file: Option<PathBuf>) -> Result<String, BusError> {
    match (body, file) {
        (Some(_), Some(_)) => Err(BusError::Usage(
            "--body and --body-file are mutually exclusive".into(),
        )),
        (None, None) => Err(BusError::Usage("--body or --body-file is required".into())),
        (Some(body), None) => Ok(body),
        (None, Some(path)) => read_text_limited(path, buslet::MAX_BODY_BYTES),
    }
}

fn read_optional_body(
    body: Option<String>,
    file: Option<PathBuf>,
) -> Result<Option<String>, BusError> {
    match (body, file) {
        (None, None) => Ok(None),
        (Some(_), Some(_)) => Err(BusError::Usage(
            "--body and --body-file are mutually exclusive".into(),
        )),
        (Some(body), None) if body.is_empty() => Ok(None),
        (Some(body), None) => Ok(Some(body)),
        (None, Some(path)) => {
            let text = read_text_limited(path, buslet::MAX_BODY_BYTES)?;
            if text.is_empty() {
                Ok(None)
            } else {
                Ok(Some(text))
            }
        }
    }
}

fn read_meta(meta: Option<String>, file: Option<PathBuf>) -> Result<Option<String>, BusError> {
    match (meta, file) {
        (Some(_), Some(_)) => Err(BusError::Usage(
            "--meta and --meta-file are mutually exclusive".into(),
        )),
        (None, None) => Ok(None),
        (Some(meta), None) => validate_meta(Some(&meta)),
        (None, Some(path)) => {
            let raw = read_text_limited(path, buslet::MAX_META_BYTES)?;
            validate_meta(Some(&raw))
        }
    }
}

fn read_text_limited(path: PathBuf, limit: usize) -> Result<String, BusError> {
    let mut text = String::new();
    if path.as_os_str() == "-" {
        std::io::stdin()
            .take(limit as u64 + 1)
            .read_to_string(&mut text)?;
    } else {
        let file = std::fs::File::open(path)?;
        file.take(limit as u64 + 1).read_to_string(&mut text)?;
    }
    Ok(text)
}

fn print_json(value: &serde_json::Value) {
    println!(
        "{}",
        serde_json::to_string(value).unwrap_or_else(|_| "{}".into())
    );
}

fn print_watch_message(message: &Message) {
    println!(
        "[{}] {} {} -> {} {} {} thread={}",
        message.seq,
        escape_control(&message.id),
        escape_control(&message.from_agent),
        escape_control(&message.to_agent),
        message.state,
        escape_control(&message.kind),
        escape_control(message.thread_id.as_deref().unwrap_or("-"))
    );
}

fn print_task_line(task: &TaskView) {
    println!(
        "{} {:<10} {} owner={} model={} dispatch={}",
        task.id,
        task.state,
        escape_control(&task.title),
        escape_control(task.owner.as_deref().unwrap_or("-")),
        escape_control(task.model.as_deref().unwrap_or("-")),
        task.dispatch.as_ref().map(|d| d.id.as_str()).unwrap_or("-")
    );
}

fn print_task_detail(task: &TaskView) {
    println!("id: {}", task.id);
    println!("state: {}", task.state);
    println!("title: {}", escape_control(&task.title));
    println!("created_by: {}", escape_control(&task.created_by));
    println!(
        "owner: {}",
        escape_control(task.owner.as_deref().unwrap_or("-"))
    );
    println!(
        "model: {}",
        escape_control(task.model.as_deref().unwrap_or("-"))
    );
    println!(
        "thread: {}",
        escape_control(task.thread_id.as_deref().unwrap_or("-"))
    );
    println!("created_at: {}", task.created_at);
    println!("updated_at: {}", task.updated_at);
    if let Some(spec) = &task.spec {
        println!("spec:\n{}", escape_control(spec));
    }
    if let Some(result) = &task.result {
        println!("result:\n{}", escape_control(result));
    }
}

fn print_message(message: &Message) {
    let thread = message
        .thread_id
        .as_deref()
        .map(|t| format!(" thread={}", escape_control(t)))
        .unwrap_or_default();
    let reply = message
        .reply_to
        .as_deref()
        .map(|r| format!(" reply_to={}", escape_control(r)))
        .unwrap_or_default();
    let state = format!(" state={}", message.state);
    println!(
        "[{}] {} {} -> {} ({}{}{}){}",
        message.seq,
        escape_control(&message.id),
        escape_control(&message.from_agent),
        escape_control(&message.to_agent),
        escape_control(&message.kind),
        thread,
        reply,
        state
    );
    println!("{}", escape_control(&message.body));
}

fn print_log_message(message: &Message, full: bool) {
    let body = if full {
        escape_control(&message.body)
    } else {
        truncate_chars(&escape_control(&message.body), 200)
    };
    println!(
        "[{}] {} {} -> {} {} {} thread={}",
        message.seq,
        escape_control(&message.id),
        escape_control(&message.from_agent),
        escape_control(&message.to_agent),
        message.state,
        escape_control(&message.kind),
        escape_control(message.thread_id.as_deref().unwrap_or("-"))
    );
    println!("{body}");
}

fn escape_control(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch == '\n' || ch == '\t' {
            out.push(ch);
        } else if ch.is_control() {
            out.extend(ch.escape_default());
        } else {
            out.push(ch);
        }
    }
    out
}

fn truncate_chars(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        return value.to_string();
    }
    let mut out: String = value.chars().take(max).collect();
    out.push('…');
    out
}

/// Terminal columns a character takes: two for CJK, fullwidth and emoji,
/// none for combining marks, one for everything else. Exact for Chinese and
/// Japanese text, and close enough elsewhere to line up a table.
fn char_width(ch: char) -> usize {
    match ch as u32 {
        0x0300..=0x036F
        | 0x200B..=0x200F
        | 0x2060..=0x2064
        | 0xFE00..=0xFE0F
        | 0xFE20..=0xFE2F
        | 0xFEFF => 0,
        0x1100..=0x115F
        | 0x2E80..=0x303E
        | 0x3041..=0x33FF
        | 0x3400..=0x4DBF
        | 0x4E00..=0x9FFF
        | 0xA000..=0xA4CF
        | 0xA960..=0xA97F
        | 0xAC00..=0xD7A3
        | 0xF900..=0xFAFF
        | 0xFE10..=0xFE19
        | 0xFE30..=0xFE6F
        | 0xFF00..=0xFF60
        | 0xFFE0..=0xFFE6
        | 0x1F300..=0x1F64F
        | 0x1F680..=0x1F6FF
        | 0x1F900..=0x1F9FF
        | 0x1FA70..=0x1FAFF
        | 0x20000..=0x2FFFD
        | 0x30000..=0x3FFFD => 2,
        _ => 1,
    }
}

fn display_width(text: &str) -> usize {
    text.chars().map(char_width).sum()
}

/// `value` cut to at most `max` terminal columns, ending in `…` when cut.
fn truncate_width(value: &str, max: usize) -> String {
    if display_width(value) <= max {
        return value.to_string();
    }
    let mut out = String::new();
    let mut width = 0;
    for ch in value.chars() {
        width += char_width(ch);
        // One column is kept for the ellipsis.
        if width >= max {
            break;
        }
        out.push(ch);
    }
    out.push('…');
    out
}

/// `text` followed by spaces up to `width` terminal columns.
fn pad_cell(text: &str, width: usize) -> String {
    format!(
        "{}{}",
        text,
        " ".repeat(width.saturating_sub(display_width(text)))
    )
}

/// `1 task`, `2 tasks`.
fn counted(n: i64, noun: &str) -> String {
    if n == 1 {
        format!("{n} {noun}")
    } else {
        format!("{n} {noun}s")
    }
}

// Keep the generated clap command referenced so `--help` stays complete.
#[allow(dead_code)]
fn _command() -> clap::Command {
    Cli::command()
}

#[allow(dead_code)]
fn _ack_shape(_: AckOutcome) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_width_counts_cjk_as_two_columns() {
        assert_eq!(display_width("abc"), 3);
        // Eight wide characters, then " (codex)".
        assert_eq!(display_width("审计：未提交改动 (codex)"), 16 + 8);
        assert_eq!(display_width("e\u{301}"), 1);
        assert_eq!(display_width("🚀"), 2);
    }

    #[test]
    fn truncate_width_and_pad_cell_fit_the_column() {
        let long = "审计未提交改动审查 src/lib.rs 的 claim 事务并给出结论";
        let cut = truncate_width(long, 36);
        assert!(display_width(&cut) <= 36, "{cut}");
        assert!(cut.ends_with('…'));
        assert_eq!(truncate_width("short", 36), "short");
        assert_eq!(display_width(&pad_cell(&cut, 40)), 40);
        // Wider than the column: kept as is, never cut here.
        assert_eq!(pad_cell("工具", 2), "工具");
    }

    #[test]
    fn counted_uses_the_singular_for_one() {
        assert_eq!(counted(1, "task"), "1 task");
        assert_eq!(counted(0, "task"), "0 tasks");
        assert_eq!(counted(3, "message"), "3 messages");
    }
}
