use buslet::{BusError, ClaimQuery, LogFilter, ReplyReq, SendReq, Store, now_ms};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use tempfile::TempDir;

fn setup() -> (TempDir, PathBuf, Store) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bus.db");
    let store = Store::new(path.clone());
    assert!(store.init().unwrap().created);
    (dir, path, store)
}

fn send(store: &Store, from: &str, to: &str, body: &str) -> String {
    let batch = store
        .send(&SendReq {
            agent: from.into(),
            to: to.into(),
            body: body.into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    batch.messages[0].id.clone()
}

fn claim(store: &Store, agent: &str, limit: u32) -> Vec<buslet::Message> {
    store
        .claim(&ClaimQuery {
            agent: agent.into(),
            limit,
            lease_secs: 1800,
            wait_secs: 0,
            peek: false,
            task_id: None,
        })
        .unwrap()
}

fn bin(db: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_bus"));
    cmd.arg("--db").arg(db);
    cmd
}

fn json_stdout(output: &std::process::Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not JSON: {e}\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

#[test]
fn send_claim_ack_reply_flow() {
    let (_dir, _path, store) = setup();
    let id = send(&store, "codex", "omp", "hello");

    let messages = claim(&store, "omp", 1);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].id, id);
    assert_eq!(messages[0].state, "claimed");
    assert_eq!(messages[0].attempts, 1);

    assert!(matches!(
        store.ack(&id, "codex"),
        Err(BusError::ClaimedByOther(_))
    ));
    let ack = store.ack(&id, "omp").unwrap();
    assert!(!ack.already);
    let ack = store.ack(&id, "omp").unwrap();
    assert!(ack.already);

    let reply = store
        .reply(&ReplyReq {
            parent_id: id.clone(),
            agent: "omp".into(),
            body: "got it".into(),
        })
        .unwrap();
    assert_eq!(reply.thread_id.as_deref(), Some(id.as_str()));
    let duplicate = store
        .reply(&ReplyReq {
            parent_id: id.clone(),
            agent: "omp".into(),
            body: "got it again".into(),
        })
        .unwrap();
    assert!(duplicate.already);
    assert_eq!(duplicate.id, reply.id);
}

#[test]
fn claim_is_exclusive_across_threads() {
    let (_dir, _path, store) = setup();
    for i in 0..40 {
        send(&store, "sender", "worker", &format!("msg {i}"));
    }

    let mut handles = Vec::new();
    for _ in 0..4 {
        let store = store.clone();
        handles.push(std::thread::spawn(move || {
            let mut ids = Vec::new();
            loop {
                let messages = store
                    .claim(&ClaimQuery {
                        agent: "worker".into(),
                        limit: 5,
                        lease_secs: 1800,
                        wait_secs: 1,
                        peek: false,
                        task_id: None,
                    })
                    .unwrap();
                if messages.is_empty() {
                    break;
                }
                ids.extend(messages.into_iter().map(|m| m.id));
            }
            ids
        }));
    }

    let mut ids = Vec::new();
    for handle in handles {
        ids.extend(handle.join().unwrap());
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 40, "each message must be claimed exactly once");
}

#[test]
fn claim_is_exclusive_across_processes() {
    let (_dir, path, store) = setup();
    for i in 0..40 {
        send(&store, "sender", "worker", &format!("msg {i}"));
    }

    let mut children = Vec::new();
    for _ in 0..4 {
        let child = bin(&path)
            .args(["inbox", "--agent", "worker", "--limit", "10", "--json"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        children.push(child);
    }

    let mut ids = Vec::new();
    for child in children {
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "inbox failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value = json_stdout(&output);
        for message in value["messages"].as_array().unwrap() {
            ids.push(message["id"].as_str().unwrap().to_string());
        }
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 40, "each message must be claimed exactly once");
}

#[test]
fn expired_lease_is_reclaimed() {
    let (_dir, path, store) = setup();
    let id = send(&store, "sender", "worker", "msg");
    let first = claim(&store, "worker", 1);
    assert_eq!(first[0].id, id);

    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE messages SET lease_until=?1 WHERE id=?2",
        params![now_ms() - 1, id],
    )
    .unwrap();

    let second = claim(&store, "worker", 1);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].id, id);
    assert_eq!(second[0].attempts, 2);
}

#[test]
fn release_requeues_then_dead() {
    let (_dir, _path, store) = setup();
    let id = send(&store, "sender", "worker", "retry me");
    assert_eq!(claim(&store, "worker", 1)[0].id, id);

    let outcome = store
        .release(&id, "worker", 0, false, Some("first attempt failed"))
        .unwrap();
    assert_eq!(outcome.state, "pending");

    let second = claim(&store, "worker", 1);
    assert_eq!(second[0].id, id);
    assert_eq!(second[0].attempts, 2);

    let outcome = store.release(&id, "worker", 0, true, None).unwrap();
    assert_eq!(outcome.state, "dead");
    assert!(claim(&store, "worker", 1).is_empty());
    assert!(matches!(
        store.ack(&id, "worker"),
        Err(BusError::Invalid(_))
    ));
}

#[test]
fn log_is_scoped_to_agent() {
    let (_dir, _path, store) = setup();
    send(&store, "a", "b", "from a");
    send(&store, "c", "d", "from c");

    let messages = store
        .log(&LogFilter {
            agent: Some("a".into()),
            all: false,
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body, "from a");

    let messages = store
        .log(&LogFilter {
            agent: Some("d".into()),
            all: false,
            limit: 20,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body, "from c");
}

#[test]
fn dedupe_key_is_idempotent() {
    let (_dir, _path, store) = setup();
    let req = SendReq {
        agent: "codex".into(),
        to: "omp".into(),
        body: "one".into(),
        thread_id: None,
        task_id: None,
        kind: "task".into(),
        priority: 0,
        meta: None,
        dedupe_key: Some("T1".into()),
        expires_in: None,
    };
    let first = store.send(&req).unwrap().messages.remove(0);
    let mut second_req = req.clone();
    second_req.body = "two".into();
    let second = store.send(&second_req).unwrap().messages.remove(0);
    assert!(second.already);
    assert_eq!(second.id, first.id);
}

#[test]
fn expired_message_is_marked_dead() {
    let (_dir, path, store) = setup();
    store
        .send(&SendReq {
            agent: "sender".into(),
            to: "worker".into(),
            body: "short lived".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: Some(1),
        })
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let messages = claim(&store, "worker", 1);
    assert!(messages.is_empty());
    let conn = Connection::open(&path).unwrap();
    let state: String = conn
        .query_row("SELECT state FROM messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(state, "dead");
}

#[test]
fn cli_empty_inbox_is_success_json() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args(["inbox", "--agent", "worker", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["ok"], true);
    assert_eq!(value["count"], 0);
    assert_eq!(value["messages"].as_array().unwrap().len(), 0);
}

#[test]
fn cli_body_file_stdin_roundtrip() {
    let (_dir, path, _store) = setup();
    let body = "- first\nsecond line with 'quotes' and \"double\"\n";
    let mut child = bin(&path)
        .args([
            "send",
            "--agent",
            "codex",
            "--to",
            "omp",
            "--body-file",
            "-",
            "--json",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "send failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let output = bin(&path)
        .args(["inbox", "--agent", "omp", "--json"])
        .output()
        .unwrap();
    let value = json_stdout(&output);
    assert_eq!(value["messages"][0]["body"], body);
}

#[test]
fn doctor_on_missing_db_fails_without_creating_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing.db");
    let output = bin(&path).args(["doctor", "--json"]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let value = json_stdout(&output);
    assert_eq!(value["ok"], false);
    assert!(!path.exists(), "doctor must not create the database");
}

#[test]
fn schema_too_new_is_rejected() {
    let (_dir, path, store) = setup();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA user_version = 99;").unwrap();
    assert!(matches!(store.status(), Err(BusError::SchemaTooNew(99))));
}

#[test]
fn foreign_sqlite_file_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("foreign.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE other (id INTEGER);")
        .unwrap();
    drop(conn);
    let store = Store::new(path);
    assert!(matches!(store.init(), Err(BusError::NotBusDb)));
}

#[test]
fn json_usage_error_is_json_when_requested() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args(["--json", "send", "--bogus"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let value = json_stdout(&output);
    assert_eq!(value["ok"], false);
    assert_eq!(value["error"]["code"], "USAGE");
}

#[test]
fn task_create_claim_done_is_exactly_once() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "check the parser".into(),
            spec: Some("read src/lib.rs".into()),
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(task.state, "ready");

    let claims = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].task.id, task.id);
    let dispatch = claims[0].dispatch_id.clone();

    let done = store
        .task_done(&buslet::TaskDoneReq {
            task_id: task.id.clone(),
            agent: "worker".into(),
            dispatch_id: dispatch.clone(),
            result: Some("ok".into()),
        })
        .unwrap();
    assert_eq!(done.state, "completed");
    assert!(!done.already);

    let again = store
        .task_done(&buslet::TaskDoneReq {
            task_id: task.id.clone(),
            agent: "worker".into(),
            dispatch_id: dispatch.clone(),
            result: Some("ok".into()),
        })
        .unwrap();
    assert!(again.already);

    assert!(
        store
            .task_claim(&buslet::TaskClaimQuery {
                agent: "worker".into(),
                limit: 1,
                lease_secs: 1800,
                wait_secs: 0,
            })
            .unwrap()
            .is_empty()
    );

    let show = store.task_show(&task.id).unwrap();
    assert_eq!(show.task.state, "completed");
    assert_eq!(show.dispatches.len(), 1);
    assert_eq!(show.dispatches[0].state, "completed");
}

#[test]
fn task_stale_dispatch_is_rejected() {
    let (_dir, _path, store) = setup();
    let first = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "first".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    let first_claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let second = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "second".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    let second_claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();

    assert!(matches!(
        store.task_done(&buslet::TaskDoneReq {
            task_id: second.id.clone(),
            agent: "worker".into(),
            dispatch_id: first_claim[0].dispatch_id.clone(),
            result: None,
        }),
        Err(BusError::StaleDispatch(_))
    ));
    assert_eq!(first.id, first_claim[0].task.id);
    assert_eq!(second.id, second_claim[0].task.id);
}

#[test]
fn task_release_retries_then_blocks() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "retry".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let released = store
        .task_release(&buslet::TaskReleaseReq {
            task_id: task.id.clone(),
            agent: "worker".into(),
            dispatch_id: claim[0].dispatch_id.clone(),
            retry: true,
            blocked: false,
            reason: Some("need context".into()),
        })
        .unwrap();
    assert_eq!(released.state, "ready");

    let again = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    assert_eq!(again.len(), 1);
    assert_ne!(again[0].dispatch_id, claim[0].dispatch_id);

    let blocked = store
        .task_release(&buslet::TaskReleaseReq {
            task_id: task.id.clone(),
            agent: "worker".into(),
            dispatch_id: again[0].dispatch_id.clone(),
            retry: false,
            blocked: true,
            reason: Some("needs a human".into()),
        })
        .unwrap();
    assert_eq!(blocked.state, "blocked");
    assert!(
        store
            .task_claim(&buslet::TaskClaimQuery {
                agent: "worker".into(),
                limit: 1,
                lease_secs: 1800,
                wait_secs: 0,
            })
            .unwrap()
            .is_empty()
    );
}

#[test]
fn task_lease_expiry_creates_new_dispatch() {
    let (_dir, path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "lease".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    let first = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE dispatches SET lease_until=?1 WHERE id=?2",
        params![now_ms() - 1, first[0].dispatch_id],
    )
    .unwrap();

    let second = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    assert_eq!(second.len(), 1);
    assert_ne!(second[0].dispatch_id, first[0].dispatch_id);
    let show = store.task_show(&task.id).unwrap();
    assert_eq!(show.dispatches.len(), 2);
    assert_eq!(show.dispatches[0].state, "abandoned");
    assert_eq!(show.dispatches[1].state, "dispatched");
}

#[test]
fn task_cancel_requires_creator_or_owner() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: None,
            title: "cancel".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        store.task_cancel(&task.id, "worker", None),
        Err(BusError::NotOwner(_))
    ));
    let outcome = store.task_cancel(&task.id, "coord", None).unwrap();
    assert_eq!(outcome.state, "canceled");
    assert!(store.task_cancel(&task.id, "coord", None).unwrap().already);
}

#[test]
fn who_lists_agents_and_pending_counts() {
    let (_dir, _path, store) = setup();
    send(&store, "a", "b", "one");
    send(&store, "b", "a", "two");
    store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "who task".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    let rows = store.who().unwrap();
    assert_eq!(rows.len(), 4);
    let a = rows.iter().find(|r| r.agent == "a").unwrap();
    let b = rows.iter().find(|r| r.agent == "b").unwrap();
    assert_eq!(a.sent, 1);
    assert_eq!(a.received, 1);
    assert_eq!(b.sent, 1);
    assert_eq!(b.received, 1);
    assert_eq!(b.pending, 1);
    assert!(rows.iter().any(|r| r.agent == "coord"));
    assert!(rows.iter().any(|r| r.agent == "worker"));
}

#[test]
fn watch_once_prints_history_without_claiming() {
    let (_dir, path, store) = setup();
    send(&store, "a", "b", "one");
    send(&store, "a", "b", "two");

    let output = bin(&path)
        .args(["watch", "--once", "--since", "0", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let lines: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["seq"], 1);
    assert_eq!(lines[1]["seq"], 2);

    let status = store.status().unwrap();
    assert_eq!(status.counts.get("pending"), Some(&2));
}

#[test]
fn v1_database_migrates_to_v7() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v1.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE messages (
          seq INTEGER PRIMARY KEY AUTOINCREMENT,
          id TEXT NOT NULL UNIQUE,
          created_at INTEGER NOT NULL,
          from_agent TEXT NOT NULL,
          to_agent TEXT NOT NULL,
          thread_id TEXT,
          reply_to TEXT,
          kind TEXT NOT NULL DEFAULT 'message',
          priority INTEGER NOT NULL DEFAULT 0,
          body TEXT NOT NULL,
          meta TEXT,
          state TEXT NOT NULL DEFAULT 'pending',
          claimed_by TEXT,
          claimed_at INTEGER,
          lease_until INTEGER,
          acked_at INTEGER,
          attempts INTEGER NOT NULL DEFAULT 0,
          next_attempt_at INTEGER,
          expires_at INTEGER,
          dedupe_key TEXT,
          note TEXT
        );
        CREATE INDEX idx_messages_inbox ON messages(to_agent, state, priority DESC, seq);
        CREATE UNIQUE INDEX idx_messages_dedupe
          ON messages(from_agent, dedupe_key) WHERE dedupe_key IS NOT NULL;
        PRAGMA user_version = 1;
        "#,
    )
    .unwrap();
    drop(conn);

    let store = Store::new(path);
    let outcome = store.init().unwrap();
    assert!(outcome.migrated);
    assert_eq!(outcome.schema_version, 7);

    let conn = Connection::open(store.path()).unwrap();
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='index'")
        .unwrap();
    let names: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    for index in [
        "idx_messages_reply_owner",
        "idx_messages_lease",
        "idx_messages_gc",
        "idx_messages_thread",
    ] {
        assert!(names.iter().any(|name| name == index), "missing {index}");
    }
    let has_model: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('tasks') WHERE name='model'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(has_model, 1);
    drop(stmt);
    drop(conn);

    let message = store
        .send(&SendReq {
            agent: "a".into(),
            to: "b".into(),
            body: "migrated".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap()
        .messages
        .remove(0);
    store
        .claim(&ClaimQuery {
            agent: "b".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
            peek: false,
            task_id: None,
        })
        .unwrap();
    store
        .reply(&ReplyReq {
            parent_id: message.id.clone(),
            agent: "b".into(),
            body: "first".into(),
        })
        .unwrap();
    let duplicate = store
        .reply(&ReplyReq {
            parent_id: message.id,
            agent: "b".into(),
            body: "second".into(),
        })
        .unwrap();
    assert!(duplicate.already);

    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: None,
            title: "after migration".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(task.state, "ready");
}

#[test]
fn task_claim_is_exclusive_across_processes() {
    let (_dir, path, store) = setup();
    for i in 0..20 {
        store
            .task_create(&buslet::TaskCreateReq {
                created_by: "coord".into(),
                owner: Some("worker".into()),
                title: format!("task {i}"),
                spec: None,
                meta: None,
                thread_id: None,
                ..Default::default()
            })
            .unwrap();
    }

    let mut children = Vec::new();
    for _ in 0..4 {
        let child = bin(&path)
            .args([
                "task", "claim", "--agent", "worker", "--limit", "5", "--json",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        children.push(child);
    }

    let mut task_ids = Vec::new();
    let mut dispatch_ids = Vec::new();
    for child in children {
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "task claim failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value = json_stdout(&output);
        for claim in value["claims"].as_array().unwrap() {
            task_ids.push(claim["task"]["id"].as_str().unwrap().to_string());
            dispatch_ids.push(claim["dispatch_id"].as_str().unwrap().to_string());
        }
    }
    task_ids.sort();
    task_ids.dedup();
    dispatch_ids.sort();
    dispatch_ids.dedup();
    assert_eq!(task_ids.len(), 20);
    assert_eq!(dispatch_ids.len(), 20);
}

#[test]
fn task_fail_marks_failed() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "fail".into(),
            spec: None,
            meta: None,
            thread_id: None,
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let outcome = store
        .task_fail(
            &task.id,
            "worker",
            &claim[0].dispatch_id,
            Some("cannot parse"),
        )
        .unwrap();
    assert_eq!(outcome.state, "failed");
    assert!(
        store
            .task_claim(&buslet::TaskClaimQuery {
                agent: "worker".into(),
                limit: 1,
                lease_secs: 1800,
                wait_secs: 0,
            })
            .unwrap()
            .is_empty()
    );
}

#[test]
fn message_task_link_and_filter() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "linked".into(),
            ..Default::default()
        })
        .unwrap();
    let task_id = task.task.id.clone();
    let batch = store
        .send(&SendReq {
            agent: "coord".into(),
            to: "worker".into(),
            body: "context".into(),
            thread_id: None,
            task_id: Some(task_id.clone()),
            kind: "task".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    let message_id = batch.messages[0].id.clone();

    let claimed = store
        .claim(&ClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
            peek: false,
            task_id: Some(task_id.clone()),
        })
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, message_id);
    store.ack(&message_id, "worker").unwrap();

    let show = store.task_show(&task_id).unwrap();
    assert_eq!(show.messages.len(), 1);
    assert_eq!(show.messages[0].task_id.as_deref(), Some(task_id.as_str()));

    assert!(matches!(
        store.send(&SendReq {
            agent: "coord".into(),
            to: "worker".into(),
            body: "bad".into(),
            thread_id: None,
            task_id: Some(ulid::Ulid::generate().to_string()),
            kind: "task".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        }),
        Err(BusError::NotFound(_))
    ));
}

#[test]
fn touch_extends_message_lease() {
    let (_dir, _path, store) = setup();
    let id = send(&store, "sender", "worker", "long work");
    claim(&store, "worker", 1);
    let outcome = store.touch(&id, "worker", 3600).unwrap();
    assert!(!outcome.already);
    assert!(matches!(
        store.touch(&id, "other", 3600),
        Err(BusError::ClaimedByOther(_))
    ));
    store.ack(&id, "worker").unwrap();
    assert!(store.touch(&id, "worker", 3600).unwrap().already);
}

#[test]
fn task_heartbeat_extends_dispatch_lease() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "heartbeat".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let heartbeat = store
        .task_heartbeat(&task.task.id, "worker", &claim[0].dispatch_id, 3600)
        .unwrap();
    assert_eq!(heartbeat.dispatch_id, claim[0].dispatch_id);
    assert!(matches!(
        store.task_heartbeat(&task.task.id, "other", &claim[0].dispatch_id, 3600),
        Err(BusError::ClaimedByOther(_))
    ));
}

#[test]
fn task_retry_and_assign() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "recover".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    store
        .task_release(&buslet::TaskReleaseReq {
            task_id: task.task.id.clone(),
            agent: "worker".into(),
            dispatch_id: claim[0].dispatch_id.clone(),
            retry: false,
            blocked: true,
            reason: Some("blocked".into()),
        })
        .unwrap();
    let retry = store.task_retry(&task.task.id, "coord").unwrap();
    assert_eq!(retry.state, "ready");

    let assigned = store
        .task_assign(&task.task.id, "coord", Some("worker2"), false)
        .unwrap();
    assert_eq!(assigned.owner.as_deref(), Some("worker2"));
    let claim2 = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker2".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    assert_eq!(claim2.len(), 1);
    assert!(matches!(
        store.task_assign(&task.task.id, "coord", Some("worker3"), false),
        Err(BusError::TaskState(_))
    ));
}

#[test]
fn broadcast_and_groups() {
    let (_dir, _path, store) = setup();
    send(&store, "coord", "b", "hello b");
    send(&store, "coord", "c", "hello c");
    store.group_add("team", &["b".into(), "c".into()]).unwrap();
    assert_eq!(store.group_list().unwrap().len(), 2);

    let group_batch = store
        .send(&SendReq {
            agent: "coord".into(),
            to: "@group:team".into(),
            body: "team message".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    assert_eq!(group_batch.messages.len(), 2);
    let mut recipients: Vec<_> = group_batch
        .messages
        .iter()
        .map(|m| m.to_agent.clone())
        .collect();
    recipients.sort();
    assert_eq!(recipients, vec!["b", "c"]);

    let all_batch = store
        .send(&SendReq {
            agent: "coord".into(),
            to: "@all".into(),
            body: "all message".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    assert!(all_batch.messages.len() >= 2);
    assert!(all_batch.messages.iter().all(|m| m.to_agent != "coord"));
}

#[test]
fn request_and_await_reply() {
    let (_dir, _path, store) = setup();
    let responder = store.clone();
    let handle = std::thread::spawn(move || {
        loop {
            let messages = responder
                .claim(&ClaimQuery {
                    agent: "omp".into(),
                    limit: 1,
                    lease_secs: 1800,
                    wait_secs: 1,
                    peek: false,
                    task_id: None,
                })
                .unwrap();
            if let Some(message) = messages.first() {
                responder
                    .reply(&ReplyReq {
                        parent_id: message.id.clone(),
                        agent: "omp".into(),
                        body: "pong".into(),
                    })
                    .unwrap();
                break;
            }
        }
    });
    let outcome = store
        .request(
            &SendReq {
                agent: "codex".into(),
                to: "omp".into(),
                body: "ping".into(),
                thread_id: None,
                task_id: None,
                kind: "request".into(),
                priority: 0,
                meta: None,
                dedupe_key: None,
                expires_in: None,
            },
            5,
        )
        .unwrap();
    handle.join().unwrap();
    assert_eq!(outcome.reply.body, "pong");
    assert_eq!(outcome.reply.from_agent, "omp");
}

#[test]
fn export_import_and_backup() {
    let (_dir, _path, store) = setup();
    send(&store, "a", "b", "one");
    store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "exported".into(),
            model: Some("example/model".into()),
            ..Default::default()
        })
        .unwrap();
    store.group_add("team", &["a".into()]).unwrap();
    let data = store.export().unwrap();
    assert_eq!(data.messages.len(), 1);
    assert_eq!(data.tasks.len(), 1);
    assert_eq!(data.tasks[0].model.as_deref(), Some("example/model"));
    assert_eq!(data.groups.len(), 1);

    let dir = tempfile::tempdir().unwrap();
    let path2 = dir.path().join("copy.db");
    let store2 = Store::new(path2.clone());
    store2.init().unwrap();
    let imported = store2.import(&data, false).unwrap();
    assert_eq!(imported.messages, 1);
    assert_eq!(imported.tasks, 1);
    assert_eq!(imported.groups, 1);
    assert!(matches!(
        store2.import(&data, false),
        Err(BusError::NotEmpty)
    ));
    let forced = store2.import(&data, true).unwrap();
    assert_eq!(forced.messages, 1);
    assert_eq!(store2.export().unwrap().messages.len(), 1);
    assert_eq!(
        store2.export().unwrap().tasks[0].model.as_deref(),
        Some("example/model")
    );

    let backup = dir.path().join("backup.db");
    let bytes = store2.backup(&backup).unwrap();
    assert!(bytes > 0);
    assert!(backup.exists());
}

#[test]
fn import_drops_pids_of_live_dispatches() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "live".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store.task_claim_one(&task.id, "worker", 60).unwrap();
    let mut data = store.export().unwrap();
    let dispatch = data
        .dispatches
        .iter_mut()
        .find(|d| d.id == claim.dispatch_id)
        .unwrap();
    assert_eq!(dispatch.state, "dispatched");
    // Simulate an export taken on another machine: these PIDs may belong to
    // unrelated local processes after import.
    dispatch.runner_pid = Some(4242);
    dispatch.runner_pgid = Some(4242);

    let dir = tempfile::tempdir().unwrap();
    let path2 = dir.path().join("imported.db");
    let store2 = Store::new(path2);
    store2.init().unwrap();
    store2.import(&data, false).unwrap();

    let imported = store2.export().unwrap();
    let dispatch = imported
        .dispatches
        .iter()
        .find(|d| d.id == claim.dispatch_id)
        .unwrap();
    assert_eq!(dispatch.runner_pid, None);
    assert_eq!(dispatch.runner_pgid, None);
}

#[test]
fn gc_vacuum_removes_acked() {
    let (_dir, path, store) = setup();
    let id = send(&store, "a", "b", "old");
    claim(&store, "b", 1);
    store.ack(&id, "b").unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE messages SET acked_at=?1 WHERE id=?2",
        params![now_ms() - 2 * 86_400_000, id],
    )
    .unwrap();
    drop(conn);
    let result = store.gc(1, 0, false, true).unwrap();
    assert_eq!(result.acked_deleted, 1);
    assert!(result.vacuumed);
}

#[test]
fn task_create_dedupe_priority_and_due() {
    let (_dir, _path, store) = setup();
    let first = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "dedupe".into(),
            dedupe_key: Some("T1".into()),
            ..Default::default()
        })
        .unwrap();
    let second = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "dedupe again".into(),
            dedupe_key: Some("T1".into()),
            ..Default::default()
        })
        .unwrap();
    assert!(second.already);
    assert_eq!(second.task.id, first.task.id);

    store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "low".into(),
            priority: -10,
            ..Default::default()
        })
        .unwrap();
    let high = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "high".into(),
            priority: 10,
            due_in: Some(60),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    assert_eq!(claim[0].task.id, high.task.id);
}

#[test]
fn v2_database_migrates_to_v7() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE messages (
          seq INTEGER PRIMARY KEY AUTOINCREMENT,
          id TEXT NOT NULL UNIQUE,
          created_at INTEGER NOT NULL,
          from_agent TEXT NOT NULL,
          to_agent TEXT NOT NULL,
          thread_id TEXT,
          reply_to TEXT,
          kind TEXT NOT NULL DEFAULT 'message',
          priority INTEGER NOT NULL DEFAULT 0,
          body TEXT NOT NULL,
          meta TEXT,
          state TEXT NOT NULL DEFAULT 'pending',
          claimed_by TEXT,
          claimed_at INTEGER,
          lease_until INTEGER,
          acked_at INTEGER,
          attempts INTEGER NOT NULL DEFAULT 0,
          next_attempt_at INTEGER,
          expires_at INTEGER,
          dedupe_key TEXT,
          note TEXT
        );
        CREATE TABLE tasks (
          id TEXT PRIMARY KEY,
          created_at INTEGER NOT NULL,
          updated_at INTEGER NOT NULL,
          created_by TEXT NOT NULL,
          owner TEXT,
          title TEXT NOT NULL,
          spec TEXT,
          meta TEXT,
          state TEXT NOT NULL,
          result TEXT,
          thread_id TEXT
        );
        CREATE INDEX idx_tasks_queue ON tasks(state, owner, created_at, id);
        CREATE INDEX idx_tasks_thread ON tasks(thread_id);
        CREATE TABLE dispatches (
          id TEXT PRIMARY KEY,
          task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
          agent TEXT NOT NULL,
          state TEXT NOT NULL,
          created_at INTEGER NOT NULL,
          lease_until INTEGER NOT NULL,
          finished_at INTEGER,
          result TEXT,
          note TEXT
        );
        CREATE INDEX idx_dispatches_task ON dispatches(task_id, created_at);
        CREATE UNIQUE INDEX idx_dispatches_active
          ON dispatches(task_id) WHERE state='dispatched';
        PRAGMA user_version = 2;
        "#,
    )
    .unwrap();
    drop(conn);

    let store = Store::new(path);
    let outcome = store.init().unwrap();
    assert!(outcome.migrated);
    assert_eq!(outcome.schema_version, 7);
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "v2 migrated".into(),
            priority: 5,
            due_in: Some(60),
            model: Some("example/model".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(task.task.priority, 5);
    assert!(task.task.due_at.is_some());
    assert_eq!(task.task.model.as_deref(), Some("example/model"));
}

#[test]
fn migration_reports_duplicate_reply_rows() {
    let (_dir, path, store) = setup();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("DROP INDEX idx_messages_reply_owner;")
        .unwrap();
    conn.execute(
        "INSERT INTO messages
         (id,created_at,from_agent,to_agent,reply_to,kind,body,state,attempts)
         VALUES ('01M9D4ZZZZZZZZZZZZZZZZZZZ1',1,'a','b','parent','reply','one','pending',0),
                ('01M9D4ZZZZZZZZZZZZZZZZZZZ2',2,'a','b','parent','reply','two','pending',0)",
        [],
    )
    .unwrap();
    drop(conn);

    match store.init() {
        Err(BusError::Migration(message)) => {
            assert!(
                message.contains("duplicate"),
                "unexpected message: {message}"
            );
        }
        other => panic!("expected Migration, got {other:?}"),
    }
}

#[test]
fn expired_lease_rejects_touch_and_ack() {
    let (_dir, path, store) = setup();
    let id = send(&store, "sender", "worker", "long work");
    assert_eq!(claim(&store, "worker", 1).len(), 1);

    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE messages SET lease_until=?1 WHERE id=?2",
        params![now_ms() - 1, &id],
    )
    .unwrap();

    assert!(matches!(
        store.touch(&id, "worker", 3600),
        Err(BusError::LeaseExpired(_))
    ));
    assert!(matches!(
        store.ack(&id, "worker"),
        Err(BusError::LeaseExpired(_))
    ));
}

#[test]
fn task_expired_lease_rejects_heartbeat_and_done() {
    let (_dir, path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "expired lease".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();

    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE dispatches SET lease_until=?1 WHERE id=?2",
        params![now_ms() - 1, &claim[0].dispatch_id],
    )
    .unwrap();

    let heartbeat = store.task_heartbeat(&task.id, "worker", &claim[0].dispatch_id, 3600);
    assert!(
        matches!(heartbeat, Err(BusError::LeaseExpired(_))),
        "unexpected heartbeat result: {heartbeat:?}"
    );
    assert!(matches!(
        store.task_done(&buslet::TaskDoneReq {
            task_id: task.id.clone(),
            agent: "worker".into(),
            dispatch_id: claim[0].dispatch_id.clone(),
            result: Some("too late".into()),
        }),
        Err(BusError::LeaseExpired(_))
    ));
}

#[test]
fn negative_priority_is_accepted_by_cli() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "send",
            "--agent",
            "codex",
            "--to",
            "omp",
            "--priority",
            "-10",
            "--body",
            "low",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "send failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let output = bin(&path)
        .args(["inbox", "--agent", "omp", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["messages"][0]["priority"], -10);
}

#[test]
fn task_done_accepts_result_alias() {
    let (_dir, path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "result alias".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();

    let output = bin(&path)
        .args([
            "task",
            "done",
            &task.id,
            "--dispatch",
            &claim[0].dispatch_id,
            "--agent",
            "worker",
            "--result",
            "done via alias",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task done failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["state"], "completed");
}

#[test]
fn unknown_recipient_sets_warning_after_history_exists() {
    let (_dir, _path, store) = setup();
    let batch = store
        .send(&SendReq {
            agent: "codex".into(),
            to: "newbie".into(),
            body: "hi".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    // The first message in a fresh database has no history to compare
    // against; it should not trigger a typo warning.
    assert!(batch.warning.is_none());

    let batch = store
        .send(&SendReq {
            agent: "codex".into(),
            to: "omp".into(),
            body: "hi".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    assert!(
        batch
            .warning
            .as_deref()
            .is_some_and(|w| w.contains("unknown recipient"))
    );

    let batch = store
        .send(&SendReq {
            agent: "codex".into(),
            to: "omp".into(),
            body: "again".into(),
            thread_id: None,
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    assert!(batch.warning.is_none());
}

#[test]
fn log_thread_does_not_require_agent_or_all() {
    let (_dir, path, store) = setup();
    let thread = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    store
        .send(&SendReq {
            agent: "codex".into(),
            to: "omp".into(),
            body: "threaded".into(),
            thread_id: Some(thread.into()),
            task_id: None,
            kind: "message".into(),
            priority: 0,
            meta: None,
            dedupe_key: None,
            expires_in: None,
        })
        .unwrap();
    let output = bin(&path)
        .args(["log", "--thread", thread, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "log failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["count"], 1);
}

#[test]
fn task_done_accepts_dispatch_as_positional() {
    let (_dir, path, store) = setup();
    store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "dispatch shorthand".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();

    let output = bin(&path)
        .args([
            "task",
            "done",
            &claim[0].dispatch_id,
            "--agent",
            "worker",
            "--result",
            "short",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task done failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["state"], "completed");
    assert_eq!(value["id"], claim[0].task.id);
}

#[test]
fn timeout_uses_exit_code_4() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "request",
            "--agent",
            "codex",
            "--to",
            "omp",
            "--body",
            "nobody answers",
            "--timeout",
            "0",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(4));
    let value = json_stdout(&output);
    assert_eq!(value["error"]["code"], "TIMEOUT");
    assert_eq!(value["error"]["retryable"], false);
}

#[test]
fn v3_database_migrates_to_v7() {
    let (_dir, path, _store) = setup();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "ALTER TABLE tasks DROP COLUMN model;
         ALTER TABLE tasks DROP COLUMN runner;
         ALTER TABLE tasks DROP COLUMN cwd;
         ALTER TABLE tasks DROP COLUMN lease_secs;
         ALTER TABLE tasks DROP COLUMN timeout_secs;
         ALTER TABLE tasks DROP COLUMN timeout_grace_secs;
         ALTER TABLE tasks DROP COLUMN hard_timeout_secs;
         ALTER TABLE tasks DROP COLUMN last_run_reason;
         ALTER TABLE tasks DROP COLUMN last_error;
         ALTER TABLE dispatches DROP COLUMN runner;
         ALTER TABLE dispatches DROP COLUMN runner_pid;
         ALTER TABLE dispatches DROP COLUMN runner_pgid;
         ALTER TABLE dispatches DROP COLUMN timeout_secs;
         ALTER TABLE dispatches DROP COLUMN timeout_grace_secs;
         ALTER TABLE dispatches DROP COLUMN hard_timeout_secs;
         ALTER TABLE dispatches DROP COLUMN log_path;
         PRAGMA user_version = 3;",
    )
    .unwrap();
    drop(conn);

    let store = Store::new(path);
    let outcome = store.init().unwrap();
    assert!(outcome.migrated);
    assert_eq!(outcome.schema_version, 7);

    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "v3 migrated".into(),
            model: Some("example/model".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(task.task.model.as_deref(), Some("example/model"));
}

#[test]
fn task_model_cli_roundtrip() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "model task",
            "--model",
            "example/model",
            "--no-run",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task create failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["task"]["model"], "example/model");
    assert_eq!(value["run"]["started"], false);

    let output = bin(&path)
        .args(["task", "claim", "--agent", "worker", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["claims"][0]["task"]["model"], "example/model");

    let output = bin(&path)
        .args(["task", "list", "--agent", "worker", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["tasks"][0]["model"], "example/model");
}

#[test]
fn import_accepts_export_without_model() {
    let (_dir, _path, store) = setup();
    store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "old export".into(),
            ..Default::default()
        })
        .unwrap();
    let data = store.export().unwrap();
    let mut value = serde_json::to_value(&data).unwrap();
    value["tasks"][0].as_object_mut().unwrap().remove("model");
    let old: buslet::ExportData = serde_json::from_value(value).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let store2 = Store::new(dir.path().join("copy.db"));
    store2.init().unwrap();
    store2.import(&old, false).unwrap();
    assert!(store2.export().unwrap().tasks[0].model.is_none());
}

#[test]
fn task_create_queues_by_default_and_run_starts_runner() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", "/bin/true")
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "queued by default",
            "--model",
            "example/model",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task create failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["run"]["started"], false);
    assert_eq!(value["run"]["reason"], "no_run");
    assert_eq!(value["task"]["state"], "ready");

    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", "/bin/true")
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "auto run",
            "--model",
            "example/model",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task create failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["run"]["started"], true);
    assert_eq!(value["run"]["runner"], "opencode");
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let mut state = String::new();
    for _ in 0..200 {
        let output = bin(&path)
            .args(["task", "show", &task_id, "--json"])
            .output()
            .unwrap();
        if output.status.success() {
            let value = json_stdout(&output);
            state = value["task"]["state"].as_str().unwrap_or("").to_string();
            if state == "completed" || state == "failed" {
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert_eq!(state, "completed");

    let output = bin(&path)
        .args(["task", "show", &task_id, "--json"])
        .output()
        .unwrap();
    let value = json_stdout(&output);
    assert!(
        value["task"]["result"]
            .as_str()
            .unwrap_or("")
            .contains("exit=0")
    );
}

#[test]
fn human_message_views_include_ulids() {
    let (_dir, path, _store) = setup();
    let send = bin(&path)
        .args([
            "send",
            "--agent",
            "codex",
            "--to",
            "omp",
            "--body",
            "human check",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(send.status.success());
    let value = json_stdout(&send);
    let id = value["id"].as_str().unwrap().to_string();

    let inbox = bin(&path)
        .args(["inbox", "--agent", "omp", "--limit", "1"])
        .output()
        .unwrap();
    assert!(inbox.status.success());
    let text = String::from_utf8_lossy(&inbox.stdout);
    assert!(text.contains(&id), "inbox output missing ULID: {text}");

    let log = bin(&path).args(["log", "--agent", "omp"]).output().unwrap();
    assert!(log.status.success());
    let text = String::from_utf8_lossy(&log.stdout);
    assert!(text.contains(&id), "log output missing ULID: {text}");

    let watch = bin(&path)
        .args(["watch", "--once", "--since", "0", "--agent", "omp"])
        .output()
        .unwrap();
    assert!(watch.status.success());
    let text = String::from_utf8_lossy(&watch.stdout);
    assert!(text.contains(&id), "watch output missing ULID: {text}");

    let create = bin(&path)
        .args([
            "task", "create", "--agent", "coord", "--title", "linked", "--json",
        ])
        .output()
        .unwrap();
    assert!(create.status.success());
    let task_id = json_stdout(&create)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let link = bin(&path)
        .args([
            "send", "--agent", "coord", "--to", "omp", "--task", &task_id, "--body", "ctx",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(link.status.success());
    let linked_id = json_stdout(&link)["id"].as_str().unwrap().to_string();
    let show = bin(&path)
        .args(["task", "show", &task_id])
        .output()
        .unwrap();
    assert!(show.status.success());
    let text = String::from_utf8_lossy(&show.stdout);
    assert!(text.contains(&linked_id), "task show missing ULID: {text}");
}

#[test]
fn status_agent_filters_per_agent_details() {
    let (_dir, path, _store) = setup();
    let send = bin(&path)
        .args([
            "send", "--agent", "alice", "--to", "bob", "--body", "one", "--json",
        ])
        .output()
        .unwrap();
    assert!(send.status.success());
    let send = bin(&path)
        .args([
            "send", "--agent", "carol", "--to", "dave", "--body", "two", "--json",
        ])
        .output()
        .unwrap();
    assert!(send.status.success());
    let inbox = bin(&path)
        .args(["inbox", "--agent", "dave", "--json"])
        .output()
        .unwrap();
    assert!(inbox.status.success());

    let output = bin(&path)
        .args(["status", "--agent", "bob", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "status --agent failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["pending_by_agent"]["bob"], 1);
    assert!(value["pending_by_agent"].get("dave").is_none());
    assert!(value["claimed_by_agent"].get("dave").is_none());
    assert!(value["oldest_pending_at"].is_string());

    let output = bin(&path).args(["status", "--json"]).output().unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["pending_by_agent"]["bob"], 1);
    assert_eq!(value["claimed_by_agent"]["dave"]["count"], 1);
}

#[test]
fn task_result_human_does_not_duplicate_output_tail() {
    let (dir, path, _store) = setup();
    let stub = write_stub(
        &dir,
        "dup.sh",
        "#!/bin/sh\ncat >/dev/null\necho DUP-MARKER\n",
    );
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "dup",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let task_id = json_stdout(&output)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "10", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let output = bin(&path)
        .args(["task", "result", &task_id, "--tail", "20"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        text.matches("DUP-MARKER").count(),
        1,
        "output tail duplicated: {text}"
    );
}

#[test]
fn release_acked_message_returns_already_acked() {
    let (_dir, path, store) = setup();
    let id = send(&store, "sender", "worker", "done");
    assert_eq!(claim(&store, "worker", 1).len(), 1);
    store.ack(&id, "worker").unwrap();
    assert!(matches!(
        store.release(&id, "worker", 0, false, None),
        Err(BusError::AlreadyAcked(_))
    ));

    let output = bin(&path)
        .args(["release", &id, "--agent", "worker", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let value = json_stdout(&output);
    assert_eq!(value["error"]["code"], "ALREADY_ACKED");
}

#[test]
fn runner_list_shows_dispatched_task_without_process() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "manual runner",
            "--no-run",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .args(["task", "claim", "--agent", "worker", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let output = bin(&path)
        .args(["runner", "list", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["count"], 1);
    assert_eq!(value["runners"][0]["task_id"], task_id);
    assert_eq!(value["runners"][0]["alive"], false);
    assert!(value["runners"][0]["pid"].is_null());
}

#[test]
fn runner_kill_stops_all_live_runners() {
    use std::os::unix::fs::PermissionsExt;

    let (dir, path, _store) = setup();
    let script = dir.path().join("fake-runner.sh");
    std::fs::write(&script, "#!/bin/sh\nsleep 5\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &script)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "killable",
            "--model",
            "x",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task create failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let mut seen = false;
    for _ in 0..40 {
        let output = bin(&path)
            .args(["runner", "list", "--json"])
            .output()
            .unwrap();
        if output.status.success() {
            let value = json_stdout(&output);
            if value["count"].as_u64() == Some(1) {
                seen = true;
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(seen, "runner did not appear in runner list");

    let output = bin(&path)
        .args(["runner", "kill", "--all", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "runner kill failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["count"], 1);
    assert_eq!(value["killed"][0]["task_id"], task_id);
    assert_eq!(value["killed"][0]["task_aborted"], true);

    let output = bin(&path)
        .args(["task", "show", &task_id, "--json"])
        .output()
        .unwrap();
    let value = json_stdout(&output);
    assert_eq!(value["task"]["state"], "failed");
    assert!(
        value["task"]["result"]
            .as_str()
            .unwrap_or("")
            .contains("killed by bus runner kill")
    );

    let output = bin(&path)
        .args(["runner", "list", "--json"])
        .output()
        .unwrap();
    let value = json_stdout(&output);
    assert_eq!(value["count"], 0);
}

#[test]
fn human_task_output_escapes_control_characters() {
    let (_dir, path, _store) = setup();
    let title = "safe\u{1b}]0;pwned\u{7}title";
    let output = bin(&path)
        .args([
            "task", "create", "--agent", "coord", "--title", title, "--no-run", "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());

    let output = bin(&path).args(["task", "list"]).output().unwrap();
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(!text.contains('\u{1b}'));
    assert!(!text.contains('\u{7}'));
}

#[test]
fn runner_kill_with_dispatch_only_stops_that_runner() {
    use std::os::unix::fs::PermissionsExt;

    let (dir, path, _store) = setup();
    let script = dir.path().join("fake-runner.sh");
    std::fs::write(&script, "#!/bin/sh\nsleep 30\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut created = Vec::new();
    for title in ["first", "second"] {
        let output = bin(&path)
            .env("BUS_OPENCODE_BIN", &script)
            .args([
                "task",
                "create",
                "--agent",
                "coord",
                "--owner",
                "worker",
                "--title",
                title,
                "--model",
                "x",
                "--run",
                "--trusted",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "task create failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value = json_stdout(&output);
        created.push((
            value["task"]["id"].as_str().unwrap().to_string(),
            value["run"]["dispatch_id"].as_str().unwrap().to_string(),
        ));
    }

    let mut seen = 0;
    for _ in 0..60 {
        let output = bin(&path)
            .args(["runner", "list", "--json"])
            .output()
            .unwrap();
        if output.status.success() {
            let value = json_stdout(&output);
            seen = value["count"].as_u64().unwrap_or(0);
            if seen == 2 {
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(seen, 2, "both runners should be visible");

    let (first_task, first_dispatch) = &created[0];
    let (second_task, _) = &created[1];
    let output = bin(&path)
        .args(["runner", "kill", first_dispatch, "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "runner kill failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["count"], 1);
    assert_eq!(value["killed"][0]["dispatch_id"], first_dispatch.as_str());

    let output = bin(&path)
        .args(["task", "show", second_task, "--json"])
        .output()
        .unwrap();
    let value = json_stdout(&output);
    assert_eq!(value["task"]["state"], "dispatched");
    assert_eq!(value["task"]["id"], second_task.as_str());
    assert_ne!(value["task"]["id"], first_task.as_str());

    let output = bin(&path)
        .args(["runner", "kill", "--all", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
}

#[test]
fn runner_kill_requires_all_or_dispatch() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args(["runner", "kill", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let value = json_stdout(&output);
    assert_eq!(value["error"]["code"], "USAGE");
}

#[test]
fn task_create_enforces_per_agent_runner_limit() {
    use std::os::unix::fs::PermissionsExt;

    let (dir, path, _store) = setup();
    let script = dir.path().join("slow-runner.sh");
    std::fs::write(&script, "#!/bin/sh\nsleep 3\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &script)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "first",
            "--model",
            "x",
            "--max-running",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let first = json_stdout(&output);
    assert_eq!(first["run"]["started"], true);

    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &script)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "second",
            "--model",
            "x",
            "--max-running",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let second = json_stdout(&output);
    assert_eq!(second["run"]["started"], false);
    assert_eq!(second["run"]["reason"], "concurrency_limit");
    assert_eq!(second["task"]["state"], "ready");

    let output = bin(&path)
        .args(["runner", "kill", "--all", "--grace", "0", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
}

fn write_stub(dir: &TempDir, name: &str, script: &str) -> PathBuf {
    let path = dir.path().join(name);
    std::fs::write(&path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&path, perms).unwrap();
    }
    path
}

fn wait_task_state(path: &Path, task_id: &str, wanted: &str) -> Value {
    for _ in 0..100 {
        let output = bin(path)
            .args(["task", "show", task_id, "--json"])
            .output()
            .unwrap();
        if output.status.success() {
            let value = json_stdout(&output);
            if value["task"]["state"] == wanted {
                return value;
            }
            if matches!(
                value["task"]["state"].as_str(),
                Some("completed" | "failed" | "canceled" | "blocked")
            ) && wanted != value["task"]["state"]
            {
                return value;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("task {task_id} did not reach {wanted}");
}

#[test]
fn task_run_await_result_and_prompt_stdin() {
    let (dir, path, _store) = setup();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let stub = write_stub(
        &dir,
        "stub.sh",
        "#!/bin/sh\nprintf '%s' \"$*\" > \"$OUT_DIR/argv.txt\"\ncat > \"$OUT_DIR/stdin.txt\"\necho STUB-OK\n",
    );

    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .env("OUT_DIR", &out)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "run and await",
            "--body",
            "SECRET_MARKER_TEST",
            "--no-run",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .env("OUT_DIR", &out)
        .args([
            "task",
            "run",
            &task_id,
            "--trusted",
            "--agent",
            "worker",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task run failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["run"]["started"], true);

    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "10", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["timed_out"], false);
    assert_eq!(value["tasks"][0]["state"], "completed");

    let output = bin(&path)
        .args(["task", "result", &task_id, "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert!(value["result"].as_str().unwrap().contains("STUB-OK"));
    assert!(value["log"]["tail"].as_str().unwrap().contains("STUB-OK"));

    let argv = std::fs::read_to_string(out.join("argv.txt")).unwrap();
    let stdin = std::fs::read_to_string(out.join("stdin.txt")).unwrap();
    assert!(
        !argv.contains("SECRET_MARKER_TEST"),
        "prompt leaked into argv: {argv}"
    );
    assert!(
        stdin.contains("SECRET_MARKER_TEST"),
        "prompt missing from stdin: {stdin}"
    );
}

#[test]
fn task_cancel_stops_runner_process() {
    let (dir, path, _store) = setup();
    let stub = write_stub(&dir, "slow.sh", "#!/bin/sh\ncat >/dev/null\nsleep 30\n");
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "cancel me",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();
    let pid = value["run"]["pid"].as_u64().unwrap() as u32;

    let output = bin(&path)
        .args(["task", "cancel", &task_id, "--agent", "coord", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let mut gone = false;
    for _ in 0..50 {
        if !Path::new(&format!("/proc/{pid}")).exists() {
            gone = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(gone, "runner pid {pid} survived task cancel");
}

#[test]
fn task_fail_by_task_id_kills_runner() {
    let (dir, path, _store) = setup();
    let stub = write_stub(&dir, "slow.sh", "#!/bin/sh\ncat >/dev/null\nsleep 30\n");
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "fail by task",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();
    let pid = value["run"]["pid"].as_u64().unwrap() as u32;

    let output = bin(&path)
        .args([
            "task", "fail", &task_id, "--agent", "worker", "--reason", "manual", "--json",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "task fail failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value = json_stdout(&output);
    assert_eq!(value["state"], "failed");

    let mut gone = false;
    for _ in 0..50 {
        if !Path::new(&format!("/proc/{pid}")).exists() {
            gone = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(gone, "runner pid {pid} survived task fail");
}

#[test]
fn task_timeout_fails_and_stops_runner() {
    let (dir, path, _store) = setup();
    let stub = write_stub(&dir, "slow.sh", "#!/bin/sh\ncat >/dev/null\nsleep 30\n");
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "timeout me",
            "--hard-timeout",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();
    let pid = value["run"]["pid"].as_u64().unwrap() as u32;

    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "15", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["tasks"][0]["state"], "failed");
    assert!(
        value["tasks"][0]["result"]
            .as_str()
            .unwrap()
            .contains("hard-timeout=1s")
    );

    let mut gone = false;
    for _ in 0..50 {
        if !Path::new(&format!("/proc/{pid}")).exists() {
            gone = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(gone, "runner pid {pid} survived timeout");
}

#[test]
fn task_create_retry_after_concurrency_starts_existing() {
    let (dir, path, _store) = setup();
    let stub = write_stub(&dir, "slow.sh", "#!/bin/sh\ncat >/dev/null\nsleep 2\n");
    let first = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "A",
            "--dedupe-key",
            "A",
            "--max-total",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(first.status.success());
    let first_value = json_stdout(&first);
    let first_id = first_value["task"]["id"].as_str().unwrap().to_string();

    let second = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "B",
            "--dedupe-key",
            "B",
            "--max-total",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(second.status.success());
    let second_value = json_stdout(&second);
    assert_eq!(second_value["task"]["state"], "ready");
    let second_id = second_value["task"]["id"].as_str().unwrap().to_string();

    wait_task_state(&path, &first_id, "completed");

    let retry = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "B",
            "--dedupe-key",
            "B",
            "--max-total",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(retry.status.success());
    let retry_value = json_stdout(&retry);
    assert_eq!(retry_value["already"], true);
    assert_eq!(retry_value["run"]["started"], true);

    let output = bin(&path)
        .args(["task", "await", &second_id, "--timeout", "10", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["tasks"][0]["state"], "completed");
}

#[test]
fn inbox_takeover_reply_and_thread_root() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "send",
            "--agent",
            "alice",
            "--to",
            "bob",
            "--body",
            "takeover job",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let sent = json_stdout(&output);
    let parent_id = sent["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .args(["inbox", "--agent", "coord", "--takeover", "bob", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["messages"][0]["claimed_by"], "coord");
    assert_eq!(value["messages"][0]["to_agent"], "bob");

    let output = bin(&path)
        .args([
            "reply",
            &parent_id,
            "--agent",
            "coord",
            "--body",
            "taken over",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["to_agent"], "alice");

    let output = bin(&path)
        .args(["ack", &parent_id, "--agent", "coord", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let output = bin(&path)
        .args(["log", "--thread", &parent_id, "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["count"], 2);
}

#[test]
fn task_list_pagination_compact_and_status_tasks() {
    let (_dir, path, _store) = setup();
    for i in 0..3 {
        let output = bin(&path)
            .args([
                "task",
                "create",
                "--agent",
                "coord",
                "--owner",
                "worker",
                "--title",
                &format!("task {i}"),
                "--body",
                "some spec",
                "--no-run",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
    }

    let output = bin(&path)
        .args([
            "task",
            "list",
            "--limit",
            "2",
            "--offset",
            "1",
            "--compact",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["total"], 3);
    assert_eq!(value["count"], 2);
    assert_eq!(value["has_more"], false);
    assert!(value["tasks"][0]["spec"].is_null());

    let send = bin(&path)
        .args([
            "send", "--agent", "alice", "--to", "bob", "--body", "x", "--json",
        ])
        .output()
        .unwrap();
    assert!(send.status.success());
    let inbox = bin(&path)
        .args(["inbox", "--agent", "bob", "--json"])
        .output()
        .unwrap();
    assert!(inbox.status.success());

    let output = bin(&path).args(["status", "--json"]).output().unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["task_counts"]["ready"], 3);
    assert_eq!(value["claimed_by_agent"]["bob"]["count"], 1);
    assert!(value["claimed_by_agent"]["bob"]["oldest_lease_until"].is_string());
}

#[test]
fn broadcast_warns_history_and_unknown_group_is_usage() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "send", "--agent", "alice", "--to", "bob", "--body", "x", "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());

    let output = bin(&path)
        .args([
            "send", "--agent", "coord", "--to", "@all", "--body", "hello", "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert!(value["warning"].as_str().unwrap().contains("history"));

    let output = bin(&path)
        .args([
            "send",
            "--agent",
            "coord",
            "--to",
            "@group:nope",
            "--body",
            "x",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let value = json_stdout(&output);
    assert_eq!(value["error"]["code"], "USAGE");
}

#[test]
fn task_await_timeout_is_json_error() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "task", "create", "--agent", "coord", "--owner", "worker", "--title", "wait",
            "--no-run", "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "0", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(4));
    let value = json_stdout(&output);
    assert_eq!(value["ok"], false);
    assert_eq!(value["error"]["code"], "TIMEOUT");
    assert_eq!(value["error"]["retryable"], false);
    assert_eq!(value["timed_out"], true);
}

#[test]
fn task_soft_timeout_allows_grace_completion() {
    let (dir, path, _store) = setup();
    let stub = write_stub(
        &dir,
        "slow.sh",
        "#!/bin/sh\ncat >/dev/null\nsleep 2\necho DONE\n",
    );
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "soft timeout",
            "--timeout",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "15", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["tasks"][0]["state"], "completed");
    assert!(
        value["tasks"][0]["result"]
            .as_str()
            .unwrap()
            .contains("DONE")
    );
}

#[test]
fn task_graceful_term_counts_as_completed() {
    let (dir, path, _store) = setup();
    let stub = write_stub(
        &dir,
        "graceful.sh",
        "#!/bin/sh\ntrap 'echo GRACEFUL-EXIT; exit 0' TERM\ncat >/dev/null\nwhile :; do sleep 1; done\n",
    );
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "graceful term",
            "--hard-timeout",
            "1",
            "--timeout-grace",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "15", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["tasks"][0]["state"], "completed");
    let result = value["tasks"][0]["result"].as_str().unwrap();
    assert!(result.contains("completed during grace"), "result={result}");
    assert!(result.contains("GRACEFUL-EXIT"), "result={result}");
}

#[test]
fn task_await_timeout_returns_live_overdue_task() {
    let (dir, path, _store) = setup();
    let stub = write_stub(&dir, "slow.sh", "#!/bin/sh\ncat >/dev/null\nsleep 30\n");
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "overdue",
            "--timeout",
            "1",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    let task_id = value["task"]["id"].as_str().unwrap().to_string();

    let output = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "2", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(4));
    let value = json_stdout(&output);
    assert_eq!(value["timed_out"], true);
    assert_eq!(value["tasks"][0]["state"], "dispatched");
    assert_eq!(value["tasks"][0]["runner_alive"], true);
    assert_eq!(value["tasks"][0]["overdue"], true);
    assert!(value["tasks"][0]["deadline_at"].is_string());
    assert!(value["tasks"][0]["hard_deadline_at"].is_null());

    let output = bin(&path)
        .args(["task", "cancel", &task_id, "--agent", "coord", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
}

#[test]
fn timeout_grace_requires_hard_timeout() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--title",
            "bad timeout",
            "--timeout",
            "1",
            "--timeout-grace",
            "5",
            "--no-run",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let value = json_stdout(&output);
    assert_eq!(value["error"]["code"], "USAGE");
}

#[test]
fn task_run_requires_trusted_acknowledgement() {
    let (_dir, path, _store) = setup();
    let output = bin(&path)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "untrusted prompt",
            "--run",
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let value = json_stdout(&output);
    assert_eq!(value["error"]["code"], "USAGE");
    let list = bin(&path)
        .args(["task", "list", "--json"])
        .output()
        .unwrap();
    assert!(list.status.success());
    assert_eq!(json_stdout(&list)["total"], 0);

    let create = bin(&path)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "queued prompt",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(create.status.success());
    let task_id = json_stdout(&create)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let run = bin(&path)
        .args(["task", "run", &task_id, "--json"])
        .output()
        .unwrap();
    assert_eq!(run.status.code(), Some(2));
    assert_eq!(json_stdout(&run)["error"]["code"], "USAGE");
    let show = bin(&path)
        .args(["task", "show", &task_id, "--json"])
        .output()
        .unwrap();
    assert!(show.status.success());
    assert_eq!(json_stdout(&show)["task"]["state"], "ready");
}

#[test]
fn watch_once_empty_reports_no_messages() {
    let (_dir, path, _store) = setup();
    let output = bin(&path).args(["watch", "--once"]).output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("no messages"), "stdout={stdout}");
}

#[test]
fn live_watch_prints_waiting_hint_to_stderr() {
    let (_dir, path, _store) = setup();
    let mut child = bin(&path)
        .args(["watch"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(200));
    child.kill().unwrap();
    let output = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("watching for new messages after seq 0"),
        "stderr={stderr}"
    );
}

#[test]
fn read_queries_do_not_reap_and_reap_command_requeues() {
    let (_dir, path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "stale dispatch".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE dispatches SET lease_until=?1 WHERE id=?2",
        params![now_ms() - 1, &claim[0].dispatch_id],
    )
    .unwrap();
    drop(conn);

    for args in [
        vec!["status", "--json"],
        vec!["task", "list", "--json"],
        vec!["runner", "list", "--json"],
    ] {
        let output = bin(&path).args(&args).output().unwrap();
        assert!(output.status.success());
    }
    let show = bin(&path)
        .args(["task", "show", &task.id, "--json"])
        .output()
        .unwrap();
    assert!(show.status.success());
    assert_eq!(json_stdout(&show)["task"]["state"], "dispatched");

    let reap = bin(&path).args(["reap", "--json"]).output().unwrap();
    assert!(reap.status.success());
    assert_eq!(json_stdout(&reap)["reaped"], 1);
    let show = bin(&path)
        .args(["task", "show", &task.id, "--json"])
        .output()
        .unwrap();
    assert!(show.status.success());
    let value = json_stdout(&show);
    assert_eq!(value["task"]["state"], "ready");
    assert_eq!(value["dispatches"][0]["state"], "abandoned");
}

#[test]
fn reaper_respects_timeout_grace() {
    let (_dir, path, store) = setup();
    let task = store
        .task_create_with_config(
            &buslet::TaskCreateReq {
                created_by: "coord".into(),
                owner: Some("worker".into()),
                title: "grace".into(),
                ..Default::default()
            },
            &buslet::TaskCreateConfig {
                hard_timeout_secs: Some(1),
                timeout_grace_secs: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE dispatches SET created_at=?1 WHERE id=?2",
        params![now_ms() - 3_000, &claim[0].dispatch_id],
    )
    .unwrap();
    assert_eq!(store.reap_expired_dispatches().unwrap(), 0);
    assert_eq!(store.task_show(&task.id).unwrap().task.state, "dispatched");

    conn.execute(
        "UPDATE dispatches SET created_at=?1 WHERE id=?2",
        params![now_ms() - 14_000, &claim[0].dispatch_id],
    )
    .unwrap();
    assert_eq!(store.reap_expired_dispatches().unwrap(), 1);
    let show = store.task_show(&task.id).unwrap();
    assert_eq!(show.task.state, "failed");
    let result = show.task.result.unwrap_or_default();
    assert!(result.contains("grace=10s"), "result={result}");
}

#[test]
fn task_fail_accepts_long_runner_output() {
    let (_dir, _path, store) = setup();
    let task = store
        .task_create(&buslet::TaskCreateReq {
            created_by: "coord".into(),
            owner: Some("worker".into()),
            title: "long failure".into(),
            ..Default::default()
        })
        .unwrap();
    let claim = store
        .task_claim(&buslet::TaskClaimQuery {
            agent: "worker".into(),
            limit: 1,
            lease_secs: 1800,
            wait_secs: 0,
        })
        .unwrap();
    let reason = "x".repeat(20_000);
    let outcome = store
        .task_fail(&task.id, "worker", &claim[0].dispatch_id, Some(&reason))
        .unwrap();
    assert_eq!(outcome.state, "failed");
    let show = store.task_show(&task.id).unwrap();
    assert_eq!(show.task.result.as_deref(), Some(reason.as_str()));
}

#[test]
fn task_await_accepts_timeout_above_600() {
    let (_dir, path, _store) = setup();
    let missing = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let output = bin(&path)
        .args(["task", "await", missing, "--timeout", "601", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(json_stdout(&output)["error"]["code"], "NOT_FOUND");

    let output = bin(&path)
        .args(["task", "await", missing, "--timeout", "86401", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(json_stdout(&output)["error"]["code"], "INVALID");
}

#[test]
fn task_list_compact_omits_dispatch_result_and_note() {
    let (_dir, path, _store) = setup();
    let mut ids = Vec::new();
    for title in ["done", "failed"] {
        let output = bin(&path)
            .args([
                "task",
                "create",
                "--agent",
                "coord",
                "--title",
                title,
                "--body",
                "spec-body",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        ids.push(
            json_stdout(&output)["task"]["id"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    let claimed = bin(&path)
        .args([
            "task", "claim", "--agent", "coord", "--limit", "2", "--json",
        ])
        .output()
        .unwrap();
    assert!(claimed.status.success());
    assert_eq!(json_stdout(&claimed)["count"], 2);

    let output = bin(&path)
        .args([
            "task",
            "done",
            &ids[0],
            "--agent",
            "coord",
            "--body",
            "result-body",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let output = bin(&path)
        .args([
            "task",
            "fail",
            &ids[1],
            "--agent",
            "coord",
            "--reason",
            "dispatch-note",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());

    let by_title = |value: &Value, title: &str| {
        value["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["title"] == title)
            .unwrap()
            .clone()
    };

    // The full listing keeps the per-dispatch copies.
    let full = json_stdout(
        &bin(&path)
            .args(["task", "list", "--json"])
            .output()
            .unwrap(),
    );
    assert_eq!(by_title(&full, "done")["spec"], "spec-body");
    assert_eq!(by_title(&full, "done")["dispatch"]["result"], "result-body");
    assert_eq!(
        by_title(&full, "failed")["dispatch"]["note"],
        "dispatch-note"
    );

    // --compact drops them along with the task-level payload.
    let compact = json_stdout(
        &bin(&path)
            .args(["task", "list", "--compact", "--json"])
            .output()
            .unwrap(),
    );
    let tasks = compact["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 2);
    for task in tasks {
        for key in ["spec", "result", "last_error", "meta"] {
            assert!(task[key].is_null(), "{key} should be omitted");
        }
        assert!(task["dispatch"]["result"].is_null());
        assert!(task["dispatch"]["note"].is_null());
        assert!(task["dispatch"]["id"].as_str().is_some());
    }
}

#[test]
fn task_await_require_started_fails_fast_for_queued_task() {
    let (_dir, path, _store) = setup();
    let create = bin(&path)
        .args([
            "task", "create", "--agent", "coord", "--title", "queued", "--json",
        ])
        .output()
        .unwrap();
    assert!(create.status.success());
    let task_id = json_stdout(&create)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Without the flag a queued task is still awaited until the window closes:
    // another worker may legitimately claim it later.
    let waited = bin(&path)
        .args(["task", "await", &task_id, "--timeout", "1", "--json"])
        .output()
        .unwrap();
    assert_eq!(waited.status.code(), Some(4));
    assert_eq!(json_stdout(&waited)["error"]["code"], "TIMEOUT");

    let started = std::time::Instant::now();
    let output = bin(&path)
        .args([
            "task",
            "await",
            &task_id,
            "--timeout",
            "60",
            "--require-started",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "await did not fail fast: {:?}",
        started.elapsed()
    );
    assert_eq!(output.status.code(), Some(1));
    let value = json_stdout(&output);
    assert_eq!(value["ok"], false);
    assert_eq!(value["error"]["code"], "NOT_STARTED");
    assert_eq!(value["error"]["retryable"], false);
    assert!(
        value["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&task_id)
    );
}

#[test]
fn task_await_require_started_accepts_started_and_terminal_tasks() {
    let (_dir, path, _store) = setup();
    let create = |title: &str| {
        let output = bin(&path)
            .args([
                "task", "create", "--agent", "coord", "--title", title, "--json",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        json_stdout(&output)["task"]["id"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let started_id = create("started");
    let canceled_id = create("canceled while queued");

    let run = bin(&path)
        .env("BUS_OPENCODE_BIN", "/bin/true")
        .args([
            "task",
            "run",
            &started_id,
            "--trusted",
            "--agent",
            "coord",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "task run failed: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let output = bin(&path)
        .args(["task", "cancel", &canceled_id, "--agent", "coord", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());

    let output = bin(&path)
        .args([
            "task",
            "await",
            &started_id,
            &canceled_id,
            "--timeout",
            "30",
            "--require-started",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["ok"], true);
    assert_eq!(value["timed_out"], false);
    let states: Vec<&str> = value["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["state"].as_str().unwrap())
        .collect();
    assert!(states.contains(&"completed"), "states={states:?}");
    assert!(states.contains(&"canceled"), "states={states:?}");
}

#[test]
fn task_list_filters_active_states_and_since() {
    let (dir, path, _store) = setup();
    let create = |title: &str| {
        let output = bin(&path)
            .args([
                "task", "create", "--agent", "coord", "--title", title, "--json",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        json_stdout(&output)["task"]["id"]
            .as_str()
            .unwrap()
            .to_string()
    };
    create("queued now");
    let queued_old = create("queued old");
    let canceled = create("canceled now");
    bin(&path)
        .args(["task", "cancel", &canceled, "--agent", "coord"])
        .output()
        .unwrap();
    // Age one queued task by two hours.
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE tasks SET created_at=created_at-7200000 WHERE id=?1",
            params![queued_old],
        )
        .unwrap();
    // A runner that stays alive keeps its task dispatched.
    let stub = write_stub(&dir, "sleep.sh", "#!/bin/sh\nsleep 30\n");
    let output = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--title",
            "running",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let running = json_stdout(&output)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let titles = |extra: &[&str]| {
        let mut cmd = bin(&path);
        cmd.args(["task", "list", "--limit", "100", "--json"])
            .args(extra);
        let output = cmd.output().unwrap();
        assert!(output.status.success());
        let mut titles: Vec<String> = json_stdout(&output)["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|task| task["title"].as_str().unwrap().to_string())
            .collect();
        titles.sort();
        titles
    };

    // --active hides finished tasks but keeps queued ones of any age.
    assert_eq!(
        titles(&["--active"]),
        vec!["queued now", "queued old", "running"]
    );
    // --state may repeat.
    assert_eq!(
        titles(&["--state", "ready", "--state", "canceled"]),
        vec!["canceled now", "queued now", "queued old"]
    );
    assert_eq!(titles(&["--state", "dispatched"]), vec!["running"]);
    // --since keeps only tasks created inside the window.
    assert_eq!(
        titles(&["--since", "1h"]),
        vec!["canceled now", "queued now", "running"]
    );
    assert_eq!(
        titles(&["--since", "3h"]),
        vec!["canceled now", "queued now", "queued old", "running"]
    );
    assert_eq!(titles(&["--since", "10800"]), titles(&["--since", "3h"]));
    // Filters narrow together.
    assert_eq!(
        titles(&["--active", "--since", "1h"]),
        vec!["queued now", "running"]
    );
    assert_eq!(
        titles(&["--agent", "coord", "--active", "--since", "1h"]),
        vec!["queued now", "running"]
    );

    // --active is a shorthand for two states, so it cannot follow --state.
    let output = bin(&path)
        .args(["task", "list", "--active", "--state", "ready", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(json_stdout(&output)["error"]["code"], "USAGE");
    for since in ["", "h", "1.5h", "0", "1w", "9999999d"] {
        let output = bin(&path)
            .args(["task", "list", "--since", since, "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "since={since:?}");
        assert_eq!(json_stdout(&output)["error"]["code"], "INVALID");
    }

    bin(&path)
        .args(["task", "cancel", &running, "--agent", "coord", "--json"])
        .output()
        .unwrap();
}

#[test]
fn task_log_follow_streams_output_until_terminal() {
    let (dir, path, _store) = setup();
    let stub = write_stub(
        &dir,
        "stream.sh",
        "#!/bin/sh\ncat >/dev/null\nsleep 0.4\necho STREAM-FIRST\nsleep 0.3\necho STREAM-SECOND\n",
    );
    let create = bin(&path)
        .args([
            "task", "create", "--agent", "coord", "--owner", "worker", "--title", "follow",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(create.status.success());
    let task_id = json_stdout(&create)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let rejected = bin(&path)
        .args(["task", "log", &task_id, "--follow", "--json"])
        .output()
        .unwrap();
    assert_eq!(rejected.status.code(), Some(2));
    assert_eq!(json_stdout(&rejected)["error"]["code"], "USAGE");

    let follow = bin(&path)
        .args(["task", "log", &task_id, "--follow", "--tail", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(250));
    let run = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "run",
            &task_id,
            "--trusted",
            "--agent",
            "worker",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "task run failed: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let output = follow.wait_with_output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("STREAM-FIRST"), "stdout={stdout}");
    assert!(stdout.contains("STREAM-SECOND"), "stdout={stdout}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("following"), "stderr={stderr}");
}

#[test]
fn task_log_follow_prints_initial_tail_then_appended_output() {
    let (dir, path, _store) = setup();
    let stub = write_stub(
        &dir,
        "stream2.sh",
        "#!/bin/sh\ncat >/dev/null\necho BEFORE\nsleep 0.4\necho AFTER\n",
    );
    let create = bin(&path)
        .env("BUS_OPENCODE_BIN", &stub)
        .args([
            "task",
            "create",
            "--agent",
            "coord",
            "--owner",
            "worker",
            "--title",
            "follow-tail",
            "--run",
            "--trusted",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(create.status.success());
    let task_id = json_stdout(&create)["task"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    // Give the runner time to write BEFORE, then follow with the default tail.
    std::thread::sleep(std::time::Duration::from_millis(250));
    let output = bin(&path)
        .args(["task", "log", &task_id, "--follow", "--tail", "5"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("BEFORE"), "stdout={stdout}");
    assert!(stdout.contains("AFTER"), "stdout={stdout}");
    assert_eq!(stdout.matches("BEFORE").count(), 1, "stdout={stdout}");
}

#[test]
fn skill_show_and_install() {
    let (_dir, path, _store) = setup();
    let output = bin(&path).args(["skill"]).output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("name: buslet"), "stdout={stdout}");
    assert!(stdout.contains("## 任务 fan-out"), "stdout={stdout}");

    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join(".claude/skills")).unwrap();
    std::fs::create_dir_all(home.path().join(".codex/skills")).unwrap();
    let output = bin(&path)
        .env("HOME", home.path())
        .args(["skill", "install"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "skill install failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let installed = home.path().join(".agents/skills/buslet/SKILL.md");
    assert!(installed.is_file());
    let expected = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/skills/buslet/SKILL.md"
    ))
    .unwrap();
    assert_eq!(std::fs::read_to_string(&installed).unwrap(), expected);
    let link = home.path().join(".claude/skills/buslet");
    assert!(
        std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        std::fs::read_link(&link).unwrap(),
        home.path().join(".agents/skills/buslet")
    );
    assert!(std::fs::symlink_metadata(home.path().join(".codex/skills/buslet")).is_ok());

    let custom = home.path().join("custom-skill");
    let output = bin(&path)
        .env("HOME", home.path())
        .args([
            "skill",
            "install",
            "--no-link",
            "--dir",
            custom.to_str().unwrap(),
            "--json",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["ok"], true);
    assert!(custom.join("SKILL.md").is_file());
    assert_eq!(value["links"].as_array().unwrap().len(), 0);

    let output = bin(&path)
        .env("HOME", home.path())
        .args(["skill", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["name"], "buslet");
    assert!(value["content"].as_str().unwrap().contains("name: buslet"));
}

#[test]
fn skill_uninstall_removes_file_and_matching_symlinks() {
    let (_dir, path, _store) = setup();
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join(".claude/skills")).unwrap();
    std::fs::create_dir_all(home.path().join(".codex/skills/buslet")).unwrap();
    let output = bin(&path)
        .env("HOME", home.path())
        .args(["skill", "install"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let dest = home.path().join(".agents/skills/buslet");
    let claude_link = home.path().join(".claude/skills/buslet");
    assert!(dest.join("SKILL.md").is_file());
    assert!(std::fs::symlink_metadata(&claude_link).is_ok());

    let output = bin(&path)
        .env("HOME", home.path())
        .args(["skill", "uninstall", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value = json_stdout(&output);
    assert_eq!(value["removed"], true);
    assert!(!dest.join("SKILL.md").exists());
    assert!(!dest.exists());
    assert!(std::fs::symlink_metadata(&claude_link).is_err());
    // A real directory that was not created by install must be preserved.
    assert!(home.path().join(".codex/skills/buslet").is_dir());
    assert_eq!(value["unlinked"].as_array().unwrap().len(), 1);
    assert_eq!(value["skipped"].as_array().unwrap().len(), 1);

    let output = bin(&path)
        .env("HOME", home.path())
        .args(["skill", "uninstall"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("not installed"), "stdout={stdout}");
}

#[test]
fn skill_uninstall_custom_dir() {
    let (_dir, path, _store) = setup();
    let home = tempfile::tempdir().unwrap();
    let custom = home.path().join("custom-skill");
    let output = bin(&path)
        .env("HOME", home.path())
        .args([
            "skill",
            "install",
            "--no-link",
            "--dir",
            custom.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(custom.join("SKILL.md").is_file());
    let output = bin(&path)
        .env("HOME", home.path())
        .args(["skill", "uninstall", "--dir", custom.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(!custom.exists());
}
