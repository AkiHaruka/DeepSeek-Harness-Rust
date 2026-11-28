//! Cross-process SQLite FileLease contention, routing marker conflict checks,
//! and SQLite -> JSONL rollback round-trip tests (pre-existing + post-switch events).

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;

use dsh_cordis::{Context, Plugin};
use dsh_llm::{create_user_message, ContentBlock, MessageSource};
use dsh_session::{
    SessionEventData, SessionHeader, SessionPersistence, SessionPlugin, SessionStore, SurfaceOp,
    SESSION_FORMAT_VERSION,
};
use dsh_session_persistence_jsonl::{
    encode_segment, project_key, session_log_path, JsonlCompression, JsonlPersistenceConfig,
    JsonlSessionPersistence,
};
use dsh_session_persistence_sqlite::{SqlitePersistenceConfig, SqliteSessionPersistence};
use dsh_storage_sqlite::FileLease;
use dsh_util::SessionId;

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{prefix}_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_header(id: &str, created_at: u64) -> SessionHeader {
    SessionHeader {
        version: SESSION_FORMAT_VERSION,
        id: SessionId::new(id),
        created_at,
        cwd: None,
        parent_session: None,
        is_seeded: false,
        origin: None,
        delegation_depth: Some(0),
        agent_preset: None,
    }
}

fn lock_path_for(root: &std::path::Path, header: &SessionHeader) -> PathBuf {
    let pkey = project_key(header.cwd.as_deref().unwrap_or("_default"));
    let eid = encode_segment(header.id.as_str());
    root.join(pkey).join(eid).join("session.lock")
}

/// Child helper entrypoint invoked by `two_process_*` tests via `current_exe()`.
#[test]
fn two_process_probe_worker() {
    let Ok(role) = std::env::var("DSH_SQLITE_PROBE_ROLE") else {
        return;
    };
    let root = PathBuf::from(std::env::var("DSH_SQLITE_PROBE_ROOT").unwrap());
    let id = std::env::var("DSH_SQLITE_PROBE_ID").unwrap();
    let mode = std::env::var("DSH_SQLITE_PROBE_MODE").unwrap_or_default();

    let hdr = make_header(&id, 100);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    match role.as_str() {
        "hold_lease" => {
            let lock = lock_path_for(&root, &hdr);
            let _lease = FileLease::try_acquire(&lock).expect("child acquire lease");
            println!("LOCKED");
            std::io::stdout().flush().unwrap();
            let mut line = String::new();
            let _ = BufReader::new(std::io::stdin()).read_line(&mut line);
        }
        "open_session" => {
            let persist = SqliteSessionPersistence::open(SqlitePersistenceConfig {
                root: Some(root.to_string_lossy().into_owned()),
                compression: JsonlCompression::None,
                frame_events: 4,
            })
            .unwrap();
            let sid = SessionId::new(id);
            match rt.block_on(persist.open(&sid, None)) {
                Ok(Some((_, evs))) => println!("OPEN_OK:{}", evs.len()),
                Ok(None) => println!("OPEN_NONE"),
                Err(e) => println!("OPEN_ERR:{e}"),
            }
            if mode == "pause" {
                std::io::stdout().flush().unwrap();
                let mut line = String::new();
                let _ = BufReader::new(std::io::stdin()).read_line(&mut line);
            }
        }
        "create_and_hold" => {
            let persist = SqliteSessionPersistence::open(SqlitePersistenceConfig {
                root: Some(root.to_string_lossy().into_owned()),
                compression: JsonlCompression::None,
                frame_events: 1,
            })
            .unwrap();
            let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
            let ev0 = sess
                .append(SessionEventData::TurnStart { turn: 1 }, None, None)
                .unwrap();
            persist.enqueue_create(hdr, vec![ev0]);
            rt.block_on(persist.flush(&SessionId::new(id))).unwrap();
            println!("CREATED_AND_HELD");
            std::io::stdout().flush().unwrap();
            let mut line = String::new();
            let _ = BufReader::new(std::io::stdin()).read_line(&mut line);
        }
        other => panic!("unknown probe role: {other}"),
    }
}

fn spawn_probe(role: &str, root: &std::path::Path, id: &str, mode: &str) -> std::process::Child {
    let exe = std::env::current_exe().unwrap();
    Command::new(exe)
        .arg("--exact")
        .arg("two_process_probe_worker")
        .arg("--nocapture")
        .env("DSH_SQLITE_PROBE_ROLE", role)
        .env("DSH_SQLITE_PROBE_ROOT", root)
        .env("DSH_SQLITE_PROBE_ID", id)
        .env("DSH_SQLITE_PROBE_MODE", mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child probe process")
}

#[tokio::test]
async fn two_process_lease_excludes_concurrent_writer_and_recovers_after_kill() {
    let dir = TempRoot::new("dsh_sqlite_2p_lock");
    let sid = SessionId::new("cross-proc-lock");
    let hdr = make_header(sid.as_str(), 100);

    let mut holder = spawn_probe("create_and_hold", dir.path(), sid.as_str(), "");
    let mut reader = BufReader::new(holder.stdout.take().unwrap());
    let mut status = String::new();
    loop {
        status.clear();
        if reader.read_line(&mut status).unwrap() == 0 {
            panic!("holder exited prematurely");
        }
        if status.trim() == "CREATED_AND_HELD" {
            break;
        }
    }

    // Second OS process/store attempting to write the leased session must fail on OS lock.
    let contender = SqliteSessionPersistence::open(SqlitePersistenceConfig {
        root: Some(dir.path().to_string_lossy().into_owned()),
        compression: JsonlCompression::None,
        frame_events: 1,
    })
    .unwrap();
    let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
    sess.append(SessionEventData::TurnStart { turn: 1 }, None, None)
        .unwrap();
    let ev1 = sess
        .append(SessionEventData::TurnStart { turn: 2 }, None, None)
        .unwrap();
    contender.enqueue_append(hdr.clone(), ev1);
    let err = contender.flush(&sid).await.unwrap_err();
    assert!(
        err.to_string().contains("lease busy"),
        "expected OS lease contention error, got: {err}"
    );

    // Force-kill the holder process (simulating crash) -> OS releases FileLease automatically.
    let _ = holder.kill();
    let _ = holder.wait();

    // Contender retries its retained pending batch (ev1 at seq=1), acquiring released lock and landing cleanly.
    contender.flush(&sid).await.unwrap();
    drop(contender);

    let recovered = SqliteSessionPersistence::open(SqlitePersistenceConfig {
        root: Some(dir.path().to_string_lossy().into_owned()),
        compression: JsonlCompression::None,
        frame_events: 1,
    })
    .unwrap();
    let (_, events) = recovered.open(&sid, None).await.unwrap().unwrap();
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn two_process_concurrent_legacy_jsonl_imports_keep_jsonl_intact_without_corrupting_db() {
    let dir = TempRoot::new("dsh_sqlite_2p_legacy");
    let legacy_a =
        session_log_path(dir.path(), None, &SessionId::new("legacy-a"), JsonlCompression::None);
    let legacy_b =
        session_log_path(dir.path(), None, &SessionId::new("legacy-b"), JsonlCompression::None);
    std::fs::create_dir_all(legacy_a.parent().unwrap()).unwrap();
    std::fs::create_dir_all(legacy_b.parent().unwrap()).unwrap();
    let payload_a = concat!(
        "{\"type\":\"session\",\"version\":0,\"id\":\"legacy-a\",\"createdAt\":1,\"delegationDepth\":0}\n",
        "{\"type\":\"turn/start\",\"seq\":0,\"time\":2,\"data\":{\"turn\":1}}\n",
    );
    let payload_b = concat!(
        "{\"type\":\"session\",\"version\":0,\"id\":\"legacy-b\",\"createdAt\":1,\"delegationDepth\":0}\n",
        "{\"type\":\"turn/start\",\"seq\":0,\"time\":2,\"data\":{\"turn\":1}}\n",
        "{\"type\":\"turn/end\",\"seq\":1,\"time\":3,\"data\":{\"turn\":1,\"reason\":{\"kind\":\"completed\"}}}\n",
    );
    std::fs::write(&legacy_a, payload_a).unwrap();
    std::fs::write(&legacy_b, payload_b).unwrap();

    // Legacy import blocked while another OS process holds the session lock.
    let mut locker = spawn_probe("hold_lease", dir.path(), "legacy-a", "");
    let mut locker_out = BufReader::new(locker.stdout.take().unwrap());
    let mut line = String::new();
    loop {
        line.clear();
        assert!(locker_out.read_line(&mut line).unwrap() > 0);
        if line.trim() == "LOCKED" {
            break;
        }
    }

    let open_contended = spawn_probe("open_session", dir.path(), "legacy-a", "")
        .wait_with_output()
        .unwrap();
    let contended_stdout = String::from_utf8_lossy(&open_contended.stdout);
    assert!(
        contended_stdout.contains("OPEN_ERR:") && contended_stdout.contains("lease busy"),
        "expected contention while lock held, got: {contended_stdout}"
    );

    // Release locker and import legacy-a and legacy-b from two separate processes concurrently.
    locker.stdin.take().unwrap().write_all(b"go\n").unwrap();
    let _ = locker.wait();

    let p1 = spawn_probe("open_session", dir.path(), "legacy-a", "");
    let p2 = spawn_probe("open_session", dir.path(), "legacy-b", "");
    let out1 = p1.wait_with_output().unwrap();
    let out2 = p2.wait_with_output().unwrap();
    assert!(String::from_utf8_lossy(&out1.stdout).contains("OPEN_OK:1"));
    assert!(String::from_utf8_lossy(&out2.stdout).contains("OPEN_OK:2"));
    assert_eq!(std::fs::read_to_string(&legacy_a).unwrap(), payload_a);
    assert_eq!(std::fs::read_to_string(&legacy_b).unwrap(), payload_b);
}

#[tokio::test]
async fn routing_marker_identity_mismatch_and_missing_database_fail_closed() {
    let dir_a = TempRoot::new("dsh_sqlite_route_a");
    let dir_b = TempRoot::new("dsh_sqlite_route_b");
    let sid = SessionId::new("route-check");
    let hdr = make_header(sid.as_str(), 100);

    let persist_a = SqliteSessionPersistence::open(SqlitePersistenceConfig {
        root: Some(dir_a.path().to_string_lossy().into_owned()),
        ..Default::default()
    })
    .unwrap();
    persist_a.enqueue_create(hdr.clone(), Vec::new());
    persist_a.flush(&sid).await.unwrap();
    drop(persist_a);

    // Copy both the database and routing markers from A into B (simulating relocating/copying DB
    // to another directory while routing markers still name DB A) -> SESSION_STORAGE_IDENTITY.
    let seg_a = dir_a.path().join(".segments");
    let seg_b = dir_b.path().join(".segments");
    std::fs::create_dir_all(&seg_b).unwrap();
    for entry in std::fs::read_dir(&seg_a).unwrap().flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if entry.path().is_file()
            && (name_str.ends_with(".json") || name_str.starts_with("sessions.sqlite"))
        {
            std::fs::copy(entry.path(), seg_b.join(&name)).unwrap();
        }
    }
    let persist_b = SqliteSessionPersistence::open(SqlitePersistenceConfig {
        root: Some(dir_b.path().to_string_lossy().into_owned()),
        ..Default::default()
    })
    .unwrap();
    let err = persist_b.open(&sid, None).await.unwrap_err();
    assert!(
        err.to_string().contains("SESSION_STORAGE_IDENTITY"),
        "expected routing identity mismatch, got: {err}"
    );

    // Delete SQLite db while routing markers remain -> SESSION_STORAGE_MISSING.
    let db_a = seg_a.join("sessions.sqlite");
    std::fs::remove_file(&db_a).unwrap();
    let err_missing = SqliteSessionPersistence::open(SqlitePersistenceConfig {
        root: Some(dir_a.path().to_string_lossy().into_owned()),
        ..Default::default()
    })
    .err()
    .expect("expected SESSION_STORAGE_MISSING");
    assert!(err_missing.to_string().contains("SESSION_STORAGE_MISSING"));
}

#[tokio::test]
async fn rollback_export_to_jsonl_preserves_pre_existing_post_switch_and_forked_sessions() {
    let dir = TempRoot::new("dsh_sqlite_rollback");
    let sessions_dir = dir.path().join("sessions");

    // 1. Write pre-existing JSONL history before switching to SQLite.
    let pre_id = SessionId::new("pre-existing");
    {
        let jsonl = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(sessions_dir.clone()),
            compression: JsonlCompression::Zstd,
        });
        let hdr = make_header(pre_id.as_str(), 100);
        let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
        let e0 = sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "before switch".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        jsonl.enqueue_create(hdr, vec![e0]);
        jsonl.flush(&pre_id).await.unwrap();
        jsonl.shutdown_sync().unwrap();
    }

    // 2. Switch to SQLite, import pre-existing + append post-switch event + fork + create new session.
    let post_id = SessionId::new("post-switch-new");
    let fork_id = SessionId::new("post-switch-fork");
    {
        let sqlite = SqliteSessionPersistence::open(SqlitePersistenceConfig {
            root: Some(sessions_dir.to_string_lossy().into_owned()),
            compression: JsonlCompression::Zstd,
            frame_events: 1,
        })
        .unwrap();

        let (pre_hdr, pre_events) = sqlite.open(&pre_id, None).await.unwrap().unwrap();
        assert_eq!(pre_events.len(), 1);
        let pre_sess = Arc::new(dsh_session::Session::new(pre_hdr.clone(), pre_events, None));
        let e1 = pre_sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "after switch".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        sqlite.enqueue_append(pre_hdr, e1);
        sqlite.flush(&pre_id).await.unwrap();

        let mut fork_hdr = make_header(fork_id.as_str(), 150);
        fork_hdr.parent_session = Some(pre_id.clone());
        fork_hdr.is_seeded = true;
        sqlite.fork_trace(&pre_id, &fork_hdr, 2, &[]).unwrap();

        let new_hdr = make_header(post_id.as_str(), 200);
        let new_sess = Arc::new(dsh_session::Session::new(new_hdr.clone(), Vec::new(), None));
        let ne0 = new_sess
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        sqlite.enqueue_create(new_hdr, vec![ne0]);
        sqlite.flush(&post_id).await.unwrap();

        let report = sqlite.export_to_jsonl(None, None).unwrap();
        assert_eq!(report.exported_sessions, 3);
        assert_eq!(report.total_events, 5); // 2 in pre + 2 in fork + 1 in post_new
    }

    // 3. Switch back to default JSONL backend and verify rollback integrity + continued JSONL appends.
    let ctx_back = Context::root();
    SessionPlugin.apply(&ctx_back, serde_json::Value::Null).await.unwrap();
    let jsonl_back = JsonlSessionPersistence::new(JsonlPersistenceConfig {
        root: Some(sessions_dir.clone()),
        compression: JsonlCompression::Zstd,
    });
    let store = ctx_back.get::<SessionStore>().unwrap();
    store.set_persistence(Arc::clone(&jsonl_back) as Arc<dyn SessionPersistence>);

    let (got_pre_hdr, got_pre_evs) = jsonl_back.open(&pre_id, None).await.unwrap().unwrap();
    assert_eq!(got_pre_evs.len(), 2);
    let resumed_pre = Arc::new(dsh_session::Session::new(got_pre_hdr, got_pre_evs, None));
    let e2 = resumed_pre
        .append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text {
                    text: "resumed on jsonl".into(),
                }],
                MessageSource::User,
            )),
            Some(SurfaceOp::append()),
            None,
        )
        .unwrap();
    jsonl_back.enqueue_append(pre_id.clone(), None, e2);
    jsonl_back.flush(&pre_id).await.unwrap();

    let (_, final_pre) = jsonl_back.open(&pre_id, None).await.unwrap().unwrap();
    assert_eq!(final_pre.len(), 3);
    let (_, got_fork) = jsonl_back.open(&fork_id, None).await.unwrap().unwrap();
    assert_eq!(got_fork.len(), 2);
    let (_, got_new) = jsonl_back.open(&post_id, None).await.unwrap().unwrap();
    assert_eq!(got_new.len(), 1);
    jsonl_back.shutdown_sync().unwrap();
    ctx_back.dispose();
}
