#![forbid(unsafe_code)]
//! SQLite FTS5 Session query engine (`"session-query-sqlite"`) aligned with
//! `@deepseek-ai/dsh-session-query-sqlite` (`SCHEMA_VERSION = 8`, `APPLICATION_ID = 0x44534851`)
//! and integer BM25 ranking / CJK-safe snippet extraction ported from `opencode-search`.

pub mod ranking;

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::{SessionEventData, SessionHeader, SessionStore, SurfaceOp};
use dsh_storage_sqlite::JournalMode;
use dsh_util::dsh_home_path;
use dsh_util::SessionId;
use parking_lot::Mutex;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use dsh_session_query::extract::{build_search_documents, build_search_documents_from_tail, trace_event, trace_lineage};
use dsh_session_query::service::{
    collect_live_preferred_corpus, collect_live_preferred_infos, extract_event_window,
    load_live_preferred_log, matches_event_filters, matches_session_filters, register_query_engine,
    SessionEventWindow, SessionLogSnapshot, SessionQueryEngine,
};
use dsh_session_query::types::{
    SessionEventRecord, SessionEventSearchDocument, SessionEventSearchHit,
    SessionEventSearchPage, SessionEventSearchRequest, SessionEventSurface, SessionEventTrace,
    SessionLineageTrace, SessionQueryError, SessionQueryErrorCode, SessionRecord,
    SessionSearchHit, SessionSearchPage, SessionSearchRequest, SESSION_QUERY_DEFAULT_LIMIT,
    SESSION_QUERY_MAX_LIMIT, SESSION_QUERY_READ_WINDOW_MAX,
};

use ranking::{extract_snippet, score_match};

pub const SESSION_QUERY_SQLITE_SCHEMA_VERSION: u32 = 8;
pub const SESSION_QUERY_SQLITE_APPLICATION_ID: i64 = 0x4453_4851; // "DSHQ"

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OpenAt {
    #[default]
    Startup,
    FirstSearch,
    Never,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionQuerySqliteConfig {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub open_at: OpenAt,
    #[serde(default)]
    pub journal_mode: JournalMode,
    #[serde(default = "default_limit")]
    pub default_limit: usize,
    #[serde(default = "default_max_limit")]
    pub max_limit: usize,
    #[serde(default = "default_snippet_chars")]
    pub snippet_chars: usize,
    #[serde(default = "default_read_window_max")]
    pub read_window_max: usize,
}

fn default_limit() -> usize {
    SESSION_QUERY_DEFAULT_LIMIT
}
fn default_max_limit() -> usize {
    SESSION_QUERY_MAX_LIMIT
}
fn default_snippet_chars() -> usize {
    240
}
fn default_read_window_max() -> usize {
    SESSION_QUERY_READ_WINDOW_MAX
}

impl Default for SessionQuerySqliteConfig {
    fn default() -> Self {
        Self {
            path: None,
            open_at: OpenAt::Startup,
            journal_mode: JournalMode::Wal,
            default_limit: SESSION_QUERY_DEFAULT_LIMIT,
            max_limit: SESSION_QUERY_MAX_LIMIT,
            snippet_chars: 240,
            read_window_max: SESSION_QUERY_READ_WINDOW_MAX,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CursorPayload {
    v: u32,
    inst: String,
    scope: String,
    fp: String,
    #[serde(rename = "gen")]
    generation: u64,
    off: usize,
}

#[derive(Debug, Clone)]
struct IndexedPersistedMeta {
    revision: String,
    header_sig: u64,
}

#[derive(Debug, Clone)]
struct IndexedLiveMeta {
    live_seq: u64,
    live_last_time: Option<u64>,
    live_instance_id: usize,
    persisted: bool,
    has_replace: bool,
    header_sig: u64,
}

struct DbState {
    conn: Option<Connection>,
    persisted_state: HashMap<String, IndexedPersistedMeta>,
    live_state: HashMap<String, IndexedLiveMeta>,
    generation: u64,
}

enum PersistedSyncOp {
    ReplaceFull {
        record: SessionRecord,
        inherited_event_count: u64,
        revision: String,
        indexed_seq: u64,
        has_replace: bool,
        header_sig: u64,
        docs: Vec<SessionEventSearchDocument>,
    },
}

enum LiveSyncOp {
    ReplaceFull {
        record: SessionRecord,
        inherited_event_count: u64,
        live_seq: u64,
        live_last_time: Option<u64>,
        live_instance_id: usize,
        has_replace: bool,
        header_sig: u64,
        docs: Vec<SessionEventSearchDocument>,
    },
    AppendTail {
        record: SessionRecord,
        live_seq: u64,
        live_last_time: Option<u64>,
        live_instance_id: usize,
        header_sig: u64,
        docs: Vec<SessionEventSearchDocument>,
    },
    UpdatePersistedFlag {
        session_id: String,
        persisted: bool,
    },
}

fn header_signature_persisted(header: &SessionHeader) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    header.version.hash(&mut hasher);
    header.id.as_str().hash(&mut hasher);
    header.created_at.hash(&mut hasher);
    header.cwd.hash(&mut hasher);
    header.parent_session.as_ref().map(|p| p.as_str()).hash(&mut hasher);
    header.is_seeded.hash(&mut hasher);
    header.delegation_depth.unwrap_or(0).hash(&mut hasher);
    header.agent_preset.hash(&mut hasher);
    hasher.finish()
}

fn header_signature(header: &SessionHeader) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    header_signature_persisted(header).hash(&mut hasher);
    header.origin.hash(&mut hasher);
    hasher.finish()
}

fn has_surface_rewrite(events: &[dsh_session::SessionEvent]) -> bool {
    events.iter().any(|ev| {
        matches!(ev.surface_op, Some(SurfaceOp::Replace { .. }))
            || matches!(ev.payload, SessionEventData::ImageOffload { .. })
    })
}

fn surface_label(surface: SessionEventSurface) -> &'static str {
    match surface {
        SessionEventSurface::Current => "current",
        SessionEventSurface::Shadowed => "shadowed",
        SessionEventSurface::LogOnly => "log-only",
    }
}

/// Concrete `SessionQueryEngine` backed by SQLite FTS5 (`unicode61`).
pub struct SqliteSessionQueryEngine {
    ctx: Context,
    config: SessionQuerySqliteConfig,
    instance_id: String,
    db: Mutex<DbState>,
}

impl SqliteSessionQueryEngine {
    pub fn new(ctx: &Context, config: SessionQuerySqliteConfig) -> Result<Arc<Self>, SessionQueryError> {
        if config.max_limit == 0 || config.default_limit == 0 || config.default_limit > config.max_limit {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::InvalidConfig,
                "invalid defaultLimit / maxLimit configuration",
            ));
        }
        let engine = Arc::new(Self {
            ctx: ctx.clone(),
            config: config.clone(),
            instance_id: uuid::Uuid::new_v4().to_string(),
            db: Mutex::new(DbState {
                conn: None,
                persisted_state: HashMap::new(),
                live_state: HashMap::new(),
                generation: 1,
            }),
        });
        if config.open_at == OpenAt::Startup {
            engine.ensure_open()?;
        }
        register_query_engine(
            ctx,
            Arc::clone(&engine) as Arc<dyn SessionQueryEngine>,
        );
        Ok(engine)
    }

    fn map_err(err: rusqlite::Error) -> SessionQueryError {
        SessionQueryError::new(SessionQueryErrorCode::IndexFailed, err.to_string())
    }

    fn ensure_open(&self) -> Result<(), SessionQueryError> {
        if self.config.open_at == OpenAt::Never {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::SearchDisabled,
                "full-text session search is disabled (openAt = never)",
            ));
        }
        let mut st = self.db.lock();
        if st.conn.is_some() {
            return Ok(());
        }
        let is_memory = self.config.path.as_deref() == Some(":memory:");
        let conn = if is_memory {
            Connection::open_in_memory().map_err(Self::map_err)?
        } else {
            let p = self
                .config
                .path
                .as_ref()
                .map(PathBuf::from)
                .unwrap_or_else(|| dsh_home_path(&["indexes", "session-query.sqlite"]));
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    SessionQueryError::new(SessionQueryErrorCode::IndexFailed, e.to_string())
                })?;
            }
            Connection::open(p).map_err(Self::map_err)?
        };

        let user_ver: u32 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(Self::map_err)?;
        let app_id: i64 = conn
            .query_row("PRAGMA application_id", [], |r| r.get(0))
            .map_err(Self::map_err)?;

        let existing_tables: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name")
                .map_err(Self::map_err)?;
            let rows = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(Self::map_err)?;
            let mut list = Vec::new();
            for row in rows {
                list.push(row.map_err(Self::map_err)?);
            }
            list
        };

        if app_id != 0 && app_id != SESSION_QUERY_SQLITE_APPLICATION_ID {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::IndexFailed,
                format!(
                    "session-query database application_id {app_id} mismatch (expected {SESSION_QUERY_SQLITE_APPLICATION_ID})"
                ),
            ));
        }
        if app_id == 0 && !existing_tables.is_empty() {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::IndexFailed,
                "session-query database is not an empty or recognized derived index",
            ));
        }

        let has_expected_layout = existing_tables.iter().any(|t| t == "search_state")
            && existing_tables.iter().any(|t| t == "persisted_sessions")
            && existing_tables.iter().any(|t| t == "persisted_doc_rows")
            && existing_tables.iter().any(|t| t == "persisted_docs_fts");
        let has_legacy_or_foreign = existing_tables.iter().any(|t| {
            !matches!(
                t.as_str(),
                "search_state"
                    | "persisted_sessions"
                    | "persisted_doc_rows"
                    | "persisted_docs_fts"
                    | "persisted_docs_fts_data"
                    | "persisted_docs_fts_idx"
                    | "persisted_docs_fts_content"
                    | "persisted_docs_fts_docsize"
                    | "persisted_docs_fts_config"
            )
        });
        if app_id == SESSION_QUERY_SQLITE_APPLICATION_ID
            && (user_ver != SESSION_QUERY_SQLITE_SCHEMA_VERSION
                || !has_expected_layout
                || has_legacy_or_foreign)
        {
            for tbl in existing_tables.iter().rev() {
                if !tbl.starts_with("persisted_docs_fts_") {
                    let escaped = tbl.replace('"', "\"\"");
                    conn.execute_batch(&format!("DROP TABLE IF EXISTS \"{escaped}\";"))
                        .map_err(Self::map_err)?;
                }
            }
            conn.execute_batch("PRAGMA user_version = 0;")
                .map_err(Self::map_err)?;
        }

        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON;\
             PRAGMA busy_timeout = 5000;\
             PRAGMA journal_mode = {};",
            self.config.journal_mode.as_pragma()
        ))
        .map_err(Self::map_err)?;

        conn.execute_batch(&format!(
            "PRAGMA application_id = {SESSION_QUERY_SQLITE_APPLICATION_ID};\
             CREATE TABLE IF NOT EXISTS search_state (\
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),\
                global_generation INTEGER NOT NULL\
             ) STRICT;\
             INSERT OR IGNORE INTO search_state (singleton, global_generation) VALUES (1, 1);\
             CREATE TABLE IF NOT EXISTS persisted_sessions (\
                session_id TEXT PRIMARY KEY,\
                version INTEGER NOT NULL,\
                created_at INTEGER NOT NULL,\
                cwd TEXT,\
                parent_session TEXT,\
                seed_length INTEGER,\
                delegation_depth INTEGER,\
                agent_preset TEXT,\
                revision TEXT NOT NULL,\
                indexed_seq INTEGER NOT NULL,\
                has_replace INTEGER NOT NULL,\
                generation INTEGER NOT NULL\
             ) STRICT;\
             CREATE TABLE IF NOT EXISTS persisted_doc_rows (\
                doc_id INTEGER PRIMARY KEY AUTOINCREMENT,\
                session_id TEXT NOT NULL REFERENCES persisted_sessions(session_id) ON DELETE CASCADE,\
                seq INTEGER NOT NULL,\
                type TEXT NOT NULL,\
                time INTEGER NOT NULL,\
                surface TEXT NOT NULL,\
                text TEXT NOT NULL,\
                UNIQUE(session_id, seq)\
             ) STRICT;\
             CREATE INDEX IF NOT EXISTS idx_persisted_doc_rows_sid ON persisted_doc_rows(session_id);\
             CREATE VIRTUAL TABLE IF NOT EXISTS persisted_docs_fts USING fts5(\
                text,\
                tokenize='unicode61',\
                content='persisted_doc_rows',\
                content_rowid='doc_id'\
             );\
             CREATE TRIGGER IF NOT EXISTS persisted_doc_rows_ai AFTER INSERT ON persisted_doc_rows BEGIN \
                INSERT INTO persisted_docs_fts(rowid, text) VALUES (new.doc_id, new.text); \
             END;\
             CREATE TRIGGER IF NOT EXISTS persisted_doc_rows_ad AFTER DELETE ON persisted_doc_rows BEGIN \
                INSERT INTO persisted_docs_fts(persisted_docs_fts, rowid, text) VALUES('delete', old.doc_id, old.text); \
             END;\
             CREATE TRIGGER IF NOT EXISTS persisted_doc_rows_au AFTER UPDATE ON persisted_doc_rows BEGIN \
                INSERT INTO persisted_docs_fts(persisted_docs_fts, rowid, text) VALUES('delete', old.doc_id, old.text); \
                INSERT INTO persisted_docs_fts(rowid, text) VALUES (new.doc_id, new.text); \
             END;\
             CREATE TEMP TABLE IF NOT EXISTS live_sessions (\
                session_id TEXT PRIMARY KEY,\
                version INTEGER NOT NULL,\
                created_at INTEGER NOT NULL,\
                cwd TEXT,\
                parent_session TEXT,\
                seed_length INTEGER,\
                delegation_depth INTEGER,\
                agent_preset TEXT,\
                live_seq INTEGER NOT NULL,\
                live_last_time INTEGER,\
                persisted INTEGER NOT NULL,\
                has_replace INTEGER NOT NULL,\
                generation INTEGER NOT NULL\
             ) STRICT;\
             CREATE TEMP TABLE IF NOT EXISTS live_doc_rows (\
                doc_id INTEGER PRIMARY KEY AUTOINCREMENT,\
                session_id TEXT NOT NULL,\
                seq INTEGER NOT NULL,\
                type TEXT NOT NULL,\
                time INTEGER NOT NULL,\
                surface TEXT NOT NULL,\
                text TEXT NOT NULL,\
                UNIQUE(session_id, seq)\
             ) STRICT;\
             CREATE INDEX IF NOT EXISTS temp.idx_live_doc_rows_sid ON live_doc_rows(session_id);\
             CREATE VIRTUAL TABLE IF NOT EXISTS temp.live_docs_fts USING fts5(\
                text,\
                tokenize='unicode61',\
                content='live_doc_rows',\
                content_rowid='doc_id'\
             );\
             CREATE TEMP TRIGGER IF NOT EXISTS live_doc_rows_ai AFTER INSERT ON live_doc_rows BEGIN \
                INSERT INTO live_docs_fts(rowid, text) VALUES (new.doc_id, new.text); \
             END;\
             CREATE TEMP TRIGGER IF NOT EXISTS live_doc_rows_ad AFTER DELETE ON live_doc_rows BEGIN \
                INSERT INTO live_docs_fts(live_docs_fts, rowid, text) VALUES('delete', old.doc_id, old.text); \
             END;\
             CREATE TEMP TRIGGER IF NOT EXISTS live_doc_rows_au AFTER UPDATE ON live_doc_rows BEGIN \
                INSERT INTO live_docs_fts(live_docs_fts, rowid, text) VALUES('delete', old.doc_id, old.text); \
                INSERT INTO live_docs_fts(rowid, text) VALUES (new.doc_id, new.text); \
             END;\
             PRAGMA user_version = {SESSION_QUERY_SQLITE_SCHEMA_VERSION};"
        ))
        .map_err(Self::map_err)?;

        let saved_gen: i64 = conn
            .query_row(
                "SELECT global_generation FROM search_state WHERE singleton = 1",
                [],
                |r| r.get(0),
            )
            .map_err(Self::map_err)?;
        st.generation = (saved_gen.max(1)) as u64;

        let mut loaded_persisted = HashMap::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT session_id, version, created_at, cwd, parent_session, seed_length, \
                     delegation_depth, agent_preset, revision \
                     FROM persisted_sessions",
                )
                .map_err(Self::map_err)?;
            let rows = stmt
                .query_map([], |r| {
                    let sid: String = r.get(0)?;
                    let version: i64 = r.get(1)?;
                    let created_at: i64 = r.get(2)?;
                    let cwd: Option<String> = r.get(3)?;
                    let parent_session: Option<String> = r.get(4)?;
                    let seed_length: Option<i64> = r.get(5)?;
                    let delegation_depth: Option<i64> = r.get(6)?;
                    let agent_preset: Option<String> = r.get(7)?;
                    let revision: String = r.get(8)?;
                    Ok((
                        sid,
                        version,
                        created_at,
                        cwd,
                        parent_session,
                        seed_length,
                        delegation_depth,
                        agent_preset,
                        revision,
                    ))
                })
                .map_err(Self::map_err)?;
            for row in rows {
                let (
                    sid,
                    version,
                    created_at,
                    cwd,
                    parent_session,
                    seed_length,
                    delegation_depth,
                    agent_preset,
                    revision,
                ) = row.map_err(Self::map_err)?;
                let hdr = SessionHeader {
                    version: version as u32,
                    id: SessionId::new(sid.clone()),
                    created_at: created_at as u64,
                    cwd,
                    parent_session: parent_session.map(SessionId::new),
                    is_seeded: seed_length.is_some(),
                    origin: None,
                    delegation_depth: delegation_depth.map(|d| d as u32),
                    agent_preset,
                };
                loaded_persisted.insert(
                    sid,
                    IndexedPersistedMeta {
                        revision,
                        header_sig: header_signature_persisted(&hdr),
                    },
                );
            }
        }
        st.persisted_state = loaded_persisted;
        st.conn = Some(conn);
        Ok(())
    }

    async fn sync_corpus(&self, target_only: Option<&str>) -> Result<Vec<SessionRecord>, SessionQueryError> {
        self.ensure_open()?;
        let infos = collect_live_preferred_infos(&self.ctx).await?;
        if let Some(only) = target_only
            && !infos
                .iter()
                .any(|info| info.record.header.id.as_str() == only)
        {
            let mut st = self.db.lock();
            let mut removed = false;
            if st.live_state.remove(only).is_some()
                && let Some(ref mut conn) = st.conn
            {
                conn.execute("DELETE FROM temp.live_doc_rows WHERE session_id = ?1", params![only])
                    .map_err(Self::map_err)?;
                conn.execute("DELETE FROM temp.live_sessions WHERE session_id = ?1", params![only])
                    .map_err(Self::map_err)?;
                removed = true;
            }
            if st.persisted_state.remove(only).is_some()
                && let Some(ref mut conn) = st.conn
            {
                conn.execute("DELETE FROM persisted_sessions WHERE session_id = ?1", params![only])
                    .map_err(Self::map_err)?;
                removed = true;
            }
            if removed {
                st.generation += 1;
            }
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::SessionNotFound,
                format!("session {only:?} not found"),
            ));
        }

        let (persisted_cached, live_cached) = {
            let st = self.db.lock();
            (st.persisted_state.clone(), st.live_state.clone())
        };

        let store = self.ctx.get::<SessionStore>();
        let mut active_persisted_ids = HashSet::new();
        let mut active_live_ids = HashSet::new();
        let mut persisted_ops: Vec<PersistedSyncOp> = Vec::new();
        let mut live_ops: Vec<LiveSyncOp> = Vec::new();

        for info in &infos {
            let rec = &info.record;
            let sid = rec.header.id.as_str();
            if rec.live {
                active_live_ids.insert(sid.to_string());
            }
            if rec.persisted {
                active_persisted_ids.insert(sid.to_string());
            }
            if let Some(only) = target_only
                && sid != only
            {
                continue;
            }

            if rec.live {
                let hdr_sig = header_signature(&rec.header);
                let live_seq = info.live_seq.unwrap_or(0);
                let live_last_time = info.live_last_time;
                let live_instance_id = info.live_instance_id.unwrap_or(0);
                match live_cached.get(sid) {
                    Some(old)
                        if old.live_instance_id == live_instance_id
                            && old.live_seq == live_seq
                            && old.live_last_time == live_last_time
                            && old.header_sig == hdr_sig =>
                    {
                        if old.persisted != rec.persisted {
                            live_ops.push(LiveSyncOp::UpdatePersistedFlag {
                                session_id: sid.to_string(),
                                persisted: rec.persisted,
                            });
                        }
                    }
                    Some(old)
                        if old.live_instance_id == live_instance_id
                            && !old.has_replace
                            && old.header_sig == hdr_sig
                            && live_seq > old.live_seq =>
                    {
                        let tail = store
                            .as_ref()
                            .and_then(|s| s.get(&rec.header.id))
                            .map(|sess| sess.events_from(old.live_seq));
                        if let Some(tail) = tail
                            && tail.len() as u64 == live_seq - old.live_seq
                            && let Some(docs) = build_search_documents_from_tail(&rec.header.id, &tail)?
                        {
                            live_ops.push(LiveSyncOp::AppendTail {
                                record: rec.clone(),
                                live_seq,
                                live_last_time,
                                live_instance_id,
                                header_sig: hdr_sig,
                                docs,
                            });
                            continue;
                        }
                        let snap = load_live_preferred_log(&self.ctx, &rec.header.id).await?;
                        let has_replace = has_surface_rewrite(&snap.events);
                        let docs = build_search_documents(&rec.header.id, &snap.events)?;
                        live_ops.push(LiveSyncOp::ReplaceFull {
                            record: rec.clone(),
                            inherited_event_count: snap.inherited_event_count,
                            live_seq: snap.events.len() as u64,
                            live_last_time: snap.events.last().map(|e| e.time),
                            live_instance_id,
                            has_replace,
                            header_sig: hdr_sig,
                            docs,
                        });
                    }
                    _ => {
                        let snap = load_live_preferred_log(&self.ctx, &rec.header.id).await?;
                        let has_replace = has_surface_rewrite(&snap.events);
                        let docs = build_search_documents(&rec.header.id, &snap.events)?;
                        live_ops.push(LiveSyncOp::ReplaceFull {
                            record: rec.clone(),
                            inherited_event_count: snap.inherited_event_count,
                            live_seq: snap.events.len() as u64,
                            live_last_time: snap.events.last().map(|e| e.time),
                            live_instance_id,
                            has_replace,
                            header_sig: hdr_sig,
                            docs,
                        });
                    }
                }
            } else {
                let hdr_sig = header_signature_persisted(&rec.header);
                let rev = info.persisted_revision.as_deref().unwrap_or("");
                if !rev.is_empty()
                    && let Some(old) = persisted_cached.get(sid)
                    && old.revision == rev
                    && old.header_sig == hdr_sig
                {
                    continue;
                }
                let snap = load_live_preferred_log(&self.ctx, &rec.header.id).await?;
                let total_events = snap.events.len() as u64;
                let has_replace = has_surface_rewrite(&snap.events);
                let docs = build_search_documents(&rec.header.id, &snap.events)?;
                persisted_ops.push(PersistedSyncOp::ReplaceFull {
                    record: rec.clone(),
                    inherited_event_count: snap.inherited_event_count,
                    revision: rev.to_string(),
                    indexed_seq: total_events,
                    has_replace,
                    header_sig: hdr_sig,
                    docs,
                });
            }
        }

        let mut st = self.db.lock();
        let stale_live: Vec<String> = if target_only.is_none() {
            st.live_state
                .keys()
                .filter(|id| !active_live_ids.contains(*id))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let stale_persisted: Vec<String> = if target_only.is_none() {
            st.persisted_state
                .keys()
                .filter(|id| !active_persisted_ids.contains(*id))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };

        let has_persisted_writes = !stale_persisted.is_empty() || !persisted_ops.is_empty();
        let has_any_writes = has_persisted_writes || !stale_live.is_empty() || !live_ops.is_empty();
        let next_gen = if has_any_writes {
            st.generation + 1
        } else {
            st.generation
        };

        if has_any_writes {
            let mut pending_persisted_updates: Vec<(String, IndexedPersistedMeta)> = Vec::new();
            let mut pending_live_updates: Vec<(String, IndexedLiveMeta)> = Vec::new();

            if let Some(ref mut conn) = st.conn {
                let tx = conn.transaction().map_err(Self::map_err)?;

                for stale in &stale_live {
                    tx.execute("DELETE FROM temp.live_doc_rows WHERE session_id = ?1", params![stale])
                        .map_err(Self::map_err)?;
                    tx.execute("DELETE FROM temp.live_sessions WHERE session_id = ?1", params![stale])
                        .map_err(Self::map_err)?;
                }
                for stale in &stale_persisted {
                    tx.execute("DELETE FROM persisted_sessions WHERE session_id = ?1", params![stale])
                        .map_err(Self::map_err)?;
                }

                for op in &persisted_ops {
                    match op {
                        PersistedSyncOp::ReplaceFull {
                            record,
                            inherited_event_count,
                            revision,
                            indexed_seq,
                            has_replace,
                            header_sig,
                            docs,
                        } => {
                            let sid = record.header.id.as_str();
                            let seed_len = record
                                .header
                                .is_seeded
                                .then_some(*inherited_event_count as i64);
                            tx.execute(
                                "INSERT INTO persisted_sessions (\
                                    session_id, version, created_at, cwd, parent_session, \
                                    seed_length, delegation_depth, agent_preset, revision, indexed_seq, has_replace, generation\
                                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) \
                                 ON CONFLICT(session_id) DO UPDATE SET \
                                    version = excluded.version,\
                                    created_at = excluded.created_at,\
                                    cwd = excluded.cwd,\
                                    parent_session = excluded.parent_session,\
                                    seed_length = excluded.seed_length,\
                                    delegation_depth = excluded.delegation_depth,\
                                    agent_preset = excluded.agent_preset,\
                                    revision = excluded.revision,\
                                    indexed_seq = excluded.indexed_seq,\
                                    has_replace = excluded.has_replace,\
                                    generation = excluded.generation",
                                params![
                                    sid,
                                    record.header.version as i64,
                                    record.header.created_at as i64,
                                    record.header.cwd,
                                    record.header.parent_session.as_ref().map(|p| p.as_str().to_string()),
                                    seed_len,
                                    record.header.delegation_depth.map(i64::from),
                                    record.header.agent_preset,
                                    revision,
                                    *indexed_seq as i64,
                                    i64::from(*has_replace),
                                    next_gen as i64,
                                ],
                            )
                            .map_err(Self::map_err)?;
                            tx.execute("DELETE FROM persisted_doc_rows WHERE session_id = ?1", params![sid])
                                .map_err(Self::map_err)?;
                            if !docs.is_empty() {
                                let mut stmt = tx
                                    .prepare_cached(
                                        "INSERT INTO persisted_doc_rows (session_id, seq, type, time, surface, text) \
                                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                                    )
                                    .map_err(Self::map_err)?;
                                for d in docs {
                                    stmt.execute(params![
                                        sid,
                                        d.seq as i64,
                                        d.event_type,
                                        d.time,
                                        surface_label(d.surface),
                                        d.text
                                    ])
                                    .map_err(Self::map_err)?;
                                }
                            }
                            pending_persisted_updates.push((
                                sid.to_string(),
                                IndexedPersistedMeta {
                                    revision: revision.clone(),
                                    header_sig: *header_sig,
                                },
                            ));
                        }
                    }
                }

                for op in &live_ops {
                    match op {
                        LiveSyncOp::ReplaceFull {
                            record,
                            inherited_event_count,
                            live_seq,
                            live_last_time,
                            live_instance_id,
                            has_replace,
                            header_sig,
                            docs,
                        } => {
                            let sid = record.header.id.as_str();
                            let seed_len = record
                                .header
                                .is_seeded
                                .then_some(*inherited_event_count as i64);
                            tx.execute(
                                "INSERT INTO temp.live_sessions (\
                                    session_id, version, created_at, cwd, parent_session, \
                                    seed_length, delegation_depth, agent_preset, live_seq, live_last_time, persisted, has_replace, generation\
                                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) \
                                 ON CONFLICT(session_id) DO UPDATE SET \
                                    version = excluded.version,\
                                    created_at = excluded.created_at,\
                                    cwd = excluded.cwd,\
                                    parent_session = excluded.parent_session,\
                                    seed_length = excluded.seed_length,\
                                    delegation_depth = excluded.delegation_depth,\
                                    agent_preset = excluded.agent_preset,\
                                    live_seq = excluded.live_seq,\
                                    live_last_time = excluded.live_last_time,\
                                    persisted = excluded.persisted,\
                                    has_replace = excluded.has_replace,\
                                    generation = excluded.generation",
                                params![
                                    sid,
                                    record.header.version as i64,
                                    record.header.created_at as i64,
                                    record.header.cwd,
                                    record.header.parent_session.as_ref().map(|p| p.as_str().to_string()),
                                    seed_len,
                                    record.header.delegation_depth.map(i64::from),
                                    record.header.agent_preset,
                                    *live_seq as i64,
                                    live_last_time.map(|t| t as i64),
                                    i64::from(record.persisted),
                                    i64::from(*has_replace),
                                    next_gen as i64,
                                ],
                            )
                            .map_err(Self::map_err)?;
                            tx.execute("DELETE FROM temp.live_doc_rows WHERE session_id = ?1", params![sid])
                                .map_err(Self::map_err)?;
                            if !docs.is_empty() {
                                let mut stmt = tx
                                    .prepare_cached(
                                        "INSERT INTO temp.live_doc_rows (session_id, seq, type, time, surface, text) \
                                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                                    )
                                    .map_err(Self::map_err)?;
                                for d in docs {
                                    stmt.execute(params![
                                        sid,
                                        d.seq as i64,
                                        d.event_type,
                                        d.time,
                                        surface_label(d.surface),
                                        d.text
                                    ])
                                    .map_err(Self::map_err)?;
                                }
                            }
                            pending_live_updates.push((
                                sid.to_string(),
                                IndexedLiveMeta {
                                    live_seq: *live_seq,
                                    live_last_time: *live_last_time,
                                    live_instance_id: *live_instance_id,
                                    persisted: record.persisted,
                                    has_replace: *has_replace,
                                    header_sig: *header_sig,
                                },
                            ));
                        }
                        LiveSyncOp::AppendTail {
                            record,
                            live_seq,
                            live_last_time,
                            live_instance_id,
                            header_sig,
                            docs,
                        } => {
                            let sid = record.header.id.as_str();
                            tx.execute(
                                "UPDATE temp.live_sessions SET live_seq = ?1, live_last_time = ?2, persisted = ?3, generation = ?4 WHERE session_id = ?5",
                                params![
                                    *live_seq as i64,
                                    live_last_time.map(|t| t as i64),
                                    i64::from(record.persisted),
                                    next_gen as i64,
                                    sid
                                ],
                            )
                            .map_err(Self::map_err)?;
                            if !docs.is_empty() {
                                let mut stmt = tx
                                    .prepare_cached(
                                        "INSERT INTO temp.live_doc_rows (session_id, seq, type, time, surface, text) \
                                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                                    )
                                    .map_err(Self::map_err)?;
                                for d in docs {
                                    stmt.execute(params![
                                        sid,
                                        d.seq as i64,
                                        d.event_type,
                                        d.time,
                                        surface_label(d.surface),
                                        d.text
                                    ])
                                    .map_err(Self::map_err)?;
                                }
                            }
                            pending_live_updates.push((
                                sid.to_string(),
                                IndexedLiveMeta {
                                    live_seq: *live_seq,
                                    live_last_time: *live_last_time,
                                    live_instance_id: *live_instance_id,
                                    persisted: record.persisted,
                                    has_replace: false,
                                    header_sig: *header_sig,
                                },
                            ));
                        }
                        LiveSyncOp::UpdatePersistedFlag { session_id, persisted } => {
                            tx.execute(
                                "UPDATE temp.live_sessions SET persisted = ?1, generation = ?2 WHERE session_id = ?3",
                                params![i64::from(*persisted), next_gen as i64, session_id],
                            )
                            .map_err(Self::map_err)?;
                            if let Some(prev) = live_cached.get(session_id) {
                                let mut next = prev.clone();
                                next.persisted = *persisted;
                                pending_live_updates.push((session_id.clone(), next));
                            }
                        }
                    }
                }

                if has_persisted_writes {
                    tx.execute(
                        "UPDATE search_state SET global_generation = ?1 WHERE singleton = 1",
                        params![next_gen as i64],
                    )
                    .map_err(Self::map_err)?;
                }

                tx.commit().map_err(Self::map_err)?;
            }

            for stale in stale_live {
                st.live_state.remove(&stale);
            }
            for stale in stale_persisted {
                st.persisted_state.remove(&stale);
            }
            for (sid, meta) in pending_persisted_updates {
                st.persisted_state.insert(sid, meta);
            }
            for (sid, meta) in pending_live_updates {
                st.live_state.insert(sid, meta);
            }
            st.generation = next_gen;
        }

        Ok(infos.into_iter().map(|i| i.record).collect())
    }

    fn sanitize_fts_query(raw: &str) -> String {
        let trimmed = raw.trim();
        let escaped = trimmed.replace('"', "\"\"");
        format!("\"{escaped}\"")
    }

    fn decode_surface(s: &str) -> SessionEventSurface {
        match s {
            "current" => SessionEventSurface::Current,
            "shadowed" => SessionEventSurface::Shadowed,
            _ => SessionEventSurface::LogOnly,
        }
    }

    fn make_cursor(
        &self,
        scope: &str,
        fp: &str,
        generation: u64,
        offset: usize,
    ) -> Result<String, SessionQueryError> {
        let p = CursorPayload {
            v: 1,
            inst: self.instance_id.clone(),
            scope: scope.to_string(),
            fp: fp.to_string(),
            generation,
            off: offset,
        };
        let bytes = serde_json::to_vec(&p)
            .map_err(|e| SessionQueryError::new(SessionQueryErrorCode::InvalidCursor, e.to_string()))?;
        Ok(URL_SAFE_NO_PAD.encode(bytes))
    }

    fn parse_cursor(
        &self,
        cursor: Option<&str>,
        scope: &str,
        fp: &str,
        current_gen: u64,
    ) -> Result<usize, SessionQueryError> {
        let Some(token) = cursor else {
            return Ok(0);
        };
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| {
            SessionQueryError::new(SessionQueryErrorCode::InvalidCursor, "malformed cursor token")
        })?;
        let p: CursorPayload = serde_json::from_slice(&bytes).map_err(|_| {
            SessionQueryError::new(SessionQueryErrorCode::InvalidCursor, "invalid cursor JSON")
        })?;
        if p.v != 1 || p.inst != self.instance_id || p.scope != scope || p.fp != fp {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::InvalidCursor,
                "cursor does not match request",
            ));
        }
        if p.generation != current_gen {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::StaleCursor,
                "session corpus changed since cursor was issued",
            ));
        }
        Ok(p.off)
    }

    fn request_fp(scope: &str, q: &str, extras: &str) -> String {
        let mut h = Sha256::new();
        h.update(scope.as_bytes());
        h.update(b":");
        h.update(q.as_bytes());
        h.update(b":");
        h.update(extras.as_bytes());
        format!("{:x}", h.finalize())
    }
}

impl SessionQueryEngine for SqliteSessionQueryEngine {
    fn list_sessions(&self) -> BoxFuture<'_, Result<Vec<SessionRecord>, SessionQueryError>> {
        Box::pin(async move { collect_live_preferred_corpus(&self.ctx).await })
    }

    fn read_session_log(
        &self,
        id: &SessionId,
    ) -> BoxFuture<'_, Result<SessionLogSnapshot, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move { load_live_preferred_log(&self.ctx, &id).await })
    }

    fn trace_lineage(
        &self,
        id: &SessionId,
    ) -> BoxFuture<'_, Result<SessionLineageTrace, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move {
            let corpus = collect_live_preferred_corpus(&self.ctx).await?;
            trace_lineage(&corpus, &id)
        })
    }

    fn trace_event(
        &self,
        id: &SessionId,
        seq: u64,
    ) -> BoxFuture<'_, Result<SessionEventTrace, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move {
            let snap = load_live_preferred_log(&self.ctx, &id).await?;
            trace_event(&id, &snap.events, seq)
        })
    }

    fn read_event_window(
        &self,
        id: &SessionId,
        seq: u64,
        before: usize,
        after: usize,
    ) -> BoxFuture<'_, Result<SessionEventWindow, SessionQueryError>> {
        let id = id.clone();
        Box::pin(async move {
            let snap = load_live_preferred_log(&self.ctx, &id).await?;
            extract_event_window(&snap, seq, before, after, self.config.read_window_max)
        })
    }

    fn search_sessions(
        &self,
        request: SessionSearchRequest,
    ) -> BoxFuture<'_, Result<SessionSearchPage, SessionQueryError>> {
        Box::pin(async move {
            let q = request.query.trim().to_string();
            if q.is_empty() {
                return Err(SessionQueryError::new(
                    SessionQueryErrorCode::InvalidQuery,
                    "session search query must not be empty",
                ));
            }
            let limit = request
                .limit
                .unwrap_or(self.config.default_limit)
                .clamp(1, self.config.max_limit);
            let fp = Self::request_fp(
                "sessions",
                &q,
                &format!(
                    "{:?}:{:?}",
                    request.session_filters, request.event_filters
                ),
            );
            let corpus = self.sync_corpus(None).await?;
            let by_id: HashMap<String, SessionRecord> = corpus
                .into_iter()
                .filter(|r| matches_session_filters(r, &request.session_filters))
                .map(|r| (r.header.id.as_str().to_string(), r))
                .collect();

            let fts_expr = Self::sanitize_fts_query(&q);
            let st = self.db.lock();
            let offset = self.parse_cursor(request.cursor.as_deref(), "sessions", &fp, st.generation)?;
            let conn = st.conn.as_ref().ok_or_else(|| {
                SessionQueryError::new(SessionQueryErrorCode::SearchDisabled, "db not open")
            })?;

            let mut stmt = conn
                .prepare(
                    "SELECT d.session_id, d.seq, d.type, d.time, d.surface, d.text \
                     FROM persisted_docs_fts f \
                     JOIN persisted_doc_rows d ON d.doc_id = f.rowid \
                     WHERE persisted_docs_fts MATCH ?1 \
                       AND NOT EXISTS (SELECT 1 FROM temp.live_sessions ls WHERE ls.session_id = d.session_id) \
                     UNION ALL \
                     SELECT d.session_id, d.seq, d.type, d.time, d.surface, d.text \
                     FROM live_docs_fts f \
                     JOIN temp.live_doc_rows d ON d.doc_id = f.rowid \
                     WHERE live_docs_fts MATCH ?1",
                )
                .map_err(Self::map_err)?;

            let mut rows = stmt.query(params![&fts_expr]).map_err(Self::map_err)?;
            let mut best_by_session: HashMap<String, SessionSearchHit> = HashMap::new();
            while let Some(row) = rows.next().map_err(Self::map_err)? {
                let sid: String = row.get(0).map_err(Self::map_err)?;
                let Some(sess_rec) = by_id.get(&sid) else {
                    continue;
                };
                let seq: i64 = row.get(1).map_err(Self::map_err)?;
                let ev_type: String = row.get(2).map_err(Self::map_err)?;
                let time: i64 = row.get(3).map_err(Self::map_err)?;
                let surf_str: String = row.get(4).map_err(Self::map_err)?;
                let text: String = row.get(5).map_err(Self::map_err)?;
                let surface = Self::decode_surface(&surf_str);

                let doc = SessionEventSearchDocument {
                    session_id: sess_rec.header.id.clone(),
                    seq: seq as u64,
                    event_type: ev_type.clone(),
                    time,
                    surface,
                    text: text.clone(),
                };
                if !matches_event_filters(&doc, &request.event_filters) {
                    continue;
                }
                let (snippet, cnt) = extract_snippet(&text, &q, self.config.snippet_chars);
                let score = score_match(&q, &text, cnt);

                let ev_rec = SessionEventRecord {
                    session_id: sess_rec.header.id.clone(),
                    seq: seq as u64,
                    event_type: ev_type,
                    time,
                    surface,
                };
                best_by_session
                    .entry(sid)
                    .and_modify(|cur| {
                        cur.match_count += cnt;
                        if score > cur.score {
                            cur.score = score;
                            cur.best_event = ev_rec.clone();
                            cur.snippet = snippet.clone();
                        }
                    })
                    .or_insert(SessionSearchHit {
                        session: sess_rec.clone(),
                        best_event: ev_rec,
                        snippet,
                        match_count: cnt,
                        score,
                    });
            }

            let mut all_hits: Vec<SessionSearchHit> = best_by_session.into_values().collect();
            all_hits.sort_by(|a, b| {
                b.score
                    .cmp(&a.score)
                    .then_with(|| b.best_event.time.cmp(&a.best_event.time))
                    .then_with(|| a.session.header.id.as_str().cmp(b.session.header.id.as_str()))
            });

            let has_more = offset + limit < all_hits.len();
            let page_hits: Vec<SessionSearchHit> =
                all_hits.into_iter().skip(offset).take(limit).collect();
            let next_cursor = if has_more {
                Some(self.make_cursor("sessions", &fp, st.generation, offset + limit)?)
            } else {
                None
            };

            Ok(SessionSearchPage {
                hits: page_hits,
                next_cursor,
            })
        })
    }

    fn search_events(
        &self,
        request: SessionEventSearchRequest,
    ) -> BoxFuture<'_, Result<SessionEventSearchPage, SessionQueryError>> {
        Box::pin(async move {
            let q = request.query.trim().to_string();
            if q.is_empty() {
                return Err(SessionQueryError::new(
                    SessionQueryErrorCode::InvalidQuery,
                    "event search query must not be empty",
                ));
            }
            let limit = request
                .limit
                .unwrap_or(self.config.default_limit)
                .clamp(1, self.config.max_limit);
            let fp = Self::request_fp(
                "events",
                &q,
                &format!("{}:{:?}", request.session_id, request.filters),
            );
            let sid = SessionId::new(request.session_id.clone());
            self.sync_corpus(Some(sid.as_str())).await?;

            let fts_expr = Self::sanitize_fts_query(&q);
            let st = self.db.lock();
            let offset = self.parse_cursor(request.cursor.as_deref(), "events", &fp, st.generation)?;
            let conn = st.conn.as_ref().ok_or_else(|| {
                SessionQueryError::new(SessionQueryErrorCode::SearchDisabled, "db not open")
            })?;

            let is_live = st.live_state.contains_key(sid.as_str());
            let sql = if is_live {
                "SELECT d.seq, d.type, d.time, d.surface, d.text \
                 FROM live_docs_fts f \
                 JOIN temp.live_doc_rows d ON d.doc_id = f.rowid \
                 WHERE d.session_id = ?1 AND live_docs_fts MATCH ?2"
            } else {
                "SELECT d.seq, d.type, d.time, d.surface, d.text \
                 FROM persisted_docs_fts f \
                 JOIN persisted_doc_rows d ON d.doc_id = f.rowid \
                 WHERE d.session_id = ?1 AND persisted_docs_fts MATCH ?2"
            };
            let mut stmt = conn.prepare(sql).map_err(Self::map_err)?;

            let mut rows = stmt
                .query(params![sid.as_str(), fts_expr])
                .map_err(Self::map_err)?;
            let mut hits = Vec::new();
            while let Some(row) = rows.next().map_err(Self::map_err)? {
                let seq: i64 = row.get(0).map_err(Self::map_err)?;
                let ev_type: String = row.get(1).map_err(Self::map_err)?;
                let time: i64 = row.get(2).map_err(Self::map_err)?;
                let surf_str: String = row.get(3).map_err(Self::map_err)?;
                let text: String = row.get(4).map_err(Self::map_err)?;
                let surface = Self::decode_surface(&surf_str);
                let doc = SessionEventSearchDocument {
                    session_id: sid.clone(),
                    seq: seq as u64,
                    event_type: ev_type.clone(),
                    time,
                    surface,
                    text: text.clone(),
                };
                if !matches_event_filters(&doc, &request.filters) {
                    continue;
                }
                let (snippet, cnt) = extract_snippet(&text, &q, self.config.snippet_chars);
                let score = score_match(&q, &text, cnt);
                hits.push(SessionEventSearchHit {
                    event: SessionEventRecord {
                        session_id: sid.clone(),
                        seq: seq as u64,
                        event_type: ev_type,
                        time,
                        surface,
                    },
                    snippet,
                    match_count: cnt,
                    score,
                });
            }

            hits.sort_by(|a, b| {
                b.score
                    .cmp(&a.score)
                    .then_with(|| b.event.seq.cmp(&a.event.seq))
            });
            let has_more = offset + limit < hits.len();
            let page_hits: Vec<SessionEventSearchHit> =
                hits.into_iter().skip(offset).take(limit).collect();
            let next_cursor = if has_more {
                Some(self.make_cursor("events", &fp, st.generation, offset + limit)?)
            } else {
                None
            };

            Ok(SessionEventSearchPage {
                hits: page_hits,
                next_cursor,
            })
        })
    }
}

pub struct SessionQuerySqlitePlugin;

impl Plugin for SessionQuerySqlitePlugin {
    fn name(&self) -> &'static str {
        "session-query-sqlite"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessions"]
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SessionQuerySqliteConfig = if config.is_null() {
                SessionQuerySqliteConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            SqliteSessionQueryEngine::new(ctx, cfg)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::{create_user_message, ContentBlock, MessageSource};
    use dsh_session::{SessionEventData, SessionHeaderMeta, SessionStore, SurfaceOp};
    use dsh_session_query::export::build_session_zip_bytes;
    use dsh_session_query::types::SessionEventSurface;

    #[tokio::test]
    async fn sqlite_fts5_search_lineage_and_zip_export_work() {
        let ctx = Context::root();
        dsh_session::SessionPlugin
            .apply(&ctx, serde_json::Value::Null)
            .await
            .unwrap();
        let store = ctx.get::<SessionStore>().unwrap();

        let s_parent = store
            .create(
                SessionId::new("s-parent"),
                SessionHeaderMeta::default(),
            )
            .unwrap();
        s_parent
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "Investigate Quantum Telemetry calibration bug in storage module".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();

        let s_child = store
            .create(
                SessionId::new("s-child"),
                SessionHeaderMeta {
                    parent_session: Some(SessionId::new("s-parent")),
                    origin: Some("subagent".into()),
                    is_seeded: true,
                    delegation_depth: Some(1),
                    ..Default::default()
                },
            )
            .unwrap();
        s_child
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "Quantum Telemetry child check complete".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();

        let engine = SqliteSessionQueryEngine::new(
            &ctx,
            SessionQuerySqliteConfig {
                path: Some(":memory:".into()),
                open_at: OpenAt::Startup,
                ..Default::default()
            },
        )
        .unwrap();

        let page = engine
            .search_sessions(SessionSearchRequest {
                query: "Quantum Telemetry".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.hits.len(), 2);

        let ev_page = engine
            .search_events(SessionEventSearchRequest {
                session_id: "s-parent".into(),
                query: "calibration".into(),
                filters: vec![],
                limit: Some(10),
                cursor: None,
            })
            .await
            .unwrap();
        assert_eq!(ev_page.hits.len(), 1);
        assert_eq!(ev_page.hits[0].event.surface, SessionEventSurface::Current);

        let lineage = engine.trace_lineage(&SessionId::new("s-parent")).await.unwrap();
        assert_eq!(lineage.descendants.len(), 1);
        assert_eq!(lineage.descendants[0].session.header.id.as_str(), "s-child");

        let snap = engine.read_session_log(&SessionId::new("s-parent")).await.unwrap();
        let child_snap = engine.read_session_log(&SessionId::new("s-child")).await.unwrap();
        let zip_bytes = build_session_zip_bytes(
            &snap.session,
            &snap.events,
            &[(child_snap.session, child_snap.events)],
            None,
            6,
        )
        .unwrap();
        assert!(zip_bytes.starts_with(b"PK"));
    }

    #[tokio::test]
    async fn incremental_index_skips_unchanged_reopens_and_handles_restart_append_replace_and_delete() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use dsh_cordis::BoxFuture;
        use dsh_session::{OpenedSession, PersistedSessionSnapshot, SessionPersistence};
        use dsh_session_persistence_jsonl::{
            session_log_path, JsonlCompression, JsonlPersistenceConfig, JsonlSessionPersistence,
        };

        struct CountingPersistence {
            inner: Arc<JsonlSessionPersistence>,
            opens: AtomicUsize,
        }

        impl SessionPersistence for CountingPersistence {
            fn open<'a>(
                &'a self,
                id: &'a SessionId,
                cwd: Option<&'a str>,
            ) -> BoxFuture<'a, anyhow::Result<OpenedSession>> {
                self.opens.fetch_add(1, Ordering::Relaxed);
                self.inner.open(id, cwd)
            }

            fn flush<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
                self.inner.flush(id)
            }

            fn list_headers<'a>(&'a self) -> BoxFuture<'a, anyhow::Result<Vec<SessionHeader>>> {
                self.inner.list_headers()
            }

            fn list_snapshots<'a>(
                &'a self,
            ) -> BoxFuture<'a, anyhow::Result<Vec<PersistedSessionSnapshot>>> {
                self.inner.list_snapshots()
            }
        }

        let dir = std::env::temp_dir().join(format!("dsh-incr-query-{}", dsh_util::random_uuid()));
        let sessions_dir = dir.join("sessions");
        let index_db = dir.join("indexes").join("query.sqlite");

        // Write 3 persisted JSONL sessions with writer context.
        let writer_ctx = Context::root();
        let writer_store = SessionStore::new(writer_ctx.clone());
        dsh_session_persistence_jsonl::JsonlPersistencePlugin
            .apply(
                &writer_ctx,
                serde_json::json!({ "root": sessions_dir }),
            )
            .await
            .unwrap();
        for idx in 0..3 {
            let sid = SessionId::new(format!("hist-{idx}"));
            let s = writer_store
                .create(sid.clone(), SessionHeaderMeta::default())
                .unwrap();
            s.append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: format!("alpha needle in session {idx}"),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
            writer_store.flush(&sid).await.unwrap();
        }
        drop(writer_store);
        writer_ctx.dispose();

        // Process 1: cold open and initial index.
        let ctx1 = Context::root();
        let store1 = SessionStore::new(ctx1.clone());
        let jsonl1 = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(sessions_dir.clone()),
            compression: JsonlCompression::Zstd,
        });
        let counting1 = Arc::new(CountingPersistence {
            inner: jsonl1,
            opens: AtomicUsize::new(0),
        });
        store1.set_persistence(Arc::clone(&counting1) as Arc<dyn SessionPersistence>);
        let eng1 = SqliteSessionQueryEngine::new(
            &ctx1,
            SessionQuerySqliteConfig {
                path: Some(index_db.to_string_lossy().into_owned()),
                open_at: OpenAt::FirstSearch,
                ..Default::default()
            },
        )
        .unwrap();

        let p1 = eng1
            .search_sessions(SessionSearchRequest {
                query: "needle".into(),
                limit: Some(2),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(p1.hits.len(), 2);
        assert_eq!(counting1.opens.load(Ordering::Relaxed), 3);
        let cursor = p1.next_cursor.expect("expected pagination cursor");

        // Second page reuses unchanged generation & does not reopen any persisted file.
        let p2 = eng1
            .search_sessions(SessionSearchRequest {
                query: "needle".into(),
                limit: Some(2),
                cursor: Some(cursor.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(p2.hits.len(), 1);
        assert_eq!(counting1.opens.load(Ordering::Relaxed), 3);
        drop(eng1);
        ctx1.dispose();

        // Process 2: reopen persistent SQLite index -> 0 opens for unchanged persisted corpus!
        let ctx2 = Context::root();
        let store2 = SessionStore::new(ctx2.clone());
        let jsonl2 = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(sessions_dir.clone()),
            compression: JsonlCompression::Zstd,
        });
        let counting2 = Arc::new(CountingPersistence {
            inner: jsonl2,
            opens: AtomicUsize::new(0),
        });
        store2.set_persistence(Arc::clone(&counting2) as Arc<dyn SessionPersistence>);
        let eng2 = SqliteSessionQueryEngine::new(
            &ctx2,
            SessionQuerySqliteConfig {
                path: Some(index_db.to_string_lossy().into_owned()),
                open_at: OpenAt::Startup,
                ..Default::default()
            },
        )
        .unwrap();

        let reopened_hits = eng2
            .search_sessions(SessionSearchRequest {
                query: "needle".into(),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(reopened_hits.hits.len(), 3);
        assert_eq!(counting2.opens.load(Ordering::Relaxed), 0);

        // Delete one persisted session -> 0 opens, hit removed.
        let victim = session_log_path(&sessions_dir, None, &SessionId::new("hist-2"), JsonlCompression::Zstd);
        std::fs::remove_dir_all(victim.parent().unwrap()).unwrap();
        let after_del = eng2
            .search_sessions(SessionSearchRequest {
                query: "needle".into(),
                limit: Some(10),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(after_del.hits.len(), 2);
        assert_eq!(counting2.opens.load(Ordering::Relaxed), 0);

        // Nonexistent session event search returns SessionNotFound.
        let missing_err = eng2
            .search_events(SessionEventSearchRequest {
                session_id: "does-not-exist".into(),
                query: "needle".into(),
                filters: vec![],
                limit: None,
                cursor: None,
            })
            .await
            .unwrap_err();
        assert_eq!(missing_err.code, SessionQueryErrorCode::SessionNotFound);

        // Live session tail append & SurfaceOp::Replace surface transition.
        let live_sid = SessionId::new("live-1");
        let live_s = store2.create(live_sid.clone(), SessionHeaderMeta::default()).unwrap();
        live_s
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "initial live token".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();

        let live_page1 = eng2
            .search_sessions(SessionSearchRequest {
                query: "initial".into(),
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(live_page1.hits.len(), 1);
        let live_page1_for_cursor = eng2
            .search_sessions(SessionSearchRequest {
                query: "needle".into(),
                limit: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        let live_cursor = live_page1_for_cursor.next_cursor.unwrap();

        // Append tail event without Replace -> incremental tail index + cursor invalidation.
        live_s
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "followtail keyword".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        let stale_err = eng2
            .search_sessions(SessionSearchRequest {
                query: "needle".into(),
                limit: Some(1),
                cursor: Some(live_cursor),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(stale_err.code, SessionQueryErrorCode::StaleCursor);

        let tail_hit = eng2
            .search_events(SessionEventSearchRequest {
                session_id: "live-1".into(),
                query: "followtail".into(),
                filters: vec![],
                limit: Some(10),
                cursor: None,
            })
            .await
            .unwrap();
        assert_eq!(tail_hit.hits.len(), 1);
        assert_eq!(tail_hit.hits[0].event.surface, SessionEventSurface::Current);

        // Now append SurfaceOp::Replace covering seq 0..=1 -> seq 0 transitions to Shadowed.
        live_s
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "compacted replacement text".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::replace(
                    dsh_util::SessionSeq(0),
                    dsh_util::SessionSeq(1),
                )),
                None,
            )
            .unwrap();
        let shadowed = eng2
            .search_events(SessionEventSearchRequest {
                session_id: "live-1".into(),
                query: "initial".into(),
                filters: vec![],
                limit: Some(10),
                cursor: None,
            })
            .await
            .unwrap();
        assert_eq!(shadowed.hits.len(), 1);
        assert_eq!(shadowed.hits[0].event.surface, SessionEventSurface::Shadowed);

        ctx2.dispose();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn upgrades_legacy_schema_and_rejects_foreign_sqlite_database() {
        let dir = std::env::temp_dir().join(format!("dsh-schema-{}", dsh_util::random_uuid()));
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Older dsh-rs layout (`sessions` / `event_docs`) with matching app_id/user_version resets cleanly.
        let legacy_path = dir.join("legacy.sqlite");
        {
            let conn = Connection::open(&legacy_path).unwrap();
            conn.execute_batch(&format!(
                "CREATE TABLE sessions (session_id TEXT PRIMARY KEY) STRICT;\
                 CREATE TABLE event_docs (doc_id INTEGER PRIMARY KEY) STRICT;\
                 PRAGMA application_id = {SESSION_QUERY_SQLITE_APPLICATION_ID};\
                 PRAGMA user_version = {SESSION_QUERY_SQLITE_SCHEMA_VERSION};"
            ))
            .unwrap();
        }
        let ctx = Context::root();
        assert!(SqliteSessionQueryEngine::new(
            &ctx,
            SessionQuerySqliteConfig {
                path: Some(legacy_path.to_string_lossy().into_owned()),
                open_at: OpenAt::Startup,
                ..Default::default()
            },
        )
        .is_ok());

        // 2. Unrelated non-empty DB must be rejected.
        let foreign_path = dir.join("foreign.sqlite");
        {
            let conn = Connection::open(&foreign_path).unwrap();
            conn.execute_batch("CREATE TABLE user_data (id INTEGER PRIMARY KEY);")
                .unwrap();
        }
        assert!(SqliteSessionQueryEngine::new(
            &ctx,
            SessionQuerySqliteConfig {
                path: Some(foreign_path.to_string_lossy().into_owned()),
                open_at: OpenAt::Startup,
                ..Default::default()
            },
        )
        .is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
