#![forbid(unsafe_code)]
//! SQLite FTS5 Session query engine (`"session-query-sqlite"`) aligned with
//! `@deepseek-ai/dsh-session-query-sqlite` (`SCHEMA_VERSION = 8`, `APPLICATION_ID = 0x44534851`)
//! and integer BM25 ranking / CJK-safe snippet extraction ported from `opencode-search`.

pub mod ranking;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_storage_sqlite::JournalMode;
use dsh_util::dsh_home_path;
use dsh_util::SessionId;
use parking_lot::Mutex;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use dsh_session_query::export::serialize_session_log;
use dsh_session_query::extract::{build_search_documents, trace_event, trace_lineage};
use dsh_session_query::service::{
    collect_live_preferred_corpus, extract_event_window, load_live_preferred_log,
    matches_event_filters, matches_session_filters, register_query_engine, SessionEventWindow,
    SessionLogSnapshot, SessionQueryEngine,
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

struct DbState {
    conn: Option<Connection>,
    fingerprints: HashMap<String, String>,
    generation: u64,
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
                fingerprints: HashMap::new(),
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

        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON;\
             PRAGMA busy_timeout = 5000;\
             PRAGMA journal_mode = {};",
            self.config.journal_mode.as_pragma()
        ))
        .map_err(Self::map_err)?;

        let user_ver: u32 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(Self::map_err)?;
        let app_id: i64 = conn
            .query_row("PRAGMA application_id", [], |r| r.get(0))
            .map_err(Self::map_err)?;
        if user_ver != 0 && (user_ver != SESSION_QUERY_SQLITE_SCHEMA_VERSION || app_id != SESSION_QUERY_SQLITE_APPLICATION_ID) {
            return Err(SessionQueryError::new(
                SessionQueryErrorCode::IndexFailed,
                format!(
                    "session-query database version {user_ver}/app_id {app_id} mismatch (expected {SESSION_QUERY_SQLITE_SCHEMA_VERSION})"
                ),
            ));
        }

        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS sessions (\
                session_id TEXT PRIMARY KEY,\
                version INTEGER NOT NULL,\
                created_at INTEGER NOT NULL,\
                cwd TEXT,\
                parent_session TEXT,\
                seed_length INTEGER,\
                delegation_depth INTEGER,\
                agent_preset TEXT,\
                live INTEGER NOT NULL,\
                persisted INTEGER NOT NULL,\
                fingerprint TEXT NOT NULL\
             ) STRICT;\
             CREATE TABLE IF NOT EXISTS event_docs (\
                doc_id INTEGER PRIMARY KEY AUTOINCREMENT,\
                session_id TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,\
                seq INTEGER NOT NULL,\
                type TEXT NOT NULL,\
                time INTEGER NOT NULL,\
                surface TEXT NOT NULL,\
                text TEXT NOT NULL,\
                UNIQUE(session_id, seq)\
             ) STRICT;\
             CREATE VIRTUAL TABLE IF NOT EXISTS event_docs_fts USING fts5(\
                text,\
                tokenize='unicode61',\
                content='event_docs',\
                content_rowid='doc_id'\
             );\
             CREATE TRIGGER IF NOT EXISTS event_docs_ai AFTER INSERT ON event_docs BEGIN \
                INSERT INTO event_docs_fts(rowid, text) VALUES (new.doc_id, new.text); \
             END;\
             CREATE TRIGGER IF NOT EXISTS event_docs_ad AFTER DELETE ON event_docs BEGIN \
                INSERT INTO event_docs_fts(event_docs_fts, rowid, text) VALUES('delete', old.doc_id, old.text); \
             END;\
             CREATE TRIGGER IF NOT EXISTS event_docs_au AFTER UPDATE ON event_docs BEGIN \
                INSERT INTO event_docs_fts(event_docs_fts, rowid, text) VALUES('delete', old.doc_id, old.text); \
                INSERT INTO event_docs_fts(rowid, text) VALUES (new.doc_id, new.text); \
             END;\
             PRAGMA application_id = {SESSION_QUERY_SQLITE_APPLICATION_ID};\
             PRAGMA user_version = {SESSION_QUERY_SQLITE_SCHEMA_VERSION};"
        ))
        .map_err(Self::map_err)?;

        st.conn = Some(conn);
        Ok(())
    }

    fn compute_fingerprint(snap: &SessionLogSnapshot) -> String {
        let mut h = Sha256::new();
        h.update(snap.session.id.as_str().as_bytes());
        h.update(snap.events.len().to_le_bytes());
        if let Some(last) = snap.events.last() {
            h.update(last.seq.as_u64().to_le_bytes());
            h.update(last.time.to_le_bytes());
        }
        if let Ok(raw) = serialize_session_log(&snap.session, &snap.events) {
            h.update(raw.len().to_le_bytes());
        }
        format!("{:x}", h.finalize())
    }

    async fn sync_corpus(&self, target_only: Option<&str>) -> Result<Vec<SessionRecord>, SessionQueryError> {
        self.ensure_open()?;
        let corpus = collect_live_preferred_corpus(&self.ctx).await?;
        let active_ids: HashSet<String> = corpus
            .iter()
            .map(|r| r.header.id.as_str().to_string())
            .collect();

        // Snapshot existing logs outside SQLite mutex.
        let mut to_index: Vec<(SessionRecord, SessionLogSnapshot, String, Vec<SessionEventSearchDocument>)> = Vec::new();
        for rec in &corpus {
            let sid = rec.header.id.as_str();
            if let Some(only) = target_only
                && sid != only
            {
                continue;
            }
            let snap = load_live_preferred_log(&self.ctx, &rec.header.id).await?;
            let fp = Self::compute_fingerprint(&snap);
            let already_same = {
                let st = self.db.lock();
                st.fingerprints.get(sid).is_some_and(|old| old == &fp)
            };
            if !already_same {
                let docs = build_search_documents(&rec.header.id, &snap.events)?;
                to_index.push((rec.clone(), snap, fp, docs));
            }
        }

        let mut st = self.db.lock();
        let mut changed = false;

        // Prune removed sessions from DB first (outside conn borrow conflicts).
        let stale_ids: Vec<String> = st
            .fingerprints
            .keys()
            .filter(|id| !active_ids.contains(*id))
            .cloned()
            .collect();
        for stale in &stale_ids {
            st.fingerprints.remove(stale);
        }

        if let Some(ref mut conn) = st.conn {
            for stale in &stale_ids {
                conn.execute("DELETE FROM sessions WHERE session_id = ?1", params![stale])
                    .map_err(Self::map_err)?;
                changed = true;
            }
            for (rec, snap, fp, docs) in &to_index {
                let tx = conn.transaction().map_err(Self::map_err)?;
                let sid = rec.header.id.as_str();
                tx.execute(
                    "INSERT INTO sessions (\
                        session_id, version, created_at, cwd, parent_session, \
                        seed_length, delegation_depth, agent_preset, live, persisted, fingerprint\
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
                     ON CONFLICT(session_id) DO UPDATE SET \
                        version = excluded.version,\
                        created_at = excluded.created_at,\
                        cwd = excluded.cwd,\
                        parent_session = excluded.parent_session,\
                        seed_length = excluded.seed_length,\
                        delegation_depth = excluded.delegation_depth,\
                        agent_preset = excluded.agent_preset,\
                        live = excluded.live,\
                        persisted = excluded.persisted,\
                        fingerprint = excluded.fingerprint",
                    params![
                        sid,
                        rec.header.version as i64,
                        rec.header.created_at as i64,
                        rec.header.cwd,
                        rec.header.parent_session.as_ref().map(|p| p.as_str().to_string()),
                        snap.inherited_event_count as i64,
                        rec.header.delegation_depth.map(i64::from),
                        rec.header.agent_preset,
                        i64::from(rec.live),
                        i64::from(rec.persisted),
                        fp
                    ],
                )
                .map_err(Self::map_err)?;
                tx.execute("DELETE FROM event_docs WHERE session_id = ?1", params![sid])
                    .map_err(Self::map_err)?;
                {
                    let mut stmt = tx
                        .prepare(
                            "INSERT INTO event_docs (session_id, seq, type, time, surface, text) \
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        )
                        .map_err(Self::map_err)?;
                    for d in docs {
                        let surf = match d.surface {
                            SessionEventSurface::Current => "current",
                            SessionEventSurface::Shadowed => "shadowed",
                            SessionEventSurface::LogOnly => "log-only",
                        };
                        stmt.execute(params![
                            sid,
                            d.seq as i64,
                            d.event_type,
                            d.time,
                            surf,
                            d.text
                        ])
                        .map_err(Self::map_err)?;
                    }
                }
                tx.commit().map_err(Self::map_err)?;
                changed = true;
            }
        }
        for (rec, _snap, fp, _docs) in to_index {
            st.fingerprints
                .insert(rec.header.id.as_str().to_string(), fp);
        }
        if changed {
            st.generation += 1;
        }
        Ok(corpus)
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
                     FROM event_docs_fts f \
                     JOIN event_docs d ON d.doc_id = f.rowid \
                     WHERE event_docs_fts MATCH ?1",
                )
                .map_err(Self::map_err)?;

            let mut rows = stmt.query(params![fts_expr]).map_err(Self::map_err)?;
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

            let mut stmt = conn
                .prepare(
                    "SELECT d.seq, d.type, d.time, d.surface, d.text \
                     FROM event_docs_fts f \
                     JOIN event_docs d ON d.doc_id = f.rowid \
                     WHERE d.session_id = ?1 AND event_docs_fts MATCH ?2",
                )
                .map_err(Self::map_err)?;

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
}
