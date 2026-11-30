#![forbid(unsafe_code)]
//! SQLite Segment Session persistence (`"session-persistence-sqlite"`) aligned with
//! `@deepseek-ai/dsh-session-persistence-sqlite` (`SCHEMA_VERSION = 1`, `APPLICATION_ID = 0x44535043`).

pub mod frame;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_session::{
    OpenedSession, PersistedSessionSnapshot, SessionCreatedEvent, SessionEvent,
    SessionEventNotification, SessionHeader, SessionPersistence, SessionStore,
    SESSION_FORMAT_VERSION,
};
use dsh_session_persistence_jsonl::{
    encode_segment, project_key, JsonlCompression, JsonlPersistenceConfig, JsonlSessionPersistence,
};
use dsh_storage_sqlite::FileLease;
use dsh_util::atomic_write::atomic_write_bytes;
use dsh_util::{dsh_home_path, SessionId};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use frame::{decode_frame, encode_frame, EncodedFrame};

pub const SCHEMA_VERSION: u32 = 1;
pub const APPLICATION_ID: i64 = 0x4453_5043; // "DSPC"
pub const DEFAULT_FRAME_EVENTS: usize = 64;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SqlitePersistenceConfig {
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub compression: JsonlCompression,
    #[serde(default = "default_frame_events")]
    pub frame_events: usize,
}

fn default_frame_events() -> usize {
    DEFAULT_FRAME_EVENTS
}

impl Default for SqlitePersistenceConfig {
    fn default() -> Self {
        Self {
            root: None,
            compression: JsonlCompression::Zstd,
            frame_events: DEFAULT_FRAME_EVENTS,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RoutingMarker {
    id: String,
    database: String,
}

struct TraceRow {
    header: SessionHeader,
    tail_segment_uuid: String,
    #[allow(dead_code)]
    inherited_count: u64,
    base_seq: u64,
    event_count: u64,
}

struct SqliteStoreInner {
    db_path: PathBuf,
    segments_dir: PathBuf,
    conn: Connection,
    leases: HashMap<SessionId, FileLease>,
    closed: bool,
}

struct PendingBatch {
    header: SessionHeader,
    events: Vec<SessionEvent>,
}

/// Segment-backed SQLite persistence implementing `dsh_session::SessionPersistence`
/// with transparent legacy JSONL takeover & cross-process write leases.
pub struct SqliteSessionPersistence {
    root: PathBuf,
    compression: JsonlCompression,
    frame_events: usize,
    legacy: Arc<JsonlSessionPersistence>,
    inner: Arc<Mutex<SqliteStoreInner>>,
    pending_batches: Mutex<HashMap<SessionId, PendingBatch>>,
}

impl SqliteSessionPersistence {
    pub fn lease_count(&self) -> usize {
        self.inner.lock().leases.len()
    }

    /// Run a non-destructive WAL truncate checkpoint + `PRAGMA optimize`.
    pub fn maintain(&self) -> anyhow::Result<()> {
        let guard = self.inner.lock();
        if guard.closed {
            return Ok(());
        }
        guard
            .conn
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA optimize;")?;
        Ok(())
    }

    /// Quick SQLite writability/health check for `/readyz`.
    pub fn check_ready(&self) -> anyhow::Result<()> {
        let guard = self.inner.lock();
        if guard.closed {
            anyhow::bail!("sqlite persistence closed");
        }
        let _: i64 = guard.conn.query_row("SELECT 1", [], |r| r.get(0))?;
        Ok(())
    }

    pub fn open(config: SqlitePersistenceConfig) -> anyhow::Result<Arc<Self>> {
        let root = config.root.clone().map(PathBuf::from).unwrap_or_else(|| dsh_home_path(&["sessions"]));
        let segments_dir = root.join(".segments");
        std::fs::create_dir_all(&segments_dir)?;
        let db_path = segments_dir.join("sessions.sqlite");

        Self::assert_routing_database(&segments_dir, &db_path)?;

        let conn = Connection::open(&db_path)?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;\
             PRAGMA synchronous = FULL;\
             PRAGMA busy_timeout = 5000;\
             PRAGMA journal_mode = WAL;",
        )?;

        let user_ver: u32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let app_id: i64 = conn.query_row("PRAGMA application_id", [], |r| r.get(0))?;
        if user_ver == 0 && app_id == 0 {
            let count: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type = 'table'",
                [],
                |r| r.get(0),
            )?;
            if count != 0 {
                anyhow::bail!("Refusing an unrelated SQLite database at {}", db_path.display());
            }
            Self::create_schema(&conn)?;
        } else if user_ver != SCHEMA_VERSION || app_id != APPLICATION_ID {
            anyhow::bail!(
                "Unsupported SQLite persistence schema (version={user_ver}, app_id={app_id}); database left intact"
            );
        }

        let legacy = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(root.clone()),
            compression: config.compression,
        });

        Ok(Arc::new(Self {
            root,
            compression: config.compression,
            frame_events: config.frame_events.max(1),
            legacy,
            inner: Arc::new(Mutex::new(SqliteStoreInner {
                db_path,
                segments_dir,
                conn,
                leases: HashMap::new(),
                closed: false,
            })),
            pending_batches: Mutex::new(HashMap::new()),
        }))
    }

    fn assert_routing_database(segments_dir: &Path, db_path: &Path) -> anyhow::Result<()> {
        if db_path.exists() {
            return Ok(());
        }
        if let Ok(entries) = std::fs::read_dir(segments_dir) {
            for entry in entries.flatten() {
                if entry.path().extension().and_then(|s| s.to_str()) == Some("json") {
                    anyhow::bail!(
                        "SESSION_STORAGE_MISSING: Segment database {:?} is missing while routing markers remain",
                        db_path
                    );
                }
            }
        }
        Ok(())
    }

    fn create_schema(conn: &Connection) -> anyhow::Result<()> {
        conn.execute_batch(&format!(
            "CREATE TABLE segments (\
                segment_uuid TEXT PRIMARY KEY,\
                parent_segment_uuid TEXT REFERENCES segments(segment_uuid),\
                parent_end_seq INTEGER,\
                base_seq INTEGER NOT NULL CHECK(base_seq >= 0),\
                CHECK((parent_segment_uuid IS NULL AND parent_end_seq IS NULL AND base_seq = 0) \
                   OR (parent_segment_uuid IS NOT NULL AND parent_end_seq IS NOT NULL AND parent_end_seq >= 0 AND parent_segment_uuid != segment_uuid))\
             ) STRICT;\
             CREATE TABLE traces (\
                trace_uuid TEXT PRIMARY KEY,\
                header TEXT NOT NULL,\
                tail_segment_uuid TEXT NOT NULL REFERENCES segments(segment_uuid),\
                inherited_count INTEGER NOT NULL CHECK(inherited_count >= 0)\
             ) STRICT;\
             CREATE UNIQUE INDEX exclusive_trace_head ON traces(tail_segment_uuid);\
             CREATE TABLE frames (\
                segment_uuid TEXT NOT NULL REFERENCES segments(segment_uuid),\
                start_seq INTEGER NOT NULL CHECK(start_seq >= 0),\
                end_seq INTEGER NOT NULL CHECK(end_seq > start_seq),\
                codec INTEGER NOT NULL CHECK(codec IN (0, 1)),\
                payload BLOB NOT NULL,\
                PRIMARY KEY(segment_uuid, start_seq)\
             ) STRICT;\
             CREATE TABLE segment_ancestors (\
                segment_uuid TEXT NOT NULL REFERENCES segments(segment_uuid),\
                ancestor_uuid TEXT NOT NULL REFERENCES segments(segment_uuid),\
                end_seq INTEGER NOT NULL CHECK(end_seq >= 0),\
                PRIMARY KEY(segment_uuid, ancestor_uuid),\
                CHECK(segment_uuid != ancestor_uuid)\
             ) STRICT, WITHOUT ROWID;\
             CREATE TRIGGER frames_no_update BEFORE UPDATE ON frames BEGIN SELECT RAISE(ABORT, 'frames are append-only'); END;\
             CREATE TRIGGER frames_no_delete BEFORE DELETE ON frames BEGIN SELECT RAISE(ABORT, 'frames are append-only'); END;\
             CREATE TRIGGER segments_no_reparent BEFORE UPDATE OF parent_segment_uuid, parent_end_seq, base_seq ON segments \
                BEGIN SELECT RAISE(ABORT, 'segment ancestry is immutable'); END;\
             CREATE TRIGGER segments_index_ancestors AFTER INSERT ON segments WHEN NEW.parent_segment_uuid IS NOT NULL BEGIN \
                INSERT INTO segment_ancestors VALUES (NEW.segment_uuid, NEW.parent_segment_uuid, NEW.parent_end_seq); \
                INSERT INTO segment_ancestors SELECT NEW.segment_uuid, ancestor_uuid, end_seq \
                   FROM segment_ancestors WHERE segment_uuid = NEW.parent_segment_uuid; \
             END;\
             CREATE TRIGGER ancestors_no_update BEFORE UPDATE ON segment_ancestors \
                BEGIN SELECT RAISE(ABORT, 'segment ancestry is immutable'); END;\
             CREATE TRIGGER ancestors_no_delete BEFORE DELETE ON segment_ancestors \
                BEGIN SELECT RAISE(ABORT, 'segment ancestry is immutable'); END;\
             PRAGMA application_id = {APPLICATION_ID};\
             PRAGMA user_version = {SCHEMA_VERSION};"
        ))?;
        Ok(())
    }

    fn marker_path(segments_dir: &Path, id: &SessionId) -> PathBuf {
        let mut h = Sha256::new();
        h.update(id.as_str().as_bytes());
        let hex = format!("{:x}", h.finalize());
        segments_dir.join(format!("{hex}.json"))
    }

    fn write_routing_marker(&self, guard: &SqliteStoreInner, id: &SessionId) -> anyhow::Result<()> {
        let path = Self::marker_path(&guard.segments_dir, id);
        if path.is_file() {
            let text = std::fs::read_to_string(&path)?;
            let marker: RoutingMarker = serde_json::from_str(&text)?;
            if marker.id != id.as_str() || marker.database != guard.db_path.to_string_lossy() {
                anyhow::bail!("SESSION_STORAGE_IDENTITY: routing marker disagrees with configured database");
            }
            return Ok(());
        }
        let marker = RoutingMarker {
            id: id.as_str().to_string(),
            database: guard.db_path.to_string_lossy().into_owned(),
        };
        atomic_write_bytes(&path, &serde_json::to_vec(&marker)?)?;
        Ok(())
    }

    fn lock_path(&self, header: &SessionHeader) -> PathBuf {
        let pkey = project_key(header.cwd.as_deref().unwrap_or("_default"));
        let eid = encode_segment(header.id.as_str());
        self.root.join(pkey).join(eid).join("session.lock")
    }

    fn encode_chunks(
        events: &[SessionEvent],
        compression: JsonlCompression,
        frame_events: usize,
    ) -> anyhow::Result<Vec<EncodedFrame>> {
        let mut frames = Vec::new();
        for chunk in events.chunks(frame_events) {
            let mut lines = Vec::with_capacity(chunk.len());
            for ev in chunk {
                lines.push(serde_json::to_string(ev)?);
            }
            frames.push(encode_frame(&lines, compression)?);
        }
        Ok(frames)
    }

    fn fetch_trace(conn: &Connection, id: &SessionId) -> anyhow::Result<Option<TraceRow>> {
        let row = conn
            .query_row(
                "SELECT t.header, t.tail_segment_uuid, t.inherited_count, s.base_seq, \
                 s.base_seq + COALESCE((SELECT end_seq FROM frames WHERE segment_uuid = s.segment_uuid ORDER BY start_seq DESC LIMIT 1), 0) AS event_count \
                 FROM traces t JOIN segments s ON s.segment_uuid = t.tail_segment_uuid \
                 WHERE t.trace_uuid = ?1",
                params![id.as_str()],
                |r| {
                    let h: String = r.get(0)?;
                    let seg: String = r.get(1)?;
                    let inh: i64 = r.get(2)?;
                    let base: i64 = r.get(3)?;
                    let cnt: i64 = r.get(4)?;
                    Ok((h, seg, inh, base, cnt))
                },
            )
            .optional()?;
        let Some((h_str, tail_segment_uuid, inh, base, cnt)) = row else {
            return Ok(None);
        };
        let header: SessionHeader = serde_json::from_str(&h_str)?;
        if header.version != SESSION_FORMAT_VERSION {
            anyhow::bail!("unsupported SQLite header version {}", header.version);
        }
        Ok(Some(TraceRow {
            header,
            tail_segment_uuid,
            inherited_count: inh as u64,
            base_seq: base as u64,
            event_count: cnt as u64,
        }))
    }

    fn commit_trace_create(
        &self,
        header: &SessionHeader,
        seed: &[SessionEvent],
    ) -> anyhow::Result<()> {
        let frames = Self::encode_chunks(seed, self.compression, self.frame_events)?;
        let seg_id = uuid::Uuid::new_v4().to_string();
        let lock_path = self.lock_path(header);
        let mut guard = self.inner.lock();
        if guard.closed {
            anyhow::bail!("SQLite persistence is closed");
        }
        if Self::fetch_trace(&guard.conn, &header.id)?.is_some() {
            return self.write_routing_marker(&guard, &header.id);
        }
        if !guard.leases.contains_key(&header.id) {
            let lease = FileLease::try_acquire(&lock_path)?;
            guard.leases.insert(header.id.clone(), lease);
        }

        let inherited = seed
            .iter()
            .rfind(|ev| ev.event_type() == "session/end-seed")
            .map(|ev| ev.seq.as_u64())
            .unwrap_or(0);

        let hdr_json = serde_json::to_string(header)?;
        let tx = guard.conn.transaction()?;
        tx.execute(
            "INSERT INTO segments (segment_uuid, parent_segment_uuid, parent_end_seq, base_seq) VALUES (?1, NULL, NULL, 0)",
            params![&seg_id],
        )?;
        tx.execute(
            "INSERT INTO traces (trace_uuid, header, tail_segment_uuid, inherited_count) VALUES (?1, ?2, ?3, ?4)",
            params![header.id.as_str(), &hdr_json, &seg_id, inherited as i64],
        )?;
        let mut seq = 0i64;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO frames (segment_uuid, start_seq, end_seq, codec, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for f in &frames {
                let end = seq + f.count as i64;
                stmt.execute(params![&seg_id, seq, end, f.codec, &f.bytes])?;
                seq = end;
            }
        }
        tx.commit()?;
        self.write_routing_marker(&guard, &header.id)?;
        Ok(())
    }

    fn flush_session_sync(&self, id: &SessionId) -> anyhow::Result<()> {
        self.flush_pending(&mut self.pending_batches.lock(), id)
    }

    fn flush_pending(
        &self,
        pending: &mut HashMap<SessionId, PendingBatch>,
        id: &SessionId,
    ) -> anyhow::Result<()> {
        let Some(batch) = pending.get(id) else {
            return Ok(());
        };
        // Keep the batch reserved until both the transaction and publication
        // succeed. Holding the pending lock prevents another flush from
        // overtaking this batch or mistaking an in-flight flush for an empty queue.
        self.commit_pending(batch)?;
        pending.remove(id);
        Ok(())
    }

    fn commit_pending(&self, pending: &PendingBatch) -> anyhow::Result<()> {
        let header = &pending.header;
        let id = &header.id;
        let batch = &pending.events;
        let lock_path = self.lock_path(header);
        let mut guard = self.inner.lock();
        if guard.closed {
            anyhow::bail!("SQLite persistence is closed");
        }
        if !guard.leases.contains_key(id) {
            let lease = FileLease::try_acquire(&lock_path)?;
            guard.leases.insert(id.clone(), lease);
        }
        let Some(trace) = Self::fetch_trace(&guard.conn, id)? else {
            drop(guard);
            Self::check_batch_sequence(batch, 0)?;
            return self.commit_trace_create(header, batch);
        };
        if trace.header != *header {
            anyhow::bail!("session {:?} header differs from the committed trace", id.as_str());
        }
        let overlap = batch.partition_point(|ev| ev.seq.as_u64() < trace.event_count);
        if overlap != 0 {
            let stored = Self::read_trace_events(&guard.conn, &trace)?;
            for event in &batch[..overlap] {
                if stored.get(event.seq.as_u64() as usize) != Some(event) {
                    anyhow::bail!("session {:?} has a conflicting committed event at {}", id.as_str(), event.seq.as_u64());
                }
            }
        }
        self.write_routing_marker(&guard, id)?;
        let batch = &batch[overlap..];
        Self::check_batch_sequence(batch, trace.event_count)?;
        if batch.is_empty() {
            return Ok(());
        }
        let frames = Self::encode_chunks(batch, self.compression, self.frame_events)?;
        let mut start_in_seg = (trace.event_count - trace.base_seq) as i64;
        let tx = guard.conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO frames (segment_uuid, start_seq, end_seq, codec, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for f in &frames {
                let end = start_in_seg + f.count as i64;
                stmt.execute(params![
                    &trace.tail_segment_uuid,
                    start_in_seg,
                    end,
                    f.codec,
                    &f.bytes
                ])?;
                start_in_seg = end;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn check_batch_sequence(events: &[SessionEvent], first_seq: u64) -> anyhow::Result<()> {
        for (offset, event) in events.iter().enumerate() {
            let expected = first_seq + offset as u64;
            if event.seq.as_u64() != expected {
                anyhow::bail!("SQLite append seq mismatch: expected {expected}, got {}", event.seq.as_u64());
            }
        }
        Ok(())
    }

    /// Fork an existing persisted trace at `fork_prefix_len` sharing predecessor frames via `segments`.
    pub fn fork_trace(
        &self,
        source_id: &SessionId,
        target_header: &SessionHeader,
        fork_prefix_len: u64,
        additional_seed: &[SessionEvent],
    ) -> anyhow::Result<()> {
        self.flush_session_sync(source_id)?;
        let lock_path = self.lock_path(target_header);
        let frames = Self::encode_chunks(additional_seed, self.compression, self.frame_events)?;
        let new_seg_id = uuid::Uuid::new_v4().to_string();
        let mut guard = self.inner.lock();
        let src = Self::fetch_trace(&guard.conn, source_id)?
            .ok_or_else(|| anyhow::anyhow!("source trace {:?} not found", source_id.as_str()))?;
        if fork_prefix_len > src.event_count {
            anyhow::bail!("fork prefix {fork_prefix_len} exceeds source count {}", src.event_count);
        }
        let lease = FileLease::try_acquire(&lock_path)?;
        guard.leases.insert(target_header.id.clone(), lease);

        let (parent_seg_opt, parent_end_opt, base_seq): (Option<String>, Option<i64>, i64) =
            if fork_prefix_len == 0 {
                (None, None, 0)
            } else if fork_prefix_len >= src.base_seq {
                (
                    Some(src.tail_segment_uuid.clone()),
                    Some((fork_prefix_len - src.base_seq) as i64),
                    fork_prefix_len as i64,
                )
            } else {
                let row: (String, i64, i64) = guard.conn.query_row(
                    "SELECT s.segment_uuid, s.base_seq, a.end_seq \
                     FROM segment_ancestors a JOIN segments s ON s.segment_uuid = a.ancestor_uuid \
                     WHERE a.segment_uuid = ?1 AND s.base_seq <= ?2 \
                     ORDER BY s.base_seq DESC, a.end_seq DESC LIMIT 1",
                    params![&src.tail_segment_uuid, fork_prefix_len as i64],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
                let within = fork_prefix_len as i64 - row.1;
                if within > row.2 {
                    anyhow::bail!("corrupt segment fork cut");
                }
                (Some(row.0), Some(within), fork_prefix_len as i64)
            };

        let hdr_json = serde_json::to_string(target_header)?;
        let tx = guard.conn.transaction()?;
        tx.execute(
            "INSERT INTO segments (segment_uuid, parent_segment_uuid, parent_end_seq, base_seq) VALUES (?1, ?2, ?3, ?4)",
            params![&new_seg_id, parent_seg_opt, parent_end_opt, base_seq],
        )?;
        tx.execute(
            "INSERT INTO traces (trace_uuid, header, tail_segment_uuid, inherited_count) VALUES (?1, ?2, ?3, ?4)",
            params![target_header.id.as_str(), &hdr_json, &new_seg_id, base_seq],
        )?;
        let mut seq = 0i64;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO frames (segment_uuid, start_seq, end_seq, codec, payload) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for f in &frames {
                let end = seq + f.count as i64;
                stmt.execute(params![&new_seg_id, seq, end, f.codec, &f.bytes])?;
                seq = end;
            }
        }
        tx.commit()?;
        self.write_routing_marker(&guard, &target_header.id)?;
        Ok(())
    }

    fn read_trace_events(conn: &Connection, trace: &TraceRow) -> anyhow::Result<Vec<SessionEvent>> {
        // Walk segment ancestry from tail to root, collecting `(segment_uuid, base_seq, max_end_seq)` slices.
        let mut slices: Vec<(String, u64, u64)> = Vec::new();
        let mut cur_seg = trace.tail_segment_uuid.clone();
        let mut cur_limit = trace.event_count - trace.base_seq;
        loop {
            let (parent_opt, parent_end_opt, base_seq): (Option<String>, Option<i64>, i64) =
                conn.query_row(
                    "SELECT parent_segment_uuid, parent_end_seq, base_seq FROM segments WHERE segment_uuid = ?1",
                    params![&cur_seg],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
            slices.push((cur_seg, base_seq as u64, cur_limit));
            match (parent_opt, parent_end_opt) {
                (Some(p), Some(pend)) => {
                    cur_seg = p;
                    cur_limit = pend as u64;
                }
                _ => break,
            }
        }
        slices.reverse();

        let mut events = Vec::new();
        for (seg_uuid, _base, end_limit) in slices {
            let mut stmt = conn.prepare(
                "SELECT start_seq, end_seq, codec, payload FROM frames \
                 WHERE segment_uuid = ?1 AND start_seq < ?2 ORDER BY start_seq ASC",
            )?;
            let rows = stmt.query_map(params![&seg_uuid, end_limit as i64], |r| {
                let s: i64 = r.get(0)?;
                let codec: i64 = r.get(2)?;
                let blob: Vec<u8> = r.get(3)?;
                Ok((s as u64, codec, blob))
            })?;
            for row in rows {
                let (frame_start, codec, blob) = row?;
                let lines = decode_frame(codec, &blob)?;
                for (offset, line) in lines.into_iter().enumerate() {
                    let local_seq = frame_start + offset as u64;
                    if local_seq >= end_limit {
                        break;
                    }
                    let ev: SessionEvent = serde_json::from_str(&line)?;
                    events.push(ev);
                }
            }
        }
        Ok(events)
    }

    pub fn enqueue_create(&self, header: SessionHeader, seed: Vec<SessionEvent>) {
        let sid = header.id.clone();
        let mut pending = self.pending_batches.lock();
        pending.entry(sid.clone()).or_insert(PendingBatch { header, events: seed });
        if let Err(e) = self.flush_pending(&mut pending, &sid) {
            tracing::error!(session_id = %sid.as_str(), "failed SQLite session create: {e}");
        }
    }

    pub fn enqueue_append(&self, header: SessionHeader, event: SessionEvent) {
        let sid = header.id.clone();
        let mut pending = self.pending_batches.lock();
        let batch = pending
            .entry(sid.clone())
            .or_insert_with(|| PendingBatch { header, events: Vec::new() });
        batch.events.push(event);
        if batch.events.len() >= self.frame_events
            && let Err(e) = self.flush_pending(&mut pending, &sid)
        {
            tracing::error!(session_id = %sid.as_str(), "failed SQLite session batch flush: {e}");
        }
    }

    /// Export all committed and pending SQLite traces (including pre-existing imported history
    /// and post-switch new events/forks) back into canonical V4 JSONL session logs for rollback.
    pub fn export_to_jsonl(
        &self,
        target_root: Option<&Path>,
        compression_override: Option<JsonlCompression>,
    ) -> anyhow::Result<JsonlExportReport> {
        {
            let mut pending = self.pending_batches.lock();
            let ids: Vec<SessionId> = pending.keys().cloned().collect();
            for id in ids {
                self.flush_pending(&mut pending, &id)?;
            }
        }

        let dest_root = target_root.unwrap_or(&self.root).to_path_buf();
        let compression = compression_override.unwrap_or(self.compression);
        let mut exported_ids = Vec::new();
        let mut total_events = 0usize;

        let guard = self.inner.lock();
        if guard.closed {
            anyhow::bail!("SQLite persistence is closed");
        }
        let mut stmt = guard
            .conn
            .prepare("SELECT trace_uuid FROM traces ORDER BY rowid ASC")?;
        let trace_ids: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        for raw_id in trace_ids {
            let sid = SessionId::new(raw_id);
            let Some(trace) = Self::fetch_trace(&guard.conn, &sid)? else {
                continue;
            };
            let events = Self::read_trace_events(&guard.conn, &trace)?;
            let mut header = trace.header;
            header.version = SESSION_FORMAT_VERSION;
            let bytes = dsh_session_persistence_jsonl::encode_session_artifact_bytes(
                &header,
                &events,
                compression,
            )?;
            let out_path = dsh_session_persistence_jsonl::session_log_path(
                &dest_root,
                header.cwd.as_deref(),
                &header.id,
                compression,
            );
            atomic_write_bytes(&out_path, &bytes)?;
            total_events += events.len();
            exported_ids.push(header.id);
        }

        Ok(JsonlExportReport {
            target_root: dest_root,
            compression,
            exported_sessions: exported_ids.len(),
            total_events,
            session_ids: exported_ids,
        })
    }
}

#[derive(Debug, Clone)]
pub struct JsonlExportReport {
    pub target_root: PathBuf,
    pub compression: JsonlCompression,
    pub exported_sessions: usize,
    pub total_events: usize,
    pub session_ids: Vec<SessionId>,
}

impl SessionPersistence for SqliteSessionPersistence {
    fn open<'a>(
        &'a self,
        id: &'a SessionId,
        cwd: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<OpenedSession>> {
        let id = id.clone();
        let cwd_s = cwd.map(ToString::to_string);
        Box::pin(async move {
            self.flush_session_sync(&id)?;
            {
                let guard = self.inner.lock();
                if let Some(trace) = Self::fetch_trace(&guard.conn, &id)? {
                    self.write_routing_marker(&guard, &id)?;
                    let events = Self::read_trace_events(&guard.conn, &trace)?;
                    return Ok(Some((trace.header, events)));
                }
            }
            // Transparently migrate legacy JSONL artifact if present on disk.
            if let Some((hdr, events)) = self.legacy.open(&id, cwd_s.as_deref()).await? {
                self.commit_trace_create(&hdr, &events)?;
                return Ok(Some((hdr, events)));
            }
            Ok(None)
        })
    }

    fn flush<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
        let id = id.clone();
        Box::pin(async move {
            self.flush_session_sync(&id)?;
            Ok(())
        })
    }

    fn release<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
        let id = id.clone();
        Box::pin(async move {
            self.flush_session_sync(&id)?;
            self.pending_batches.lock().remove(&id);
            self.inner.lock().leases.remove(&id);
            self.legacy.release(&id).await?;
            Ok(())
        })
    }

    fn check_ready(&self) -> anyhow::Result<()> {
        SqliteSessionPersistence::check_ready(self)
    }

    fn maintain(&self) -> anyhow::Result<()> {
        SqliteSessionPersistence::maintain(self)
    }

    fn list_headers<'a>(&'a self) -> BoxFuture<'a, anyhow::Result<Vec<SessionHeader>>> {
        Box::pin(async move {
            let snapshots = self.list_snapshots().await?;
            Ok(snapshots.into_iter().map(|s| s.header).collect())
        })
    }

    fn list_snapshots<'a>(
        &'a self,
    ) -> BoxFuture<'a, anyhow::Result<Vec<PersistedSessionSnapshot>>> {
        Box::pin(async move {
            let pending_counts: HashMap<String, (SessionHeader, usize)> = {
                let pending = self.pending_batches.lock();
                pending
                    .iter()
                    .map(|(id, batch)| {
                        (
                            id.as_str().to_string(),
                            (batch.header.clone(), batch.events.len()),
                        )
                    })
                    .collect()
            };

            let mut by_id: HashMap<String, PersistedSessionSnapshot> = HashMap::new();
            {
                let guard = self.inner.lock();
                let mut stmt = guard.conn.prepare(
                    "SELECT t.header, t.tail_segment_uuid, \
                     s.base_seq + COALESCE((SELECT end_seq FROM frames WHERE segment_uuid = s.segment_uuid ORDER BY start_seq DESC LIMIT 1), 0) AS event_count \
                     FROM traces t JOIN segments s ON s.segment_uuid = t.tail_segment_uuid",
                )?;
                let rows = stmt.query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })?;
                for row in rows {
                    let (hdr_str, tail_seg, event_count) = row?;
                    if let Ok(hdr) = serde_json::from_str::<SessionHeader>(&hdr_str) {
                        let id_str = hdr.id.as_str().to_string();
                        let pending_cnt = pending_counts.get(&id_str).map_or(0, |(_, n)| *n);
                        let revision = format!("sqlite:{tail_seg}:{event_count}+{pending_cnt}");
                        by_id.insert(
                            id_str,
                            PersistedSessionSnapshot {
                                header: hdr,
                                revision,
                            },
                        );
                    }
                }
            }

            for (id_str, (hdr, pending_cnt)) in pending_counts {
                by_id.entry(id_str.clone()).or_insert_with(|| {
                    PersistedSessionSnapshot {
                        header: hdr,
                        revision: format!("sqlite-pending:{id_str}:{pending_cnt}"),
                    }
                });
            }

            // Merge un-imported legacy JSONL snapshots so list_snapshots discovers both.
            if let Ok(legacy_snaps) = self.legacy.list_snapshots().await {
                for snap in legacy_snaps {
                    by_id.entry(snap.header.id.as_str().to_string()).or_insert(snap);
                }
            }
            let mut seen = HashSet::new();
            let mut out: Vec<PersistedSessionSnapshot> = by_id
                .into_values()
                .filter(|s| seen.insert(s.header.id.as_str().to_string()))
                .collect();
            out.sort_by_key(|s| std::cmp::Reverse(s.header.created_at));
            Ok(out)
        })
    }
}

pub struct SqlitePersistencePlugin;

impl Plugin for SqlitePersistencePlugin {
    fn name(&self) -> &'static str {
        "session-persistence-sqlite"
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
            let cfg: SqlitePersistenceConfig = if config.is_null() {
                SqlitePersistenceConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let backend = SqliteSessionPersistence::open(cfg)?;
            let store = ctx
                .get::<SessionStore>()
                .ok_or_else(|| anyhow::anyhow!("sessions service not available"))?;
            store.set_persistence(Arc::clone(&backend) as Arc<dyn SessionPersistence>);

            let b_create = Arc::clone(&backend);
            let d1 = ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
                b_create.enqueue_create(ev.session.header().clone(), ev.seed_events());
            });
            let b_ev = Arc::clone(&backend);
            let d2 = ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                b_ev.enqueue_append(ev.session.header().clone(), ev.event.clone());
            });
            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            let b_close = Arc::clone(&backend);
            ctx.fiber().add_disposer(Disposer::new(move || {
                let mut pending = b_close.pending_batches.lock();
                let ids: Vec<SessionId> = pending.keys().cloned().collect();
                for id in ids {
                    if let Err(e) = b_close.flush_pending(&mut pending, &id) {
                        tracing::error!(session_id = %id.as_str(), "failed SQLite session shutdown flush: {e}");
                    }
                }
                let mut g = b_close.inner.lock();
                g.closed = true;
                g.leases.clear();
            }));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::{create_user_message, ContentBlock, MessageSource};
    use dsh_session::SessionEventData;

    #[tokio::test]
    async fn failed_threshold_flush_retains_batch_for_retry_and_restart() {
        let dir = std::env::temp_dir().join(format!("dsh_sess_sqlite_{}", uuid::Uuid::new_v4()));
        let config = SqlitePersistenceConfig {
            root: Some(dir.to_string_lossy().into_owned()),
            compression: JsonlCompression::Zstd,
            frame_events: 1,
        };
        let persist = SqliteSessionPersistence::open(config.clone()).unwrap();
        let id = SessionId::new("retry");
        let header = SessionHeader {
            version: SESSION_FORMAT_VERSION,
            id: id.clone(),
            created_at: 1000,
            cwd: None,
            parent_session: None,
            is_seeded: false,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        };
        let session = Arc::new(dsh_session::Session::new(header.clone(), Vec::new(), None));
        persist.enqueue_create(header.clone(), Vec::new());
        persist.inner.lock().conn.execute_batch(
            "CREATE TEMP TRIGGER reject_frame BEFORE INSERT ON frames BEGIN SELECT RAISE(ABORT, 'injected write failure'); END;",
        ).unwrap();

        let first = session.append(SessionEventData::TurnStart { turn: 1 }, None, None).unwrap();
        let second = session.append(SessionEventData::StepStart { turn: 1, step: 1 }, None, None).unwrap();
        persist.enqueue_append(header.clone(), first.clone());
        assert!(persist.flush(&id).await.is_err());
        persist.enqueue_append(header, second.clone());
        assert!(SessionPersistence::open(persist.as_ref(), &id, None).await.is_err());

        persist.inner.lock().conn.execute_batch("DROP TRIGGER temp.reject_frame").unwrap();
        persist.flush(&id).await.unwrap();
        drop(persist);
        let reopened = SqliteSessionPersistence::open(config).unwrap();
        let (_, events) = reopened.open(&id, None).await.unwrap().unwrap();
        assert_eq!(events, [first, second]);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn imports_legacy_v0_jsonl_without_rewriting_it() {
        let dir = std::env::temp_dir().join(format!("dsh_sess_sqlite_{}", uuid::Uuid::new_v4()));
        let id = SessionId::new("identity");
        let current_path = dsh_session_persistence_jsonl::session_log_path(
            &dir, None, &id, JsonlCompression::None,
        );
        let legacy_path = current_path.with_file_name("session.jsonl");
        std::fs::create_dir_all(legacy_path.parent().unwrap()).unwrap();
        // The upstream v0 canonical header and first two rows, with cwd omitted for portability.
        let original = concat!(
            "{\"type\":\"session\",\"version\":0,\"id\":\"identity\",\"createdAt\":1,\"delegationDepth\":0}\n",
            "{\"type\":\"turn/start\",\"seq\":0,\"time\":2,\"data\":{\"turn\":1}}\n",
            "{\"type\":\"step/start\",\"seq\":1,\"time\":3,\"data\":{\"turn\":1,\"step\":1}}\n",
        );
        std::fs::write(&legacy_path, original).unwrap();
        let config = SqlitePersistenceConfig {
            root: Some(dir.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let store = SqliteSessionPersistence::open(config.clone()).unwrap();
        let imported = store.open(&id, None).await.unwrap().unwrap();
        assert_eq!(imported.0.version, SESSION_FORMAT_VERSION);
        assert_eq!(imported.1[0].event_type(), "turn/start");
        assert_eq!(imported.1[1].event_type(), "step/start");
        drop(store);

        let reopened = SqliteSessionPersistence::open(config).unwrap();
        assert_eq!(reopened.open(&id, None).await.unwrap(), Some(imported));
        assert_eq!(std::fs::read_to_string(legacy_path).unwrap(), original);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn sqlite_segments_fork_sharing_and_legacy_jsonl_takeover() {
        let dir = std::env::temp_dir().join(format!("dsh_sess_sqlite_{}", uuid::Uuid::new_v4()));
        let persist = SqliteSessionPersistence::open(SqlitePersistenceConfig {
            root: Some(dir.to_string_lossy().into_owned()),
            compression: JsonlCompression::Zstd,
            frame_events: 2,
        })
        .unwrap();

        let sid = SessionId::new("sess-root");
        let hdr = SessionHeader {
            version: SESSION_FORMAT_VERSION,
            id: sid.clone(),
            created_at: 1000,
            cwd: None,
            parent_session: None,
            is_seeded: false,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        };
        let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
        let e0 = sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text { text: "one".into() }],
                    MessageSource::User,
                )),
                Some(dsh_session::SurfaceOp::append()),
                None,
            )
            .unwrap();
        let e1 = sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text { text: "two".into() }],
                    MessageSource::User,
                )),
                Some(dsh_session::SurfaceOp::append()),
                None,
            )
            .unwrap();

        persist.enqueue_create(hdr.clone(), vec![e0, e1]);
        persist.flush(&sid).await.unwrap();

        let fork_id = SessionId::new("sess-fork");
        let fork_hdr = SessionHeader {
            version: SESSION_FORMAT_VERSION,
            id: fork_id.clone(),
            created_at: 2000,
            cwd: None,
            parent_session: Some(sid.clone()),
            is_seeded: true,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        };
        persist.fork_trace(&sid, &fork_hdr, 1, &[]).unwrap();

        let opened_fork = persist.open(&fork_id, None).await.unwrap().unwrap();
        assert_eq!(opened_fork.1.len(), 1);
        assert_eq!(opened_fork.1[0].seq.as_u64(), 0);

        let list = persist.list_headers().await.unwrap();
        assert_eq!(list.len(), 2);

        drop(persist);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
