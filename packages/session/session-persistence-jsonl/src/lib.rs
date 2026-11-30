//! JSONL (+ optional checksummed Zstandard concatenated-frame) persistence backend
//! with async queued writes, real `flush()` barrier, and torn-tail recovery,
//! aligned with `@deepseek-ai/dsh-session-persistence-jsonl`.

pub mod zstd_frames;

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_session::{
    OpenedSession, PersistedSessionSnapshot, SessionCreatedEvent, SessionEvent,
    SessionEventNotification, SessionHeader, SessionPersistence, SessionStore,
    SESSION_FORMAT_VERSION,
};
use dsh_util::{dsh_home_path, SessionId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use zstd_frames::{
    compress_zstd_frame, decode_zstd_frame, read_first_zstd_frame, scan_zstd_frames,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum JsonlCompression {
    #[default]
    Zstd,
    None,
}


#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JsonlPersistenceConfig {
    pub root: Option<PathBuf>,
    #[serde(default)]
    pub compression: JsonlCompression,
}

impl Default for JsonlPersistenceConfig {
    fn default() -> Self {
        Self {
            root: None,
            compression: JsonlCompression::Zstd,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeaderLine {
    #[serde(rename = "type")]
    kind: String,
    version: u32,
    id: SessionId,
    created_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_session: Option<SessionId>,
    is_seeded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<String>,
    delegation_depth: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_preset: Option<String>,
}

/// Encode a single path segment safely (`~XXXX` escaping, `.` -> `~002E`, `..` -> `~002E~002E`).
pub fn encode_segment(raw: &str) -> String {
    if raw == "." {
        return "~002E".to_string();
    }
    if raw == ".." {
        return "~002E~002E".to_string();
    }
    let mut out = String::with_capacity(raw.len());
    for unit in raw.encode_utf16() {
        if unit < 128 {
            let ch = unit as u8 as char;
            if ch != '~'
                && (ch.is_ascii_alphanumeric() || ch == '.' || ch == '_' || ch == '-')
            {
                out.push(ch);
                continue;
            }
        }
        out.push_str(&format!("~{unit:04X}"));
    }
    out
}

pub fn project_key(cwd: &str) -> String {
    let mut readable = String::new();
    let mut sep_run = false;
    for unit in cwd.encode_utf16() {
        if unit < 128 {
            let ch = unit as u8 as char;
            if ch == '/' || ch == '\\' || ch == ':' {
                if !sep_run {
                    readable.push('-');
                }
                sep_run = true;
                continue;
            }
            if ch != '~'
                && (ch.is_ascii_alphanumeric() || ch == '.' || ch == '_' || ch == '-')
            {
                readable.push(ch);
                sep_run = false;
                continue;
            }
        }
        readable.push_str(&format!("~{unit:04X}"));
        sep_run = false;
    }
    let trimmed = readable.trim_start_matches('-');
    let slug = if trimmed.is_empty() { "root" } else { trimmed };
    let bounded: String = slug.chars().take(251).collect();
    format!("--{bounded}--")
}

pub fn session_log_path(
    root: &Path,
    cwd: Option<&str>,
    id: &SessionId,
    compression: JsonlCompression,
) -> PathBuf {
    let proj_dir = match cwd {
        Some(c) => root.join(project_key(c)),
        None => root.join("_no-cwd"),
    };
    let ext = match compression {
        JsonlCompression::Zstd => ".jsonl.zstd",
        JsonlCompression::None => ".jsonl",
    };
    proj_dir
        .join(encode_segment(id.as_str()))
        .join(format!("session.v{SESSION_FORMAT_VERSION}{ext}"))
}

pub const DEFAULT_WRITE_QUEUE_CAPACITY: usize = 1024;
pub const DEFAULT_ENQUEUE_WAIT: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonlDurabilitySnapshot {
    pub accepted_header: bool,
    pub accepted_events: u64,
    pub flushed_header: bool,
    pub flushed_events: u64,
    pub pending_commands: usize,
    pub retained_events: usize,
    pub sticky_error: Option<String>,
    pub unrecoverable_gap: bool,
}

#[derive(Default)]
struct SessionDurabilityState {
    accepted_header: bool,
    accepted_events: u64,
    flushed_header: bool,
    flushed_events: u64,
    retained_create: Option<(SessionHeader, Vec<SessionEvent>)>,
    retained_events: Vec<(Option<String>, SessionEvent)>,
    sticky_error: Option<String>,
    unrecoverable_gap: bool,
    dropped_from_seq: Option<u64>,
}

impl SessionDurabilityState {
    fn snapshot(&self, pending_commands: usize) -> JsonlDurabilitySnapshot {
        JsonlDurabilitySnapshot {
            accepted_header: self.accepted_header,
            accepted_events: self.accepted_events,
            flushed_header: self.flushed_header,
            flushed_events: self.flushed_events,
            pending_commands,
            retained_events: self.retained_events.len(),
            sticky_error: self.sticky_error.clone(),
            unrecoverable_gap: self.unrecoverable_gap,
        }
    }
}

enum WriteCmd {
    Create {
        header: SessionHeader,
        seed: Vec<SessionEvent>,
    },
    Append {
        id: SessionId,
        cwd: Option<String>,
        event: Box<SessionEvent>,
    },
    Flush {
        id: SessionId,
        ack: oneshot::Sender<anyhow::Result<()>>,
    },
}

#[cfg(test)]
type WriteHook = Arc<dyn Fn(&Path, bool) -> anyhow::Result<()> + Send + Sync>;

struct WriterQueueShared {
    queue: VecDeque<WriteCmd>,
    capacity: usize,
    closed: bool,
    worker_exited: bool,
    sessions: HashMap<SessionId, SessionDurabilityState>,
    #[cfg(test)]
    write_hook: Option<WriteHook>,
}

struct WriteQueue {
    shared: StdMutex<WriterQueueShared>,
    has_work: Condvar,
    has_space: Condvar,
}

impl WriteQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            shared: StdMutex::new(WriterQueueShared {
                queue: VecDeque::with_capacity(capacity.min(1024)),
                capacity: capacity.max(1),
                closed: false,
                worker_exited: false,
                sessions: HashMap::new(),
                #[cfg(test)]
                write_hook: None,
            }),
            has_work: Condvar::new(),
            has_space: Condvar::new(),
        })
    }

    fn count_session_pending(queue: &VecDeque<WriteCmd>, id: &SessionId) -> usize {
        queue
            .iter()
            .filter(|cmd| match cmd {
                WriteCmd::Create { header, .. } => &header.id == id,
                WriteCmd::Append { id: cmd_id, .. } => cmd_id == id,
                WriteCmd::Flush { .. } => false,
            })
            .count()
    }
}

fn encode_header_line(header: &SessionHeader) -> anyhow::Result<String> {
    let line = HeaderLine {
        kind: "session".to_string(),
        version: SESSION_FORMAT_VERSION,
        id: header.id.clone(),
        created_at: header.created_at,
        cwd: header.cwd.clone(),
        parent_session: header.parent_session.clone(),
        is_seeded: header.is_seeded,
        origin: header.origin.clone(),
        delegation_depth: header.delegation_depth.unwrap_or(0),
        agent_preset: header.agent_preset.clone(),
    };
    let mut text = serde_json::to_string(&line)?;
    text.push('\n');
    Ok(text)
}

/// Encode a header + optional events using the physical JSONL wire/disk format
/// (with header-only Frame 1 when Zstandard compression is enabled).
pub fn encode_session_artifact_bytes(
    header: &SessionHeader,
    events: &[SessionEvent],
    compression: JsonlCompression,
) -> anyhow::Result<Vec<u8>> {
    let header_line = encode_header_line(header)?;
    let mut events_buf = String::new();
    for ev in events {
        events_buf.push_str(&serde_json::to_string(ev)?);
        events_buf.push('\n');
    }
    match compression {
        JsonlCompression::Zstd => {
            let mut out = compress_zstd_frame(header_line.as_bytes())?;
            if !events_buf.is_empty() {
                out.extend_from_slice(&compress_zstd_frame(events_buf.as_bytes())?);
            }
            Ok(out)
        }
        JsonlCompression::None => {
            let mut out = header_line.into_bytes();
            out.extend_from_slice(events_buf.as_bytes());
            Ok(out)
        }
    }
}

struct WriterInner {
    root: PathBuf,
    compression: JsonlCompression,
    paths: HashMap<SessionId, PathBuf>,
    queue: Arc<WriteQueue>,
}

impl WriterInner {
    fn maybe_run_hook(&self, path: &Path, is_create: bool) -> anyhow::Result<()> {
        #[cfg(test)]
        {
            let hook = self.queue.shared.lock().unwrap().write_hook.clone();
            if let Some(h) = hook {
                h(path, is_create)?;
            }
        }
        let _ = (path, is_create);
        Ok(())
    }

    fn write_header_if_absent(
        &mut self,
        header: &SessionHeader,
        events: &[SessionEvent],
    ) -> anyhow::Result<()> {
        let path = session_log_path(
            &self.root,
            header.cwd.as_deref(),
            &header.id,
            self.compression,
        );
        self.paths.insert(header.id.clone(), path.clone());
        if path.exists() {
            return Ok(());
        }
        self.maybe_run_hook(&path, true)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let bytes = encode_session_artifact_bytes(header, events, self.compression)?;
        self.append_raw_bytes(&path, &bytes)
    }

    fn append_event(
        &mut self,
        id: &SessionId,
        cwd: Option<&str>,
        ev: &SessionEvent,
    ) -> anyhow::Result<()> {
        let path = self
            .paths
            .get(id)
            .cloned()
            .unwrap_or_else(|| session_log_path(&self.root, cwd, id, self.compression));
        self.maybe_run_hook(&path, false)?;
        let mut line = serde_json::to_string(ev)?;
        line.push('\n');
        let bytes = match self.compression {
            JsonlCompression::Zstd => compress_zstd_frame(line.as_bytes())?,
            JsonlCompression::None => line.into_bytes(),
        };
        self.append_raw_bytes(&path, &bytes)
    }

    fn append_raw_bytes(&self, path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(bytes)?;
        file.sync_data()?;
        Ok(())
    }

    fn record_failure(
        &self,
        id: &SessionId,
        err: &anyhow::Error,
        failed_create: Option<(SessionHeader, Vec<SessionEvent>)>,
        failed_event: Option<(Option<String>, SessionEvent)>,
        capacity: usize,
    ) {
        let mut shared = self.queue.shared.lock().unwrap();
        let entry = shared.sessions.entry(id.clone()).or_default();
        entry.sticky_error = Some(err.to_string());
        if entry.unrecoverable_gap {
            return;
        }
        if let Some(create) = failed_create
            && entry.retained_create.is_none()
        {
            entry.retained_create = Some(create);
        }
        if let Some(ev) = failed_event {
            if entry.retained_events.len() < capacity {
                entry.retained_events.push(ev);
            } else {
                entry.unrecoverable_gap = true;
                entry.sticky_error = Some(format!(
                    "jsonl retry buffer overflow after prior write failure: {err}"
                ));
            }
        }
    }

    fn flush_retained_for(&mut self, id: &SessionId) -> anyhow::Result<()> {
        let (gap, sticky, mut retained_create, mut retained_events) = {
            let mut shared = self.queue.shared.lock().unwrap();
            let Some(entry) = shared.sessions.get_mut(id) else {
                return Ok(());
            };
            if entry.unrecoverable_gap {
                return Err(anyhow::anyhow!(
                    entry
                        .sticky_error
                        .clone()
                        .unwrap_or_else(|| "jsonl unrecoverable write gap".to_string())
                ));
            }
            (
                entry.unrecoverable_gap,
                entry.sticky_error.clone(),
                entry.retained_create.take(),
                std::mem::take(&mut entry.retained_events),
            )
        };
        if gap {
            anyhow::bail!(
                "{}",
                sticky.unwrap_or_else(|| "jsonl unrecoverable write gap".to_string())
            );
        }
        if let Some((ref header, ref seed)) = retained_create {
            if let Err(e) = self.write_header_if_absent(header, seed) {
                let mut shared = self.queue.shared.lock().unwrap();
                let entry = shared.sessions.entry(id.clone()).or_default();
                entry.retained_create = retained_create;
                let mut combined = retained_events;
                combined.append(&mut entry.retained_events);
                entry.retained_events = combined;
                entry.sticky_error = Some(e.to_string());
                return Err(e);
            }
            let seed_len = seed.len() as u64;
            let mut shared = self.queue.shared.lock().unwrap();
            let entry = shared.sessions.entry(id.clone()).or_default();
            entry.flushed_header = true;
            entry.flushed_events = entry.flushed_events.max(seed_len);
        }
        retained_create = None;
        let _ = retained_create;
        let mut idx = 0usize;
        while idx < retained_events.len() {
            let (ref cwd, ref ev) = retained_events[idx];
            if let Err(e) = self.append_event(id, cwd.as_deref(), ev) {
                let rest = retained_events.split_off(idx);
                let mut shared = self.queue.shared.lock().unwrap();
                let entry = shared.sessions.entry(id.clone()).or_default();
                let mut combined = rest;
                combined.append(&mut entry.retained_events);
                entry.retained_events = combined;
                entry.sticky_error = Some(e.to_string());
                return Err(e);
            }
            {
                let mut shared = self.queue.shared.lock().unwrap();
                let entry = shared.sessions.entry(id.clone()).or_default();
                entry.flushed_events += 1;
            }
            idx += 1;
        }
        let mut shared = self.queue.shared.lock().unwrap();
        let entry = shared.sessions.entry(id.clone()).or_default();
        if let Some(ref err_msg) = entry.sticky_error {
            // Only clear a sticky error when all accepted items reached disk cleanly and there was
            // an actual retry attempt that landed them; otherwise keep failure sticky across empty flushes.
            if idx == 0 && entry.retained_create.is_none() && entry.retained_events.is_empty() && entry.flushed_events < entry.accepted_events {
                anyhow::bail!("{err_msg}");
            }
            if idx > 0 || (entry.flushed_header >= entry.accepted_header && entry.flushed_events >= entry.accepted_events) {
                entry.sticky_error = None;
            } else {
                anyhow::bail!("{err_msg}");
            }
        }
        Ok(())
    }
}

type ListedHeaderCache = Mutex<HashMap<PathBuf, (String, Option<SessionHeader>)>>;

pub struct JsonlSessionPersistence {
    root: PathBuf,
    compression: JsonlCompression,
    queue_capacity: usize,
    enqueue_wait: Duration,
    paths: Mutex<HashMap<SessionId, PathBuf>>,
    listed_cache: Arc<ListedHeaderCache>,
    queue: Arc<WriteQueue>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl JsonlSessionPersistence {
    pub fn new(config: JsonlPersistenceConfig) -> Arc<Self> {
        Self::new_with_queue_options(
            config,
            DEFAULT_WRITE_QUEUE_CAPACITY,
            DEFAULT_ENQUEUE_WAIT,
        )
    }

    pub fn new_with_queue_options(
        config: JsonlPersistenceConfig,
        queue_capacity: usize,
        enqueue_wait: Duration,
    ) -> Arc<Self> {
        let root = config.root.unwrap_or_else(|| dsh_home_path(&["sessions"]));
        let cap = queue_capacity.max(1);
        let queue = WriteQueue::new(cap);
        let writer = WriterInner {
            root: root.clone(),
            compression: config.compression,
            paths: HashMap::new(),
            queue: Arc::clone(&queue),
        };
        let handle = Self::spawn_writer(writer, Arc::clone(&queue));

        Arc::new(Self {
            root,
            compression: config.compression,
            queue_capacity: cap,
            enqueue_wait,
            paths: Mutex::new(HashMap::new()),
            listed_cache: Arc::new(Mutex::new(HashMap::new())),
            queue,
            worker: Mutex::new(Some(handle)),
        })
    }

    fn spawn_writer(mut writer: WriterInner, queue: Arc<WriteQueue>) -> JoinHandle<()> {
        let cap = writer.queue.shared.lock().unwrap().capacity;
        std::thread::Builder::new()
            .name("dsh-jsonl-writer".to_string())
            .spawn(move || {
                loop {
                    let cmd = {
                        let mut shared = queue.shared.lock().unwrap();
                        while shared.queue.is_empty() && !shared.closed {
                            shared = queue.has_work.wait(shared).unwrap();
                        }
                        match shared.queue.pop_front() {
                            Some(cmd) => {
                                queue.has_space.notify_one();
                                cmd
                            }
                            None if shared.closed => break,
                            None => continue,
                        }
                    };

                    match cmd {
                        WriteCmd::Create { header, seed } => {
                            let id = header.id.clone();
                            let seed_len = seed.len() as u64;
                            match writer.write_header_if_absent(&header, &seed) {
                                Ok(()) => {
                                    let mut shared = queue.shared.lock().unwrap();
                                    let entry = shared.sessions.entry(id).or_default();
                                    entry.flushed_header = true;
                                    entry.flushed_events = entry.flushed_events.max(seed_len);
                                }
                                Err(e) => {
                                    tracing::error!("failed to write session header: {e}");
                                    writer.record_failure(
                                        &id,
                                        &e,
                                        Some((header, seed)),
                                        None,
                                        cap,
                                    );
                                }
                            }
                        }
                        WriteCmd::Append { id, cwd, event } => {
                            let ev_seq = event.seq.as_u64();
                            let skip_or_retained = {
                                let mut shared = queue.shared.lock().unwrap();
                                let entry = shared.sessions.entry(id.clone()).or_default();
                                if entry.dropped_from_seq.is_some_and(|d| ev_seq >= d) {
                                    true
                                } else if entry.retained_create.is_some()
                                    || !entry.retained_events.is_empty()
                                {
                                    if entry.unrecoverable_gap {
                                        true
                                    } else if entry.retained_events.len() < cap {
                                        entry.retained_events.push((cwd.clone(), (*event).clone()));
                                        true
                                    } else {
                                        entry.unrecoverable_gap = true;
                                        entry.dropped_from_seq = entry.dropped_from_seq.or(Some(ev_seq));
                                        entry.sticky_error = Some(format!(
                                            "jsonl retry buffer full (capacity {cap}) after prior write failure"
                                        ));
                                        true
                                    }
                                } else {
                                    false
                                }
                            };
                            if skip_or_retained {
                                let _ = writer.flush_retained_for(&id);
                                continue;
                            }
                            match writer.append_event(&id, cwd.as_deref(), &event) {
                                Ok(()) => {
                                    let mut shared = queue.shared.lock().unwrap();
                                    let entry = shared.sessions.entry(id).or_default();
                                    entry.flushed_events += 1;
                                }
                                Err(e) => {
                                    tracing::error!("failed to append session event: {e}");
                                    writer.record_failure(
                                        &id,
                                        &e,
                                        None,
                                        Some((cwd, *event)),
                                        cap,
                                    );
                                }
                            }
                        }
                        WriteCmd::Flush { id, ack } => {
                            let res = writer.flush_retained_for(&id);
                            let _ = ack.send(res);
                        }
                    }
                }
                // Best-effort final retry flush of retained sessions on shutdown.
                let ids: Vec<SessionId> = {
                    let shared = queue.shared.lock().unwrap();
                    shared.sessions.keys().cloned().collect()
                };
                for id in ids {
                    if let Err(e) = writer.flush_retained_for(&id) {
                        tracing::error!(
                            session_id = %id.as_str(),
                            "failed JSONL session shutdown flush: {e}"
                        );
                    }
                }
                let mut shared = queue.shared.lock().unwrap();
                shared.worker_exited = true;
                queue.has_space.notify_all();
            })
            .expect("spawn dsh-jsonl-writer thread")
    }

    fn push_cmd_bounded(
        &self,
        session_id: &SessionId,
        make_cmd: impl FnOnce() -> WriteCmd,
        event_seq: Option<u64>,
    ) -> anyhow::Result<()> {
        let deadline = Instant::now() + self.enqueue_wait;
        let mut shared = self.queue.shared.lock().unwrap();
        if shared.closed || shared.worker_exited {
            anyhow::bail!("jsonl persistence writer is closed");
        }
        if let Some(entry) = shared.sessions.get(session_id)
            && entry.unrecoverable_gap
            && entry.dropped_from_seq.is_some()
        {
            anyhow::bail!(
                "{}",
                entry
                    .sticky_error
                    .clone()
                    .unwrap_or_else(|| "jsonl unrecoverable write gap".to_string())
            );
        }
        {
            let entry = shared.sessions.entry(session_id.clone()).or_default();
            if event_seq.is_none() {
                entry.accepted_header = true;
            } else {
                entry.accepted_events += 1;
            }
        }
        let mark_overflow = |shared: &mut WriterQueueShared| -> anyhow::Error {
            let entry = shared.sessions.entry(session_id.clone()).or_default();
            entry.unrecoverable_gap = true;
            if let Some(s) = event_seq {
                entry.dropped_from_seq.get_or_insert(s);
            }
            let msg = format!(
                "jsonl write queue full (capacity {}): write rejected for session {:?}",
                self.queue_capacity,
                session_id.as_str()
            );
            entry.sticky_error = Some(msg.clone());
            anyhow::anyhow!("{msg}")
        };
        while shared.queue.len() >= shared.capacity && !shared.closed && !shared.worker_exited {
            let now = Instant::now();
            if now >= deadline {
                return Err(mark_overflow(&mut shared));
            }
            let (next_shared, wait_res) = self
                .queue
                .has_space
                .wait_timeout(shared, deadline.saturating_duration_since(now))
                .unwrap();
            shared = next_shared;
            if wait_res.timed_out() && shared.queue.len() >= shared.capacity {
                return Err(mark_overflow(&mut shared));
            }
        }
        if shared.closed || shared.worker_exited {
            anyhow::bail!("jsonl persistence writer is closed");
        }
        shared.queue.push_back(make_cmd());
        self.queue.has_work.notify_one();
        Ok(())
    }

    pub fn try_enqueue_create(&self, header: SessionHeader, seed: Vec<SessionEvent>) -> anyhow::Result<()> {
        let path = session_log_path(
            &self.root,
            header.cwd.as_deref(),
            &header.id,
            self.compression,
        );
        self.paths.lock().insert(header.id.clone(), path);
        let id = header.id.clone();
        self.push_cmd_bounded(&id, || WriteCmd::Create { header, seed }, None)
    }

    pub fn try_enqueue_append(
        &self,
        id: SessionId,
        cwd: Option<String>,
        event: SessionEvent,
    ) -> anyhow::Result<()> {
        let sid = id.clone();
        let seq = event.seq.as_u64();
        self.push_cmd_bounded(
            &sid,
            || WriteCmd::Append {
                id,
                cwd,
                event: Box::new(event),
            },
            Some(seq),
        )
    }

    pub fn enqueue_create(&self, header: SessionHeader, seed: Vec<SessionEvent>) {
        if let Err(e) = self.try_enqueue_create(header, seed) {
            tracing::error!("jsonl enqueue_create failed: {e}");
        }
    }

    pub fn enqueue_append(&self, id: SessionId, cwd: Option<String>, event: SessionEvent) {
        if let Err(e) = self.try_enqueue_append(id, cwd, event) {
            tracing::error!("jsonl enqueue_append failed: {e}");
        }
    }

    /// Inspect explicit accepted / flushed / sticky-error state for `id`.
    pub fn durability_state(&self, id: &SessionId) -> Option<JsonlDurabilitySnapshot> {
        let shared = self.queue.shared.lock().unwrap();
        let pending = WriteQueue::count_session_pending(&shared.queue, id);
        shared.sessions.get(id).map(|s| s.snapshot(pending))
    }

    /// Drain all queued writes cleanly and join the background writer thread. Idempotent.
    pub fn shutdown_sync(&self) -> anyhow::Result<()> {
        {
            let mut shared = self.queue.shared.lock().unwrap();
            shared.closed = true;
            self.queue.has_work.notify_all();
            self.queue.has_space.notify_all();
        }
        if let Some(handle) = self.worker.lock().take() {
            let _ = handle.join();
        }
        let shared = self.queue.shared.lock().unwrap();
        let mut errors = Vec::new();
        for (id, st) in &shared.sessions {
            if let Some(ref err) = st.sticky_error {
                errors.push(format!("session {}: {err}", id.as_str()));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            anyhow::bail!("jsonl shutdown errors: {}", errors.join("; "))
        }
    }

    #[cfg(test)]
    pub(crate) fn set_write_hook_for_test(&self, hook: Option<WriteHook>) {
        let mut shared = self.queue.shared.lock().unwrap();
        shared.write_hook = hook;
    }

    fn parse_header(line: &str, expected_id: &SessionId) -> anyhow::Result<SessionHeader> {
        let mut map = dsh_session_format::migrations::parse_raw_header_line(line)?;
        let version = map
            .get("version")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| anyhow::anyhow!("missing session format version"))?;
        if version != u64::from(SESSION_FORMAT_VERSION) {
            anyhow::bail!("unsupported session format version {}", version);
        }
        let hl: HeaderLine = serde_json::from_value(serde_json::Value::Object({
            map.insert("type".into(), serde_json::Value::String("session".into()));
            map
        }))?;
        if &hl.id != expected_id {
            anyhow::bail!(
                "session header id {:?} does not match expected {:?}",
                hl.id.as_str(),
                expected_id.as_str()
            );
        }
        if let Some(ref cwd) = hl.cwd
            && !Path::new(cwd).has_root()
        {
            anyhow::bail!("session header cwd must be absolute, got {cwd:?}");
        }
        if let Some(ref origin) = hl.origin
            && origin != "subagent"
        {
            anyhow::bail!("session header origin must be \"subagent\", got {origin:?}");
        }
        Ok(SessionHeader {
            version: hl.version,
            id: hl.id,
            created_at: hl.created_at,
            cwd: hl.cwd,
            parent_session: hl.parent_session,
            is_seeded: hl.is_seeded,
            origin: hl.origin,
            delegation_depth: Some(hl.delegation_depth),
            agent_preset: hl.agent_preset,
        })
    }

    pub fn probe_artifact_in_dir(dir: &Path) -> Option<(PathBuf, u32, bool)> {
        for &ver in dsh_session_format::ALL_KNOWN_FORMAT_VERSIONS {
            let z = dir.join(dsh_session_format::session_format_zstd_log_filename(ver));
            if z.is_file() {
                return Some((z, ver, true));
            }
            let p = dir.join(dsh_session_format::session_format_log_filename(ver));
            if p.is_file() {
                return Some((p, ver, false));
            }
        }
        None
    }

    pub fn locate_artifact(&self, id: &SessionId, cwd: Option<&str>) -> Option<(PathBuf, u32, bool)> {
        let base_dir = session_log_path(&self.root, cwd, id, JsonlCompression::None)
            .parent()
            .map(Path::to_path_buf);
        if let Some(dir) = base_dir
            && let Some(hit) = Self::probe_artifact_in_dir(&dir)
        {
            return Some(hit);
        }
        if cwd.is_none() {
            let encoded_id = encode_segment(id.as_str());
            if let Ok(proj_dirs) = fs::read_dir(&self.root) {
                for proj_ent in proj_dirs.flatten() {
                    let sess_dir = proj_ent.path().join(&encoded_id);
                    if let Some(hit) = Self::probe_artifact_in_dir(&sess_dir) {
                        return Some(hit);
                    }
                }
            }
        }
        None
    }

    pub fn has_stored_jsonl(&self, id: &SessionId, cwd: Option<&str>) -> bool {
        self.locate_artifact(id, cwd).is_some()
    }

    fn file_revision(path: &Path, ver: u32, is_zstd: bool) -> anyhow::Result<String> {
        let meta = fs::metadata(path)?;
        let len = meta.len();
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        Ok(format!(
            "jsonl:v{ver}:{}:{len}:{mtime_ns}",
            if is_zstd { "z" } else { "p" }
        ))
    }

    fn read_first_header_line(path: &Path, is_zstd: bool) -> anyhow::Result<String> {
        if is_zstd {
            let raw_bytes = read_first_zstd_frame(path)?;
            let text = String::from_utf8(raw_bytes)?;
            text.lines()
                .find(|l| !l.trim().is_empty())
                .map(ToOwned::to_owned)
                .ok_or_else(|| anyhow::anyhow!("empty session log {:?}", path))
        } else {
            let mut reader = BufReader::new(File::open(path)?);
            let mut line = String::new();
            loop {
                line.clear();
                let n = reader.read_line(&mut line)?;
                if n == 0 {
                    anyhow::bail!("empty session log {:?}", path);
                }
                if !line.trim().is_empty() {
                    return Ok(line);
                }
            }
        }
    }

    fn parse_listed_header(path: &Path, is_zstd: bool) -> Option<SessionHeader> {
        let first_line = Self::read_first_header_line(path, is_zstd).ok()?;
        let val = serde_json::from_str::<serde_json::Value>(&first_line).ok()?;
        match dsh_session_format::migrate_header_to_current(&val) {
            dsh_session_format::HeaderReadResult::Current { header, .. }
            | dsh_session_format::HeaderReadResult::MigrationRequired { header, .. } => {
                let mut parsed =
                    serde_json::from_value::<SessionHeader>(serde_json::Value::Object(header))
                        .ok()?;
                if parsed.delegation_depth.is_none() {
                    parsed.delegation_depth = Some(0);
                }
                Some(parsed)
            }
            dsh_session_format::HeaderReadResult::Unsupported { .. } => None,
        }
    }

    pub fn stat(
        &self,
        id: &SessionId,
        cwd: Option<&str>,
    ) -> anyhow::Result<Option<(SessionHeader, dsh_session_format::FormatStatus)>> {
        let Some((path, _ver, is_zstd)) = self.locate_artifact(id, cwd) else {
            return Ok(None);
        };
        let first_line = Self::read_first_header_line(&path, is_zstd)?;
        let raw_val: serde_json::Value = serde_json::from_str(&first_line)?;
        match dsh_session_format::migrate_header_to_current(&raw_val) {
            dsh_session_format::HeaderReadResult::Current { header, .. } => {
                let h: SessionHeader = serde_json::from_value(serde_json::Value::Object(header))?;
                Ok(Some((h, dsh_session_format::FormatStatus::Current)))
            }
            dsh_session_format::HeaderReadResult::MigrationRequired { header, .. } => {
                let h: SessionHeader = serde_json::from_value(serde_json::Value::Object(header))?;
                Ok(Some((h, dsh_session_format::FormatStatus::MigrationRequired)))
            }
            dsh_session_format::HeaderReadResult::Unsupported { reason, .. } => {
                anyhow::bail!("{reason}")
            }
        }
    }

    fn decode_artifact(
        path: &Path,
        is_zstd: bool,
        expected_id: &SessionId,
    ) -> anyhow::Result<(SessionHeader, Vec<SessionEvent>, Option<usize>)> {
        let raw = fs::read(path)?;
        let (text, torn_truncate_to) = if is_zstd {
            let scan = scan_zstd_frames(&raw)?;
            if scan.frames.is_empty() {
                anyhow::bail!("empty or header-less Zstandard session log {:?}", path);
            }
            let mut combined = String::new();
            for range in &scan.frames {
                let plain = decode_zstd_frame(&raw[range.clone()])?;
                combined.push_str(&String::from_utf8(plain)?);
            }
            (combined, scan.torn_start)
        } else {
            let committed_end = raw
                .iter()
                .rposition(|&b| b == b'\n')
                .map(|idx| idx + 1)
                .unwrap_or(0);
            let torn = (committed_end < raw.len()).then_some(committed_end);
            let s = String::from_utf8(raw[..committed_end].to_vec())?;
            (s, torn)
        };

        let mut lines = text.lines().filter(|l| !l.trim().is_empty());
        let first = lines
            .next()
            .ok_or_else(|| anyhow::anyhow!("empty session log {:?}", path))?;
        let raw_hdr_val: serde_json::Value = serde_json::from_str(first)?;
        let read_hdr = dsh_session_format::migrate_header_to_current(&raw_hdr_val);
        match read_hdr {
            dsh_session_format::HeaderReadResult::Current { .. } => {
                let header = Self::parse_header(first, expected_id)?;
                let mut events = Vec::new();
                for (idx, line) in lines.enumerate() {
                    let ev: SessionEvent = serde_json::from_str(line)?;
                    if ev.seq.as_u64() != idx as u64 {
                        anyhow::bail!(
                            "session {:?} event seq gap: expected {}, got {}",
                            expected_id.as_str(),
                            idx,
                            ev.seq
                        );
                    }
                    events.push(ev);
                }
                Ok((header, events, torn_truncate_to))
            }
            dsh_session_format::HeaderReadResult::MigrationRequired { .. } => {
                let (hdr_map, seed_length) =
                    dsh_session_format::migrations::parse_raw_header_line_with_seed(first)?;
                if hdr_map.get("id").and_then(|v| v.as_str()) != Some(expected_id.as_str()) {
                    anyhow::bail!(
                        "legacy session header id does not match expected {:?}",
                        expected_id.as_str()
                    );
                }
                let mut raw_events = Vec::new();
                let mut inherited_count = seed_length.unwrap_or(0);
                for (idx, line) in lines.enumerate() {
                    let v: serde_json::Value = serde_json::from_str(line)?;
                    let ev = dsh_session_format::RawSessionEvent::from_value(
                        &v,
                        &format!("legacy event {idx}"),
                    )?;
                    if seed_length.is_none()
                        && ev.event_type == "session/end-seed"
                        && ev.data.get("inherited").and_then(|b| b.as_bool()) == Some(true)
                    {
                        inherited_count = ev.seq;
                    }
                    raw_events.push(ev);
                }
                let (_stored_ver, header, events) = dsh_session_format::migrate_raw_artifact_to_v4(
                    dsh_session_format::RawSessionArtifact {
                        header: hdr_map,
                        inherited_event_count: inherited_count,
                        events: raw_events,
                    },
                    &[],
                )?;
                Ok((header, events, torn_truncate_to))
            }
            dsh_session_format::HeaderReadResult::Unsupported { reason, .. } => {
                anyhow::bail!("{reason}")
            }
        }
    }
}

impl SessionPersistence for JsonlSessionPersistence {
    fn open<'a>(
        &'a self,
        id: &'a SessionId,
        cwd: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<OpenedSession>> {
        let id = id.clone();
        let cwd = cwd.map(|s| s.to_string());
        Box::pin(async move {
            self.flush(&id).await?;
            let Some((path, _ver, is_zstd)) = self.locate_artifact(&id, cwd.as_deref()) else {
                return Ok(None);
            };
            self.paths.lock().insert(id.clone(), path.clone());

            let id_c = id.clone();
            let path_c = path.clone();
            let (header, events, torn_truncate) = tokio::task::spawn_blocking(move || {
                Self::decode_artifact(&path_c, is_zstd, &id_c)
            })
            .await??;

            if let Some(truncate_to) = torn_truncate {
                tracing::warn!(
                    "session {:?} recovered from torn tail at byte {}",
                    id.as_str(),
                    truncate_to
                );
                let f = OpenOptions::new().write(true).open(&path)?;
                f.set_len(truncate_to as u64)?;
            }

            Ok(Some((header, events)))
        })
    }

    fn flush<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
        let id = id.clone();
        Box::pin(async move {
            let (ack_tx, ack_rx) = oneshot::channel();
            {
                let mut shared = self.queue.shared.lock().unwrap();
                if shared.closed || shared.worker_exited {
                    return match shared
                        .sessions
                        .get(&id)
                        .and_then(|s| s.sticky_error.as_ref())
                    {
                        Some(err) => Err(anyhow::anyhow!("{err}")),
                        None => Ok(()),
                    };
                }
                shared.queue.push_back(WriteCmd::Flush { id, ack: ack_tx });
                self.queue.has_work.notify_one();
            }
            ack_rx
                .await
                .map_err(|_| anyhow::anyhow!("jsonl flush cancelled"))??;
            Ok(())
        })
    }

    fn release<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
        let id = id.clone();
        Box::pin(async move {
            self.flush(&id).await?;
            self.paths.lock().remove(&id);
            let mut shared = self.queue.shared.lock().unwrap();
            shared.sessions.remove(&id);
            Ok(())
        })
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
        let root = self.root.clone();
        let listed_cache = Arc::clone(&self.listed_cache);
        Box::pin(async move {
            tokio::task::spawn_blocking(move || {
                let mut entries: Vec<(PathBuf, u32, String, Option<SessionHeader>)> = Vec::new();
                let mut seen_paths = HashSet::new();
                let Ok(proj_dirs) = fs::read_dir(&root) else {
                    listed_cache.lock().clear();
                    return Ok(Vec::new());
                };
                for proj_ent in proj_dirs.flatten() {
                    let Ok(sess_dirs) = fs::read_dir(proj_ent.path()) else {
                        continue;
                    };
                    for sess_ent in sess_dirs.flatten() {
                        let dir = sess_ent.path();
                        let Some((path, ver, is_zstd)) = Self::probe_artifact_in_dir(&dir) else {
                            continue;
                        };
                        let Ok(rev) = Self::file_revision(&path, ver, is_zstd) else {
                            continue;
                        };
                        seen_paths.insert(path.clone());
                        let cached = {
                            let guard = listed_cache.lock();
                            guard
                                .get(&path)
                                .filter(|(old_rev, _)| old_rev == &rev)
                                .map(|(_, hdr)| hdr.clone())
                        };
                        let parsed = match cached {
                            Some(hdr) => hdr,
                            None => {
                                let hdr = Self::parse_listed_header(&path, is_zstd);
                                listed_cache
                                    .lock()
                                    .insert(path.clone(), (rev.clone(), hdr.clone()));
                                hdr
                            }
                        };
                        entries.push((path, ver, rev, parsed));
                    }
                }
                listed_cache
                    .lock()
                    .retain(|path, _| seen_paths.contains(path));

                let has_legacy = entries
                    .iter()
                    .any(|(_, ver, _, _)| *ver < SESSION_FORMAT_VERSION);
                let corpus_tag = if has_legacy {
                    let mut pairs: Vec<(&PathBuf, &str)> = entries
                        .iter()
                        .map(|(p, _, r, _)| (p, r.as_str()))
                        .collect();
                    pairs.sort_by(|a, b| a.0.cmp(b.0));
                    let mut tag = 0u64;
                    for (p, r) in pairs {
                        for b in p.to_string_lossy().as_bytes().iter().chain(r.as_bytes()) {
                            tag = tag.wrapping_mul(0x100000001b3).wrapping_add(u64::from(*b));
                        }
                    }
                    Some(format!("{tag:016x}"))
                } else {
                    None
                };

                let mut out: Vec<PersistedSessionSnapshot> = entries
                    .into_iter()
                    .filter_map(|(_, ver, rev, hdr)| {
                        let header = hdr?;
                        let revision = if ver < SESSION_FORMAT_VERSION {
                            format!("{rev}:{}", corpus_tag.as_deref().unwrap_or(""))
                        } else {
                            rev
                        };
                        Some(PersistedSessionSnapshot { header, revision })
                    })
                    .collect();
                out.sort_by_key(|s| std::cmp::Reverse(s.header.created_at));
                Ok(out)
            })
            .await?
        })
    }
}

impl Drop for JsonlSessionPersistence {
    fn drop(&mut self) {
        let _ = self.shutdown_sync();
    }
}

pub struct JsonlPersistencePlugin;

impl Plugin for JsonlPersistencePlugin {
    fn name(&self) -> &'static str {
        "session-persistence-jsonl"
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
            let cfg: JsonlPersistenceConfig = if config.is_null() {
                JsonlPersistenceConfig::default()
            } else {
                serde_json::from_value(config.clone()).unwrap_or_default()
            };
            let queue_capacity = config
                .get("queueCapacity")
                .and_then(|v| v.as_u64())
                .map(|v| v as usize)
                .unwrap_or(DEFAULT_WRITE_QUEUE_CAPACITY);
            let enqueue_wait = config
                .get("enqueueWaitMs")
                .and_then(|v| v.as_u64())
                .map(Duration::from_millis)
                .unwrap_or(DEFAULT_ENQUEUE_WAIT);
            let backend = JsonlSessionPersistence::new_with_queue_options(
                cfg,
                queue_capacity,
                enqueue_wait,
            );
            let store = ctx
                .get::<SessionStore>()
                .ok_or_else(|| anyhow::anyhow!("sessions service not available"))?;
            store.set_persistence(Arc::clone(&backend) as Arc<dyn SessionPersistence>);

            // Register shutdown drain disposer BEFORE event listener disposers so LIFO
            // disposal detaches listeners first and then synchronously drains & joins writer.
            let b_close = Arc::clone(&backend);
            ctx.fiber().add_disposer(Disposer::new(move || {
                if let Err(e) = b_close.shutdown_sync() {
                    tracing::error!("failed JSONL session shutdown drain: {e}");
                }
            }));

            let b_create = Arc::clone(&backend);
            let d1 = ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
                b_create.enqueue_create(ev.session.header().clone(), ev.seed_events());
            });
            ctx.fiber().add_disposer(d1);

            let b_ev = Arc::clone(&backend);
            let d2 = ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                b_ev.enqueue_append(
                    ev.session.id().clone(),
                    ev.session.header().cwd.clone(),
                    ev.event.clone(),
                );
            });
            ctx.fiber().add_disposer(d2);

            Ok(())
        })
    }
}


#[cfg(test)]
mod upstream_contract {
    /// The released v2 codec declares the exact physical header keys a v4 log may
    /// carry. This writer must emit only those keys, or the JS host refuses the
    /// file at read time.
    const UPSTREAM_CODEC: &str = include_str!(
        "../../../../../deepseek-harness/packages/session/session-format-v1-to-v2/src/codec.ts"
    );

    const HEADER_KEYS: &[&str] = &[
        "type",
        "version",
        "id",
        "createdAt",
        "cwd",
        "parentSession",
        "isSeeded",
        "origin",
        "delegationDepth",
        "agentPreset",
    ];

    #[test]
    fn header_writer_matches_the_released_codec_key_set() {
        for key in HEADER_KEYS {
            assert!(
                UPSTREAM_CODEC.contains(&format!("\'{key}\'")),
                "released codec no longer declares header key {key}"
            );
        }
        let header = dsh_session::types::SessionHeader {
            version: dsh_session::types::SESSION_FORMAT_VERSION,
            id: dsh_util::SessionId::new("s1"),
            created_at: 7,
            cwd: Some("/w".into()),
            parent_session: None,
            is_seeded: false,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        };
        let line = super::encode_header_line(&header).unwrap();
        let value: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        for key in value.as_object().unwrap().keys() {
            assert!(
                HEADER_KEYS.contains(&key.as_str()),
                "this writer emits header key {key}, which the released codec does not declare"
            );
        }
        assert_eq!(value["type"], "session");
        assert_eq!(
            value["version"],
            serde_json::json!(dsh_session::types::SESSION_FORMAT_VERSION)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_llm::{create_user_message, ContentBlock, MessageSource};
    use dsh_session::{SessionEventData, SessionHeaderMeta, SessionPlugin};
    use std::sync::atomic::{AtomicBool, Ordering};

    fn test_header(id: &str) -> SessionHeader {
        SessionHeader {
            version: SESSION_FORMAT_VERSION,
            id: SessionId::new(id),
            created_at: 1000,
            cwd: None,
            parent_session: None,
            is_seeded: false,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        }
    }

    #[tokio::test]
    async fn zstd_checksum_frames_append_flush_and_recover_torn_tail() {
        let dir = std::env::temp_dir().join(format!("dsh-jsonl-test-{}", dsh_util::random_uuid()));
        let store = SessionStore::new(Context::root());
        let backend = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(dir.clone()),
            compression: JsonlCompression::Zstd,
        });
        store.set_persistence(Arc::clone(&backend) as Arc<dyn SessionPersistence>);

        let sid = SessionId::new("sess-1");
        let hdr = test_header("sess-1");
        backend.enqueue_create(hdr.clone(), Vec::new());

        let sess = Arc::new(dsh_session::Session::new(hdr, Vec::new(), None));
        let ev = sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "hello v4".into(),
                    }],
                    MessageSource::User,
                )),
                Some(dsh_session::SurfaceOp::append()),
                None,
            )
            .unwrap();
        backend.enqueue_append(sid.clone(), None, ev);
        backend.flush(&sid).await.unwrap();

        let path = session_log_path(&dir, None, &sid, JsonlCompression::Zstd);
        assert!(path.exists());

        // Append truncated garbage Zstd bytes simulating crash mid-frame.
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0x28, 0xB5, 0x2F, 0xFD, 0x24]).unwrap();
        }

        let opened = backend.open(&sid, None).await.unwrap().unwrap();
        assert_eq!(opened.1.len(), 1);
        assert_eq!(opened.1[0].event_type(), "user/message");

        // Verify serialized JSON inside the message includes `"role": "user"`.
        let serialized = serde_json::to_value(&opened.1[0]).unwrap();
        assert_eq!(serialized["data"]["role"], "user");

        backend.shutdown_sync().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn plaintext_jsonl_recovers_from_unterminated_trailing_line() {
        let dir = std::env::temp_dir().join(format!("dsh-jsonl-plain-{}", dsh_util::random_uuid()));
        let backend = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(dir.clone()),
            compression: JsonlCompression::None,
        });

        let sid = SessionId::new("plain-torn");
        let hdr = test_header("plain-torn");
        let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
        let e0 = sess
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        backend.enqueue_create(hdr, vec![e0]);
        backend.flush(&sid).await.unwrap();

        let path = session_log_path(&dir, None, &sid, JsonlCompression::None);
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(b"{\"type\":\"turn/end\",\"seq\":1").unwrap();
        }

        let (_, events) = backend.open(&sid, None).await.unwrap().unwrap();
        assert_eq!(events.len(), 1);
        backend.shutdown_sync().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn simulated_write_failure_is_sticky_across_empty_flushes_until_recovered() {
        let dir = std::env::temp_dir().join(format!("dsh-jsonl-sticky-{}", dsh_util::random_uuid()));
        let backend = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(dir.clone()),
            compression: JsonlCompression::Zstd,
        });

        let fail_writes = Arc::new(AtomicBool::new(true));
        let hook_flag = Arc::clone(&fail_writes);
        backend.set_write_hook_for_test(Some(Arc::new(move |_, is_create| {
            if !is_create && hook_flag.load(Ordering::SeqCst) {
                anyhow::bail!("simulated ENOSPC write failure");
            }
            Ok(())
        })));

        let sid = SessionId::new("sticky-err");
        let hdr = test_header("sticky-err");
        let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
        let e0 = sess
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        let e1 = sess
            .append(SessionEventData::StepStart { turn: 1, step: 1 }, None, None)
            .unwrap();

        backend.enqueue_create(hdr, Vec::new());
        backend.enqueue_append(sid.clone(), None, e0.clone());

        // First flush fails and exposes accepted != flushed gap.
        let err1 = backend.flush(&sid).await.unwrap_err();
        assert!(err1.to_string().contains("simulated ENOSPC"));
        let snap = backend.durability_state(&sid).unwrap();
        assert_eq!(snap.accepted_events, 1);
        assert_eq!(snap.flushed_events, 0);
        assert_eq!(snap.retained_events, 1);
        assert!(snap.sticky_error.is_some());

        // Second flush with empty queue MUST STILL FAIL (never masked by empty queue).
        let err2 = backend.flush(&sid).await.unwrap_err();
        assert!(err2.to_string().contains("simulated ENOSPC"));

        // Reopen while write failure remains unresolved MUST fail closed.
        assert!(backend.open(&sid, None).await.is_err());

        // Additional append queues in order, and once disk recovers, flush writes all retained events.
        backend.enqueue_append(sid.clone(), None, e1.clone());
        fail_writes.store(false, Ordering::SeqCst);
        backend.flush(&sid).await.unwrap();

        let snap_ok = backend.durability_state(&sid).unwrap();
        assert_eq!(snap_ok.accepted_events, 2);
        assert_eq!(snap_ok.flushed_events, 2);
        assert!(snap_ok.sticky_error.is_none());

        let (_, reopened_events) = backend.open(&sid, None).await.unwrap().unwrap();
        assert_eq!(reopened_events, vec![e0, e1]);

        backend.shutdown_sync().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bounded_queue_backpressure_enforces_capacity_and_records_unrecoverable_gap() {
        let dir = std::env::temp_dir().join(format!("dsh-jsonl-cap-{}", dsh_util::random_uuid()));
        let backend = JsonlSessionPersistence::new_with_queue_options(
            JsonlPersistenceConfig {
                root: Some(dir.clone()),
                compression: JsonlCompression::None,
            },
            2,
            Duration::from_millis(20),
        );

        let pause_gate = Arc::new((StdMutex::new(true), Condvar::new()));
        let gate_clone = Arc::clone(&pause_gate);
        backend.set_write_hook_for_test(Some(Arc::new(move |_, _| {
            let (lock, cv) = &*gate_clone;
            let mut paused = lock.lock().unwrap();
            while *paused {
                paused = cv.wait(paused).unwrap();
            }
            Ok(())
        })));

        let sid = SessionId::new("cap-overflow");
        let hdr = test_header("cap-overflow");
        let sess = Arc::new(dsh_session::Session::new(hdr.clone(), Vec::new(), None));
        let events: Vec<_> = (1..=4)
            .map(|t| sess.append(SessionEventData::TurnStart { turn: t }, None, None).unwrap())
            .collect();

        // Create occupies writer thread in hook; next 2 appends fill bounded capacity = 2; 3rd must reject.
        assert!(backend.try_enqueue_create(hdr, Vec::new()).is_ok());
        std::thread::sleep(Duration::from_millis(25));
        assert!(backend.try_enqueue_append(sid.clone(), None, events[0].clone()).is_ok());
        assert!(backend.try_enqueue_append(sid.clone(), None, events[1].clone()).is_ok());
        let overflow = backend
            .try_enqueue_append(sid.clone(), None, events[2].clone())
            .unwrap_err();
        assert!(overflow.to_string().contains("queue full (capacity 2)"));

        // Release writer pause hook; gap remains sticky across empty flushes until reopened fresh.
        {
            let (lock, cv) = &*pause_gate;
            *lock.lock().unwrap() = false;
            cv.notify_all();
        }
        assert!(backend.flush(&sid).await.is_err());
        assert!(backend.flush(&sid).await.is_err());
        let st = backend.durability_state(&sid).unwrap();
        assert!(st.unrecoverable_gap);

        let _ = backend.shutdown_sync();
        let fresh = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(dir.clone()),
            compression: JsonlCompression::None,
        });
        let (_, disk_events) = fresh.open(&sid, None).await.unwrap().unwrap();
        assert_eq!(disk_events.len(), 2);
        fresh.shutdown_sync().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn context_dispose_drains_buffered_events_before_returning() {
        let dir = std::env::temp_dir().join(format!("dsh-jsonl-disp-{}", dsh_util::random_uuid()));
        let sid = SessionId::new("dispose-drain");

        {
            let ctx = Context::root();
            SessionPlugin.apply(&ctx, serde_json::Value::Null).await.unwrap();
            JsonlPersistencePlugin
                .apply(
                    &ctx,
                    serde_json::json!({
                        "root": dir,
                        "compression": "zstd"
                    }),
                )
                .await
                .unwrap();

            let store = ctx.get::<SessionStore>().unwrap();
            let sess = store.create(sid.clone(), SessionHeaderMeta::default()).unwrap();
            for t in 1..=5 {
                sess.append(SessionEventData::TurnStart { turn: t }, None, None)
                    .unwrap();
            }
            // Dispose immediately without calling explicit flush(): shutdown_sync disposer must drain all 5 events!
            ctx.dispose();
        }

        let reopened = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(dir.clone()),
            compression: JsonlCompression::Zstd,
        });
        let (_, events) = reopened.open(&sid, None).await.unwrap().unwrap();
        assert_eq!(events.len(), 5);
        reopened.shutdown_sync().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }
}
