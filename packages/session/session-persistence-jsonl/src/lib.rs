//! JSONL (+ optional checksummed Zstandard concatenated-frame) persistence backend
//! with async queued writes, real `flush()` barrier, and torn-tail recovery,
//! aligned with `@deepseek-ai/dsh-session-persistence-jsonl`.

pub mod zstd_frames;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::{
    OpenedSession, PersistedSessionSnapshot, SessionCreatedEvent, SessionEvent,
    SessionEventNotification, SessionHeader, SessionPersistence, SessionStore,
    SESSION_FORMAT_VERSION,
};
use dsh_util::{dsh_home_path, SessionId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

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

struct WriterInner {
    root: PathBuf,
    compression: JsonlCompression,
    paths: HashMap<SessionId, PathBuf>,
    errors: HashMap<SessionId, String>,
}

impl WriterInner {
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
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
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
        for ev in events {
            text.push_str(&serde_json::to_string(ev)?);
            text.push('\n');
        }
        self.append_raw(&path, text.as_bytes())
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
        let mut line = serde_json::to_string(ev)?;
        line.push('\n');
        self.append_raw(&path, line.as_bytes())
    }

    fn append_raw(&self, path: &Path, plain: &[u8]) -> anyhow::Result<()> {
        let bytes = match self.compression {
            JsonlCompression::Zstd => compress_zstd_frame(plain)?,
            JsonlCompression::None => plain.to_vec(),
        };
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(&bytes)?;
        file.sync_data()?;
        Ok(())
    }
}

type ListedHeaderCache = Mutex<HashMap<PathBuf, (String, Option<SessionHeader>)>>;

pub struct JsonlSessionPersistence {
    root: PathBuf,
    compression: JsonlCompression,
    paths: Mutex<HashMap<SessionId, PathBuf>>,
    listed_cache: Arc<ListedHeaderCache>,
    tx: Mutex<Option<mpsc::UnboundedSender<WriteCmd>>>,
}

impl JsonlSessionPersistence {
    pub fn new(config: JsonlPersistenceConfig) -> Arc<Self> {
        let root = config.root.unwrap_or_else(|| dsh_home_path(&["sessions"]));
        let (tx, rx) = mpsc::unbounded_channel();
        let writer = WriterInner {
            root: root.clone(),
            compression: config.compression,
            paths: HashMap::new(),
            errors: HashMap::new(),
        };
        Self::spawn_writer(writer, rx);

        Arc::new(Self {
            root,
            compression: config.compression,
            paths: Mutex::new(HashMap::new()),
            listed_cache: Arc::new(Mutex::new(HashMap::new())),
            tx: Mutex::new(Some(tx)),
        })
    }

    fn spawn_writer(mut writer: WriterInner, mut rx: mpsc::UnboundedReceiver<WriteCmd>) {
        // Use a dedicated OS thread if no Tokio runtime is active during unit setup,
        // or spawn blocking inside Tokio when available.
        std::thread::Builder::new()
            .name("dsh-jsonl-writer".to_string())
            .spawn(move || {
                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        WriteCmd::Create { header, seed } => {
                            let id = header.id.clone();
                            if let Err(e) = writer.write_header_if_absent(&header, &seed) {
                                tracing::error!("failed to write session header: {e}");
                                writer.errors.insert(id, e.to_string());
                            }
                        }
                        WriteCmd::Append { id, cwd, event } => {
                            if let Err(e) =
                                writer.append_event(&id, cwd.as_deref(), &event)
                            {
                                tracing::error!("failed to append session event: {e}");
                                writer.errors.insert(id, e.to_string());
                            }
                        }
                        WriteCmd::Flush { id, ack } => {
                            let res = match writer.errors.remove(&id) {
                                Some(msg) => Err(anyhow::anyhow!("{msg}")),
                                None => Ok(()),
                            };
                            let _ = ack.send(res);
                        }
                    }
                }
            })
            .expect("spawn dsh-jsonl-writer thread");
    }

    pub fn enqueue_create(&self, header: SessionHeader, seed: Vec<SessionEvent>) {
        let path = session_log_path(
            &self.root,
            header.cwd.as_deref(),
            &header.id,
            self.compression,
        );
        self.paths.lock().insert(header.id.clone(), path);
        if let Some(ref tx) = *self.tx.lock() {
            let _ = tx.send(WriteCmd::Create { header, seed });
        }
    }

    pub fn enqueue_append(&self, id: SessionId, cwd: Option<String>, event: SessionEvent) {
        if let Some(ref tx) = *self.tx.lock() {
            let _ = tx.send(WriteCmd::Append {
                id,
                cwd,
                event: Box::new(event),
            });
        }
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
            && !Path::new(cwd).is_absolute()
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
                let guard = self.tx.lock();
                if let Some(ref tx) = *guard {
                    tx.send(WriteCmd::Flush { id, ack: ack_tx })
                        .map_err(|_| anyhow::anyhow!("jsonl writer thread exited"))?;
                } else {
                    return Ok(());
                }
            }
            ack_rx
                .await
                .map_err(|_| anyhow::anyhow!("jsonl flush cancelled"))??;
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
                serde_json::from_value(config).unwrap_or_default()
            };
            let backend = JsonlSessionPersistence::new(cfg);
            let store = ctx
                .get::<SessionStore>()
                .ok_or_else(|| anyhow::anyhow!("sessions service not available"))?;
            store.set_persistence(Arc::clone(&backend) as Arc<dyn SessionPersistence>);

            let b_create = Arc::clone(&backend);
            ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
                b_create.enqueue_create(ev.session.header().clone(), ev.seed_events());
            });

            let b_ev = Arc::clone(&backend);
            ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
                b_ev.enqueue_append(
                    ev.session.id().clone(),
                    ev.session.header().cwd.clone(),
                    ev.event.clone(),
                );
            });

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
    async fn zstd_checksum_frames_append_flush_and_recover_torn_tail() {
        let dir = std::env::temp_dir().join(format!("dsh-jsonl-test-{}", dsh_util::random_uuid()));
        let store = SessionStore::new(Context::root());
        let backend = JsonlSessionPersistence::new(JsonlPersistenceConfig {
            root: Some(dir.clone()),
            compression: JsonlCompression::Zstd,
        });
        store.set_persistence(Arc::clone(&backend) as Arc<dyn SessionPersistence>);

        let sid = SessionId::new("sess-1");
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

        let _ = fs::remove_dir_all(&dir);
    }
}
