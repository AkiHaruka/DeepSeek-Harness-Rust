//! Durable JSON domain storage (`dsh-storage`), backend hub (`StorageHub`),
//! workspace registry (`dsh-workspace`), and session projection cache (`session-projection-cache`).

pub mod backend;
pub use backend::*;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::{SessionCreatedEvent, SessionEventData, SessionEventNotification};
use dsh_util::atomic_write::atomic_write_bytes;
use dsh_util::{dsh_home_path, now_millis, random_uuid};
use parking_lot::{Mutex, RwLock};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── 1. StorageJsonService ───────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageJsonConfig {
    #[serde(default)]
    pub root: Option<String>,
}

/// Atomic JSON domain storage (`ctx.storage`).
pub struct StorageJsonService {
    root: PathBuf,
    write_lock: Mutex<()>,
}

impl StorageJsonService {
    pub fn new(ctx: &Context, root: Option<PathBuf>) -> Arc<Self> {
        let root = root.unwrap_or_else(|| dsh_home_path(&["storages"]));
        let svc = Arc::new(Self {
            root,
            write_lock: Mutex::new(()),
        });
        ctx.provide_named("storage", Arc::clone(&svc));
        svc
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn sanitize(seg: &str) -> String {
        seg.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }

    fn domain_file(&self, domain: &str) -> PathBuf {
        self.root.join(format!("{}.json", Self::sanitize(domain)))
    }

    fn record_file(&self, domain: &str, key: &str) -> PathBuf {
        self.root
            .join(Self::sanitize(domain))
            .join(format!("{}.json", Self::sanitize(key)))
    }

    pub fn read_domain<T: DeserializeOwned>(&self, domain: &str) -> anyhow::Result<Option<T>> {
        let path = self.domain_file(domain);
        if !path.is_file() {
            return Ok(None);
        }
        let bytes = std::fs::read(&path)?;
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    pub fn write_domain<T: Serialize>(&self, domain: &str, value: &T) -> anyhow::Result<()> {
        let _guard = self.write_lock.lock();
        let path = self.domain_file(domain);
        let bytes = serde_json::to_vec_pretty(value)?;
        atomic_write_bytes(&path, &bytes)?;
        Ok(())
    }

    /// Atomically read-modify-write a domain JSON file under the service lock.
    pub fn modify_domain<T, F, R>(&self, domain: &str, f: F) -> anyhow::Result<R>
    where
        T: DeserializeOwned + Serialize + Default,
        F: FnOnce(&mut T) -> anyhow::Result<R>,
    {
        let _guard = self.write_lock.lock();
        let path = self.domain_file(domain);
        let mut current = if path.is_file() {
            let bytes = std::fs::read(&path)?;
            serde_json::from_slice(&bytes)?
        } else {
            T::default()
        };
        let res = f(&mut current)?;
        let bytes = serde_json::to_vec_pretty(&current)?;
        atomic_write_bytes(&path, &bytes)?;
        Ok(res)
    }

    pub fn read_record<T: DeserializeOwned>(
        &self,
        domain: &str,
        key: &str,
    ) -> anyhow::Result<Option<T>> {
        let path = self.record_file(domain, key);
        if !path.is_file() {
            return Ok(None);
        }
        let bytes = std::fs::read(&path)?;
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    pub fn write_record<T: Serialize>(
        &self,
        domain: &str,
        key: &str,
        value: &T,
    ) -> anyhow::Result<()> {
        let _guard = self.write_lock.lock();
        let path = self.record_file(domain, key);
        let bytes = serde_json::to_vec_pretty(value)?;
        atomic_write_bytes(&path, &bytes)?;
        Ok(())
    }

    pub fn delete_record(&self, domain: &str, key: &str) -> anyhow::Result<()> {
        let _guard = self.write_lock.lock();
        let path = self.record_file(domain, key);
        if path.exists() {
            std::fs::remove_file(path)?;
        }
        Ok(())
    }
}

pub struct StoragePlugin;
impl Plugin for StoragePlugin {
    fn name(&self) -> &'static str {
        "storage"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let hub = StorageHub::new(ctx);
            let root = config
                .get("root")
                .and_then(|v| v.as_str())
                .map(PathBuf::from);
            let _ = hub.register_backend(JsonBackendAdapter::new(root));
            Ok(())
        })
    }
}

pub struct StorageJsonPlugin;
impl Plugin for StorageJsonPlugin {
    fn name(&self) -> &'static str {
        "storage-json"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: StorageJsonConfig = if config.is_null() {
                StorageJsonConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let root = cfg.root.map(PathBuf::from);
            StorageJsonService::new(ctx, root);
            Ok(())
        })
    }
}

// ── 2. WorkspaceRegistryService ─────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceRecord {
    pub id: String,
    pub title: String,
    pub path: String,
    pub created_at: u64,
    pub updated_at: u64,
    #[serde(default)]
    pub archived_session_ids: Vec<String>,
    #[serde(default)]
    pub pinned_session_ids: Vec<String>,
    #[serde(default)]
    pub session_order: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceDomainState {
    workspaces: HashMap<String, WorkspaceRecord>,
    order: Vec<String>,
}

const WORKSPACE_DOMAIN: &str = "workspaces";

/// Durable Workspace registry (`ctx.workspaceRegistry`).
pub struct WorkspaceRegistryService {
    ctx: Context,
    state: RwLock<WorkspaceDomainState>,
}

impl WorkspaceRegistryService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let loaded = ctx
            .get::<StorageJsonService>()
            .and_then(|s| s.read_domain::<WorkspaceDomainState>(WORKSPACE_DOMAIN).ok().flatten())
            .unwrap_or_default();
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            state: RwLock::new(loaded),
        });
        ctx.provide_named("workspaceRegistry", Arc::clone(&svc));
        svc
    }

    fn persist_and_notify(&self, state: &WorkspaceDomainState) -> anyhow::Result<()> {
        if let Some(storage) = self.ctx.get::<StorageJsonService>() {
            storage.write_domain(WORKSPACE_DOMAIN, state)?;
        }
        self.ctx.emit("workspace/updated", &());
        Ok(())
    }

    pub fn list(&self) -> Vec<WorkspaceRecord> {
        let st = self.state.read();
        let mut out = Vec::with_capacity(st.workspaces.len());
        let mut seen = HashSet::new();
        for id in &st.order {
            if let Some(w) = st.workspaces.get(id) {
                out.push(w.clone());
                seen.insert(id.clone());
            }
        }
        for (id, w) in &st.workspaces {
            if !seen.contains(id) {
                out.push(w.clone());
            }
        }
        out
    }

    pub fn get(&self, id: &str) -> Option<WorkspaceRecord> {
        self.state.read().workspaces.get(id).cloned()
    }

    /// Create or idempotently resolve a Workspace for `path`.
    pub fn create(
        &self,
        raw_path: &str,
        title: Option<&str>,
    ) -> anyhow::Result<(WorkspaceRecord, bool)> {
        let path_obj = Path::new(raw_path);
        if !path_obj.is_absolute() {
            anyhow::bail!("workspace path must be absolute: {raw_path:?}");
        }
        if !path_obj.is_dir() {
            anyhow::bail!("workspace directory does not exist: {raw_path:?}");
        }
        let norm_path = path_obj.to_string_lossy().into_owned();
        let mut st = self.state.write();
        if let Some(existing) = st.workspaces.values().find(|w| w.path == norm_path).cloned() {
            return Ok((existing, false));
        }
        let id = format!("ws-{}", random_uuid());
        let now = now_millis();
        let resolved_title = title
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| {
                path_obj
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&norm_path)
                    .to_string()
            });
        let rec = WorkspaceRecord {
            id: id.clone(),
            title: resolved_title,
            path: norm_path,
            created_at: now,
            updated_at: now,
            archived_session_ids: Vec::new(),
            pinned_session_ids: Vec::new(),
            session_order: Vec::new(),
        };
        st.workspaces.insert(id.clone(), rec.clone());
        st.order.push(id);
        self.persist_and_notify(&st)?;
        Ok((rec, true))
    }

    pub fn initialize_default(&self) -> anyhow::Result<WorkspaceRecord> {
        if let Some(first) = self.list().into_iter().next() {
            return Ok(first);
        }
        let cwd = std::env::current_dir()?;
        let (rec, _) = self.create(&cwd.to_string_lossy(), None)?;
        Ok(rec)
    }

    pub fn rename(&self, id: &str, new_title: &str) -> anyhow::Result<WorkspaceRecord> {
        let trimmed = new_title.trim();
        if trimmed.is_empty() {
            anyhow::bail!("workspace title cannot be empty");
        }
        let mut st = self.state.write();
        if st
            .workspaces
            .values()
            .any(|w| w.id != id && w.title == trimmed)
        {
            anyhow::bail!("workspace title {trimmed:?} already exists");
        }
        let rec = st
            .workspaces
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("workspace not found: {id}"))?;
        rec.title = trimmed.to_string();
        rec.updated_at = now_millis();
        let cloned = rec.clone();
        self.persist_and_notify(&st)?;
        Ok(cloned)
    }

    pub fn delete(&self, id: &str) -> anyhow::Result<bool> {
        let mut st = self.state.write();
        let existed = st.workspaces.remove(id).is_some();
        st.order.retain(|x| x != id);
        if existed {
            self.persist_and_notify(&st)?;
        }
        Ok(existed)
    }

    pub fn insert_before(
        &self,
        id: &str,
        before_id: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let mut st = self.state.write();
        if !st.workspaces.contains_key(id) {
            anyhow::bail!("workspace not found: {id}");
        }
        if let Some(target) = before_id
            && !st.workspaces.contains_key(target)
        {
            anyhow::bail!("anchor workspace not found: {target}");
        }
        st.order.retain(|x| x != id);
        if let Some(target) = before_id
            && let Some(pos) = st.order.iter().position(|x| x == target)
        {
            st.order.insert(pos, id.to_string());
        } else {
            st.order.push(id.to_string());
        }
        let order = st.order.clone();
        self.persist_and_notify(&st)?;
        Ok(order)
    }

    pub fn set_session_archived(
        &self,
        ws_id: &str,
        session_id: &str,
        archived: bool,
    ) -> anyhow::Result<WorkspaceRecord> {
        let mut st = self.state.write();
        let rec = st
            .workspaces
            .get_mut(ws_id)
            .ok_or_else(|| anyhow::anyhow!("workspace not found: {ws_id}"))?;
        if archived {
            if !rec.archived_session_ids.iter().any(|s| s == session_id) {
                rec.archived_session_ids.push(session_id.to_string());
            }
        } else {
            rec.archived_session_ids.retain(|s| s != session_id);
        }
        rec.updated_at = now_millis();
        let cloned = rec.clone();
        self.persist_and_notify(&st)?;
        Ok(cloned)
    }

    pub fn set_session_pinned(
        &self,
        ws_id: &str,
        session_id: &str,
        pinned: bool,
    ) -> anyhow::Result<WorkspaceRecord> {
        let mut st = self.state.write();
        let rec = st
            .workspaces
            .get_mut(ws_id)
            .ok_or_else(|| anyhow::anyhow!("workspace not found: {ws_id}"))?;
        if pinned {
            if !rec.pinned_session_ids.iter().any(|s| s == session_id) {
                rec.pinned_session_ids.push(session_id.to_string());
            }
        } else {
            rec.pinned_session_ids.retain(|s| s != session_id);
        }
        rec.updated_at = now_millis();
        let cloned = rec.clone();
        self.persist_and_notify(&st)?;
        Ok(cloned)
    }

    pub fn insert_session_before(
        &self,
        ws_id: &str,
        session_id: &str,
        before_session_id: Option<&str>,
    ) -> anyhow::Result<WorkspaceRecord> {
        let mut st = self.state.write();
        let rec = st
            .workspaces
            .get_mut(ws_id)
            .ok_or_else(|| anyhow::anyhow!("workspace not found: {ws_id}"))?;
        if let Some(target) = before_session_id
            && target == session_id
        {
            anyhow::bail!("cannot insert session before itself: {session_id}");
        }
        rec.session_order.retain(|s| s != session_id);
        if let Some(target) = before_session_id {
            if let Some(pos) = rec.session_order.iter().position(|s| s == target) {
                rec.session_order.insert(pos, session_id.to_string());
            } else {
                rec.session_order.push(session_id.to_string());
                rec.session_order.push(target.to_string());
            }
        } else {
            rec.session_order.push(session_id.to_string());
        }
        rec.updated_at = now_millis();
        let cloned = rec.clone();
        self.persist_and_notify(&st)?;
        Ok(cloned)
    }
}

pub struct WorkspacePlugin;
impl Plugin for WorkspacePlugin {
    fn name(&self) -> &'static str {
        "workspace"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            WorkspaceRegistryService::new(ctx);
            Ok(())
        })
    }
}

// ── 3. SessionProjectionCachePlugin ─────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionProjectionSummary {
    pub session_id: String,
    pub cwd: Option<String>,
    pub title: Option<String>,
    pub turn_count: u64,
    pub step_count: u64,
    pub last_activity_at: u64,
}

const PROJ_DOMAIN: &str = "session_projcache";

pub struct SessionProjectionCacheService {
    ctx: Context,
    cache: RwLock<HashMap<String, SessionProjectionSummary>>,
}

impl SessionProjectionCacheService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            cache: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("sessionProjectionCache", Arc::clone(&svc));
        svc
    }

    pub fn get(&self, session_id: &str) -> Option<SessionProjectionSummary> {
        if let Some(hit) = self.cache.read().get(session_id).cloned() {
            return Some(hit);
        }
        let disk = self
            .ctx
            .get::<StorageJsonService>()
            .and_then(|s| s.read_record::<SessionProjectionSummary>(PROJ_DOMAIN, session_id).ok().flatten());
        if let Some(ref d) = disk {
            self.cache.write().insert(session_id.to_string(), d.clone());
        }
        disk
    }

    pub fn set_title(&self, session_id: &str, title: String) {
        let mut map = self.cache.write();
        let entry = map
            .entry(session_id.to_string())
            .or_insert_with(|| SessionProjectionSummary {
                session_id: session_id.to_string(),
                cwd: None,
                title: None,
                turn_count: 0,
                step_count: 0,
                last_activity_at: now_millis(),
            });
        entry.title = Some(title);
        if let Some(s) = self.ctx.get::<StorageJsonService>() {
            let _ = s.write_record(PROJ_DOMAIN, session_id, entry);
        }
    }

    fn record_created(&self, ev: &SessionCreatedEvent) {
        let sid = ev.session.id().as_str().to_string();
        let sum = SessionProjectionSummary {
            session_id: sid.clone(),
            cwd: ev.session.header().cwd.clone(),
            title: None,
            turn_count: 0,
            step_count: 0,
            last_activity_at: ev.session.header().created_at,
        };
        self.cache.write().insert(sid.clone(), sum.clone());
        if let Some(s) = self.ctx.get::<StorageJsonService>() {
            let _ = s.write_record(PROJ_DOMAIN, &sid, &sum);
        }
    }

    fn record_event(&self, ev: &SessionEventNotification) {
        let sid = ev.session.id().as_str().to_string();
        let mut map = self.cache.write();
        let entry = map.entry(sid.clone()).or_insert_with(|| SessionProjectionSummary {
            session_id: sid.clone(),
            cwd: ev.session.header().cwd.clone(),
            title: None,
            turn_count: 0,
            step_count: 0,
            last_activity_at: ev.event.time,
        });
        entry.last_activity_at = entry.last_activity_at.max(ev.event.time);
        match &ev.event.payload {
            SessionEventData::TurnStart { .. } => entry.turn_count += 1,
            SessionEventData::StepStart { .. } => entry.step_count += 1,
            SessionEventData::SessionTitle { title, .. } => {
                entry.title = Some(title.clone());
            }
            _ => {}
        }
        if let Some(s) = self.ctx.get::<StorageJsonService>() {
            let _ = s.write_record(PROJ_DOMAIN, &sid, entry);
        }
    }
}

pub struct SessionProjectionCachePlugin;
impl Plugin for SessionProjectionCachePlugin {
    fn name(&self) -> &'static str {
        "session-projection-cache"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = SessionProjectionCacheService::new(ctx);
            let s1 = Arc::clone(&svc);
            let d1 = ctx.on_emit::<SessionCreatedEvent, _>("session/created", move |ev| {
                s1.record_created(ev);
            });
            let s2 = svc;
            let d2 = ctx.on_emit::<SessionEventNotification, _>("session/event", move |ev| {
                s2.record_event(ev);
            });
            ctx.fiber().add_disposer(d1);
            ctx.fiber().add_disposer(d2);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn workspace_registry_persists_across_reload() {
        let dir = std::env::temp_dir().join(format!("dsh_store_test_{}", uuid::Uuid::new_v4()));
        let ws_dir = dir.join("proj");
        std::fs::create_dir_all(&ws_dir).unwrap();

        let ctx1 = Context::root();
        StorageJsonService::new(&ctx1, Some(dir.join("storages")));
        let reg1 = WorkspaceRegistryService::new(&ctx1);
        let (created, is_new) = reg1
            .create(&ws_dir.to_string_lossy(), Some("My Project"))
            .unwrap();
        assert!(is_new);
        reg1.set_session_pinned(&created.id, "s1", true).unwrap();
        reg1.set_session_archived(&created.id, "s2", true).unwrap();

        let ctx2 = Context::root();
        StorageJsonService::new(&ctx2, Some(dir.join("storages")));
        let reg2 = WorkspaceRegistryService::new(&ctx2);
        let list = reg2.list();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].title, "My Project");
        assert_eq!(list[0].pinned_session_ids, vec!["s1"]);
        assert_eq!(list[0].archived_session_ids, vec!["s2"]);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
