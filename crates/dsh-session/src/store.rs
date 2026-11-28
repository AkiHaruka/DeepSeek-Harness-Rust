//! `SessionStore` (`ctx.sessions`) and `SessionPersistence` seam.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_util::{now_millis, SessionId};
use parking_lot::RwLock;

use crate::session::Session;
use crate::types::{SessionEvent, SessionHeader, SessionHeaderMeta, SESSION_FORMAT_VERSION};

#[derive(Clone)]
pub struct SessionCreatedEvent {
    pub session: Arc<Session>,
}

#[derive(Clone)]
pub struct SessionEventNotification {
    pub session: Arc<Session>,
    pub event: SessionEvent,
}

#[derive(Clone)]
pub struct SessionDisposedEvent {
    pub session_id: SessionId,
}

pub type OpenedSession = Option<(SessionHeader, Vec<SessionEvent>)>;

/// Persistence backend seam (implemented by `dsh-session-persistence-jsonl`, SQLite, etc.).
pub trait SessionPersistence: Send + Sync + 'static {
    fn open<'a>(
        &'a self,
        id: &'a SessionId,
        cwd: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<OpenedSession>>;

    fn flush<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>>;

    fn list_headers<'a>(&'a self) -> BoxFuture<'a, anyhow::Result<Vec<SessionHeader>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

pub struct SessionStore {
    ctx: Context,
    sessions: RwLock<HashMap<SessionId, Arc<Session>>>,
    order: RwLock<Vec<SessionId>>,
    persistence: RwLock<Option<Arc<dyn SessionPersistence>>>,
}

impl SessionStore {
    pub fn new(ctx: Context) -> Arc<Self> {
        let store = Arc::new(Self {
            ctx: ctx.clone(),
            sessions: RwLock::new(HashMap::new()),
            order: RwLock::new(Vec::new()),
            persistence: RwLock::new(None),
        });
        ctx.provide_named("sessions", Arc::clone(&store));
        store
    }

    pub fn set_persistence(&self, backend: Arc<dyn SessionPersistence>) {
        *self.persistence.write() = Some(backend);
    }

    pub fn persistence(&self) -> Option<Arc<dyn SessionPersistence>> {
        self.persistence.read().clone()
    }

    pub fn create(&self, id: SessionId, meta: SessionHeaderMeta) -> anyhow::Result<Arc<Session>> {
        self.create_with_seed(id, meta, Vec::new())
    }

    pub fn create_with_seed(
        &self,
        id: SessionId,
        meta: SessionHeaderMeta,
        seed: Vec<SessionEvent>,
    ) -> anyhow::Result<Arc<Session>> {
        if self.sessions.read().contains_key(&id) {
            anyhow::bail!("session {:?} already exists in store", id.as_str());
        }
        let header = SessionHeader {
            version: SESSION_FORMAT_VERSION,
            id: id.clone(),
            created_at: meta.created_at.unwrap_or_else(now_millis),
            cwd: meta.cwd,
            parent_session: meta.parent_session,
            is_seeded: meta.is_seeded,
            origin: meta.origin,
            delegation_depth: meta.delegation_depth.or(Some(0)),
            agent_preset: meta.agent_preset,
        };
        let session = Arc::new(Session::new(header, seed, Some(self.ctx.clone())));
        {
            self.sessions.write().insert(id.clone(), Arc::clone(&session));
            self.order.write().push(id);
        }
        self.ctx.emit(
            "session/created",
            &SessionCreatedEvent {
                session: Arc::clone(&session),
            },
        );
        Ok(session)
    }

    pub async fn resume(&self, id: &SessionId, cwd: Option<&str>) -> anyhow::Result<Arc<Session>> {
        if let Some(existing) = self.get(id) {
            return Ok(existing);
        }
        let backend = self
            .persistence
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("no session persistence backend configured"))?;
        let (header, events) = backend
            .open(id, cwd)
            .await?
            .ok_or_else(|| anyhow::anyhow!("session {:?} not found", id.as_str()))?;
        let session = Arc::new(Session::new(header, events, Some(self.ctx.clone())));
        {
            self.sessions.write().insert(id.clone(), Arc::clone(&session));
            self.order.write().push(id.clone());
        }
        self.ctx.emit(
            "session/created",
            &SessionCreatedEvent {
                session: Arc::clone(&session),
            },
        );
        Ok(session)
    }

    pub fn get(&self, id: &SessionId) -> Option<Arc<Session>> {
        self.sessions.read().get(id).cloned()
    }

    pub fn list(&self) -> Vec<Arc<Session>> {
        let map = self.sessions.read();
        self.order
            .read()
            .iter()
            .filter_map(|id| map.get(id).cloned())
            .collect()
    }

    pub async fn flush(&self, id: &SessionId) -> anyhow::Result<()> {
        let backend = self.persistence.read().clone();
        if let Some(b) = backend {
            b.flush(id).await?;
        }
        Ok(())
    }

    pub async fn list_persisted_headers(&self) -> anyhow::Result<Vec<SessionHeader>> {
        let backend = self.persistence.read().clone();
        match backend {
            Some(b) => b.list_headers().await,
            None => Ok(Vec::new()),
        }
    }
}

pub struct SessionPlugin;

impl Plugin for SessionPlugin {
    fn name(&self) -> &'static str {
        "session"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            SessionStore::new(ctx.clone());
            Ok(())
        })
    }
}
