//! `SessionStore` (`ctx.sessions`) and `SessionPersistence` seam.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_util::{now_millis, SessionId};
use parking_lot::RwLock;
use tokio::sync::OnceCell;

use crate::session::Session;
use crate::types::{SessionEvent, SessionHeader, SessionHeaderMeta, SESSION_FORMAT_VERSION};

#[derive(Clone)]
pub struct SessionCreatedEvent {
    pub session: Arc<Session>,
}

impl SessionCreatedEvent {
    /// Events already present when the Session was created or resumed.
    pub fn seed_events(&self) -> Vec<SessionEvent> {
        self.session.seed_events()
    }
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

#[derive(Debug, Clone)]
pub struct PersistedSessionSnapshot {
    pub header: SessionHeader,
    pub revision: String,
}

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

    fn list_snapshots<'a>(
        &'a self,
    ) -> BoxFuture<'a, anyhow::Result<Vec<PersistedSessionSnapshot>>> {
        Box::pin(async move {
            let headers = self.list_headers().await?;
            Ok(headers
                .into_iter()
                .map(|header| PersistedSessionSnapshot {
                    header,
                    revision: String::new(),
                })
                .collect())
        })
    }
}

pub struct SessionStore {
    ctx: Context,
    state: RwLock<StoreState>,
    persistence: RwLock<Option<Arc<dyn SessionPersistence>>>,
}

type Recovery = OnceCell<Result<Arc<Session>, Arc<anyhow::Error>>>;

#[derive(Default)]
struct StoreState {
    sessions: indexmap::IndexMap<SessionId, Arc<Session>>,
    recovering: HashMap<SessionId, Arc<Recovery>>,
}

struct RecoveryTicket<'a> {
    state: &'a RwLock<StoreState>,
    id: &'a SessionId,
    recovery: Arc<Recovery>,
}

impl Drop for RecoveryTicket<'_> {
    fn drop(&mut self) {
        let mut state = self.state.write();
        // The map and this final ticket are the only two owners.
        if Arc::strong_count(&self.recovery) == 2 {
            state.recovering.remove(self.id);
        }
    }
}

impl SessionStore {
    pub fn new(ctx: Context) -> Arc<Self> {
        let store = Arc::new(Self {
            ctx: ctx.clone(),
            state: RwLock::new(StoreState::default()),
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
        let session = Arc::new(Session::new_with_publication(header, seed, Some(self.ctx.clone()), false));
        {
            let mut state = self.state.write();
            if state.sessions.contains_key(&id) || state.recovering.contains_key(&id) {
                anyhow::bail!("session {:?} already exists or is being recovered", id.as_str());
            }
            state.sessions.insert(id, Arc::clone(&session));
        }
        self.publish_created(&session);
        Ok(session)
    }

    fn publish_created(&self, session: &Arc<Session>) {
        self.ctx.emit(
            "session/created",
            &SessionCreatedEvent {
                session: Arc::clone(session),
            },
        );
        session.enable_publication();
    }

    pub async fn resume(&self, id: &SessionId, cwd: Option<&str>) -> anyhow::Result<Arc<Session>> {
        let ticket = {
            let mut state = self.state.write();
            if let Some(existing) = state.sessions.get(id) {
                return Ok(Arc::clone(existing));
            }
            let recovery = Arc::clone(state.recovering.entry(id.clone()).or_default());
            RecoveryTicket { state: &self.state, id, recovery }
        };
        ticket.recovery.get_or_init(|| async {
            self.recover(id, cwd).await.map_err(Arc::new)
        }).await.clone().map_err(anyhow::Error::msg)
    }

    async fn recover(&self, id: &SessionId, cwd: Option<&str>) -> anyhow::Result<Arc<Session>> {
        let backend = self
            .persistence
            .read()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("no session persistence backend configured"))?;
        let (header, events) = backend
            .open(id, cwd)
            .await?
            .ok_or_else(|| anyhow::anyhow!("session {:?} not found", id.as_str()))?;
        if &header.id != id {
            anyhow::bail!("persistence returned a different session ID");
        }
        let session = Arc::new(Session::new_with_publication(header, events, Some(self.ctx.clone()), false));
        self.state.write().sessions.insert(id.clone(), Arc::clone(&session));
        self.publish_created(&session);
        Ok(session)
    }

    pub fn get(&self, id: &SessionId) -> Option<Arc<Session>> {
        self.state.read().sessions.get(id).cloned()
    }

    pub fn list(&self) -> Vec<Arc<Session>> {
        self.state.read().sessions.values().cloned().collect()
    }

    pub async fn flush(&self, id: &SessionId) -> anyhow::Result<()> {
        let backend = self.persistence.read().clone();
        if let Some(b) = backend {
            if let Some(session) = self.get(id) {
                session.wait_for_publication(session.seq()).await;
            }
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

    pub async fn list_persisted_snapshots(&self) -> anyhow::Result<Vec<PersistedSessionSnapshot>> {
        let backend = self.persistence.read().clone();
        match backend {
            Some(b) => b.list_snapshots().await,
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    use super::*;
    use crate::SessionEventData;

    struct BlockingBackend {
        opens: AtomicUsize,
        started: Notify,
        release: Notify,
    }

    impl SessionPersistence for BlockingBackend {
        fn open<'a>(
            &'a self,
            id: &'a SessionId,
            _cwd: Option<&'a str>,
        ) -> BoxFuture<'a, anyhow::Result<OpenedSession>> {
            Box::pin(async move {
                self.opens.fetch_add(1, Ordering::Relaxed);
                self.started.notify_one();
                self.release.notified().await;
                Ok(Some((
                    SessionHeader {
                        version: SESSION_FORMAT_VERSION,
                        id: id.clone(),
                        created_at: 1,
                        cwd: None,
                        parent_session: None,
                        is_seeded: false,
                        origin: None,
                        delegation_depth: None,
                        agent_preset: None,
                    },
                    Vec::new(),
                )))
            })
        }

        fn flush<'a>(&'a self, _id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn concurrent_recoveries_share_one_session_and_block_conflicting_create() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let backend = Arc::new(BlockingBackend {
            opens: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
        });
        store.set_persistence(backend.clone());
        let created = Arc::new(AtomicUsize::new(0));
        let observed = created.clone();
        ctx.on_emit("session/created", move |_: &SessionCreatedEvent| {
            observed.fetch_add(1, Ordering::Relaxed);
        });
        let id = SessionId::new("shared");
        let drive = async {
            backend.started.notified().await;
            assert!(store.create(id.clone(), SessionHeaderMeta::default()).is_err());
            backend.release.notify_one();
        };
        let (first, second, ()) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            async { tokio::join!(store.resume(&id, None), store.resume(&id, None), drive) },
        )
        .await
        .expect("recoveries should settle");
        assert!(Arc::ptr_eq(&first.unwrap(), &second.unwrap()));
        assert_eq!(backend.opens.load(Ordering::Relaxed), 1);
        assert_eq!(created.load(Ordering::Relaxed), 1);
        assert_eq!(store.list().len(), 1);
        ctx.dispose();
    }

    #[test]
    fn publication_orders_created_and_reentrant_appends_for_all_listeners() {
        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        ctx.on_emit("session/created", |ev: &SessionCreatedEvent| {
            ev.session.append(SessionEventData::TurnStart { turn: 1 }, None, None).unwrap();
        });
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let created = seen.clone();
        ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
            created.lock().push(("create", ev.seed_events().len() as u64));
        });
        ctx.on_emit("session/event", |ev: &SessionEventNotification| {
            if ev.event.seq.as_u64() == 0 {
                ev.session.append(SessionEventData::TurnStart { turn: 2 }, None, None).unwrap();
            }
        });
        let events = seen.clone();
        ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
            events.lock().push(("event", ev.event.seq.as_u64()));
        });

        store.create(SessionId::new("ordered"), SessionHeaderMeta::default()).unwrap();
        assert_eq!(*seen.lock(), [("create", 0), ("event", 0), ("event", 1)]);
        ctx.dispose();
    }
}
