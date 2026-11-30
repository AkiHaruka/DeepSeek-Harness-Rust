//! `SessionStore` (`ctx.sessions`) and `SessionPersistence` seam.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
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

    /// Release any per-session in-memory backend state (e.g. file leases, pending buffers)
    /// after the session has been flushed and is being evicted from `SessionStore`.
    fn release<'a>(&'a self, _id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Lightweight readiness check for `/readyz` (e.g. database connectivity).
    fn check_ready(&self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Periodic non-destructive maintenance hook (e.g. SQLite WAL checkpoint + optimize).
    fn maintain(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

pub type SessionPin = Arc<dyn Fn(&SessionId) -> bool + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvictOutcome {
    Evicted,
    Pinned(&'static str),
    InUse,
    NotResident,
}

#[derive(Debug, Clone)]
pub struct ResidencyConfig {
    pub idle_ttl: Duration,
    pub reaper_interval: Duration,
    pub max_resident: Option<usize>,
}

impl Default for ResidencyConfig {
    fn default() -> Self {
        Self {
            idle_ttl: Duration::from_secs(900),
            reaper_interval: Duration::from_secs(60),
            max_resident: None,
        }
    }
}

impl ResidencyConfig {
    pub fn disabled() -> Self {
        Self {
            idle_ttl: Duration::ZERO,
            reaper_interval: Duration::from_secs(60),
            max_resident: None,
        }
    }

    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(raw) = std::env::var("DSH_SESSION_IDLE_TTL_SECS")
            && let Ok(secs) = raw.trim().parse::<u64>()
        {
            cfg.idle_ttl = Duration::from_secs(secs);
        }
        if let Ok(raw) = std::env::var("DSH_SESSION_REAPER_INTERVAL_SECS")
            && let Ok(secs) = raw.trim().parse::<u64>()
            && secs > 0
        {
            cfg.reaper_interval = Duration::from_secs(secs);
        }
        if let Ok(raw) = std::env::var("DSH_SESSION_MAX_RESIDENT")
            && let Ok(max) = raw.trim().parse::<usize>()
            && max > 0
        {
            cfg.max_resident = Some(max);
        }
        cfg
    }
}

pub struct SessionStore {
    ctx: Context,
    state: RwLock<StoreState>,
    persistence: RwLock<Option<Arc<dyn SessionPersistence>>>,
    pins: RwLock<indexmap::IndexMap<u64, (&'static str, SessionPin)>>,
    next_pin_id: AtomicU64,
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
            pins: RwLock::new(indexmap::IndexMap::new()),
            next_pin_id: AtomicU64::new(1),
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
                existing.touch();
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
        let sess = self.state.read().sessions.get(id).cloned()?;
        sess.touch();
        Some(sess)
    }

    pub fn list(&self) -> Vec<Arc<Session>> {
        self.state.read().sessions.values().cloned().collect()
    }

    pub fn resident_count(&self) -> usize {
        self.state.read().sessions.len()
    }

    pub fn register_pin(&self, label: &'static str, pin: SessionPin) -> Disposer {
        let id = self.next_pin_id.fetch_add(1, Ordering::Relaxed);
        self.pins.write().insert(id, (label, pin));
        let ctx = self.ctx.clone();
        Disposer::new(move || {
            if let Some(store) = ctx.get::<SessionStore>() {
                store.pins.write().swap_remove(&id);
            }
        })
    }

    pub fn is_pinned(&self, id: &SessionId) -> Option<&'static str> {
        let snapshot: Vec<(&'static str, SessionPin)> = self
            .pins
            .read()
            .values()
            .map(|(l, p)| (*l, Arc::clone(p)))
            .collect();
        for (label, pin) in snapshot {
            if pin(id) {
                return Some(label);
            }
        }
        None
    }

    /// Flush and evict a single idle, unpinned session from in-memory residency.
    /// Emits `"session/disposed"` if the session was removed.
    pub async fn evict(&self, id: &SessionId) -> anyhow::Result<EvictOutcome> {
        {
            let state = self.state.read();
            let Some(sess) = state.sessions.get(id) else {
                return Ok(EvictOutcome::NotResident);
            };
            if Arc::strong_count(sess) > 1 {
                return Ok(EvictOutcome::InUse);
            }
        }
        if let Some(label) = self.is_pinned(id) {
            return Ok(EvictOutcome::Pinned(label));
        }
        self.flush(id).await?;
        if let Some(backend) = self.persistence() {
            backend.release(id).await?;
        }
        if let Some(label) = self.is_pinned(id) {
            return Ok(EvictOutcome::Pinned(label));
        }
        let removed = {
            let mut state = self.state.write();
            let Some(sess) = state.sessions.get(id) else {
                return Ok(EvictOutcome::NotResident);
            };
            if Arc::strong_count(sess) > 1 {
                return Ok(EvictOutcome::InUse);
            }
            state.sessions.swap_remove(id)
        };
        if removed.is_some() {
            self.ctx.emit(
                "session/disposed",
                &SessionDisposedEvent {
                    session_id: id.clone(),
                },
            );
            Ok(EvictOutcome::Evicted)
        } else {
            Ok(EvictOutcome::NotResident)
        }
    }

    /// Evict sessions that have been idle longer than `config.idle_ttl`,
    /// and optionally trim oldest unpinned sessions above `config.max_resident`.
    pub async fn evict_idle(&self, config: &ResidencyConfig) -> usize {
        let ttl_ms = config.idle_ttl.as_millis() as u64;
        let mut candidates: Vec<(SessionId, u64)> = {
            let state = self.state.read();
            state
                .sessions
                .iter()
                .map(|(id, sess)| (id.clone(), sess.idle_ms()))
                .collect()
        };
        candidates.sort_by(|a, b| b.1.cmp(&a.1));

        let mut evicted = 0usize;
        if ttl_ms > 0 {
            for (id, idle) in &candidates {
                if *idle < ttl_ms {
                    continue;
                }
                if matches!(self.evict(id).await, Ok(EvictOutcome::Evicted)) {
                    evicted += 1;
                }
            }
        }
        if let Some(max) = config.max_resident {
            for (id, _) in &candidates {
                if self.resident_count() <= max {
                    break;
                }
                if matches!(self.evict(id).await, Ok(EvictOutcome::Evicted)) {
                    evicted += 1;
                }
            }
        }
        evicted
    }

    /// Spawn a background idle-session reaper bound to `self.ctx`.
    pub fn spawn_reaper(self: &Arc<Self>, config: ResidencyConfig) -> Disposer {
        if config.idle_ttl.is_zero() && config.max_resident.is_none() {
            return Disposer::new(|| {});
        }
        let interval = if config.reaper_interval.is_zero() {
            Duration::from_secs(60)
        } else {
            config.reaper_interval
        };
        let stopped = Arc::new((AtomicBool::new(false), tokio::sync::Notify::new()));
        let stopped_task = Arc::clone(&stopped);
        let store = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = stopped_task.1.notified(), if stopped_task.0.load(Ordering::Acquire) => break,
                    _ = ticker.tick() => {
                        if stopped_task.0.load(Ordering::Acquire) {
                            break;
                        }
                        let _ = store.evict_idle(&config).await;
                    }
                }
            }
        });
        Disposer::new(move || {
            stopped.0.store(true, Ordering::Release);
            stopped.1.notify_waiters();
        })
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

    #[tokio::test]
    async fn idle_eviction_flushes_disposes_and_respects_pins_and_in_use() {
        struct InMemoryBackend {
            saved: parking_lot::Mutex<HashMap<SessionId, (SessionHeader, Vec<SessionEvent>)>>,
            released: parking_lot::Mutex<Vec<SessionId>>,
        }

        impl SessionPersistence for InMemoryBackend {
            fn open<'a>(
                &'a self,
                id: &'a SessionId,
                _cwd: Option<&'a str>,
            ) -> BoxFuture<'a, anyhow::Result<OpenedSession>> {
                let id = id.clone();
                Box::pin(async move { Ok(self.saved.lock().get(&id).cloned()) })
            }

            fn flush<'a>(&'a self, _id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
                Box::pin(async { Ok(()) })
            }

            fn release<'a>(&'a self, id: &'a SessionId) -> BoxFuture<'a, anyhow::Result<()>> {
                let id = id.clone();
                Box::pin(async move {
                    self.released.lock().push(id);
                    Ok(())
                })
            }
        }

        let ctx = Context::root();
        let store = SessionStore::new(ctx.clone());
        let backend = Arc::new(InMemoryBackend {
            saved: parking_lot::Mutex::new(HashMap::new()),
            released: parking_lot::Mutex::new(Vec::new()),
        });
        store.set_persistence(backend.clone());

        let disposed = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let disposed_obs = Arc::clone(&disposed);
        ctx.on_emit::<SessionDisposedEvent, _>("session/disposed", move |ev| {
            disposed_obs.lock().push(ev.session_id.clone());
        });

        let sid = SessionId::new("idle-1");
        let sess = store.create(sid.clone(), SessionHeaderMeta::default()).unwrap();
        let ev = sess.append(SessionEventData::TurnStart { turn: 1 }, None, None).unwrap();
        backend
            .saved
            .lock()
            .insert(sid.clone(), (sess.header().clone(), vec![ev]));

        // While caller holds `sess` (`Arc::strong_count > 1`), eviction refuses with `InUse`.
        assert_eq!(store.evict(&sid).await.unwrap(), EvictOutcome::InUse);
        drop(sess);

        // Pin blocks eviction.
        let pin_id = sid.clone();
        let pin_disp = store.register_pin("active-turn", Arc::new(move |id| id == &pin_id));
        assert_eq!(
            store.evict(&sid).await.unwrap(),
            EvictOutcome::Pinned("active-turn")
        );
        pin_disp.dispose();

        // Now eviction succeeds, releases backend state, and emits `session/disposed`.
        assert_eq!(store.evict(&sid).await.unwrap(), EvictOutcome::Evicted);
        assert_eq!(store.resident_count(), 0);
        assert_eq!(*disposed.lock(), vec![sid.clone()]);
        assert_eq!(*backend.released.lock(), vec![sid.clone()]);

        // Resuming restores from backend with identical events.
        let resumed = store.resume(&sid, None).await.unwrap();
        assert_eq!(resumed.seq(), 1);
        assert_eq!(store.resident_count(), 1);
        ctx.dispose();
    }
}
