//! Reactive synchronous session-projection registry (`ctx.sessionProjections`)
//! aligned with `@deepseek-ai/dsh-session-projection`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_session::{
    Session, SessionCreatedEvent, SessionDisposedEvent, SessionEvent, SessionEventNotification,
    SessionHeader, SessionStore,
};
use dsh_util::SessionId;
use indexmap::IndexMap;
use parking_lot::RwLock;
use serde_json::{Map, Value};

/// Pure synchronous fold definition over committed `SessionEvent`s.
pub trait ProjectionDefinition: Send + Sync + 'static {
    fn key(&self) -> &'static str;

    fn state_version(&self) -> u32 {
        1
    }

    /// Whether summary endpoints include this unit's client view (default: true).
    fn summary(&self) -> bool {
        true
    }

    fn init(&self, header: &SessionHeader, inherited_event_count: u64) -> Value;

    /// Transition previous state with one committed event.
    /// Return `Some(next_state)` when changed, or `None` when unchanged to suppress work.
    fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value>;

    /// Project internal state to client wire JSON; return `None` for host-only projections.
    fn view(&self, state: &Value) -> Option<Value> {
        Some(state.clone())
    }

    /// Validate a client-facing view before returning or publishing it.
    /// Definitions without a wire schema keep the historical pass-through behavior.
    fn validate_view(&self, _view: &Value) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectionViewError {
    pub key: &'static str,
    pub message: String,
}

impl std::fmt::Display for ProjectionViewError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "session projection {:?} view is invalid: {}", self.key, self.message)
    }
}

impl std::error::Error for ProjectionViewError {}

#[derive(Clone, Debug)]
struct CachedCell {
    state_version: u32,
    as_of_seq: u64,
    state: Value,
    last_view: Option<Value>,
}

struct RegisteredUnit {
    def: Arc<dyn ProjectionDefinition>,
    refs: usize,
}

#[derive(Clone, Debug)]
pub struct ProjectionCheckpoint {
    pub key: String,
    pub state_version: u32,
    pub as_of_seq: u64,
    pub state: Value,
}

#[derive(Clone, Debug)]
pub struct ProjectionChangeNotification {
    pub session_id: SessionId,
    pub key: String,
    pub value: Value,
    pub seq: u64,
}

#[derive(Clone, Debug)]
pub struct ProjectionSnapshot {
    pub as_of_seq: u64,
    pub values: Map<String, Value>,
}

#[derive(Clone, Debug)]
pub struct ProjectionEventChange {
    pub key: String,
    pub val: Value,
}

pub type ProjectionEventChangeListener =
    Arc<dyn Fn(&Session, &[ProjectionEventChange], u64) + Send + Sync>;

/// A retained reader remains usable after its registration is released.
pub struct ProjectionHandle {
    ctx: Context,
    def: Arc<dyn ProjectionDefinition>,
}

impl ProjectionHandle {
    pub fn state_of(&self, session: &Session) -> Option<Value> {
        self.ctx
            .get::<SessionProjectionRegistry>()
            .map(|registry| registry.ensure_cell(session, &self.def).state)
    }
}

/// Shared registry driving all registered `ProjectionDefinition`s over live sessions.
pub struct SessionProjectionRegistry {
    ctx: Context,
    units: RwLock<IndexMap<&'static str, RegisteredUnit>>,
    /// `(session_id, projection_key) -> cached folded cell`
    cells: RwLock<HashMap<(SessionId, &'static str), CachedCell>>,
    event_listeners: RwLock<IndexMap<u64, ProjectionEventChangeListener>>,
    next_listener_id: AtomicU64,
}

impl SessionProjectionRegistry {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let reg = Arc::new(Self {
            ctx: ctx.clone(),
            units: RwLock::new(IndexMap::new()),
            cells: RwLock::new(HashMap::new()),
            event_listeners: RwLock::new(IndexMap::new()),
            next_listener_id: AtomicU64::new(1),
        });
        ctx.provide_named("sessionProjections", Arc::clone(&reg));

        let r1 = Arc::clone(&reg);
        let d1 = ctx.on_emit("session/created", move |ev: &SessionCreatedEvent| {
            r1.sync_session(&ev.session);
        });

        let r2 = Arc::clone(&reg);
        let d2 = ctx.on_emit("session/event", move |ev: &SessionEventNotification| {
            r2.apply_event(&ev.session, &ev.event);
        });

        let r3 = Arc::clone(&reg);
        let d3 = ctx.on_emit("session/disposed", move |ev: &SessionDisposedEvent| {
            r3.drop_session(&ev.session_id);
        });

        ctx.fiber().add_disposer(d1);
        ctx.fiber().add_disposer(d2);
        ctx.fiber().add_disposer(d3);
        reg
    }

    /// Register one projection unit and eagerly fold any already-open sessions.
    pub fn register(&self, def: Arc<dyn ProjectionDefinition>) -> anyhow::Result<Disposer> {
        self.register_with_handle(def).map(|(_, disposer)| disposer)
    }

    /// Register a projection and retain a reader that survives final release.
    pub fn register_with_handle(
        &self,
        def: Arc<dyn ProjectionDefinition>,
    ) -> anyhow::Result<(ProjectionHandle, Disposer)> {
        let key = def.key();
        let shared_def = {
            let mut units = self.units.write();
            if let Some(unit) = units.get_mut(key) {
                unit.refs += 1;
                Arc::clone(&unit.def)
            } else {
                units.insert(
                    key,
                    RegisteredUnit {
                        def: Arc::clone(&def),
                        refs: 1,
                    },
                );
                def
            }
        };

        if let Some(store) = self.ctx.get::<SessionStore>() {
            for session in store.list() {
                self.ensure_cell(&session, &shared_def);
            }
        }

        let ctx = self.ctx.clone();
        let handle = ProjectionHandle {
            ctx: ctx.clone(),
            def: shared_def,
        };
        let disposer = Disposer::new(move || {
            if let Some(reg) = ctx.get::<SessionProjectionRegistry>() {
                let mut units = reg.units.write();
                if let Some(unit) = units.get_mut(key) {
                    unit.refs -= 1;
                    if unit.refs == 0 {
                        units.shift_remove(key);
                    }
                }
            }
        });
        Ok((handle, disposer))
    }

    pub fn on_event_changed(&self, listener: ProjectionEventChangeListener) -> Disposer {
        let id = self.next_listener_id.fetch_add(1, Ordering::Relaxed);
        self.event_listeners.write().insert(id, listener);
        let registry = self.ctx.get::<SessionProjectionRegistry>();
        Disposer::new(move || {
            if let Some(registry) = registry {
                registry.event_listeners.write().shift_remove(&id);
            }
        })
    }

    pub fn summary_keys(&self) -> Vec<&'static str> {
        self.units
            .read()
            .iter()
            .filter(|(_, unit)| unit.def.summary())
            .map(|(k, _)| *k)
            .collect()
    }

    pub fn state_of(&self, session: &Session, key: &str) -> Option<Value> {
        let def = { self.units.read().get(key).map(|unit| Arc::clone(&unit.def)) }?;
        let cell = self.ensure_cell(session, &def);
        Some(cell.state)
    }

    pub fn view_of(
        &self,
        session: &Session,
        key: &str,
    ) -> Result<Option<Value>, ProjectionViewError> {
        let Some(def) = self.units.read().get(key).map(|unit| Arc::clone(&unit.def)) else {
            return Ok(None);
        };
        let cell = self.ensure_cell(session, &def);
        let Some(view) = cell.last_view else {
            return Ok(None);
        };
        def.validate_view(&view).map_err(|message| ProjectionViewError {
            key: def.key(),
            message,
        })?;
        Ok(Some(view))
    }

    /// Take a consistent snapshot across selected projection keys (or all when `keys` is None).
    pub fn snapshot(&self, session: &Session, keys: Option<&[&str]>) -> ProjectionSnapshot {
        let units: Vec<Arc<dyn ProjectionDefinition>> =
            self.units
                .read()
                .values()
                .map(|unit| Arc::clone(&unit.def))
                .collect();
        let mut values = Map::new();
        let mut min_seq: Option<u64> = None;

        for def in units {
            let k = def.key();
            if let Some(filter) = keys
                && !filter.contains(&k)
            {
                continue;
            }
            let cell = self.ensure_cell(session, &def);
            min_seq = Some(match min_seq {
                Some(m) => m.min(cell.as_of_seq),
                None => cell.as_of_seq,
            });
            if let Some(v) = cell.last_view {
                values.insert(k.to_string(), v);
            }
        }

        ProjectionSnapshot {
            as_of_seq: min_seq.unwrap_or_else(|| session.seq()),
            values,
        }
    }

    /// Seed an offline/cached checkpoint before folding tail events.
    pub fn seed_checkpoint(&self, session_id: &SessionId, cp: ProjectionCheckpoint) {
        let def = {
            self.units
                .read()
                .get(cp.key.as_str())
                .map(|unit| Arc::clone(&unit.def))
        };
        let Some(def) = def else {
            return;
        };
        if def.state_version() != cp.state_version {
            return;
        }
        let view = def.view(&cp.state);
        self.cells.write().insert(
            (session_id.clone(), def.key()),
            CachedCell {
                state_version: cp.state_version,
                as_of_seq: cp.as_of_seq,
                state: cp.state,
                last_view: view,
            },
        );
    }

    pub fn checkpoints_for(&self, session_id: &SessionId) -> Vec<ProjectionCheckpoint> {
        self.cells
            .read()
            .iter()
            .filter(|((sid, _), _)| sid == session_id)
            .map(|((_, key), cell)| ProjectionCheckpoint {
                key: (*key).to_string(),
                state_version: cell.state_version,
                as_of_seq: cell.as_of_seq,
                state: cell.state.clone(),
            })
            .collect()
    }

    fn drop_session(&self, session_id: &SessionId) {
        self.cells.write().retain(|(sid, _), _| sid != session_id);
    }

    fn sync_session(&self, session: &Session) {
        let units: Vec<Arc<dyn ProjectionDefinition>> =
            self.units
                .read()
                .values()
                .map(|unit| Arc::clone(&unit.def))
                .collect();
        for def in units {
            self.ensure_cell(session, &def);
        }
    }

    fn ensure_cell(&self, session: &Session, def: &Arc<dyn ProjectionDefinition>) -> CachedCell {
        let events = session.snapshot_events();
        let target_len = events.len() as u64;
        let cache_key = (session.id().clone(), def.key());

        let existing = { self.cells.read().get(&cache_key).cloned() };
        let mut cell = match existing {
            Some(c) if c.state_version == def.state_version() && c.as_of_seq <= target_len => c,
            _ => {
                let state = def.init(session.header(), 0);
                let last_view = def.view(&state);
                CachedCell {
                    state_version: def.state_version(),
                    as_of_seq: 0,
                    state,
                    last_view,
                }
            }
        };

        if (cell.as_of_seq as usize) < events.len() {
            for ev in &events[cell.as_of_seq as usize..] {
                if let Some(next_state) = def.apply(&cell.state, ev) {
                    cell.state = next_state;
                    cell.last_view = def.view(&cell.state);
                }
                cell.as_of_seq = ev.seq.as_u64() + 1;
            }
            self.cells.write().insert(cache_key, cell.clone());
        } else if !self.cells.read().contains_key(&cache_key) {
            self.cells.write().insert(cache_key, cell.clone());
        }
        cell
    }

    fn apply_event(&self, session: &Session, ev: &SessionEvent) {
        let units: Vec<Arc<dyn ProjectionDefinition>> = self
            .units
            .read()
            .values()
            .map(|unit| Arc::clone(&unit.def))
            .collect();
        let mut notifications = Vec::new();
        for def in units {
            let key = def.key();
            let cache_key = (session.id().clone(), key);
            let mut cell = {
                let existing = self.cells.read().get(&cache_key).cloned();
                match existing {
                    Some(c) if c.state_version == def.state_version() => c,
                    _ => {
                        let st = def.init(session.header(), 0);
                        let vw = def.view(&st);
                        CachedCell {
                            state_version: def.state_version(),
                            as_of_seq: 0,
                            state: st,
                            last_view: vw,
                        }
                    }
                }
            };

            let ev_next_seq = ev.seq.as_u64() + 1;
            if cell.as_of_seq + 1 == ev_next_seq {
                if let Some(next_state) = def.apply(&cell.state, ev) {
                    cell.state = next_state;
                    let new_view = def.view(&cell.state);
                    let view_changed = new_view != cell.last_view;
                    cell.last_view = new_view.clone();
                    if view_changed && let Some(val) = new_view {
                        match def.validate_view(&val) {
                            Ok(()) => notifications.push(ProjectionChangeNotification {
                                session_id: session.id().clone(),
                                key: key.to_string(),
                                value: val,
                                seq: ev.seq.as_u64(),
                            }),
                            // Upstream index.ts parses before publishing event changes; an
                            // invalid key is recorded and skipped so other keys can publish.
                            Err(message) => eprintln!(
                                "session projection {key:?} view validation failed; skipping event publication: {message}"
                            ),
                        }
                    }
                }
                cell.as_of_seq = ev_next_seq;
                self.cells.write().insert(cache_key, cell);
            } else {
                // Gap or duplicate: recompute cleanly from snapshot.
                drop(cell);
                let _ = self.ensure_cell(session, &def);
            }
        }

        for note in &notifications {
            self.ctx.emit("session-projection/changed", note);
        }

        if !notifications.is_empty() {
            let changes: Vec<ProjectionEventChange> = notifications
                .iter()
                .map(|note| ProjectionEventChange {
                    key: note.key.clone(),
                    val: note.value.clone(),
                })
                .collect();
            let listeners: Vec<ProjectionEventChangeListener> =
                self.event_listeners.read().values().cloned().collect();
            for listener in listeners {
                listener(session, &changes, ev.seq.as_u64());
            }
        }
    }
}

pub struct SessionProjectionPlugin;

impl Plugin for SessionProjectionPlugin {
    fn name(&self) -> &'static str {
        "session-projection"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            SessionProjectionRegistry::new(ctx);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_session::{SessionEventData, SessionHeaderMeta, SessionPlugin};
    use serde::Deserialize;
    use serde_json::json;

    struct CountTurnsProj;
    impl ProjectionDefinition for CountTurnsProj {
        fn key(&self) -> &'static str {
            "turnCount"
        }

        fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
            json!(0)
        }

        fn apply(&self, state: &Value, event: &SessionEvent) -> Option<Value> {
            match &event.payload {
                SessionEventData::TurnStart { turn } => Some(json!(turn)),
                _ => {
                    let _ = state;
                    None
                }
            }
        }
    }

    struct SecondCountTurnsProj;
    impl ProjectionDefinition for SecondCountTurnsProj {
        fn key(&self) -> &'static str {
            "secondTurnCount"
        }

        fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
            json!(0)
        }

        fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
            match &event.payload {
                SessionEventData::TurnStart { turn } => Some(json!(turn)),
                _ => None,
            }
        }
    }

    #[derive(Deserialize)]
    struct StrictView {
        enabled: bool,
    }

    struct StrictViewProj;

    impl ProjectionDefinition for StrictViewProj {
        fn key(&self) -> &'static str {
            "strictView"
        }

        fn init(&self, _header: &SessionHeader, _inherited: u64) -> Value {
            json!({ "enabled": true })
        }

        fn apply(&self, _state: &Value, event: &SessionEvent) -> Option<Value> {
            matches!(event.payload, SessionEventData::TurnStart { .. })
                .then(|| json!("not an object"))
        }

        fn validate_view(&self, view: &Value) -> Result<(), String> {
            let parsed: StrictView = serde_json::from_value(view.clone())
                .map_err(|error| error.to_string())?;
            let _ = parsed.enabled;
            Ok(())
        }
    }

    #[tokio::test]
    async fn view_of_validates_schema_and_preserves_unvalidated_views() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();
        let registry = ctx.get::<SessionProjectionRegistry>().unwrap();
        let _strict = registry.register(Arc::new(StrictViewProj)).unwrap();
        let _unvalidated = registry.register(Arc::new(CountTurnsProj)).unwrap();
        let session = ctx
            .get::<SessionStore>()
            .unwrap()
            .create(SessionId::new("projection-view-validation"), SessionHeaderMeta::default())
            .unwrap();

        assert_eq!(
            registry.view_of(&session, "strictView").unwrap(),
            Some(json!({ "enabled": true }))
        );
        session
            .append(SessionEventData::TurnStart { turn: 3 }, None, None)
            .unwrap();
        let error = registry.view_of(&session, "strictView").unwrap_err();
        assert_eq!(error.key, "strictView");
        assert!(error.message.contains("invalid type"));
        assert_eq!(registry.view_of(&session, "turnCount").unwrap(), Some(json!(3)));
        assert_eq!(registry.view_of(&session, "notRegistered").unwrap(), None);
    }

    #[tokio::test]
    async fn invalid_event_view_is_logged_and_skipped_for_listeners() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();
        let registry = ctx.get::<SessionProjectionRegistry>().unwrap();
        let _registration = registry.register(Arc::new(StrictViewProj)).unwrap();
        let received = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let received_by_listener = Arc::clone(&received);
        let _listener = registry.on_event_changed(Arc::new(move |_, changes, _| {
            received_by_listener
                .lock()
                .extend(changes.iter().map(|change| change.key.clone()));
        }));
        let session = ctx
            .get::<SessionStore>()
            .unwrap()
            .create(SessionId::new("projection-invalid-event-view"), SessionHeaderMeta::default())
            .unwrap();

        session
            .append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();

        assert!(received.lock().is_empty());
        assert!(registry.view_of(&session, "strictView").is_err());
    }

    #[tokio::test]
    async fn projection_folds_live_events_and_snapshots() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();

        let reg = ctx.get::<SessionProjectionRegistry>().unwrap();
        let changes = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let c2 = Arc::clone(&changes);
        ctx.on_emit::<ProjectionChangeNotification, _>("session-projection/changed", move |n| {
            c2.lock().push((n.key.clone(), n.value.clone(), n.seq));
        });

        reg.register(Arc::new(CountTurnsProj)).unwrap();

        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("p1"), SessionHeaderMeta::default())
            .unwrap();
        assert_eq!(reg.state_of(&sess, "turnCount"), Some(json!(0)));

        sess.append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();
        sess.append(SessionEventData::StepStart { turn: 1, step: 1 }, None, None)
            .unwrap();

        assert_eq!(reg.state_of(&sess, "turnCount"), Some(json!(1)));
        let snap = reg.snapshot(&sess, None);
        // ProjectionSnapshot is an internal Rust return value: it has no Serialize implementation
        // and no external JSON consumer in this workspace, so camelCase renaming is unnecessary.
        assert_eq!(snap.values.get("turnCount"), Some(&json!(1)));
        assert_eq!(snap.as_of_seq, 2);
        assert_eq!(changes.lock().len(), 1);
    }

    #[tokio::test]
    async fn duplicate_registration_shares_cell_until_final_release() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();

        let reg = ctx.get::<SessionProjectionRegistry>().unwrap();
        let (first_handle, first_disposer) = reg
            .register_with_handle(Arc::new(CountTurnsProj))
            .unwrap();
        let (second_handle, second_disposer) = reg
            .register_with_handle(Arc::new(CountTurnsProj))
            .unwrap();
        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("shared-projection"), SessionHeaderMeta::default())
            .unwrap();

        sess.append(SessionEventData::TurnStart { turn: 7 }, None, None)
            .unwrap();
        assert_eq!(first_handle.state_of(&sess), Some(json!(7)));
        assert_eq!(second_handle.state_of(&sess), Some(json!(7)));

        first_disposer.dispose();
        assert_eq!(first_handle.state_of(&sess), Some(json!(7)));
        assert_eq!(reg.state_of(&sess, "turnCount"), Some(json!(7)));

        second_disposer.dispose();
        assert_eq!(first_handle.state_of(&sess), Some(json!(7)));
        assert_eq!(second_handle.state_of(&sess), Some(json!(7)));
        assert_eq!(reg.state_of(&sess, "turnCount"), None);
        assert_eq!(reg.view_of(&sess, "turnCount").unwrap(), None);
        assert!(reg.checkpoints_for(sess.id()).iter().any(|cp| cp.key == "turnCount"));
    }

    #[tokio::test]
    async fn event_change_feed_follows_per_key_notifications_once_per_event() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        SessionProjectionPlugin.apply(&ctx, Value::Null).await.unwrap();

        let reg = ctx.get::<SessionProjectionRegistry>().unwrap();
        let order = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let per_key_order = Arc::clone(&order);
        ctx.on_emit::<ProjectionChangeNotification, _>(
            "session-projection/changed",
            move |notification| per_key_order.lock().push(format!("key:{}", notification.key)),
        );
        let event_order = Arc::clone(&order);
        let _event_disposer = reg.on_event_changed(Arc::new(move |_session, changes, seq| {
            event_order
                .lock()
                .push(format!("event:{}:{}", changes.len(), seq));
        }));

        let _first = reg.register(Arc::new(CountTurnsProj)).unwrap();
        let _second = reg.register(Arc::new(SecondCountTurnsProj)).unwrap();
        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("event-feed"), SessionHeaderMeta::default())
            .unwrap();
        sess.append(SessionEventData::TurnStart { turn: 1 }, None, None)
            .unwrap();

        assert_eq!(
            *order.lock(),
            vec!["key:turnCount", "key:secondTurnCount", "event:2:0"]
        );
    }
}
