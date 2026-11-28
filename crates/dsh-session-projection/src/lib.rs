//! Reactive synchronous session-projection registry (`ctx.sessionProjections`)
//! aligned with `@deepseek-ai/dsh-session-projection`.

use std::collections::HashMap;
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
}

#[derive(Clone, Debug)]
struct CachedCell {
    state_version: u32,
    as_of_seq: u64,
    state: Value,
    last_view: Option<Value>,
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

/// Shared registry driving all registered `ProjectionDefinition`s over live sessions.
pub struct SessionProjectionRegistry {
    ctx: Context,
    units: RwLock<IndexMap<&'static str, Arc<dyn ProjectionDefinition>>>,
    /// `(session_id, projection_key) -> cached folded cell`
    cells: RwLock<HashMap<(SessionId, &'static str), CachedCell>>,
}

impl SessionProjectionRegistry {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let reg = Arc::new(Self {
            ctx: ctx.clone(),
            units: RwLock::new(IndexMap::new()),
            cells: RwLock::new(HashMap::new()),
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
        let key = def.key();
        {
            let mut units = self.units.write();
            if units.contains_key(key) {
                anyhow::bail!("session projection {key:?} is already registered");
            }
            units.insert(key, Arc::clone(&def));
        }

        if let Some(store) = self.ctx.get::<SessionStore>() {
            for session in store.list() {
                self.ensure_cell(&session, &def);
            }
        }

        let ctx = self.ctx.clone();
        Ok(Disposer::new(move || {
            if let Some(reg) = ctx.get::<SessionProjectionRegistry>() {
                reg.units.write().shift_remove(key);
                reg.cells.write().retain(|(_, k), _| *k != key);
            }
        }))
    }

    pub fn summary_keys(&self) -> Vec<&'static str> {
        self.units
            .read()
            .iter()
            .filter(|(_, def)| def.summary())
            .map(|(k, _)| *k)
            .collect()
    }

    pub fn state_of(&self, session: &Session, key: &str) -> Option<Value> {
        let def = { self.units.read().get(key).cloned() }?;
        let cell = self.ensure_cell(session, &def);
        Some(cell.state)
    }

    pub fn view_of(&self, session: &Session, key: &str) -> Option<Value> {
        let def = { self.units.read().get(key).cloned() }?;
        let cell = self.ensure_cell(session, &def);
        cell.last_view
    }

    /// Take a consistent snapshot across selected projection keys (or all when `keys` is None).
    pub fn snapshot(&self, session: &Session, keys: Option<&[&str]>) -> ProjectionSnapshot {
        let units: Vec<Arc<dyn ProjectionDefinition>> =
            self.units.read().values().cloned().collect();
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
        let unit = { self.units.read().get(cp.key.as_str()).cloned() };
        let Some(def) = unit else {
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
            self.units.read().values().cloned().collect();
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
        let units: Vec<Arc<dyn ProjectionDefinition>> =
            self.units.read().values().cloned().collect();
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
                        notifications.push(ProjectionChangeNotification {
                            session_id: session.id().clone(),
                            key: key.to_string(),
                            value: val,
                            seq: ev.seq.as_u64(),
                        });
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

        for note in notifications {
            self.ctx.emit("session-projection/changed", &note);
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
        assert_eq!(snap.values.get("turnCount"), Some(&json!(1)));
        assert_eq!(changes.lock().len(), 1);
    }
}
