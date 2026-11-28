//! Cordis 5-mode event bus (`emit`, `parallel`, `serial`, `bail`, `waterfall`)
//! with optional `ScopeId` filtering (`@deepseek-ai/dsh-scope`).

use std::any::Any;
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use futures::future::join_all;
use parking_lot::{Mutex, RwLock};

use crate::{BoxFuture, Disposer};

/// Opaque per-agent scope identifier used to filter scoped event listeners.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScopeId(u64);

static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);

impl ScopeId {
    pub fn next() -> Self {
        Self(NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed))
    }
}

/// Options accepted by `ctx.on_*()` (aligned with Cordis `EventOptions`).
#[derive(Debug, Clone, Copy, Default)]
pub struct EventOptions {
    pub prepend: bool,
    pub global: bool,
}

pub type EmitHandler<P> = Arc<dyn Fn(&P) + Send + Sync>;
pub type ParallelHandler<P> = Arc<dyn Fn(Arc<P>) -> BoxFuture<'static, ()> + Send + Sync>;
pub type SerialHandler<P, R> = Arc<dyn Fn(Arc<P>) -> BoxFuture<'static, Option<R>> + Send + Sync>;
pub type BailHandler<P, R> = Arc<dyn Fn(&P) -> Option<R> + Send + Sync>;
pub type NextFn<I, O> = Box<dyn FnOnce(I) -> BoxFuture<'static, O> + Send>;
pub type WaterfallHandler<I, O> =
    Arc<dyn Fn(I, NextFn<I, O>) -> BoxFuture<'static, O> + Send + Sync>;

#[derive(Clone)]
struct HookEntry {
    id: u64,
    scope: Option<ScopeId>,
    global: bool,
    handler: Arc<dyn Any + Send + Sync>,
}

impl HookEntry {
    fn matches(&self, bus: &EventBus, dispatch_scope: Option<ScopeId>) -> bool {
        if self.global || self.scope.is_none() {
            return true;
        }
        let Some(listener_scope) = self.scope else {
            return true;
        };
        // Walk child -> parent ancestors so an enclosing scope observes descendants
        // without leaking events down to sibling or descendant scopes.
        let mut cursor = dispatch_scope;
        while let Some(cur) = cursor {
            if cur == listener_scope {
                return true;
            }
            cursor = bus.scope_parent_of(cur);
        }
        false
    }
}

pub struct EventBus {
    next_id: AtomicU64,
    hooks: RwLock<HashMap<String, Vec<HookEntry>>>,
    scope_parents: RwLock<HashMap<ScopeId, ScopeId>>,
}

impl EventBus {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            hooks: RwLock::new(HashMap::new()),
            scope_parents: RwLock::new(HashMap::new()),
        }
    }

    pub fn bind_scope_parent(&self, key: ScopeId, parent: ScopeId) -> Result<(), String> {
        let mut map = self.scope_parents.write();
        if map.contains_key(&key) {
            return Err("dsh-scope: scope key is already bound to a parent".into());
        }
        Self::link_parent_locked(&mut map, key, parent)
    }

    pub fn rebind_scope_parent(&self, key: ScopeId, parent: ScopeId) -> Result<(), String> {
        let mut map = self.scope_parents.write();
        Self::link_parent_locked(&mut map, key, parent)
    }

    pub fn scope_parent_of(&self, key: ScopeId) -> Option<ScopeId> {
        self.scope_parents.read().get(&key).copied()
    }

    pub fn scope_chain_of(&self, key: Option<ScopeId>) -> Vec<ScopeId> {
        let map = self.scope_parents.read();
        let mut chain = Vec::new();
        let mut cursor = key;
        while let Some(k) = cursor {
            chain.push(k);
            cursor = map.get(&k).copied();
        }
        chain
    }

    fn link_parent_locked(
        map: &mut HashMap<ScopeId, ScopeId>,
        key: ScopeId,
        parent: ScopeId,
    ) -> Result<(), String> {
        let mut cursor = Some(parent);
        while let Some(cur) = cursor {
            if cur == key {
                return Err("dsh-scope: scope parent link would form a cycle".into());
            }
            cursor = map.get(&cur).copied();
        }
        map.insert(key, parent);
        Ok(())
    }

    fn insert(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: Arc<dyn Any + Send + Sync>,
    ) -> Disposer {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let entry = HookEntry {
            id,
            scope,
            global: options.global,
            handler,
        };
        {
            let mut map = self.hooks.write();
            let list = map.entry(event.to_string()).or_default();
            if options.prepend {
                list.insert(0, entry);
            } else {
                list.push(entry);
            }
        }
        let bus = Arc::clone(self);
        let event_name = event.to_string();
        Disposer::new(move || {
            let mut map = bus.hooks.write();
            if let Some(list) = map.get_mut(&event_name) {
                list.retain(|h| h.id != id);
            }
        })
    }

    fn matching(
        &self,
        event: &str,
        dispatch_scope: Option<ScopeId>,
    ) -> Vec<Arc<dyn Any + Send + Sync>> {
        let map = self.hooks.read();
        let Some(list) = map.get(event) else {
            return Vec::new();
        };
        list.iter()
            .filter(|h| h.matches(self, dispatch_scope))
            .map(|h| Arc::clone(&h.handler))
            .collect()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBus {
    pub fn on_emit<P: Send + Sync + 'static, F>(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: Fn(&P) + Send + Sync + 'static,
    {
        let h: EmitHandler<P> = Arc::new(handler);
        self.insert(event, scope, options, Arc::new(h))
    }

    pub fn once_emit<P: Send + Sync + 'static, F>(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: FnOnce(&P) + Send + Sync + 'static,
    {
        let once_cb = Arc::new(Mutex::new(Some(handler)));
        let slot: Arc<Mutex<Option<Disposer>>> = Arc::new(Mutex::new(None));
        let slot_cb = Arc::clone(&slot);
        let disposer = self.on_emit(event, scope, options, move |p: &P| {
            if let Some(d) = slot_cb.lock().take() {
                d.dispose();
            }
            if let Some(cb) = once_cb.lock().take() {
                cb(p);
            }
        });
        *slot.lock() = Some(disposer.clone());
        disposer
    }

    pub fn emit<P: Send + Sync + 'static>(&self, event: &str, scope: Option<ScopeId>, payload: &P) {
        for any in self.matching(event, scope) {
            if let Ok(h) = any.downcast::<EmitHandler<P>>()
                && let Err(panic_err) = catch_unwind(AssertUnwindSafe(|| h(payload)))
            {
                tracing::error!("contained panic in emit listener for {event:?}: {panic_err:?}");
            }
        }
    }

    pub fn on_parallel<P: Send + Sync + 'static, F>(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: Fn(Arc<P>) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    {
        let h: ParallelHandler<P> = Arc::new(handler);
        self.insert(event, scope, options, Arc::new(h))
    }

    pub async fn parallel<P: Send + Sync + 'static>(
        &self,
        event: &str,
        scope: Option<ScopeId>,
        payload: Arc<P>,
    ) {
        let futs: Vec<_> = self
            .matching(event, scope)
            .into_iter()
            .filter_map(|any| any.downcast::<ParallelHandler<P>>().ok())
            .map(|h| h(Arc::clone(&payload)))
            .collect();
        join_all(futs).await;
    }

    pub fn on_serial<P: Send + Sync + 'static, R: Send + 'static, F>(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: Fn(Arc<P>) -> BoxFuture<'static, Option<R>> + Send + Sync + 'static,
    {
        let h: SerialHandler<P, R> = Arc::new(handler);
        self.insert(event, scope, options, Arc::new(h))
    }

    pub async fn serial<P: Send + Sync + 'static, R: Send + 'static>(
        &self,
        event: &str,
        scope: Option<ScopeId>,
        payload: Arc<P>,
    ) -> Option<R> {
        for any in self.matching(event, scope) {
            if let Ok(h) = any.downcast::<SerialHandler<P, R>>()
                && let Some(res) = h(Arc::clone(&payload)).await
            {
                return Some(res);
            }
        }
        None
    }

    pub fn on_bail<P: Send + Sync + 'static, R: Send + Sync + 'static, F>(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: Fn(&P) -> Option<R> + Send + Sync + 'static,
    {
        let h: BailHandler<P, R> = Arc::new(handler);
        self.insert(event, scope, options, Arc::new(h))
    }

    pub fn bail<P: Send + Sync + 'static, R: Send + Sync + 'static>(
        &self,
        event: &str,
        scope: Option<ScopeId>,
        payload: &P,
    ) -> Option<R> {
        for any in self.matching(event, scope) {
            if let Ok(h) = any.downcast::<BailHandler<P, R>>()
                && let Some(res) = h(payload)
            {
                return Some(res);
            }
        }
        None
    }

    pub fn on_waterfall<I: Send + 'static, O: Send + 'static, F>(
        self: &Arc<Self>,
        event: &str,
        scope: Option<ScopeId>,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: Fn(I, NextFn<I, O>) -> BoxFuture<'static, O> + Send + Sync + 'static,
    {
        let h: WaterfallHandler<I, O> = Arc::new(handler);
        self.insert(event, scope, options, Arc::new(h))
    }

    pub async fn waterfall<I: Send + 'static, O: Send + 'static, F>(
        &self,
        event: &str,
        scope: Option<ScopeId>,
        input: I,
        base: F,
    ) -> O
    where
        F: FnOnce(I) -> BoxFuture<'static, O> + Send + 'static,
    {
        let handlers: Vec<Arc<WaterfallHandler<I, O>>> = self
            .matching(event, scope)
            .into_iter()
            .filter_map(|any| any.downcast::<WaterfallHandler<I, O>>().ok())
            .collect();

        let mut next: NextFn<I, O> = Box::new(base);
        for h in handlers.into_iter().rev() {
            let inner = next;
            next = Box::new(move |val: I| h(val, inner));
        }
        next(input).await
    }
}
