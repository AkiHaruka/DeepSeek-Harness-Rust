//! Rust port of `@deepseek-ai/cordis`: spatiotemporal plugin context,
//! typed + named service registry, reversible effects, and 5-mode event bus.

pub mod events;
pub mod fiber;

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;

pub use events::{
    BailHandler, EmitHandler, EventBus, EventOptions, NextFn, ParallelHandler, ScopeId,
    SerialHandler, WaterfallHandler,
};
pub use fiber::{Disposer, Fiber, FiberState};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A Cordis plugin that contributes services, event listeners, and reversible effects.
pub trait Plugin: Send + Sync + 'static {
    /// Stable plugin name (matches `export const name = '...'` in TS).
    fn name(&self) -> &'static str;

    /// Service names required before `apply` runs (matches `export const inject = [...]`).
    fn inject(&self) -> &'static [&'static str] {
        &[]
    }

    /// Optional serialized Config schema used by the Settings forms surface.
    fn config_schema(&self) -> Option<serde_json::Value> {
        None
    }

    /// Native Schemastery-style Config graph retained for exact inspect projection.
    fn config_native(&self) -> Option<serde_json::Value> {
        self.config_schema()
    }

    /// Package directory owned by the Loader entry, when known.
    fn package_dir(&self) -> Option<&'static str> {
        None
    }

    /// Config paths that may be edited through the Settings forms surface.
    fn config_volatile_paths(&self) -> &'static [&'static str] {
        &[]
    }

    /// Mount the plugin into `ctx` with resolved JSON configuration.
    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>>;
}

#[derive(Clone)]
struct RegisteredService {
    reg_id: u64,
    service: Arc<dyn Any + Send + Sync>,
}

type ServiceWatcher = Arc<dyn Fn() + Send + Sync>;

/// Shared root state across all child `Context`s in one Cordis application tree.
pub(crate) struct RootState {
    next_reg_id: AtomicU64,
    services_by_type: RwLock<HashMap<TypeId, RegisteredService>>,
    services_by_name: RwLock<HashMap<String, RegisteredService>>,
    scoped_services_by_type: RwLock<HashMap<(ScopeId, TypeId), RegisteredService>>,
    scoped_services_by_name: RwLock<HashMap<(ScopeId, String), RegisteredService>>,
    pub(crate) events: Arc<EventBus>,
    service_watchers: RwLock<HashMap<String, Vec<ServiceWatcher>>>,
}

impl RootState {
    fn new() -> Self {
        Self {
            next_reg_id: AtomicU64::new(1),
            services_by_type: RwLock::new(HashMap::new()),
            services_by_name: RwLock::new(HashMap::new()),
            scoped_services_by_type: RwLock::new(HashMap::new()),
            scoped_services_by_name: RwLock::new(HashMap::new()),
            events: Arc::new(EventBus::new()),
            service_watchers: RwLock::new(HashMap::new()),
        }
    }

    fn notify_service(&self, name: &str) {
        let callbacks = self
            .service_watchers
            .read()
            .get(name)
            .cloned()
            .unwrap_or_default();
        for callback in callbacks {
            callback();
        }
    }
}

/// Plugin execution context: cheap to clone, scoped to a `Fiber` for effect cleanup
/// and optional `ScopeId` for per-agent event filtering (`@deepseek-ai/dsh-scope`).
#[derive(Clone)]
pub struct Context {
    root: Arc<RootState>,
    fiber: Arc<Fiber>,
    scope: Option<ScopeId>,
    isolated: bool,
}

impl Context {
    /// Create a fresh root `Context` and its root `Fiber`.
    pub fn root() -> Self {
        let root = Arc::new(RootState::new());
        let fiber = Fiber::new_root();
        Self {
            root,
            fiber,
            scope: None,
            isolated: false,
        }
    }

    /// Create a child `Context` backed by a new child `Fiber`.
    /// Disposing the child fiber unwinds all effects registered on this context.
    pub fn child(&self, name: impl Into<String>) -> Self {
        let fiber = self.fiber.spawn_child(name.into());
        Self {
            root: Arc::clone(&self.root),
            fiber,
            scope: self.scope,
            isolated: self.isolated,
        }
    }

    /// Return a context view tagged with `scope` for per-agent event filtering.
    pub fn with_scope(&self, scope: ScopeId) -> Self {
        Self {
            root: Arc::clone(&self.root),
            fiber: Arc::clone(&self.fiber),
            scope: Some(scope),
            isolated: self.isolated,
        }
    }

    /// Return an isolated context view tagged with `scope` where `provide` / `provide_named`
    /// shadow parent/root registrations strictly inside this scope's layer.
    pub fn isolated_scope(&self, scope: ScopeId) -> Self {
        Self {
            root: Arc::clone(&self.root),
            fiber: Arc::clone(&self.fiber),
            scope: Some(scope),
            isolated: true,
        }
    }

    /// Underlying `EventBus` shared by this Cordis tree.
    pub fn event_bus(&self) -> &Arc<EventBus> {
        &self.root.events
    }

    /// Current scope id, if any.
    pub fn scope(&self) -> Option<ScopeId> {
        self.scope
    }

    /// Whether service registrations through this context target an isolated scope layer.
    pub fn is_isolated_scope(&self) -> bool {
        self.isolated && self.scope.is_some()
    }

    /// Underlying fiber owning effects registered through this context.
    pub fn fiber(&self) -> &Arc<Fiber> {
        &self.fiber
    }

    /// Register a typed service and bind its removal to the current fiber's lifetime.
    pub fn provide<S: Send + Sync + 'static>(&self, service: Arc<S>) -> Disposer {
        self.provide_named::<S>(std::any::type_name::<S>(), service)
    }

    /// Register a service scoped explicitly to the current `ScopeId` (if present),
    /// or to root if unscoped.
    pub fn provide_scoped<S: Send + Sync + 'static>(&self, service: Arc<S>) -> Disposer {
        self.provide_scoped_named::<S>(std::any::type_name::<S>(), service)
    }

    /// Register a named service scoped explicitly to the current `ScopeId` (if present).
    pub fn provide_scoped_named<S: Send + Sync + 'static>(
        &self,
        name: impl Into<String>,
        service: Arc<S>,
    ) -> Disposer {
        let Some(sid) = self.scope else {
            return self.provide_named_global::<S>(name, service);
        };
        let name = name.into();
        let reg_id = self.root.next_reg_id.fetch_add(1, Ordering::Relaxed);
        let entry = RegisteredService { reg_id, service };
        self.root
            .scoped_services_by_type
            .write()
            .insert((sid, TypeId::of::<S>()), entry.clone());
        self.root
            .scoped_services_by_name
            .write()
            .insert((sid, name.clone()), entry);

        let root = Arc::clone(&self.root);
        let disposer = Disposer::new(move || {
            {
                let mut by_type = root.scoped_services_by_type.write();
                if by_type
                    .get(&(sid, TypeId::of::<S>()))
                    .is_some_and(|e| e.reg_id == reg_id)
                {
                    by_type.remove(&(sid, TypeId::of::<S>()));
                }
            }
            {
                let mut by_name = root.scoped_services_by_name.write();
                if by_name
                    .get(&(sid, name.clone()))
                    .is_some_and(|e| e.reg_id == reg_id)
                {
                    by_name.remove(&(sid, name));
                }
            }
        });
        self.fiber.add_disposer(disposer.clone());
        disposer
    }

    /// Register a service by both `TypeId` and Cordis string name (e.g. `"sessions"`, `"agents"`).
    /// When `self` is an `isolated_scope(...)`, registrations stay scoped to `self.scope`.
    pub fn provide_named<S: Send + Sync + 'static>(
        &self,
        name: impl Into<String>,
        service: Arc<S>,
    ) -> Disposer {
        if self.isolated && self.scope.is_some() {
            return self.provide_scoped_named::<S>(name, service);
        }
        self.provide_named_global::<S>(name, service)
    }

    fn provide_named_global<S: Send + Sync + 'static>(
        &self,
        name: impl Into<String>,
        service: Arc<S>,
    ) -> Disposer {
        let name = name.into();
        let reg_id = self.root.next_reg_id.fetch_add(1, Ordering::Relaxed);
        let entry = RegisteredService { reg_id, service };
        self.root
            .services_by_type
            .write()
            .insert(TypeId::of::<S>(), entry.clone());
        self.root
            .services_by_name
            .write()
            .insert(name.clone(), entry);
        self.root.notify_service(&name);

        let root = Arc::clone(&self.root);
        let disposer = Disposer::new(move || {
            {
                let mut by_type = root.services_by_type.write();
                if by_type
                    .get(&TypeId::of::<S>())
                    .is_some_and(|e| e.reg_id == reg_id)
                {
                    by_type.remove(&TypeId::of::<S>());
                }
            }
            {
                let mut by_name = root.services_by_name.write();
                let removed = by_name.get(&name).is_some_and(|e| e.reg_id == reg_id);
                if removed {
                    by_name.remove(&name);
                }
                drop(by_name);
                if removed {
                    root.notify_service(&name);
                }
            }
        });
        self.fiber.add_disposer(disposer.clone());
        disposer
    }

    /// Watch a named service for registration or removal.
    pub fn watch_service(&self, name: impl Into<String>, callback: ServiceWatcher) -> Disposer {
        let name = name.into();
        self.root
            .service_watchers
            .write()
            .entry(name.clone())
            .or_default()
            .push(Arc::clone(&callback));
        let root = Arc::clone(&self.root);
        Disposer::new(move || {
            let mut watchers = root.service_watchers.write();
            if let Some(list) = watchers.get_mut(&name) {
                if let Some(index) = list.iter().position(|item| Arc::ptr_eq(item, &callback)) {
                    list.remove(index);
                }
                if list.is_empty() {
                    watchers.remove(&name);
                }
            }
        })
    }

    /// Retrieve a typed service walking the scope chain first, then root.
    pub fn get<S: Send + Sync + 'static>(&self) -> Option<Arc<S>> {
        if let Some(sid) = self.scope {
            let scoped = self.root.scoped_services_by_type.read();
            for ancestor in self.root.events.scope_chain_of(Some(sid)) {
                if let Some(entry) = scoped.get(&(ancestor, TypeId::of::<S>()))
                    && let Ok(s) = Arc::clone(&entry.service).downcast::<S>()
                {
                    return Some(s);
                }
            }
        }
        let guard = self.root.services_by_type.read();
        let entry = guard.get(&TypeId::of::<S>())?;
        Arc::clone(&entry.service).downcast::<S>().ok()
    }

    /// Check whether a named service is currently registered along the scope chain or root.
    pub fn has_service(&self, name: &str) -> bool {
        if let Some(sid) = self.scope {
            let scoped = self.root.scoped_services_by_name.read();
            for ancestor in self.root.events.scope_chain_of(Some(sid)) {
                if scoped.contains_key(&(ancestor, name.to_string())) {
                    return true;
                }
            }
        }
        self.root.services_by_name.read().contains_key(name)
    }

    /// Retrieve a named service as `Arc<dyn Any + Send + Sync>`, walking scope chain first.
    pub fn get_named(&self, name: &str) -> Option<Arc<dyn Any + Send + Sync>> {
        if let Some(sid) = self.scope {
            let scoped = self.root.scoped_services_by_name.read();
            for ancestor in self.root.events.scope_chain_of(Some(sid)) {
                if let Some(entry) = scoped.get(&(ancestor, name.to_string())) {
                    return Some(Arc::clone(&entry.service));
                }
            }
        }
        self.root
            .services_by_name
            .read()
            .get(name)
            .map(|e| Arc::clone(&e.service))
    }

    /// Register an arbitrary cleanup callback owned by this context's fiber.
    pub fn effect<F>(&self, cleanup: F) -> Disposer
    where
        F: FnOnce() + Send + Sync + 'static,
    {
        let disposer = Disposer::new(cleanup);
        self.fiber.add_disposer(disposer.clone());
        disposer
    }

    /// Dispose this context's fiber and all child fibers/effects.
    pub fn dispose(&self) {
        self.fiber.dispose();
    }

    // ---- Event registration & dispatch ----

    pub fn on_emit<P: Send + Sync + 'static, F>(&self, event: &str, handler: F) -> Disposer
    where
        F: Fn(&P) + Send + Sync + 'static,
    {
        let d = self
            .root
            .events
            .on_emit(event, self.scope, EventOptions::default(), handler);
        self.fiber.add_disposer(d.clone());
        d
    }

    pub fn once_emit<P: Send + Sync + 'static, F>(&self, event: &str, handler: F) -> Disposer
    where
        F: FnOnce(&P) + Send + Sync + 'static,
    {
        let d = self
            .root
            .events
            .once_emit(event, self.scope, EventOptions::default(), handler);
        self.fiber.add_disposer(d.clone());
        d
    }

    pub fn emit<P: Send + Sync + 'static>(&self, event: &str, payload: &P) {
        self.root.events.emit(event, self.scope, payload);
    }

    pub fn on_parallel<P: Send + Sync + 'static, F>(&self, event: &str, handler: F) -> Disposer
    where
        F: Fn(Arc<P>) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    {
        let d = self
            .root
            .events
            .on_parallel(event, self.scope, EventOptions::default(), handler);
        self.fiber.add_disposer(d.clone());
        d
    }

    pub async fn parallel<P: Send + Sync + 'static>(&self, event: &str, payload: Arc<P>) {
        self.root.events.parallel(event, self.scope, payload).await;
    }

    pub fn on_serial<P: Send + Sync + 'static, R: Send + 'static, F>(
        &self,
        event: &str,
        handler: F,
    ) -> Disposer
    where
        F: Fn(Arc<P>) -> BoxFuture<'static, Option<R>> + Send + Sync + 'static,
    {
        let d = self
            .root
            .events
            .on_serial(event, self.scope, EventOptions::default(), handler);
        self.fiber.add_disposer(d.clone());
        d
    }

    pub async fn serial<P: Send + Sync + 'static, R: Send + 'static>(
        &self,
        event: &str,
        payload: Arc<P>,
    ) -> Option<R> {
        self.root.events.serial(event, self.scope, payload).await
    }

    pub fn on_bail<P: Send + Sync + 'static, R: Send + Sync + 'static, F>(
        &self,
        event: &str,
        handler: F,
    ) -> Disposer
    where
        F: Fn(&P) -> Option<R> + Send + Sync + 'static,
    {
        let d = self
            .root
            .events
            .on_bail(event, self.scope, EventOptions::default(), handler);
        self.fiber.add_disposer(d.clone());
        d
    }

    pub fn bail<P: Send + Sync + 'static, R: Send + Sync + 'static>(
        &self,
        event: &str,
        payload: &P,
    ) -> Option<R> {
        self.root.events.bail(event, self.scope, payload)
    }

    pub fn on_waterfall<I: Send + 'static, O: Send + 'static, F>(
        &self,
        event: &str,
        options: EventOptions,
        handler: F,
    ) -> Disposer
    where
        F: Fn(I, NextFn<I, O>) -> BoxFuture<'static, O> + Send + Sync + 'static,
    {
        let d = self
            .root
            .events
            .on_waterfall(event, self.scope, options, handler);
        self.fiber.add_disposer(d.clone());
        d
    }

    pub async fn waterfall<I: Send + 'static, O: Send + 'static, F>(
        &self,
        event: &str,
        input: I,
        base: F,
    ) -> O
    where
        F: FnOnce(I) -> BoxFuture<'static, O> + Send + 'static,
    {
        self.root
            .events
            .waterfall(event, self.scope, input, base)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn service_aba_replacement_not_clobbered_by_old_disposer() {
        let ctx = Context::root();
        let d1 = ctx.provide_named("svc", Arc::new(10_u32));
        let _d2 = ctx.provide_named("svc", Arc::new(20_u32));
        assert_eq!(*ctx.get::<u32>().unwrap(), 20);
        // Disposing the first registration must not remove the second one.
        d1.dispose();
        assert!(ctx.has_service("svc"));
        assert_eq!(*ctx.get::<u32>().unwrap(), 20);
    }

    #[test]
    fn scope_isolation_and_global_listeners() {
        let root = Context::root();
        let s1 = ScopeId::next();
        let s2 = ScopeId::next();
        let c1 = root.child("a1").with_scope(s1);
        let c2 = root.child("a2").with_scope(s2);

        let hits_global = Arc::new(AtomicUsize::new(0));
        let hits_s1 = Arc::new(AtomicUsize::new(0));
        let hits_s2 = Arc::new(AtomicUsize::new(0));

        let g = Arc::clone(&hits_global);
        root.on_emit::<u32, _>("ev", move |_| {
            g.fetch_add(1, Ordering::Relaxed);
        });
        let a = Arc::clone(&hits_s1);
        c1.on_emit::<u32, _>("ev", move |_| {
            a.fetch_add(1, Ordering::Relaxed);
        });
        let b = Arc::clone(&hits_s2);
        c2.on_emit::<u32, _>("ev", move |_| {
            b.fetch_add(1, Ordering::Relaxed);
        });

        // Unscoped dispatch reaches global listener only (never agent-scoped listeners).
        root.emit("ev", &1_u32);
        assert_eq!(hits_global.load(Ordering::Relaxed), 1);
        assert_eq!(hits_s1.load(Ordering::Relaxed), 0);
        assert_eq!(hits_s2.load(Ordering::Relaxed), 0);

        // Scoped dispatch for s1 reaches global + s1 only.
        c1.emit("ev", &2_u32);
        assert_eq!(hits_global.load(Ordering::Relaxed), 2);
        assert_eq!(hits_s1.load(Ordering::Relaxed), 1);
        assert_eq!(hits_s2.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn emit_contains_listener_panic_and_lifo_disposal() {
        let root = Context::root();
        let log = Arc::new(parking_lot::Mutex::new(Vec::<&'static str>::new()));

        root.on_emit::<(), _>("boom", |_| {
            panic!("observer failure");
        });
        let l2 = Arc::clone(&log);
        root.on_emit::<(), _>("boom", move |_| {
            l2.lock().push("second-survived");
        });
        root.emit("boom", &());
        assert_eq!(&*log.lock(), &["second-survived"]);

        let child = root.child("child");
        let l_a = Arc::clone(&log);
        child.effect(move || l_a.lock().push("first"));
        let l_b = Arc::clone(&log);
        child.effect(move || l_b.lock().push("second"));
        child.dispose();
        assert_eq!(&*log.lock(), &["second-survived", "second", "first"]);
    }

    #[tokio::test]
    async fn waterfall_parallel_serial_and_bail_modes() {
        let ctx = Context::root();

        ctx.on_waterfall::<i32, i32, _>("wf", EventOptions::default(), |x, next| {
            Box::pin(async move { next(x + 1).await * 2 })
        });
        let out = ctx
            .waterfall("wf", 3, |x| Box::pin(async move { x + 10 }))
            .await;
        // (3 + 1 + 10) * 2 = 28
        assert_eq!(out, 28);

        ctx.on_bail::<i32, &'static str, _>("b", |&v| (v > 5).then_some("high"));
        ctx.on_bail::<i32, &'static str, _>("b", |_| Some("fallback"));
        assert_eq!(ctx.bail::<i32, &'static str>("b", &10), Some("high"));
        assert_eq!(ctx.bail::<i32, &'static str>("b", &1), Some("fallback"));

        let sum = Arc::new(AtomicUsize::new(0));
        let s1 = Arc::clone(&sum);
        ctx.on_parallel::<usize, _>("p", move |v| {
            let s = Arc::clone(&s1);
            Box::pin(async move {
                s.fetch_add(*v, Ordering::Relaxed);
            })
        });
        ctx.parallel::<usize>("p", Arc::new(7_usize)).await;
        assert_eq!(sum.load(Ordering::Relaxed), 7);

        ctx.on_serial::<usize, usize, _>("s", |v| Box::pin(async move { (*v == 2).then_some(99) }));
        assert_eq!(
            ctx.serial::<usize, usize>("s", Arc::new(2_usize)).await,
            Some(99)
        );
    }
}
