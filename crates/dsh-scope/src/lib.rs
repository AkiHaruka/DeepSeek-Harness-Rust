//! Scoped-context primitives, parent inheritance chains, and layered registration
//! stores aligned with `@deepseek-ai/dsh-scope`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin, ScopeId};
use indexmap::IndexMap;
use parking_lot::RwLock;
use serde_json::Value;
use thiserror::Error;

/// Opaque identity key for a scope layer (wraps `dsh_cordis::ScopeId`).
pub type ScopeKey = ScopeId;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ScopeError {
    #[error("dsh-scope: scope parent link would form a cycle")]
    Cycle,
    #[error("dsh-scope: scope key is already bound to a parent")]
    AlreadyBound,
    #[error("dsh-scope: duplicate entry {0:?}")]
    DuplicateEntry(String),
}

/// Privileged handle to move one scope key's parent link (`ScopeParentBinding`).
#[derive(Clone)]
pub struct ScopeParentBinding {
    ctx: Context,
    key: ScopeKey,
}

impl ScopeParentBinding {
    /// Re-link the bound key to a different parent with cycle detection.
    pub fn rebind(&self, parent: ScopeKey) -> Result<(), ScopeError> {
        self.ctx
            .event_bus()
            .rebind_scope_parent(self.key, parent)
            .map_err(|_| ScopeError::Cycle)
    }

    pub fn key(&self) -> ScopeKey {
        self.key
    }
}

/// Bind `parent` as `key`'s enclosing scope once and return its privileged rebind handle.
pub fn bind_scope_parent(
    ctx: &Context,
    key: ScopeKey,
    parent: ScopeKey,
) -> Result<ScopeParentBinding, ScopeError> {
    ctx.event_bus()
        .bind_scope_parent(key, parent)
        .map_err(|msg| {
            if msg.contains("already bound") {
                ScopeError::AlreadyBound
            } else {
                ScopeError::Cycle
            }
        })?;
    Ok(ScopeParentBinding {
        ctx: ctx.clone(),
        key,
    })
}

/// Read one key's enclosing scope.
pub fn scope_parent_of(ctx: &Context, key: ScopeKey) -> Option<ScopeKey> {
    ctx.event_bus().scope_parent_of(key)
}

/// Chain from `key` to root ancestor, nearest first (`[key, parent, ...]`).
pub fn scope_chain_of(ctx: &Context, key: Option<ScopeKey>) -> Vec<ScopeKey> {
    ctx.event_bus().scope_chain_of(key)
}

/// Read the scope tag attached to `ctx`.
pub fn scope_of(ctx: &Context) -> Option<ScopeKey> {
    ctx.scope()
}

/// A minted registration scope and its disposal boundary.
pub struct ScopeHandle {
    pub key: ScopeKey,
    pub ctx: Context,
    pub binding: Option<ScopeParentBinding>,
}

impl ScopeHandle {
    /// Dispose every scope-owned registration and fiber effect.
    pub fn dispose(&self) {
        self.ctx.dispose();
    }
}

/// Mint an isolated child registration scope under `ctx`.
pub fn create_scope(
    ctx: &Context,
    name: impl Into<String>,
    parent: Option<ScopeKey>,
) -> Result<ScopeHandle, ScopeError> {
    let key = ScopeKey::next();
    let binding = match parent {
        Some(p) => Some(bind_scope_parent(ctx, key, p)?),
        None => None,
    };
    let scoped_ctx = ctx.child(name).isolated_scope(key);
    Ok(ScopeHandle {
        key,
        ctx: scoped_ctx,
        binding,
    })
}

/// Insertion-ordered named entry table with ABA-safe disposers.
pub struct NamedEntries<V> {
    next_id: AtomicU64,
    entries: Arc<RwLock<IndexMap<String, (u64, V)>>>,
}

impl<V> Default for NamedEntries<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> NamedEntries<V> {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Arc::new(RwLock::new(IndexMap::new())),
        }
    }

    pub fn insert(&self, name: impl Into<String>, value: V) -> Result<Disposer, ScopeError>
    where
        V: Send + Sync + 'static,
    {
        let key = name.into();
        let token = self.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut map = self.entries.write();
            if map.contains_key(&key) {
                return Err(ScopeError::DuplicateEntry(key));
            }
            map.insert(key.clone(), (token, value));
        }
        let entries = Arc::clone(&self.entries);
        Ok(Disposer::new(move || {
            let mut map = entries.write();
            if map.get(&key).is_some_and(|(t, _)| *t == token) {
                map.shift_remove(&key);
            }
        }))
    }

    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }

    pub fn contains(&self, name: &str) -> bool {
        self.entries.read().contains_key(name)
    }

    pub fn with_get<R>(&self, name: &str, f: impl FnOnce(&V) -> R) -> Option<R> {
        let map = self.entries.read();
        map.get(name).map(|(_, v)| f(v))
    }

    pub fn snapshot_cloned(&self) -> Vec<(String, V)>
    where
        V: Clone,
    {
        self.entries
            .read()
            .iter()
            .map(|(k, (_, v))| (k.clone(), v.clone()))
            .collect()
    }
}

/// Insertion-ordered anonymous entry table with ABA-safe disposers.
pub struct AnonymousEntries<V> {
    next_id: AtomicU64,
    entries: Arc<RwLock<IndexMap<u64, V>>>,
}

impl<V> Default for AnonymousEntries<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> AnonymousEntries<V> {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            entries: Arc::new(RwLock::new(IndexMap::new())),
        }
    }

    pub fn insert(&self, value: V) -> Disposer
    where
        V: Send + Sync + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.entries.write().insert(id, value);
        let entries = Arc::clone(&self.entries);
        Disposer::new(move || {
            entries.write().shift_remove(&id);
        })
    }

    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }

    pub fn snapshot_cloned(&self) -> Vec<V>
    where
        V: Clone,
    {
        self.entries.read().values().cloned().collect()
    }
}

/// Aggregates a root global layer plus per-`ScopeKey` layers resolving nearest-first.
pub struct ScopedLayers<L> {
    global: Arc<L>,
    by_scope: RwLock<HashMap<ScopeKey, Arc<L>>>,
}

impl<L: Default> Default for ScopedLayers<L> {
    fn default() -> Self {
        Self::new(L::default())
    }
}

impl<L> ScopedLayers<L> {
    pub fn new(global: L) -> Self {
        Self {
            global: Arc::new(global),
            by_scope: RwLock::new(HashMap::new()),
        }
    }

    pub fn global(&self) -> &Arc<L> {
        &self.global
    }

    pub fn layer_for(&self, ctx: &Context) -> Arc<L>
    where
        L: Default,
    {
        let Some(key) = scope_of(ctx) else {
            return Arc::clone(&self.global);
        };
        let mut map = self.by_scope.write();
        Arc::clone(map.entry(key).or_default())
    }

    /// Visible layers ordered root-first -> enclosing -> nearest scope (for precedence/shadowing).
    pub fn visible_layers(&self, ctx: &Context, target_scope: Option<ScopeKey>) -> Vec<Arc<L>> {
        let mut out = vec![Arc::clone(&self.global)];
        let chain = scope_chain_of(ctx, target_scope.or_else(|| scope_of(ctx)));
        let map = self.by_scope.read();
        for key in chain.into_iter().rev() {
            if let Some(layer) = map.get(&key) {
                out.push(Arc::clone(layer));
            }
        }
        out
    }

    pub fn resolve<R>(
        &self,
        ctx: &Context,
        target_scope: Option<ScopeKey>,
        mut f: impl FnMut(&L) -> Option<R>,
    ) -> Option<R> {
        let chain = scope_chain_of(ctx, target_scope.or_else(|| scope_of(ctx)));
        {
            let map = self.by_scope.read();
            for key in chain {
                if let Some(layer) = map.get(&key)
                    && let Some(hit) = f(layer)
                {
                    return Some(hit);
                }
            }
        }
        f(&self.global)
    }

    pub fn remove_layer(&self, key: ScopeKey) {
        self.by_scope.write().remove(&key);
    }
}

pub struct ScopePlugin;

impl Plugin for ScopePlugin {
    fn name(&self) -> &'static str {
        "scope"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ctx.provide_named("scopeRegistry", Arc::new(()));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn scope_hierarchy_events_bubble_up_and_services_shadow() {
        let root = Context::root();
        root.provide_named("greeting", Arc::new("from-root".to_string()));

        let parent = create_scope(&root, "parent", None).unwrap();
        parent
            .ctx
            .provide_named("greeting", Arc::new("from-parent".to_string()));

        let child = create_scope(&root, "child", Some(parent.key)).unwrap();
        let sibling = create_scope(&root, "sibling", Some(parent.key)).unwrap();

        // Service resolution walks child -> parent -> root.
        assert_eq!(root.get::<String>().as_deref().map(String::as_str), Some("from-root"));
        assert_eq!(
            child.ctx.get::<String>().as_deref().map(String::as_str),
            Some("from-parent")
        );

        child
            .ctx
            .provide_named("greeting", Arc::new("from-child".to_string()));
        assert_eq!(
            child.ctx.get::<String>().as_deref().map(String::as_str),
            Some("from-child")
        );
        assert_eq!(
            sibling.ctx.get::<String>().as_deref().map(String::as_str),
            Some("from-parent")
        );

        // Events dispatched to child reach parent & global listeners, NOT sibling.
        let p_hits = Arc::new(AtomicUsize::new(0));
        let s_hits = Arc::new(AtomicUsize::new(0));
        let c_hits = Arc::new(AtomicUsize::new(0));
        let p2 = Arc::clone(&p_hits);
        parent.ctx.on_emit::<u32, _>("ping", move |_| {
            p2.fetch_add(1, Ordering::Relaxed);
        });
        let s2 = Arc::clone(&s_hits);
        sibling.ctx.on_emit::<u32, _>("ping", move |_| {
            s2.fetch_add(1, Ordering::Relaxed);
        });
        let c2 = Arc::clone(&c_hits);
        child.ctx.on_emit::<u32, _>("ping", move |_| {
            c2.fetch_add(1, Ordering::Relaxed);
        });

        child.ctx.emit("ping", &1_u32);
        assert_eq!(p_hits.load(Ordering::Relaxed), 1);
        assert_eq!(c_hits.load(Ordering::Relaxed), 1);
        assert_eq!(s_hits.load(Ordering::Relaxed), 0);

        // Parent dispatch does not flow down to child.
        parent.ctx.emit("ping", &2_u32);
        assert_eq!(p_hits.load(Ordering::Relaxed), 2);
        assert_eq!(c_hits.load(Ordering::Relaxed), 1);

        // Cycle check.
        let err = bind_scope_parent(&root, parent.key, child.key).err().unwrap();
        assert_eq!(err, ScopeError::Cycle);

        // Rebind cycle check.
        assert_eq!(
            child.binding.as_ref().unwrap().rebind(child.key).unwrap_err(),
            ScopeError::Cycle
        );
    }
}
