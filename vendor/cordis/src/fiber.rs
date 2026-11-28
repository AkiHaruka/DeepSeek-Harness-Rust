//! Reversible effect handles and hierarchical `Fiber` lifecycle management.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;

/// Lifecycle state of a `Fiber` (aligned with Cordis `FiberState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FiberState {
    Active = 0,
    Unloading = 1,
    Disposed = 2,
}

type CleanupCallback = Box<dyn FnOnce() + Send + Sync>;

/// Idempotent, thread-safe handle that unwinds one registration or effect.
#[derive(Clone)]
pub struct Disposer {
    inner: Arc<Mutex<Option<CleanupCallback>>>,
}

impl Disposer {
    pub fn new<F>(cleanup: F) -> Self
    where
        F: FnOnce() + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(Mutex::new(Some(Box::new(cleanup)))),
        }
    }

    /// Execute cleanup at most once. Returns `true` if this call performed the disposal.
    pub fn dispose(&self) -> bool {
        let cb = self.inner.lock().take();
        if let Some(f) = cb {
            f();
            true
        } else {
            false
        }
    }

    pub fn is_disposed(&self) -> bool {
        self.inner.lock().is_none()
    }
}

/// Ownership node for plugin registrations, child fibers, and effects.
pub struct Fiber {
    name: String,
    state: AtomicU8,
    disposers: Mutex<Vec<Disposer>>,
    children: Mutex<Vec<Arc<Fiber>>>,
}

impl Fiber {
    pub fn new_root() -> Arc<Self> {
        Arc::new(Self {
            name: "<root>".to_string(),
            state: AtomicU8::new(FiberState::Active as u8),
            disposers: Mutex::new(Vec::new()),
            children: Mutex::new(Vec::new()),
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn state(&self) -> FiberState {
        match self.state.load(Ordering::Acquire) {
            0 => FiberState::Active,
            1 => FiberState::Unloading,
            _ => FiberState::Disposed,
        }
    }

    pub fn spawn_child(self: &Arc<Self>, name: String) -> Arc<Self> {
        let child = Arc::new(Self {
            name,
            state: AtomicU8::new(FiberState::Active as u8),
            disposers: Mutex::new(Vec::new()),
            children: Mutex::new(Vec::new()),
        });
        let mut children = self.children.lock();
        if self.state() == FiberState::Active {
            children.push(Arc::clone(&child));
        } else {
            drop(children);
            child.dispose();
        }
        child
    }

    /// Attach a disposer to this fiber. If the fiber is already unloading/disposed,
    /// the disposer is executed immediately instead of leaking (mirrors Cordis V6 hardening).
    pub fn add_disposer(&self, disposer: Disposer) {
        let mut disposers = self.disposers.lock();
        if self.state() != FiberState::Active {
            drop(disposers);
            disposer.dispose();
            return;
        }
        disposers.push(disposer);
    }

    /// Unload child fibers and registered effects in LIFO order.
    pub fn dispose(&self) {
        if self
            .state
            .compare_exchange(
                FiberState::Active as u8,
                FiberState::Unloading as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return;
        }

        let children: Vec<Arc<Fiber>> = std::mem::take(&mut *self.children.lock());
        for child in children.into_iter().rev() {
            child.dispose();
        }

        let disposers: Vec<Disposer> = std::mem::take(&mut *self.disposers.lock());
        for d in disposers.into_iter().rev() {
            d.dispose();
        }

        self.state
            .store(FiberState::Disposed as u8, Ordering::Release);
    }
}
