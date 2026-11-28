#![forbid(unsafe_code)]
//! Coalescing write-behind batch queue inspired by `opencode-storage/src/machine/write_behind.rs`.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use serde_json::Value;

/// Pending mutations for a unit keyed by `(table, key)`.
#[derive(Debug, Clone)]
pub enum PendingOp {
    Put(Value),
    Delete,
}

/// Coalesces rapid in-memory KV puts/deletes into ordered batches for SQLite transactions.
#[derive(Debug, Default)]
pub struct WriteBehindBuffer {
    pub ops: HashMap<(String, String), PendingOp>,
    pub order: Vec<(String, String)>,
    pub seen: HashSet<(String, String)>,
    pub global: Option<Value>,
    pub first_dirty: Option<Instant>,
}

impl WriteBehindBuffer {
    pub fn push_put(&mut self, table: String, key: String, value: Value) {
        let k = (table, key);
        if self.seen.insert(k.clone()) {
            self.order.push(k.clone());
        }
        self.ops.insert(k, PendingOp::Put(value));
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    pub fn push_delete(&mut self, table: String, key: String) {
        let k = (table, key);
        if self.seen.insert(k.clone()) {
            self.order.push(k.clone());
        }
        self.ops.insert(k, PendingOp::Delete);
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    pub fn push_global(&mut self, value: Value) {
        self.global = Some(value);
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty() && self.global.is_none()
    }

    pub fn should_flush(&self, max_ops: usize, max_age: Duration) -> bool {
        if self.order.len() >= max_ops {
            return true;
        }
        if let Some(t) = self.first_dirty
            && t.elapsed() >= max_age
        {
            return true;
        }
        false
    }

    pub fn take_all(&mut self) -> (Vec<(String, String, PendingOp)>, Option<Value>) {
        let mut items = Vec::with_capacity(self.order.len());
        for k in self.order.drain(..) {
            self.seen.remove(&k);
            if let Some(op) = self.ops.remove(&k) {
                items.push((k.0, k.1, op));
            }
        }
        let global = self.global.take();
        self.first_dirty = None;
        (items, global)
    }
}
