//! Host-owned connector account registry and Web-facing view projection.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use dsh_cordis::{BoxFuture, Context, Disposer};
use parking_lot::RwLock;
use serde_json::{Map, Value, json};
use tokio::sync::watch;

/// Opaque identity of one connector operation.
pub type ConnectorOperationId = String;

/// Listener invoked after an account source publishes a new snapshot.
pub type ConnectorListener = Arc<dyn Fn() + Send + Sync>;

/// Credential-free account source implemented by a connector plugin.
pub trait ConnectorAccountSource: Send + Sync + 'static {
    /// Return the current account, operation, and result view.
    fn snapshot(&self) -> Value;

    /// Observe source changes. The returned disposer is idempotent.
    fn observe(&self, listener: ConnectorListener) -> Disposer;

    /// Start a check when a page subscribes, unless an operation already runs.
    fn refresh(&self) {}

    /// Start one registered page operation.
    fn start<'a>(&'a self, kind: &'a str) -> BoxFuture<'a, anyhow::Result<ConnectorOperationId>>;

    /// Cancel one operation. Finished or non-cancellable operations are ignored.
    fn cancel<'a>(&'a self, id: &'a str) -> BoxFuture<'a, anyhow::Result<()>>;
}

/// One page operation and the localized notice shown after success.
#[derive(Clone, Debug)]
pub struct ConnectorAccountOperation {
    pub kind: String,
    pub notice: Option<Value>,
}

/// One account registration.
pub struct ConnectorAccountRegistration {
    pub key: String,
    pub package_name: Option<String>,
    pub source: Arc<dyn ConnectorAccountSource>,
    pub operations: Vec<ConnectorAccountOperation>,
    pub copy: Value,
    pub present: Arc<dyn Fn(Value) -> Value + Send + Sync>,
}

struct RegisteredAccount {
    order: u64,
    package_name: Option<String>,
    source: Arc<dyn ConnectorAccountSource>,
    operations: Vec<ConnectorAccountOperation>,
    copy: Value,
    present: Arc<dyn Fn(Value) -> Value + Send + Sync>,
    observer: Disposer,
    token: Arc<()>,
}

struct AccountHandle {
    source: Arc<dyn ConnectorAccountSource>,
    operations: Vec<ConnectorAccountOperation>,
}

/// Shared registry backing the connectorAccounts service and RPC namespace.
pub struct ConnectorAccountsService {
    accounts: RwLock<BTreeMap<String, RegisteredAccount>>,
    view_tx: watch::Sender<Value>,
    subscribers: AtomicUsize,
    next_order: AtomicU64,
    disposed: AtomicBool,
}

impl ConnectorAccountsService {
    /// Create an empty registry.
    pub fn new() -> Arc<Self> {
        let (view_tx, _) = watch::channel(json!({ "accounts": [] }));
        Arc::new(Self {
            accounts: RwLock::new(BTreeMap::new()),
            view_tx,
            subscribers: AtomicUsize::new(0),
            next_order: AtomicU64::new(0),
            disposed: AtomicBool::new(false),
        })
    }

    /// Install the singleton service on a Cordis context when absent.
    pub fn install(ctx: Context) -> Arc<Self> {
        if let Some(existing) = ctx.get::<Self>() {
            return existing;
        }
        let service = Self::new();
        ctx.provide_named("connectorAccounts", Arc::clone(&service));
        let weak = Arc::downgrade(&service);
        ctx.effect(move || {
            if let Some(service) = weak.upgrade() {
                service.dispose();
            }
        });
        service
    }

    /// Register one account for as long as the returned disposer has not run.
    pub fn register(
        self: &Arc<Self>,
        registration: ConnectorAccountRegistration,
    ) -> anyhow::Result<Disposer> {
        if self.disposed.load(Ordering::Acquire) {
            anyhow::bail!("connectorAccounts: registry disposed");
        }
        let key = registration.key.clone();
        let package_name = registration.package_name.clone();
        {
            let accounts = self.accounts.read();
            if accounts.contains_key(&key) {
                anyhow::bail!("connectorAccounts: {key} is already registered");
            }
            if let Some(package_name) = &package_name
                && accounts
                    .values()
                    .any(|account| account.package_name.as_ref() == Some(package_name))
            {
                anyhow::bail!("connectorAccounts: {package_name} already has an account");
            }
        }

        let token = Arc::new(());
        let order = self.next_order.fetch_add(1, Ordering::Relaxed);
        let weak = Arc::downgrade(self);
        let observer = registration.source.observe(Arc::new(move || {
            if let Some(service) = weak.upgrade() {
                service.publish();
            }
        }));
        self.accounts.write().insert(
            key.clone(),
            RegisteredAccount {
                order,
                package_name,
                source: registration.source,
                operations: registration.operations,
                copy: registration.copy,
                present: registration.present,
                observer,
                token: Arc::clone(&token),
            },
        );
        if self.subscribers.load(Ordering::Acquire) > 0 {
            let source = self
                .accounts
                .read()
                .get(&key)
                .map(|account| Arc::clone(&account.source));
            if let Some(source) = source {
                source.refresh();
            }
        }
        self.publish();

        let weak = Arc::downgrade(self);
        Ok(Disposer::new(move || {
            let Some(service) = weak.upgrade() else {
                return;
            };
            let removed = {
                let mut accounts = service.accounts.write();
                if accounts
                    .get(&key)
                    .is_some_and(|account| Arc::ptr_eq(&account.token, &token))
                {
                    accounts.remove(&key)
                } else {
                    None
                }
            };
            if let Some(account) = removed {
                account.observer.dispose();
                service.publish();
            }
        }))
    }

    /// Subscribe to the current view and every later change.
    pub fn subscribe(self: &Arc<Self>) -> ConnectorAccountsSubscription {
        let receiver = self.view_tx.subscribe();
        self.subscribers.fetch_add(1, Ordering::AcqRel);
        let sources: Vec<_> = self
            .accounts
            .read()
            .values()
            .map(|account| Arc::clone(&account.source))
            .collect();
        for source in sources {
            source.refresh();
        }
        ConnectorAccountsSubscription {
            receiver,
            _guard: SubscriberGuard(Arc::clone(self)),
        }
    }

    /// Start one registered page operation.
    pub async fn start(&self, key: &str, operation: &str) -> anyhow::Result<ConnectorOperationId> {
        let account = self.account(key)?;
        if !account
            .operations
            .iter()
            .any(|candidate| candidate.kind == operation)
        {
            anyhow::bail!("connectorAccounts: {key} has no page operation {operation}");
        }
        account.source.start(operation).await
    }

    /// Cancel one account operation.
    pub async fn cancel(&self, key: &str, id: &str) -> anyhow::Result<()> {
        let account = self.account(key)?;
        account.source.cancel(id).await
    }

    fn account(&self, key: &str) -> anyhow::Result<AccountHandle> {
        self.accounts
            .read()
            .get(key)
            .map(|account| AccountHandle {
                source: Arc::clone(&account.source),
                operations: account.operations.clone(),
            })
            .ok_or_else(|| anyhow::anyhow!("connectorAccounts: {key} is not registered"))
    }

    fn publish(&self) {
        if self.disposed.load(Ordering::Acquire) {
            return;
        }
        let accounts = self.accounts.read();
        let mut entries: Vec<(u64, Value)> = accounts
            .iter()
            .map(|(key, account)| (account.order, project_entry(key, account)))
            .collect();
        drop(accounts);
        entries.sort_by_key(|(order, _)| *order);
        let entries: Vec<Value> = entries.into_iter().map(|(_, entry)| entry).collect();
        self.view_tx.send_replace(json!({ "accounts": entries }));
    }

    /// Withdraw every account and publish the empty view.
    pub fn dispose(&self) {
        if self.disposed.swap(true, Ordering::AcqRel) {
            return;
        }
        let accounts = std::mem::take(&mut *self.accounts.write());
        for account in accounts.values() {
            account.observer.dispose();
        }
        self.view_tx.send_replace(json!({ "accounts": [] }));
    }
}

/// Receiver plus subscriber-count guard.
pub struct ConnectorAccountsSubscription {
    pub receiver: watch::Receiver<Value>,
    _guard: SubscriberGuard,
}

struct SubscriberGuard(Arc<ConnectorAccountsService>);

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.0.subscribers.fetch_sub(1, Ordering::AcqRel);
    }
}

fn project_entry(key: &str, account: &RegisteredAccount) -> Value {
    let view = account.source.snapshot();
    let operation = view
        .get("operation")
        .and_then(Value::as_object)
        .map(|operation| {
            let mut projected = Map::new();
            if let Some(id) = operation.get("id") {
                projected.insert("id".into(), id.clone());
            }
            if let Some(url) = operation.get("authorizationUrl") {
                projected.insert("authorizationUrl".into(), url.clone());
            }
            Value::Object(projected)
        });
    let result = view.get("result").and_then(Value::as_object).map(|result| {
        let mut projected = Map::new();
        if let Some(id) = result.get("id") {
            projected.insert("id".into(), id.clone());
        }
        if result.get("outcome").and_then(Value::as_str) == Some("succeeded")
            && let Some(kind) = result.get("kind").and_then(Value::as_str)
            && let Some(notice) = account
                .operations
                .iter()
                .find(|candidate| candidate.kind == kind)
                .and_then(|candidate| candidate.notice.clone())
        {
            projected.insert("notice".into(), notice);
        }
        Value::Object(projected)
    });
    let display = (account.present)(view);
    let mut entry = Map::new();
    entry.insert("key".into(), json!(key));
    if let Some(package_name) = &account.package_name {
        entry.insert("packageName".into(), json!(package_name));
    }
    entry.insert("copy".into(), account.copy.clone());
    entry.insert("display".into(), display);
    if let Some(operation) = operation {
        entry.insert("operation".into(), operation);
    }
    if let Some(result) = result {
        entry.insert("result".into(), result);
    }
    Value::Object(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    struct FakeSource {
        view: RwLock<Value>,
        listeners: Arc<Mutex<Vec<ConnectorListener>>>,
        starts: AtomicU64,
        cancels: AtomicU64,
    }

    impl FakeSource {
        fn new(view: Value) -> Arc<Self> {
            Arc::new(Self {
                view: RwLock::new(view),
                listeners: Arc::new(Mutex::new(Vec::new())),
                starts: AtomicU64::new(0),
                cancels: AtomicU64::new(0),
            })
        }

        fn set(&self, view: Value) {
            *self.view.write() = view;
            for listener in self.listeners.lock().clone() {
                listener();
            }
        }
    }

    impl ConnectorAccountSource for FakeSource {
        fn snapshot(&self) -> Value {
            self.view.read().clone()
        }

        fn observe(&self, listener: ConnectorListener) -> Disposer {
            let listeners = self.listeners.clone();
            let index = {
                let mut guard = listeners.lock();
                guard.push(listener);
                guard.len() - 1
            };
            Disposer::new(move || {
                listeners.lock().remove(index);
            })
        }

        fn start<'a>(&'a self, kind: &'a str) -> BoxFuture<'a, anyhow::Result<String>> {
            Box::pin(async move {
                self.starts.fetch_add(1, Ordering::Relaxed);
                Ok(format!("op-{kind}"))
            })
        }

        fn cancel<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
            Box::pin(async move {
                self.cancels.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
        }
    }

    fn registration(
        key: &str,
        package_name: Option<&str>,
        source: Arc<FakeSource>,
    ) -> ConnectorAccountRegistration {
        ConnectorAccountRegistration {
            key: key.into(),
            package_name: package_name.map(ToString::to_string),
            source,
            operations: vec![ConnectorAccountOperation {
                kind: "connect".into(),
                notice: Some(json!({ "en": "Connected", "zh": "已连接" })),
            }],
            copy: json!({ "title": { "en": "Fixture", "zh": "夹具" }, "hint": { "en": "Host", "zh": "主机" }, "activation": { "title": { "en": "Connect", "zh": "连接" }, "body": { "en": "Authorize", "zh": "授权" }, "connect": { "en": "Connect", "zh": "连接" } } }),
            present: Arc::new(|view| {
                json!({
                    "phase": if view["account"]["ready"].as_bool().unwrap_or(false) { "connected" } else { "disconnected" },
                    "status": { "en": "Fixture", "zh": "夹具" },
                    "buttons": [],
                    "notes": []
                })
            }),
        }
    }

    #[tokio::test]
    async fn registry_projects_wire_view_and_runs_operations() {
        let service = ConnectorAccountsService::new();
        let source = FakeSource::new(json!({ "account": { "ready": true } }));
        let disposer = service
            .register(registration(
                "fixture",
                Some("@fixture/account"),
                source.clone(),
            ))
            .unwrap();

        let mut subscription = service.subscribe();
        assert_eq!(
            subscription.receiver.borrow()["accounts"][0]["key"],
            "fixture"
        );
        assert_eq!(
            subscription.receiver.borrow()["accounts"][0]["display"]["phase"],
            "connected"
        );
        assert_eq!(
            service.start("fixture", "connect").await.unwrap(),
            "op-connect"
        );
        assert_eq!(source.starts.load(Ordering::Relaxed), 1);
        service.cancel("fixture", "op-connect").await.unwrap();
        assert_eq!(source.cancels.load(Ordering::Relaxed), 1);

        source.set(json!({
            "account": { "ready": true },
            "result": { "id": "op-connect", "kind": "connect", "outcome": "succeeded" }
        }));
        assert!(subscription.receiver.changed().await.is_ok());
        assert_eq!(
            subscription.receiver.borrow()["accounts"][0]["result"]["notice"]["en"],
            "Connected"
        );

        disposer.dispose();
        assert_eq!(subscription.receiver.borrow()["accounts"], json!([]));
    }

    #[tokio::test]
    async fn registry_rejects_duplicates_and_unknown_operations() {
        let service = ConnectorAccountsService::new();
        let source = FakeSource::new(json!({ "account": { "ready": false } }));
        service
            .register(registration(
                "fixture",
                Some("@fixture/account"),
                source.clone(),
            ))
            .unwrap();
        let duplicate = service.register(registration(
            "fixture",
            Some("@fixture/account"),
            FakeSource::new(json!({ "account": {} })),
        ));
        assert!(
            duplicate
                .err()
                .unwrap()
                .to_string()
                .contains("already registered")
        );
        let package_duplicate = service.register(registration(
            "other",
            Some("@fixture/account"),
            FakeSource::new(json!({ "account": {} })),
        ));
        assert!(
            package_duplicate
                .err()
                .unwrap()
                .to_string()
                .contains("already has an account")
        );
        assert!(
            service
                .start("missing", "connect")
                .await
                .unwrap_err()
                .to_string()
                .contains("not registered")
        );
        assert!(
            service
                .start("fixture", "missing")
                .await
                .unwrap_err()
                .to_string()
                .contains("no page operation")
        );
    }
}
