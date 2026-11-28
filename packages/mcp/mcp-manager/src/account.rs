//! MCP server accounts projected into the shared ConnectorAccounts registry.

use std::sync::{Arc, OnceLock, Weak};

use dsh_connectors::{
    ConnectorAccountOperation, ConnectorAccountRegistration, ConnectorAccountSource,
    ConnectorAccountsService, ConnectorListener,
};
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_util::random_uuid;
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};

use crate::{McpManagerService, McpServerStatus};

/// Mount one connector account for every MCP server currently known to the manager.
pub struct McpAccountPlugin;

impl Plugin for McpAccountPlugin {
    fn name(&self) -> &'static str {
        "mcp-account"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["mcpManager", "connectorAccounts"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let manager = ctx
                .get::<McpManagerService>()
                .ok_or_else(|| anyhow::anyhow!("mcpManager service not available"))?;
            let accounts = ctx
                .get::<ConnectorAccountsService>()
                .ok_or_else(|| anyhow::anyhow!("connectorAccounts service not available"))?;
            for status in manager.list_servers().await {
                let source = Arc::new(ServerAccount::new(manager.clone(), status.clone()));
                source.set_weak(Arc::downgrade(&source));
                let server = status.name.clone();
                let disposer = accounts.register(ConnectorAccountRegistration {
                    key: format!("mcp:{server}"),
                    package_name: None,
                    source,
                    operations: vec![ConnectorAccountOperation {
                        kind: "retry".into(),
                        notice: Some(json!({ "en": "MCP server restarted", "zh": "MCP 服务已重启" })),
                    }],
                    copy: json!({
                        "title": { "en": server, "zh": server },
                        "hint": { "en": "Managed MCP server account", "zh": "受管理的 MCP 服务账户" },
                        "activation": {
                            "title": { "en": server, "zh": server },
                            "body": { "en": "Restart the server to reconnect it.", "zh": "重启服务以重新连接。" },
                            "connect": { "en": "Retry", "zh": "重试" }
                        }
                    }),
                    present: Arc::new(present),
                })?;
                ctx.fiber().add_disposer(disposer);
            }
            Ok(())
        })
    }
}

struct ServerAccount {
    manager: Arc<McpManagerService>,
    server: String,
    status: RwLock<Option<McpServerStatus>>,
    operation: RwLock<Option<Value>>,
    result: RwLock<Option<Value>>,
    listeners: Arc<Mutex<Vec<ConnectorListener>>>,
    weak_self: OnceLock<Weak<Self>>,
}

impl ServerAccount {
    fn new(manager: Arc<McpManagerService>, status: McpServerStatus) -> Self {
        Self {
            manager,
            server: status.name.clone(),
            status: RwLock::new(Some(status)),
            operation: RwLock::new(None),
            result: RwLock::new(None),
            listeners: Arc::new(Mutex::new(Vec::new())),
            weak_self: OnceLock::new(),
        }
    }

    fn set_weak(&self, weak: Weak<Self>) {
        let _ = self.weak_self.set(weak);
    }

    fn notify(&self) {
        for listener in self.listeners.lock().clone() {
            listener();
        }
    }
}

impl ConnectorAccountSource for ServerAccount {
    fn snapshot(&self) -> Value {
        let account = self
            .status
            .read()
            .clone()
            .and_then(|status| serde_json::to_value(status).ok());
        let operation = self.operation.read().clone();
        let result = self.result.read().clone();
        json!({
            "account": account,
            "operation": operation,
            "result": result,
        })
    }

    fn observe(&self, listener: ConnectorListener) -> Disposer {
        self.listeners.lock().push(Arc::clone(&listener));
        let listeners = self.listeners.clone();
        Disposer::new(move || {
            let index = listeners
                .lock()
                .iter()
                .position(|item| Arc::ptr_eq(item, &listener));
            if let Some(index) = index {
                listeners.lock().remove(index);
            }
        })
    }

    fn refresh(&self) {
        let Some(weak) = self.weak_self.get().cloned() else {
            return;
        };
        let manager = self.manager.clone();
        let server = self.server.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let Some(status) = manager
                    .list_servers()
                    .await
                    .into_iter()
                    .find(|item| item.name == server)
                else {
                    return;
                };
                let Some(source) = weak.upgrade() else { return };
                *source.status.write() = Some(status);
                source.notify();
            });
        }
    }

    fn start<'a>(&'a self, kind: &'a str) -> BoxFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            if kind != "retry" {
                anyhow::bail!(
                    "connectorAccounts: mcp:{} has no page operation {kind}",
                    self.server
                );
            }
            if self.operation.read().is_some() {
                anyhow::bail!(
                    "connectorAccounts: mcp:{} already has an operation",
                    self.server
                );
            }
            let id = format!("mcp-op-{}", random_uuid());
            *self.operation.write() = Some(json!({
                "id": id,
                "kind": "retry",
                "phase": "connecting",
                "cancellable": false,
            }));
            *self.result.write() = None;
            self.notify();
            match self.manager.reconnect_server(&self.server).await {
                Ok(status) => {
                    *self.status.write() = Some(status);
                    *self.result.write() = Some(json!({
                        "id": id,
                        "kind": "retry",
                        "outcome": "succeeded",
                    }));
                    *self.operation.write() = None;
                    self.notify();
                    Ok(id)
                }
                Err(error) => {
                    *self.result.write() = Some(json!({
                        "id": id,
                        "kind": "retry",
                        "outcome": "failed",
                    }));
                    *self.operation.write() = None;
                    self.notify();
                    Err(error)
                }
            }
        })
    }

    fn cancel<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

fn localized(en: &str, zh: &str) -> Value {
    json!({ "en": en, "zh": zh })
}

fn present(view: Value) -> Value {
    let Some(status) = view["account"]["status"].as_str() else {
        return json!({
            "phase": "checking",
            "status": localized("Checking MCP server", "正在检查 MCP 服务"),
            "buttons": [],
            "notes": []
        });
    };
    let phase = match status {
        "connected" => "connected",
        "disconnected" => "disconnected",
        "disabled" => "unavailable",
        "error" => "unavailable",
        _ => "checking",
    };
    let retryable = matches!(status, "disconnected" | "error");
    json!({
        "phase": phase,
        "status": localized(status, status),
        "buttons": if retryable {
            json!([{
                "label": localized("Retry", "重试"),
                "command": { "kind": "start", "operation": "retry" },
                "variant": "primary"
            }])
        } else { json!([]) },
        "notes": []
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::McpManagerPlugin;
    use dsh_tools::ToolsPlugin;

    #[tokio::test]
    async fn projects_mcp_servers_into_connector_accounts() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ConnectorAccountsService::install(ctx.clone());
        McpManagerPlugin
            .apply(
                &ctx,
                json!({ "servers": { "fixture": { "enabled": false } } }),
            )
            .await
            .unwrap();
        McpAccountPlugin.apply(&ctx, Value::Null).await.unwrap();

        let accounts = ctx.get::<ConnectorAccountsService>().unwrap();
        let view = accounts.subscribe().receiver.borrow().clone();
        assert_eq!(view["accounts"].as_array().unwrap().len(), 1);
        assert_eq!(view["accounts"][0]["key"], "mcp:fixture");
        assert_eq!(view["accounts"][0]["display"]["phase"], "unavailable");
    }

    #[test]
    fn presents_retry_only_for_retryable_server_states() {
        let connected = present(json!({ "account": { "status": "connected" } }));
        assert_eq!(connected["phase"], "connected");
        assert_eq!(connected["buttons"], json!([]));

        let failed = present(json!({ "account": { "status": "error" } }));
        assert_eq!(failed["phase"], "unavailable");
        assert_eq!(failed["buttons"][0]["command"]["operation"], "retry");
    }
}
