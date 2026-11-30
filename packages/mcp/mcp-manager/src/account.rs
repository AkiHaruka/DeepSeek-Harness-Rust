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
                let oauth = manager.is_oauth_configured(&status.name).await;
                let source = Arc::new(ServerAccount::new(manager.clone(), status.clone()));
                source.set_weak(Arc::downgrade(&source));
                let weak_source = Arc::downgrade(&source);
                let server_name = status.name.clone();
                ctx.on_emit("mcp-manager/status", move |changed: &String| {
                    if changed == &server_name
                        && let Some(source) = weak_source.upgrade()
                    {
                        source.refresh();
                    }
                });
                let server = status.name.clone();
                let disposer = accounts.register(ConnectorAccountRegistration {
                    key: format!("mcp:{server}"),
                    package_name: None,
                    source,
                    operations: vec![
                        ConnectorAccountOperation {
                            kind: "connect".into(),
                            notice: Some(json!({ "en": "MCP authorization started", "zh": "MCP 授权已启动" })),
                        },
                        ConnectorAccountOperation {
                            kind: "sign-out".into(),
                            notice: Some(json!({ "en": "MCP authorization removed", "zh": "MCP 授权已移除" })),
                        },
                        ConnectorAccountOperation {
                            kind: "retry".into(),
                            notice: Some(json!({ "en": "MCP server restarted", "zh": "MCP 服务已重启" })),
                        },
                    ],
                    copy: json!({
                        "title": { "en": server, "zh": server },
                        "hint": { "en": "Managed MCP server account", "zh": "受管理的 MCP 服务账户" },
                        "activation": {
                            "title": { "en": server, "zh": server },
                            "body": { "en": "Restart the server to reconnect it.", "zh": "重启服务以重新连接。" },
                            "connect": { "en": "Retry", "zh": "重试" }
                        }
                    }),
                    present: Arc::new(move |view| present_with_oauth(view, oauth)),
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
        let authorization = account
            .as_ref()
            .and_then(|value| value.get("authorization"));
        let operation = authorization
            .filter(|attempt| {
                !matches!(
                    attempt["phase"].as_str(),
                    Some("authorized" | "cancelled" | "failed")
                )
            })
            .map(|attempt| {
                let mut operation = json!({
                    "id": attempt["id"],
                    "kind": "connect",
                    "phase": attempt["phase"],
                    "cancellable": true,
                });
                if let Some(url) = attempt.get("authorizationUrl") {
                    operation["authorizationUrl"] = url.clone();
                }
                operation
            })
            .or_else(|| self.operation.read().clone());
        let result = authorization
            .filter(|attempt| {
                matches!(
                    attempt["phase"].as_str(),
                    Some("authorized" | "cancelled" | "failed")
                )
            })
            .map(|attempt| {
                json!({
                    "id": attempt["id"],
                    "kind": "connect",
                    "outcome": match attempt["phase"].as_str() {
                        Some("authorized") => "succeeded",
                        Some("cancelled") => "cancelled",
                        _ => "failed",
                    },
                })
            })
            .or_else(|| self.result.read().clone());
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
            if !matches!(kind, "retry" | "connect" | "sign-out") {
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
            let operation_kind = kind.to_string();
            if kind == "connect" {
                match self.manager.start_authorization(&self.server).await {
                    Ok(attempt) => {
                        if let Some(status) = self
                            .manager
                            .list_servers()
                            .await
                            .into_iter()
                            .find(|status| status.name == self.server)
                        {
                            *self.status.write() = Some(status);
                        }
                        self.notify();
                        return Ok(attempt.id);
                    }
                    Err(error) => return Err(error),
                }
            }
            *self.operation.write() = Some(json!({
                "id": id,
                "kind": operation_kind,
                "phase": "connecting",
                "cancellable": false,
            }));
            *self.result.write() = None;
            self.notify();
            let action = if kind == "sign-out" {
                self.manager.sign_out(&self.server).await
            } else {
                self.manager
                    .reconnect_server(&self.server)
                    .await
                    .map(|status| {
                        *self.status.write() = Some(status);
                    })
            };
            match action {
                Ok(()) => {
                    if kind == "sign-out"
                        && let Some(status) = self
                            .manager
                            .list_servers()
                            .await
                            .into_iter()
                            .find(|status| status.name == self.server)
                    {
                        *self.status.write() = Some(status);
                    }
                    *self.result.write() = Some(json!({
                        "id": id,
                        "kind": operation_kind,
                        "outcome": "succeeded",
                    }));
                    *self.operation.write() = None;
                    self.notify();
                    Ok(id)
                }
                Err(error) => {
                    *self.result.write() = Some(json!({
                        "id": id,
                        "kind": operation_kind,
                        "outcome": "failed",
                    }));
                    *self.operation.write() = None;
                    self.notify();
                    Err(error)
                }
            }
        })
    }

    fn cancel<'a>(&'a self, id: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            self.manager.cancel_authorization(&self.server, id).await?;
            if let Some(status) = self
                .manager
                .list_servers()
                .await
                .into_iter()
                .find(|status| status.name == self.server)
            {
                *self.status.write() = Some(status);
            }
            self.notify();
            Ok(())
        })
    }
}

fn localized(en: &str, zh: &str) -> Value {
    json!({ "en": en, "zh": zh })
}

fn present_with_oauth(view: Value, oauth: bool) -> Value {
    let Some(status) = view["account"]["status"].as_str() else {
        return json!({
            "phase": "checking",
            "status": localized("Checking MCP server", "正在检查 MCP 服务"),
            "buttons": [],
            "notes": []
        });
    };
    if oauth {
        let attempt = &view["account"]["authorization"];
        let attempt_phase = attempt["phase"].as_str();
        let running = matches!(
            attempt_phase,
            Some("starting" | "waiting-browser" | "exchanging" | "committing")
        );
        let authorized = attempt_phase == Some("authorized");
        let (label, operation, command_kind) = if running {
            ("Cancel", "connect", "cancel")
        } else if authorized {
            ("Sign out", "sign-out", "start")
        } else {
            ("Authorize", "connect", "start")
        };
        let mut command = json!({ "kind": command_kind });
        if command_kind == "start" {
            command["operation"] = json!(operation);
        }
        let mut display = json!({
            "phase": if running { "connecting" } else if authorized { "connected" } else { attempt_phase.unwrap_or("unavailable") },
            "status": localized(status, status),
            "buttons": [{
                "label": localized(label, match label { "Cancel" => "取消", "Sign out" => "退出登录", _ => "授权" }),
                "command": command,
                "variant": if running { "ghost" } else { "primary" }
            }],
            "notes": []
        });
        if let Some(attempt_phase) = attempt_phase {
            display["authorization"] = json!({
                "phase": attempt_phase,
                "authorizationUrl": attempt.get("authorizationUrl").cloned().unwrap_or(Value::Null),
            });
        }
        return display;
    }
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

    #[tokio::test]
    async fn oauth_connector_routes_start_and_cancel_to_the_manager() {
        use dsh_credentials::CredentialsService;

        let directory = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        CredentialsService::new(
            &ctx,
            Some(directory.path().join(".credentials.yaml")),
            Some(directory.path().to_path_buf()),
        );
        ConnectorAccountsService::install(ctx.clone());
        McpManagerPlugin
            .apply(
                &ctx,
                json!({
                    "servers": {
                        "fixture": {
                            "enabled": false,
                            "url": "https://mcp.example.test/server",
                            "oauth": { "credentialKey": "mcp-client/fixture" }
                        }
                    }
                }),
            )
            .await
            .unwrap();
        McpAccountPlugin.apply(&ctx, Value::Null).await.unwrap();

        let accounts = ctx.get::<ConnectorAccountsService>().unwrap();
        let error = accounts.start("mcp:fixture", "connect").await.unwrap_err();
        assert!(error.to_string().contains("Web server is unavailable"));
        accounts
            .cancel("mcp:fixture", "stale-attempt")
            .await
            .unwrap();
    }

    #[test]
    fn presents_retry_only_for_retryable_server_states() {
        let connected = present_with_oauth(json!({ "account": { "status": "connected" } }), false);
        assert_eq!(connected["phase"], "connected");
        assert_eq!(connected["buttons"], json!([]));

        let failed = present_with_oauth(json!({ "account": { "status": "error" } }), false);
        assert_eq!(failed["phase"], "unavailable");
        assert_eq!(failed["buttons"][0]["command"]["operation"], "retry");
    }

    #[test]
    fn presents_oauth_authorization_and_cancellation_operations() {
        let waiting = present_with_oauth(
            json!({
                "account": {
                    "status": "waiting-authorization",
                    "authorization": {
                        "id": "attempt-1",
                        "phase": "waiting-browser",
                        "authorizationUrl": "https://issuer.example/authorize"
                    }
                }
            }),
            true,
        );
        assert_eq!(waiting["phase"], "connecting");
        assert_eq!(waiting["buttons"][0]["command"]["kind"], "cancel");
        assert_eq!(waiting["authorization"]["phase"], "waiting-browser");
        assert_eq!(
            waiting["authorization"]["authorizationUrl"],
            "https://issuer.example/authorize"
        );

        let available = present_with_oauth(
            json!({
                "account": { "status": "disabled", "authorization": null }
            }),
            true,
        );
        assert_eq!(available["buttons"][0]["command"]["operation"], "connect");
    }
}
