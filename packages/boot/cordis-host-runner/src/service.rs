//! Dynamic Cordis runner service and Typert Remote surface.

use std::collections::HashSet;
use std::sync::Arc;

use dsh_agent::AgentRegistry;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_llm::{ContentBlock, MessageSource, create_user_message};
use dsh_tools::ToolsService;
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::inspect::CordisInspectRegistryService;
use crate::registry::{DynamicCordisRegistry, DynamicPlugin, PackageDefinition, PendingRequest};
use crate::runtime::HostRun;
use crate::types::*;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRunnerConfig {
    #[serde(default = "default_vm_timeout")]
    pub vm_timeout_ms: u64,
    #[serde(default = "default_inspect_timeout")]
    pub client_inspect_timeout_ms: u64,
}

fn default_vm_timeout() -> u64 {
    5000
}
fn default_inspect_timeout() -> u64 {
    10_000
}

pub struct DynamicCordisRunnerService {
    ctx: Context,
    gateway: Arc<TypertGatewayService>,
    registry: Arc<DynamicCordisRegistry>,
    inspect: Arc<CordisInspectRegistryService>,
    config: DynamicCordisRunnerConfig,
    render_failures: Mutex<HashMap<String, DynamicCordisRenderFailure>>,
    guard_failures: Mutex<HashMap<String, Value>>,
    starting:
        Mutex<HashMap<String, tokio::sync::watch::Sender<Option<DynamicCordisHostHalfResult>>>>,
    runtime_failures: Mutex<HashSet<(String, String)>>,
}

use std::collections::HashMap;

impl DynamicCordisRunnerService {
    pub fn new(
        ctx: Context,
        gateway: Arc<TypertGatewayService>,
        config: DynamicCordisRunnerConfig,
    ) -> Arc<Self> {
        let registry = DynamicCordisRegistry::new();
        let inspect =
            CordisInspectRegistryService::new(gateway.clone(), config.client_inspect_timeout_ms);
        Arc::new(Self {
            ctx,
            gateway,
            registry,
            inspect,
            config,
            render_failures: Mutex::new(HashMap::new()),
            guard_failures: Mutex::new(HashMap::new()),
            starting: Mutex::new(HashMap::new()),
            runtime_failures: Mutex::new(HashSet::new()),
        })
    }

    pub fn registry(&self) -> Arc<DynamicCordisRegistry> {
        Arc::clone(&self.registry)
    }
    pub fn inspect(&self) -> Arc<CordisInspectRegistryService> {
        Arc::clone(&self.inspect)
    }

    pub fn define(
        &self,
        request: DynamicCordisDefineRequest,
    ) -> anyhow::Result<DynamicCordisDefineReceipt> {
        self.registry.define(request)
    }

    pub async fn run(
        &self,
        agent_id: &str,
        plugin_id: &str,
        package_id: &str,
        mode: CordisDynamicRunMode,
    ) -> anyhow::Result<Value> {
        self.run_with_cancel(agent_id, plugin_id, package_id, mode, None)
            .await
    }

    pub async fn run_with_cancel(
        &self,
        agent_id: &str,
        plugin_id: &str,
        package_id: &str,
        mode: CordisDynamicRunMode,
        cancel: Option<CancellationToken>,
    ) -> anyhow::Result<Value> {
        let plugin = match self.owned(agent_id, plugin_id) {
            Ok(plugin) => plugin,
            Err(error) => {
                return Ok(
                    json!({ "ok": false, "reason": "plugin-missing", "message": error.to_string() }),
                );
            }
        };
        let definition = match self.definition(&plugin, package_id) {
            Ok(definition) => definition,
            Err(error) => {
                return Ok(
                    json!({ "ok": false, "reason": "package-missing", "message": error.to_string() }),
                );
            }
        };
        if let Err(message) = self.validate_mode(&plugin, &definition, &mode) {
            return Ok(
                json!({ "ok": false, "reason": "invalid-mode", "message": message.to_string() }),
            );
        }
        if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return Ok(
                json!({ "ok": false, "reason": "cancelled", "message": format!("the run request for dynamic plugin \"{plugin_id}\" was cancelled before activation") }),
            );
        }
        if self.registry.pending_request_for(plugin_id).is_some() {
            return Ok(
                json!({ "ok": false, "reason": "transition-in-flight", "message": format!("dynamic plugin \"{plugin_id}\" already has a pending run request") }),
            );
        }
        let attempt = self.registry.create_attempt(
            plugin_id,
            package_id,
            mode.clone(),
            definition.host_code.is_some(),
            definition.client_code.is_some(),
        );
        let run_id = attempt.plugin_run_id.clone();
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            plugin.next_package_id = Some(package_id.to_string());
            plugin.latest_run = Some(attempt.clone());
        });
        if definition.client_code.is_none() {
            let started = self
                .activate(agent_id, plugin_id, &definition, attempt.clone())
                .await?;
            return Ok(self.run_response(&plugin, &started, &attempt));
        }
        let request_id = self.registry.mint_approval_id();
        let requires_approval = !plugin.client_version_updates_approved
            && !plugin.approved_client_packages.contains(package_id);
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            if let Some(latest) = plugin.latest_run.as_mut() {
                latest.approval_request_id = Some(request_id.clone());
                latest.requires_approval = Some(requires_approval);
                latest.status = if requires_approval {
                    "awaiting-approval"
                } else {
                    "starting-host"
                }
                .into();
            }
        });
        self.registry.arm_request(PendingRequest {
            request_id: request_id.clone(),
            agent_id: agent_id.to_string(),
            plugin_id: plugin_id.to_string(),
            package_id: package_id.to_string(),
            plugin_run_id: run_id.clone(),
            mode: mode.clone(),
            requires_approval,
        });
        let request = DynamicCordisRunRequest {
            request_id: request_id.clone(),
            agent_id: agent_id.to_string(),
            plugin_id: plugin_id.to_string(),
            package_id: package_id.to_string(),
            mode,
            name: definition.name.clone(),
            purpose: definition.purpose.clone(),
            requires_approval,
        };
        self.emit("cordis/request-run", &request);
        Ok(json!({
            "ok": true,
            "status": if requires_approval { "awaiting-approval" } else { "starting" },
            "pluginId": plugin_id,
            "packageId": package_id,
            "pluginRunId": run_id,
            "waitingFor": [],
            "currentPackageId": plugin.current_package_id,
            "nextPackageId": package_id,
        }))
    }

    pub async fn run_host_half(
        &self,
        agent_id: &str,
        plugin_id: &str,
        package_id: &str,
        mode: CordisDynamicRunMode,
        request_id: Option<&str>,
        approve_future_versions: bool,
    ) -> anyhow::Result<DynamicCordisHostHalfResult> {
        let plugin = match self.owned(agent_id, plugin_id) {
            Ok(plugin) => plugin,
            Err(error) => {
                return Ok(DynamicCordisHostHalfResult::Failed {
                    ok: false,
                    message: error.to_string(),
                    stack: None,
                });
            }
        };
        let definition = match self.definition(&plugin, package_id) {
            Ok(definition) => definition,
            Err(error) => {
                return Ok(DynamicCordisHostHalfResult::Failed {
                    ok: false,
                    message: error.to_string(),
                    stack: None,
                });
            }
        };
        if let Err(message) = self.validate_mode(&plugin, &definition, &mode) {
            return Ok(DynamicCordisHostHalfResult::Failed {
                ok: false,
                message: message.to_string(),
                stack: None,
            });
        }
        let attempt = if let Some(request_id) = request_id {
            let pending = self.registry.peek_request(request_id).ok_or_else(|| {
                anyhow::anyhow!(
                    "run request \"{request_id}\" does not authorize {plugin_id}/{package_id}"
                )
            })?;
            if pending.plugin_id != plugin_id
                || pending.package_id != package_id
                || pending.mode != mode
            {
                anyhow::bail!(
                    "run request \"{request_id}\" does not authorize {plugin_id}/{package_id}"
                );
            }
            let latest = plugin.latest_run.clone().ok_or_else(|| anyhow::anyhow!("run request \"{request_id}\" no longer identifies the latest run of {plugin_id}"))?;
            if latest.plugin_run_id != pending.plugin_run_id {
                anyhow::bail!(
                    "run request \"{request_id}\" no longer identifies the latest run of {plugin_id}"
                );
            }
            let expected = if pending.requires_approval {
                "awaiting-approval"
            } else {
                "starting-host"
            };
            if latest.status != expected
                && !(!pending.requires_approval && latest.status == "client-pending")
            {
                anyhow::bail!(
                    "run request \"{request_id}\" no longer identifies the latest run of {plugin_id}"
                );
            }
            self.registry.with_plugin_mut(plugin_id, |plugin| {
                if pending.requires_approval {
                    plugin
                        .approved_client_packages
                        .insert(package_id.to_string());
                    if approve_future_versions {
                        plugin.client_version_updates_approved = true;
                    }
                }
            });
            latest
        } else {
            if self.registry.pending_request_for(plugin_id).is_some() {
                anyhow::bail!("dynamic plugin \"{plugin_id}\" has pending run request");
            }
            if definition.client_code.is_some() {
                self.registry.with_plugin_mut(plugin_id, |plugin| {
                    plugin
                        .approved_client_packages
                        .insert(package_id.to_string());
                });
            }
            plugin
                .latest_run
                .clone()
                .filter(|attempt| attempt.package_id == package_id && attempt.mode == mode)
                .unwrap_or_else(|| {
                    let attempt = self.registry.create_attempt(
                        plugin_id,
                        package_id,
                        mode.clone(),
                        definition.host_code.is_some(),
                        definition.client_code.is_some(),
                    );
                    self.registry.with_plugin_mut(plugin_id, |plugin| {
                        plugin.next_package_id = Some(package_id.to_string());
                        plugin.latest_run = Some(attempt.clone());
                    });
                    attempt
                })
        };
        self.activate(agent_id, plugin_id, &definition, attempt)
            .await
    }

    async fn activate(
        &self,
        agent_id: &str,
        plugin_id: &str,
        definition: &PackageDefinition,
        attempt: DynamicCordisRunAttempt,
    ) -> anyhow::Result<DynamicCordisHostHalfResult> {
        let mut receiver = {
            let mut starting = self.starting.lock();
            if let Some(sender) = starting.get(plugin_id) {
                Some(sender.subscribe())
            } else {
                let (sender, _) = tokio::sync::watch::channel(None);
                starting.insert(plugin_id.to_string(), sender);
                None
            }
        };
        if let Some(receiver) = receiver.as_mut() {
            loop {
                if let Some(result) = receiver.borrow_and_update().clone() {
                    return Ok(result);
                }
                if receiver.changed().await.is_err() {
                    anyhow::bail!(
                        "dynamic plugin \"{plugin_id}\" activation stopped before completion"
                    );
                }
            }
        }
        let result = match self
            .start_host(agent_id, plugin_id, definition, attempt)
            .await
        {
            Ok(result) => result,
            Err(error) => DynamicCordisHostHalfResult::Failed {
                ok: false,
                message: error.to_string(),
                stack: None,
            },
        };
        if let Some(sender) = self.starting.lock().get(plugin_id).cloned() {
            let _ = sender.send_replace(Some(result.clone()));
        }
        self.starting.lock().remove(plugin_id);
        Ok(result)
    }

    async fn start_host(
        &self,
        _agent_id: &str,
        plugin_id: &str,
        definition: &PackageDefinition,
        attempt: DynamicCordisRunAttempt,
    ) -> anyhow::Result<DynamicCordisHostHalfResult> {
        let existing = self
            .registry
            .get(plugin_id)
            .and_then(|plugin| plugin.run.clone());
        if let Some(run) = existing {
            if run.package_id == definition.package_id && run.plugin_run_id == attempt.plugin_run_id
            {
                return Ok(DynamicCordisHostHalfResult::Ok(
                    DynamicCordisHostHalfSuccess {
                        ok: true,
                        plugin_id: plugin_id.into(),
                        package_id: definition.package_id.clone(),
                        plugin_run_id: run.plugin_run_id.clone(),
                        waiting_for: run.waiting_for(),
                        started_here: false,
                    },
                ));
            }
            run.dispose_async().await;
        }
        let session_id = self
            .registry
            .get(plugin_id)
            .map(|plugin| plugin.session_id.clone())
            .unwrap_or_default();
        let run = match HostRun::start(
            self.ctx.child("cordis-dynamic"),
            plugin_id.to_string(),
            definition.package_id.clone(),
            attempt.plugin_run_id.clone(),
            session_id,
            definition
                .host_code
                .clone()
                .unwrap_or_else(|| "return { apply(ctx) {} }".into()),
            self.config.vm_timeout_ms,
        )
        .await
        {
            Ok(run) => run,
            Err(error) => {
                let message = error.to_string();
                self.registry.with_plugin_mut(plugin_id, |plugin| {
                    if let Some(latest) = plugin
                        .latest_run
                        .as_mut()
                        .filter(|latest| latest.plugin_run_id == attempt.plugin_run_id)
                    {
                        latest.status = "failed".into();
                        latest.host = DynamicCordisHalfState {
                            status: "failed".into(),
                            waiting_for: Vec::new(),
                            error: Some(message.clone()),
                        };
                        latest.error = Some(DynamicCordisRunDiagnostic {
                            phase: "host-load".into(),
                            message: message.clone(),
                            stack: None,
                            plugin_id: plugin.plugin_id.clone(),
                            package_id: latest.package_id.clone(),
                            plugin_run_id: latest.plugin_run_id.clone(),
                        });
                    }
                });
                return Ok(DynamicCordisHostHalfResult::Failed {
                    ok: false,
                    message,
                    stack: None,
                });
            }
        };
        let registry = Arc::clone(&self.registry);
        let plugin_id_for_hook = plugin_id.to_string();
        let run_id = attempt.plugin_run_id.clone();
        run.set_ready_hook(Arc::new(move |waiting| {
            registry.with_plugin_mut(&plugin_id_for_hook, |plugin| {
                if let Some(latest) = plugin
                    .latest_run
                    .as_mut()
                    .filter(|latest| latest.plugin_run_id == run_id)
                {
                    latest.host = DynamicCordisHalfState {
                        status: if waiting.is_empty() {
                            "running"
                        } else {
                            "waiting"
                        }
                        .into(),
                        waiting_for: waiting,
                        error: None,
                    };
                    latest.status = if latest.client.status == "pending" {
                        "client-pending"
                    } else if latest.host.status == "waiting" || latest.client.status == "waiting" {
                        "waiting"
                    } else {
                        "running"
                    }
                    .into();
                }
            });
        }));
        let waiting = run.waiting_for();
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            plugin.run = Some(Arc::clone(&run));
            if let Some(latest) = plugin
                .latest_run
                .as_mut()
                .filter(|latest| latest.plugin_run_id == attempt.plugin_run_id)
            {
                latest.host = DynamicCordisHalfState {
                    status: if definition.host_code.is_some() {
                        if waiting.is_empty() {
                            "running"
                        } else {
                            "waiting"
                        }
                    } else {
                        "absent"
                    }
                    .into(),
                    waiting_for: waiting.clone(),
                    error: None,
                };
                if definition.client_code.is_none() {
                    plugin.current_package_id = Some(definition.package_id.clone());
                    plugin.next_package_id = None;
                    latest.status = if waiting.is_empty() {
                        "running"
                    } else {
                        "waiting"
                    }
                    .into();
                    latest.error = None;
                } else {
                    latest.status = "client-pending".into();
                }
            }
        });
        self.emit(
            "cordis/dynamic-package",
            &DynamicCordisPackage {
                plugin_id: plugin_id.into(),
                package_id: definition.package_id.clone(),
                plugin_run_id: attempt.plugin_run_id.clone(),
                name: definition.name.clone(),
            },
        );
        Ok(DynamicCordisHostHalfResult::Ok(
            DynamicCordisHostHalfSuccess {
                ok: true,
                plugin_id: plugin_id.into(),
                package_id: definition.package_id.clone(),
                plugin_run_id: attempt.plugin_run_id,
                waiting_for: waiting,
                started_here: true,
            },
        ))
    }

    pub fn get_client_code(
        &self,
        agent_id: &str,
        plugin_id: &str,
        run_id: &str,
    ) -> anyhow::Result<DynamicCordisClientSource> {
        let plugin = self.owned(agent_id, plugin_id)?;
        let run = plugin.run.as_ref().ok_or_else(|| {
            anyhow::anyhow!("dynamic plugin \"{plugin_id}\" is not running activation \"{run_id}\"")
        })?;
        if run.plugin_run_id != run_id {
            anyhow::bail!("dynamic plugin \"{plugin_id}\" is not running activation \"{run_id}\"");
        }
        let definition = self.definition(&plugin, &run.package_id)?;
        let code = definition
            .client_code
            .ok_or_else(|| anyhow::anyhow!("package \"{}\" has no Client half", run.package_id))?;
        Ok(DynamicCordisClientSource {
            code,
            name: definition.name,
            plugin_id: plugin_id.into(),
            package_id: run.package_id.clone(),
            plugin_run_id: run_id.into(),
        })
    }

    pub async fn resolve_request_run(
        &self,
        request_id: &str,
        resolution: DynamicCordisRunResolution,
    ) -> anyhow::Result<DynamicCordisResolveAck> {
        let Some(pending) = self.registry.peek_request(request_id) else {
            return Ok(DynamicCordisResolveAck { accepted: false });
        };
        let Some(plugin) = self.registry.get(&pending.plugin_id) else {
            return Ok(DynamicCordisResolveAck { accepted: false });
        };
        let active_run = plugin.run.as_ref().map(|run| run.plugin_run_id.as_str());
        let stale = if resolution.ok {
            active_run != resolution.plugin_run_id.as_deref()
        } else {
            resolution
                .plugin_run_id
                .as_deref()
                .is_some_and(|run_id| active_run != Some(run_id))
        };
        if stale {
            return Ok(DynamicCordisResolveAck { accepted: false });
        }
        self.registry.claim_request(request_id);
        let outcome = if !pending.requires_approval {
            "completed"
        } else if resolution.ok {
            "approved"
        } else if resolution.reason.as_deref() == Some("rejected") {
            "rejected"
        } else {
            "failed"
        };
        self.settle(&plugin, resolution.clone()).await;
        self.steer_run_outcome(&pending, &resolution);
        self.emit(
            "cordis/request-run-resolved",
            &DynamicCordisRequestResolved {
                request_id: request_id.into(),
                outcome: outcome.into(),
            },
        );
        Ok(DynamicCordisResolveAck { accepted: true })
    }

    pub async fn settle_user_run(
        &self,
        agent_id: &str,
        plugin_id: &str,
        resolution: DynamicCordisRunResolution,
    ) -> anyhow::Result<Value> {
        let plugin = self.owned(agent_id, plugin_id)?;
        let waiting = resolution.waiting_for.clone();
        self.settle(&plugin, resolution.clone()).await;
        if !resolution.ok {
            let reason = resolution
                .reason
                .unwrap_or_else(|| "client-half-failed".into());
            let message = resolution.message.unwrap_or_else(|| reason.clone());
            let mut response = json!({ "ok": false, "reason": reason, "message": message });
            if let Some(stack) = resolution.stack {
                response["stack"] = json!(stack);
            }
            self.inject_panel_outcome(agent_id, plugin_id, &response);
            return Ok(response);
        }
        let Some(run) = plugin.run.clone() else {
            let response = json!({ "ok": false, "reason": "client-half-failed", "message": format!("activation \"{}\" is no longer active", resolution.plugin_run_id.unwrap_or_default()) });
            self.inject_panel_outcome(agent_id, plugin_id, &response);
            return Ok(response);
        };
        let attempt = plugin.latest_run.clone().unwrap_or_else(|| {
            self.registry.create_attempt(
                &plugin.plugin_id,
                &run.package_id,
                CordisDynamicRunMode::Run,
                true,
                true,
            )
        });
        let started = DynamicCordisHostHalfResult::Ok(DynamicCordisHostHalfSuccess {
            ok: true,
            plugin_id: plugin.plugin_id.clone(),
            package_id: run.package_id.clone(),
            plugin_run_id: run.plugin_run_id.clone(),
            waiting_for: run.waiting_for(),
            started_here: false,
        });
        let mut response = self.run_response(&plugin, &started, &attempt);
        if let Some(waiting) = waiting {
            response["clientWaitingFor"] = json!(waiting);
        }
        self.inject_panel_outcome(agent_id, plugin_id, &response);
        Ok(response)
    }

    async fn settle(&self, plugin: &DynamicPlugin, resolution: DynamicCordisRunResolution) {
        if !resolution.ok {
            if resolution.reason.as_deref() == Some("rejected") {
                self.registry.with_plugin_mut(&plugin.plugin_id, |plugin| {
                    if let Some(attempt) = plugin.latest_run.as_mut() {
                        attempt.status = "rejected".into();
                        attempt.error = Some(DynamicCordisRunDiagnostic {
                            phase: "approval".into(),
                            message: resolution
                                .message
                                .clone()
                                .unwrap_or_else(|| "the run request was declined".into()),
                            stack: resolution.stack.clone(),
                            plugin_id: plugin.plugin_id.clone(),
                            package_id: attempt.package_id.clone(),
                            plugin_run_id: attempt.plugin_run_id.clone(),
                        });
                        attempt.client = DynamicCordisHalfState {
                            status: "stopped".into(),
                            waiting_for: Vec::new(),
                            error: None,
                        };
                    }
                });
                return;
            }
            let owns_run = plugin.run.as_ref().is_some_and(|run| {
                run.plugin_run_id == resolution.plugin_run_id.as_deref().unwrap_or_default()
                    && resolution.started_here != Some(false)
            });
            if owns_run && let Some(run) = plugin.run.clone() {
                run.dispose_async().await;
            }
            self.registry.with_plugin_mut(&plugin.plugin_id, |plugin| {
                if owns_run {
                    plugin.run = None;
                }
                if let Some(attempt) = plugin.latest_run.as_mut() {
                    attempt.status = "failed".into();
                    attempt.error = Some(DynamicCordisRunDiagnostic {
                        phase: if resolution.reason.as_deref() == Some("host-half-failed") {
                            "host-apply"
                        } else {
                            "client-apply"
                        }
                        .into(),
                        message: resolution.message.clone().unwrap_or_else(|| {
                            resolution.reason.clone().unwrap_or_else(|| "failed".into())
                        }),
                        stack: resolution.stack.clone(),
                        plugin_id: plugin.plugin_id.clone(),
                        package_id: attempt.package_id.clone(),
                        plugin_run_id: attempt.plugin_run_id.clone(),
                    });
                }
            });
            return;
        }
        let Some(run) = plugin.run.clone() else {
            return;
        };
        if run.plugin_run_id != resolution.plugin_run_id.as_deref().unwrap_or_default() {
            return;
        }
        self.registry.with_plugin_mut(&plugin.plugin_id, |plugin| {
            plugin.current_package_id = Some(run.package_id.clone());
            plugin.next_package_id = None;
            if let Some(attempt) = plugin
                .latest_run
                .as_mut()
                .filter(|attempt| attempt.plugin_run_id == run.plugin_run_id)
            {
                attempt.client = DynamicCordisHalfState {
                    status: if resolution.waiting_for.as_ref().is_none_or(Vec::is_empty) {
                        "running"
                    } else {
                        "waiting"
                    }
                    .into(),
                    waiting_for: resolution.waiting_for.clone().unwrap_or_default(),
                    error: None,
                };
                attempt.status =
                    if attempt.host.status == "waiting" || attempt.client.status == "waiting" {
                        "waiting"
                    } else {
                        "running"
                    }
                    .into();
                attempt.error = None;
                attempt.approval_request_id = None;
                attempt.requires_approval = None;
            }
        });
    }

    pub async fn stop(&self, agent_id: &str, plugin_id: &str) -> DynamicCordisStopResponse {
        let Ok(plugin) = self.owned(agent_id, plugin_id) else {
            return DynamicCordisStopResponse::Failed {
                ok: false,
                reason: "plugin-missing".into(),
                message: missing_plugin(plugin_id),
            };
        };
        if plugin.run.is_none() && self.registry.pending_request_for(plugin_id).is_none() {
            return DynamicCordisStopResponse::Failed {
                ok: false,
                reason: "not-running".into(),
                message: format!("dynamic plugin \"{plugin_id}\" is not running"),
            };
        }
        self.cancel_pending(
            plugin_id,
            &format!("dynamic plugin \"{plugin_id}\" was stopped before approval"),
        );
        self.retract(&plugin).await;
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            if let Some(attempt) = plugin.latest_run.as_mut() {
                attempt.status = "stopped".into();
                if attempt.host.status != "absent" {
                    attempt.host.status = "stopped".into();
                    attempt.host.waiting_for.clear();
                }
                if attempt.client.status != "absent" {
                    attempt.client.status = "stopped".into();
                    attempt.client.waiting_for.clear();
                }
            }
        });
        DynamicCordisStopResponse::Ok { ok: true }
    }

    pub async fn stop_from_panel(
        &self,
        agent_id: &str,
        plugin_id: &str,
    ) -> DynamicCordisStopResponse {
        let result = self.stop(agent_id, plugin_id).await;
        if matches!(result, DynamicCordisStopResponse::Ok { .. }) {
            self.inject_agent_message(
                agent_id,
                format!("The user stopped Cordis Plugin {plugin_id}. It is no longer running."),
                false,
            );
        }
        result
    }

    pub async fn undefine_from_panel(
        &self,
        agent_id: &str,
        plugin_id: &str,
    ) -> DynamicCordisUndefineReceipt {
        let result = self.undefine(agent_id, plugin_id).await;
        if matches!(result, DynamicCordisUndefineReceipt::Ok { .. }) {
            self.inject_agent_message(agent_id, format!("The user removed Cordis Plugin {plugin_id} and all of its Packages. The Plugin no longer exists."), false);
        }
        result
    }

    pub async fn undefine(&self, agent_id: &str, plugin_id: &str) -> DynamicCordisUndefineReceipt {
        let Ok(plugin) = self.owned(agent_id, plugin_id) else {
            return DynamicCordisUndefineReceipt::Failed {
                ok: false,
                reason: "plugin-missing".into(),
                message: missing_plugin(plugin_id),
            };
        };
        let was_running = plugin.run.is_some();
        self.cancel_pending(
            plugin_id,
            &format!("dynamic plugin \"{plugin_id}\" was removed before approval"),
        );
        self.retract(&plugin).await;
        self.registry.delete(plugin_id);
        DynamicCordisUndefineReceipt::Ok {
            ok: true,
            was_running,
        }
    }

    fn cancel_pending(&self, plugin_id: &str, message: &str) {
        let Some(request_id) = self.registry.pending_request_for(plugin_id) else {
            return;
        };
        let Some(pending) = self.registry.claim_request(&request_id) else {
            return;
        };
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            if let Some(attempt) = plugin
                .latest_run
                .as_mut()
                .filter(|attempt| attempt.plugin_run_id == pending.plugin_run_id)
            {
                attempt.status = "cancelled".into();
                attempt.error = Some(DynamicCordisRunDiagnostic {
                    phase: "approval".into(),
                    message: message.into(),
                    stack: None,
                    plugin_id: plugin.plugin_id.clone(),
                    package_id: attempt.package_id.clone(),
                    plugin_run_id: attempt.plugin_run_id.clone(),
                });
                attempt.approval_request_id = None;
                attempt.requires_approval = None;
            }
        });
        self.emit(
            "cordis/request-run-resolved",
            &DynamicCordisRequestResolved {
                request_id,
                outcome: "cancelled".into(),
            },
        );
    }

    async fn retract(&self, plugin: &DynamicPlugin) {
        if let Some(run) = plugin.run.clone() {
            run.dispose_async().await;
            self.emit(
                "cordis/dynamic-retract",
                &DynamicCordisRetracted {
                    plugin_id: plugin.plugin_id.clone(),
                    package_id: run.package_id.clone(),
                    plugin_run_id: run.plugin_run_id.clone(),
                },
            );
        }
        self.registry.with_plugin_mut(&plugin.plugin_id, |plugin| {
            plugin.run = None;
        });
    }

    pub fn inventory(&self) -> Vec<DynamicCordisInventoryRow> {
        self.registry.inventory()
    }

    pub fn snapshot(&self, agent_id: &str) -> Vec<Value> {
        let failures = self.render_failures.lock();
        self.inventory()
            .into_iter()
            .filter(|row| row.agent_id == agent_id)
            .map(|row| {
                let plugin_id = row.plugin_id.clone();
                let mut value = serde_json::to_value(row).unwrap_or(Value::Null);
                if let Some(object) = value.as_object_mut() {
                    object.remove("agentId");
                }
                if let Some(active) = value.get_mut("activeRun") {
                    let handlers = self
                        .registry
                        .get(&plugin_id)
                        .and_then(|plugin| plugin.run.clone())
                        .map(|run| run.handler_names())
                        .unwrap_or_default();
                    active["handlers"] = json!(handlers);
                    if let Some(run_id) = active.get("pluginRunId").and_then(Value::as_str)
                        && let Some(failure) = failures.get(run_id)
                    {
                        active["renderFailure"] =
                            serde_json::to_value(failure).unwrap_or(Value::Null);
                    }
                }
                value
            })
            .collect()
    }

    pub fn report_render_failure(
        &self,
        agent_id: &str,
        plugin_id: &str,
        run_id: &str,
        failure: DynamicCordisRenderFailure,
    ) {
        let Ok(plugin) = self.owned(agent_id, plugin_id) else {
            return;
        };
        if plugin.run.as_ref().map(|run| run.plugin_run_id.as_str()) != Some(run_id) {
            return;
        }
        let first_report = !self.render_failures.lock().contains_key(run_id);
        self.render_failures
            .lock()
            .insert(run_id.to_string(), failure.clone());
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            if let Some(attempt) = plugin
                .latest_run
                .as_mut()
                .filter(|attempt| attempt.plugin_run_id == run_id)
            {
                attempt.error = Some(DynamicCordisRunDiagnostic {
                    phase: "client-render".into(),
                    message: failure.message.clone(),
                    stack: failure.stack.clone(),
                    plugin_id: plugin.plugin_id.clone(),
                    package_id: attempt.package_id.clone(),
                    plugin_run_id: attempt.plugin_run_id.clone(),
                });
                attempt.client = DynamicCordisHalfState {
                    status: "failed".into(),
                    waiting_for: attempt.client.waiting_for.clone(),
                    error: Some(failure.message.clone()),
                };
                attempt.status = "failed".into();
            }
        });
        if first_report {
            let package_id = plugin
                .run
                .as_ref()
                .map(|run| run.package_id.as_str())
                .unwrap_or_default();
            let details = Self::error_details(&failure.message, failure.stack.as_deref());
            let text = format!(
                "Cordis Client UI {plugin_id}/{package_id} ({run_id}) failed while rendering Slot \"{}\" after activation.\n{details}\nentryAbdicated: {}\nReport the Client render failure to the user; the definition can be stopped through the Cordis panel.",
                failure.slot, failure.abdicated
            );
            self.inject_agent_message(agent_id, text, true);
        }
    }

    pub fn report_client_guard_failure(
        &self,
        agent_id: &str,
        plugin_id: &str,
        run_id: &str,
        failure: Value,
    ) {
        let Ok(plugin) = self.owned(agent_id, plugin_id) else {
            return;
        };
        if plugin.run.as_ref().map(|run| run.plugin_run_id.as_str()) != Some(run_id) {
            return;
        }
        if !self.claim_runtime_failure(
            &plugin,
            run_id,
            &format!(
                "Client\u{0}guard\u{0}{}",
                failure
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Client guard rejected the dynamic package")
            ),
        ) {
            return;
        }
        self.guard_failures
            .lock()
            .insert(run_id.to_string(), failure.clone());
        let message = failure
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Client guard rejected the dynamic package")
            .to_string();
        let stack = failure
            .get("stack")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        self.registry.with_plugin_mut(plugin_id, |plugin| {
            if let Some(attempt) = plugin
                .latest_run
                .as_mut()
                .filter(|attempt| attempt.plugin_run_id == run_id)
            {
                attempt.error = Some(DynamicCordisRunDiagnostic {
                    phase: "client-guard".into(),
                    message: message.clone(),
                    stack: stack.clone(),
                    plugin_id: plugin.plugin_id.clone(),
                    package_id: attempt.package_id.clone(),
                    plugin_run_id: attempt.plugin_run_id.clone(),
                });
                attempt.client = DynamicCordisHalfState {
                    status: "failed".into(),
                    waiting_for: attempt.client.waiting_for.clone(),
                    error: Some(message.clone()),
                };
                attempt.status = "failed".into();
            }
        });
        let details = Self::error_details(&message, stack.as_deref());
        let text = format!(
            "Cordis Client guard rejected runtime code in {plugin_id}/{} ({run_id}) after activation.\n{details}\nThe Plugin remains running. Report the guard rejection to the user; it can be stopped through the Cordis panel.",
            plugin
                .run
                .as_ref()
                .map(|run| run.package_id.as_str())
                .unwrap_or_default()
        );
        self.inject_agent_message(agent_id, text, true);
    }

    pub async fn invoke(
        &self,
        plugin_id: &str,
        run_id: &str,
        method: &str,
        args: Value,
    ) -> DynamicCordisInvokeResult {
        let Some(plugin) = self.registry.get(plugin_id) else {
            return DynamicCordisInvokeResult::Failed {
                ok: false,
                code: "plugin-not-running".into(),
                message: missing_plugin(plugin_id),
                stack: None,
            };
        };
        let Some(run) = plugin.run.as_ref() else {
            return DynamicCordisInvokeResult::Failed {
                ok: false,
                code: "plugin-not-running".into(),
                message: format!("dynamic plugin \"{plugin_id}\" is not running"),
                stack: None,
            };
        };
        if run.plugin_run_id != run_id {
            return DynamicCordisInvokeResult::Failed {
                ok: false,
                code: "stale-run".into(),
                message: format!(
                    "dynamic plugin \"{plugin_id}\" is not running activation \"{run_id}\""
                ),
                stack: None,
            };
        };
        match run.invoke(method, args).await {
            Ok(value) => DynamicCordisInvokeResult::Ok { ok: true, value },
            Err(error) => {
                let missing = error.to_string() == "method-not-found";
                if !missing
                    && self.claim_runtime_failure(
                        &plugin,
                        run_id,
                        &format!("Host\u{0}handler\u{0}{method}\u{0}{error}"),
                    )
                {
                    let method_literal =
                        serde_json::to_string(method).unwrap_or_else(|_| format!("\"{method}\""));
                    let text = format!(
                        "Cordis Host handler {plugin_id}/{} ({run_id}) failed when the Client called host.call({method_literal}).\n{}\nThe Plugin remains running. Report the Host handler failure to the user. If the handler needs a Service, either declare that Service in the returned Plugin inject list or read it with ctx.get(name) and handle undefined.",
                        run.package_id,
                        Self::error_details(&error.to_string(), None)
                    );
                    self.inject_agent_message(&plugin.session_id, text, true);
                }
                DynamicCordisInvokeResult::Failed {
                    ok: false,
                    code: if missing {
                        "method-not-found"
                    } else {
                        "handler-error"
                    }
                    .into(),
                    message: if missing {
                        format!(
                            "dynamic plugin \"{plugin_id}\" registered no Host method \"{method}\""
                        )
                    } else {
                        error.to_string()
                    },
                    stack: None,
                }
            }
        }
    }

    fn inject_agent_message(&self, agent_id: &str, text: String, steer: bool) {
        let Some(agents) = self.ctx.get::<AgentRegistry>() else {
            return;
        };
        let Some(agent) = agents.get(&SessionId::new(agent_id)) else {
            return;
        };
        let message = create_user_message(
            vec![ContentBlock::Text { text }],
            MessageSource::Other(json!({ "kind": "cordis-host-runner" })),
        );
        if steer {
            agent.steer(message);
        } else {
            agent.inject(message);
        }
    }

    fn error_details(message: &str, stack: Option<&str>) -> String {
        match stack {
            Some(stack) => format!("{message}\n{stack}"),
            None => message.to_string(),
        }
    }

    fn steer_run_outcome(&self, pending: &PendingRequest, resolution: &DynamicCordisRunResolution) {
        let identity = format!(
            "{}/{} ({})",
            pending.plugin_id, pending.package_id, pending.plugin_run_id
        );
        let plugin = self.registry.get(&pending.plugin_id);
        let text = if resolution.ok {
            let current = plugin
                .as_ref()
                .and_then(|plugin| plugin.current_package_id.clone())
                .unwrap_or_else(|| pending.package_id.clone());
            format!(
                "Cordis {} {identity} completed successfully. currentPackageId is {current}. Continue using the running Plugin.",
                pending.mode
            )
        } else if resolution.reason.as_deref() == Some("rejected") {
            format!(
                "The user rejected Cordis {} {identity}. Do not request the same activation again unless the user asks.",
                pending.mode
            )
        } else {
            let returned_status = if pending.requires_approval {
                "awaiting-approval"
            } else {
                "starting"
            };
            let reason = resolution.reason.as_deref().unwrap_or("client-half-failed");
            let details = Self::error_details(
                resolution.message.as_deref().unwrap_or(reason),
                resolution.stack.as_deref(),
            );
            let current = plugin
                .as_ref()
                .and_then(|plugin| plugin.current_package_id.clone())
                .unwrap_or_else(|| "none".into());
            let next = plugin
                .as_ref()
                .and_then(|plugin| plugin.next_package_id.clone())
                .unwrap_or_else(|| pending.package_id.clone());
            format!(
                "Cordis {} {identity} failed after the runner returned {returned_status}: {reason}\n{details}\ncurrentPackageId: {current}\nnextPackageId: {next}\nReport the failure to the user; the definition can be managed through the Cordis panel.",
                pending.mode
            )
        };
        self.inject_agent_message(&pending.agent_id, text, true);
    }

    fn inject_panel_outcome(&self, agent_id: &str, plugin_id: &str, response: &Value) {
        let plugin = self.registry.get(plugin_id);
        let text = if response["ok"].as_bool() == Some(true) {
            format!(
                "The user manually ran Cordis Plugin {plugin_id}, Package {}, as {}. The activation succeeded; currentPackageId is {}.",
                response["packageId"].as_str().unwrap_or_default(),
                response["pluginRunId"].as_str().unwrap_or_default(),
                response["currentPackageId"].as_str().unwrap_or_default()
            )
        } else {
            let attempt = plugin
                .as_ref()
                .and_then(|plugin| plugin.latest_run.as_ref());
            let identity = attempt
                .map(|attempt| {
                    format!(
                        ", Package {}, as {}",
                        attempt.package_id, attempt.plugin_run_id
                    )
                })
                .unwrap_or_default();
            let reason = response["reason"].as_str().unwrap_or("client-half-failed");
            let details = Self::error_details(
                response["message"].as_str().unwrap_or(reason),
                response["stack"].as_str(),
            );
            let current = plugin
                .as_ref()
                .and_then(|plugin| plugin.current_package_id.clone())
                .unwrap_or_else(|| "none".into());
            let next = plugin
                .as_ref()
                .and_then(|plugin| plugin.next_package_id.clone())
                .unwrap_or_else(|| "none".into());
            format!(
                "The user manually ran Cordis Plugin {plugin_id}{identity}, but it failed: {reason}\n{details}\ncurrentPackageId: {current}\nnextPackageId: {next}"
            )
        };
        self.inject_agent_message(agent_id, text, false);
    }

    fn claim_runtime_failure(&self, plugin: &DynamicPlugin, run_id: &str, key: &str) -> bool {
        let active = plugin
            .run
            .as_ref()
            .is_some_and(|run| run.plugin_run_id == run_id);
        let latest = plugin.latest_run.as_ref().is_some_and(|attempt| {
            attempt.plugin_run_id == run_id
                && (attempt.status == "running" || attempt.status == "waiting")
        });
        active
            && latest
            && self
                .runtime_failures
                .lock()
                .insert((run_id.to_string(), key.to_string()))
    }

    fn owned(&self, agent_id: &str, plugin_id: &str) -> anyhow::Result<Arc<DynamicPlugin>> {
        self.registry
            .get(plugin_id)
            .filter(|plugin| plugin.session_id == agent_id)
            .ok_or_else(|| anyhow::anyhow!(missing_plugin(plugin_id)))
    }

    fn definition(
        &self,
        plugin: &DynamicPlugin,
        package_id: &str,
    ) -> anyhow::Result<PackageDefinition> {
        plugin
            .packages
            .iter()
            .find(|definition| definition.package_id == package_id)
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "plugin \"{}\" has no package \"{package_id}\"",
                    plugin.plugin_id
                )
            })
    }

    fn validate_mode(
        &self,
        plugin: &DynamicPlugin,
        definition: &PackageDefinition,
        mode: &CordisDynamicRunMode,
    ) -> anyhow::Result<()> {
        match mode {
            CordisDynamicRunMode::Update if plugin.current_package_id.is_none() => anyhow::bail!(
                "plugin \"{}\" has no successful version yet; start \"{}\" with mode \"run\"",
                plugin.plugin_id,
                definition.package_id
            ),
            CordisDynamicRunMode::Update
                if plugin.current_package_id.as_deref() == Some(definition.package_id.as_str()) =>
            {
                anyhow::bail!(
                    "package \"{}\" is already current; use mode \"run\"",
                    definition.package_id
                )
            }
            CordisDynamicRunMode::Run
                if plugin
                    .current_package_id
                    .as_deref()
                    .is_some_and(|current| current != definition.package_id) =>
            {
                anyhow::bail!(
                    "package \"{}\" differs from current \"{}\"; use mode \"update\"",
                    definition.package_id,
                    plugin.current_package_id.as_deref().unwrap_or_default()
                )
            }
            _ => Ok(()),
        }
    }

    fn run_response(
        &self,
        plugin: &DynamicPlugin,
        started: &DynamicCordisHostHalfResult,
        attempt: &DynamicCordisRunAttempt,
    ) -> Value {
        let DynamicCordisHostHalfResult::Ok(started) = started else {
            let DynamicCordisHostHalfResult::Failed { message, stack, .. } = started else {
                unreachable!()
            };
            let mut response =
                json!({ "ok": false, "reason": "host-half-failed", "message": message });
            if let Some(stack) = stack {
                response["stack"] = json!(stack);
            }
            return response;
        };
        let current = self
            .registry
            .get(&plugin.plugin_id)
            .and_then(|plugin| plugin.current_package_id.clone());
        json!({
            "ok": true,
            "status": "running",
            "pluginId": plugin.plugin_id,
            "packageId": started.package_id,
            "pluginRunId": started.plugin_run_id,
            "waitingFor": started.waiting_for,
            "currentPackageId": current,
            "mode": attempt.mode,
        })
    }

    fn emit<T: serde::Serialize>(&self, event: &str, value: &T) {
        self.gateway
            .emit_remote_event(event, serde_json::to_value(value).unwrap_or(Value::Null));
    }
}

fn missing_plugin(id: &str) -> String {
    format!(
        "no dynamic plugin \"{id}\" in this process — it may have been removed or lost on DSH restart"
    )
}

/// Host composition plugin.
pub struct DynamicCordisRunnerPlugin;

impl Plugin for DynamicCordisRunnerPlugin {
    fn name(&self) -> &'static str {
        "cordis-host-runner"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["tools", "typertGateway"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = ctx
                .get::<TypertGatewayService>()
                .ok_or_else(|| anyhow::anyhow!("typertGateway service not available"))?;
            let _tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let config: DynamicCordisRunnerConfig =
                serde_json::from_value(config).unwrap_or_default();
            let service =
                DynamicCordisRunnerService::new(ctx.clone(), Arc::clone(&gateway), config);
            ctx.provide_named("dynamicCordisRunner", Arc::clone(&service));
            ctx.provide_named("cordisInspect", Arc::clone(&service.inspect));
            ctx.provide_named("timer", Arc::new(()));
            register_remote(&gateway, Arc::clone(&service));
            let weak = Arc::downgrade(&service);
            ctx.effect(move || {
                if let Some(service) = weak.upgrade() {
                    service.inspect.dispose();
                }
            });
            Ok(())
        })
    }
}

fn register_remote(gateway: &Arc<TypertGatewayService>, service: Arc<DynamicCordisRunnerService>) {
    macro_rules! rpc {
        ($name:literal, $body:expr) => {{
            let service = Arc::clone(&service);
            gateway.register_rpc($name, move |params| {
                let service = Arc::clone(&service);
                Box::pin(
                    async move { $body(Arc::clone(&service), params).await.map_err(rpc_error) },
                )
            });
        }};
    }
    rpc!(
        "dynamicCordisRunner/undefineFromPanel",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let agent = arg_str(&args, 0)?;
            let plugin = arg_str(&args, 1)?;
            Ok(
                serde_json::to_value(service.undefine_from_panel(&agent, &plugin).await)
                    .unwrap_or(Value::Null),
            )
        }
    );
    rpc!(
        "dynamicCordisRunner/runHostHalf",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let agent = arg_str(&args, 0)?;
            let plugin = arg_str(&args, 1)?;
            let package = arg_str(&args, 2)?;
            let mode: CordisDynamicRunMode =
                serde_json::from_value(args.get(3).cloned().unwrap_or(json!("run")))?;
            let request = args.get(4).and_then(Value::as_str);
            let approve = args.get(5).and_then(Value::as_bool).unwrap_or(false);
            Ok(serde_json::to_value(
                service
                    .run_host_half(&agent, &plugin, &package, mode, request, approve)
                    .await?,
            )
            .unwrap_or(Value::Null))
        }
    );
    rpc!(
        "dynamicCordisRunner/getClientCode",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            Ok(serde_json::to_value(service.get_client_code(
                &arg_str(&args, 0)?,
                &arg_str(&args, 1)?,
                &arg_str(&args, 2)?,
            )?)
            .unwrap_or(Value::Null))
        }
    );
    rpc!(
        "dynamicCordisRunner/resolveRequestRun",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let resolution: DynamicCordisRunResolution =
                serde_json::from_value(args.get(1).cloned().unwrap_or(Value::Null))?;
            Ok(serde_json::to_value(
                service
                    .resolve_request_run(&arg_str(&args, 0)?, resolution)
                    .await?,
            )
            .unwrap_or(Value::Null))
        }
    );
    rpc!(
        "dynamicCordisRunner/settleUserRun",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let resolution: DynamicCordisRunResolution =
                serde_json::from_value(args.get(2).cloned().unwrap_or(Value::Null))?;
            service
                .settle_user_run(&arg_str(&args, 0)?, &arg_str(&args, 1)?, resolution)
                .await
        }
    );
    rpc!(
        "dynamicCordisRunner/stopFromPanel",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            Ok(serde_json::to_value(
                service
                    .stop_from_panel(&arg_str(&args, 0)?, &arg_str(&args, 1)?)
                    .await,
            )
            .unwrap_or(Value::Null))
        }
    );
    rpc!(
        "dynamicCordisRunner/syncInspectManifest",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let providers: Vec<CordisInspectProviderManifest> =
                serde_json::from_value(args.first().cloned().unwrap_or(json!([])))?;
            service.inspect.sync_client_manifest(providers)?;
            Ok(Value::Null)
        }
    );
    rpc!(
        "dynamicCordisRunner/resolveInspectQuery",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let resolution: CordisInspectQueryResolution =
                serde_json::from_value(args.get(2).cloned().unwrap_or(Value::Null))?;
            Ok(serde_json::to_value(service.inspect.resolve_client_query(
                &arg_str(&args, 0)?,
                &arg_str(&args, 1)?,
                resolution,
            ))
            .unwrap_or(Value::Null))
        }
    );
    rpc!(
        "dynamicCordisRunner/inventory",
        |service: Arc<DynamicCordisRunnerService>, _params: Value| async move {
            Ok(serde_json::to_value(service.inventory()).unwrap_or(Value::Null))
        }
    );
    rpc!(
        "dynamicCordisRunner/reportRenderFailure",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let failure: DynamicCordisRenderFailure =
                serde_json::from_value(args.get(3).cloned().unwrap_or(Value::Null))?;
            service.report_render_failure(
                &arg_str(&args, 0)?,
                &arg_str(&args, 1)?,
                &arg_str(&args, 2)?,
                failure,
            );
            Ok(Value::Null)
        }
    );
    rpc!(
        "dynamicCordisRunner/reportClientGuardFailure",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            service.report_client_guard_failure(
                &arg_str(&args, 0)?,
                &arg_str(&args, 1)?,
                &arg_str(&args, 2)?,
                args.get(3).cloned().unwrap_or(Value::Null),
            );
            Ok(Value::Null)
        }
    );
    rpc!(
        "dynamicCordisRunner/invoke",
        |service: Arc<DynamicCordisRunnerService>, params: Value| async move {
            let args = remote_args(&params);
            let result = service
                .invoke(
                    &arg_str(&args, 0)?,
                    &arg_str(&args, 1)?,
                    &arg_str(&args, 2)?,
                    args.get(3).cloned().unwrap_or(Value::Null),
                )
                .await;
            Ok(serde_json::to_value(result).unwrap_or(Value::Null))
        }
    );
}

fn remote_args(params: &Value) -> Vec<Value> {
    if let Some(args) = params.get("args").and_then(Value::as_array) {
        return args.clone();
    }
    if let Some(args) = params.as_array() {
        return args.clone();
    }
    let Some(object) = params.as_object() else {
        return Vec::new();
    };
    let order = [
        "agentId",
        "pluginId",
        "packageId",
        "mode",
        "requestId",
        "approveFutureVersions",
        "pluginRunId",
        "resolution",
        "providers",
        "failure",
        "method",
        "args",
        "id",
    ];
    order
        .iter()
        .filter_map(|key| object.get(*key).cloned())
        .collect()
}

fn arg_str(args: &[Value], index: usize) -> anyhow::Result<String> {
    args.get(index)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| anyhow::anyhow!("missing string argument {index}"))
}

fn rpc_error(error: anyhow::Error) -> RpcFailure {
    RpcFailure::new("dynamicCordisRunner/failed", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::Plugin;
    use dsh_gateway::ApiGatewayPlugin;
    use dsh_tools::ToolsPlugin;
    use tokio::time::{Duration, sleep};

    #[tokio::test]
    async fn defines_runs_inventories_stops_and_undefines_host_plugin() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        DynamicCordisRunnerPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let service = ctx.get::<DynamicCordisRunnerService>().unwrap();
        let receipt = service
            .define(DynamicCordisDefineRequest {
                session_id: "session-1".into(),
                name: "Fixture".into(),
                purpose: "test".into(),
                plugin: DynamicCordisPluginSelector::New {
                    kind: "new".into(),
                    id_prefix: "fix".into(),
                },
                code: DynamicCordisCode {
                    host: Some(
                        "return { apply(ctx) { ctx.provide('dynamicReady', { ok: true }); } };"
                            .into(),
                    ),
                    client: None,
                },
            })
            .unwrap();
        let response = service
            .run(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Run,
            )
            .await
            .unwrap();
        assert_eq!(response["ok"], true);
        assert!(ctx.has_service("dynamicReady"));
        let inventory = service.inventory();
        assert_eq!(inventory.len(), 1);
        assert_eq!(
            inventory[0].current_package_id.as_deref(),
            Some(receipt.package_id.as_str())
        );
        let run_id = response["pluginRunId"].as_str().unwrap();
        service.report_render_failure(
            "session-1",
            &receipt.plugin_id,
            run_id,
            DynamicCordisRenderFailure {
                slot: "panel".into(),
                message: "render failed".into(),
                stack: None,
                abdicated: false,
            },
        );
        let inventory = service.inventory();
        assert_eq!(inventory[0].latest_run.as_ref().unwrap().status, "failed");
        let snapshot = service.snapshot("session-1");
        assert_eq!(snapshot[0]["activeRun"]["renderFailure"]["slot"], "panel");
        assert!(matches!(
            service.stop("session-1", &receipt.plugin_id).await,
            DynamicCordisStopResponse::Ok { .. }
        ));
        assert!(!ctx.has_service("dynamicReady"));
        assert!(matches!(
            service.undefine("session-1", &receipt.plugin_id).await,
            DynamicCordisUndefineReceipt::Ok { .. }
        ));
        assert!(service.inventory().is_empty());
    }

    #[tokio::test]
    async fn client_approval_activation_commits_and_clears_pending_state() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        DynamicCordisRunnerPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let service = ctx.get::<DynamicCordisRunnerService>().unwrap();
        let receipt = service
            .define(DynamicCordisDefineRequest {
                session_id: "session-1".into(),
                name: "ClientFixture".into(),
                purpose: "test".into(),
                plugin: DynamicCordisPluginSelector::New {
                    kind: "new".into(),
                    id_prefix: "cli".into(),
                },
                code: DynamicCordisCode {
                    host: None,
                    client: Some("export default {}".into()),
                },
            })
            .unwrap();
        let response = service
            .run(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Run,
            )
            .await
            .unwrap();
        assert_eq!(response["status"], "awaiting-approval");
        let request_id = service
            .registry()
            .pending_request_for(&receipt.plugin_id)
            .unwrap();
        let started = service
            .run_host_half(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Run,
                Some(&request_id),
                true,
            )
            .await
            .unwrap();
        let DynamicCordisHostHalfResult::Ok(started) = started else {
            panic!("Host half failed")
        };
        let ack = service
            .resolve_request_run(
                &request_id,
                DynamicCordisRunResolution {
                    ok: true,
                    plugin_run_id: Some(started.plugin_run_id),
                    waiting_for: Some(Vec::new()),
                    reason: None,
                    started_here: Some(true),
                    message: None,
                    stack: None,
                },
            )
            .await
            .unwrap();
        assert!(ack.accepted);
        let inventory = service.inventory();
        assert_eq!(
            inventory[0].current_package_id.as_deref(),
            Some(receipt.package_id.as_str())
        );
        let latest = inventory[0].latest_run.as_ref().unwrap();
        assert_eq!(latest.status, "running");
        assert!(latest.approval_request_id.is_none());
        assert!(latest.requires_approval.is_none());
        assert!(
            service
                .registry()
                .pending_request_for(&receipt.plugin_id)
                .is_none()
        );
        service.stop("session-1", &receipt.plugin_id).await;
    }

    #[tokio::test]
    async fn cancelled_run_and_concurrent_activation_are_deduplicated() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        DynamicCordisRunnerPlugin
            .apply(&ctx, json!({ "vmTimeoutMs": 50 }))
            .await
            .unwrap();
        let service = ctx.get::<DynamicCordisRunnerService>().unwrap();
        let receipt = service
            .define(DynamicCordisDefineRequest {
                session_id: "session-1".into(),
                name: "Fixture".into(),
                purpose: "test".into(),
                plugin: DynamicCordisPluginSelector::New {
                    kind: "new".into(),
                    id_prefix: "fix".into(),
                },
                code: DynamicCordisCode {
                    host: Some("return { apply(ctx) { return new Promise(() => {}); } };".into()),
                    client: None,
                },
            })
            .unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let cancelled = service
            .run_with_cancel(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Run,
                Some(cancel),
            )
            .await
            .unwrap();
        assert_eq!(
            cancelled,
            json!({ "ok": false, "reason": "cancelled", "message": format!("the run request for dynamic plugin \"{}\" was cancelled before activation", receipt.plugin_id) })
        );
        let (sender, _) = tokio::sync::watch::channel(None);
        service
            .starting
            .lock()
            .insert(receipt.plugin_id.clone(), sender.clone());
        let service_for_completion = Arc::clone(&service);
        let plugin_for_completion = receipt.plugin_id.clone();
        tokio::spawn(async move {
            sleep(Duration::from_millis(20)).await;
            let _ = sender.send_replace(Some(DynamicCordisHostHalfResult::Failed {
                ok: false,
                message: "shared activation".into(),
                stack: None,
            }));
            service_for_completion
                .starting
                .lock()
                .remove(&plugin_for_completion);
        });
        let shared = service
            .run_host_half(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Run,
                None,
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(shared).unwrap(),
            json!({ "ok": false, "message": "shared activation" })
        );
        assert!(service.starting.lock().is_empty());
    }

    #[tokio::test]
    async fn run_and_inventory_errors_match_upstream_golden_text() {
        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        DynamicCordisRunnerPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let service = ctx.get::<DynamicCordisRunnerService>().unwrap();
        let missing = service
            .run("session-1", "missing", "pkg-1", CordisDynamicRunMode::Run)
            .await
            .unwrap();
        assert_eq!(
            missing,
            json!({ "ok": false, "reason": "plugin-missing", "message": "no dynamic plugin \"missing\" in this process — it may have been removed or lost on DSH restart" })
        );
        let receipt = service
            .define(DynamicCordisDefineRequest {
                session_id: "session-1".into(),
                name: "Fixture".into(),
                purpose: "test".into(),
                plugin: DynamicCordisPluginSelector::New {
                    kind: "new".into(),
                    id_prefix: "fix".into(),
                },
                code: DynamicCordisCode {
                    host: Some("return { apply(ctx) {} };".into()),
                    client: None,
                },
            })
            .unwrap();
        let invalid = service
            .run(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Update,
            )
            .await
            .unwrap();
        assert_eq!(
            invalid,
            json!({ "ok": false, "reason": "invalid-mode", "message": format!("plugin \"{}\" has no successful version yet; start \"{}\" with mode \"run\"", receipt.plugin_id, receipt.package_id) })
        );
        let package = service
            .run(
                "session-1",
                &receipt.plugin_id,
                "pkg-missing",
                CordisDynamicRunMode::Run,
            )
            .await
            .unwrap();
        assert_eq!(
            package,
            json!({ "ok": false, "reason": "package-missing", "message": format!("plugin \"{}\" has no package \"pkg-missing\"", receipt.plugin_id) })
        );
        let response = service
            .run(
                "session-1",
                &receipt.plugin_id,
                &receipt.package_id,
                CordisDynamicRunMode::Run,
            )
            .await
            .unwrap();
        let run_id = response["pluginRunId"].as_str().unwrap();
        let invocation = service
            .invoke(&receipt.plugin_id, run_id, "missing", json!({}))
            .await;
        assert_eq!(
            serde_json::to_value(invocation).unwrap(),
            json!({ "ok": false, "code": "method-not-found", "message": format!("dynamic plugin \"{}\" registered no Host method \"missing\"", receipt.plugin_id) })
        );
        service.stop("session-1", &receipt.plugin_id).await;
        let stopped =
            serde_json::to_value(service.stop("session-1", &receipt.plugin_id).await).unwrap();
        assert_eq!(
            stopped,
            json!({ "ok": false, "reason": "not-running", "message": format!("dynamic plugin \"{}\" is not running", receipt.plugin_id) })
        );
    }
}
