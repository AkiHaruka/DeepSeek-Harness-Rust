//! Web peripheral controller endpoints (`agentPresets/*`, `permissionPresets/*`,
//! `web/*`, `llm/*`, `commands/*`, `skills/*`, `goals/*`, `userQuestions/*`,
//! `connectorAccounts/*`, `pluginEvents/follow`, `pluginManager/*`, `pluginMarket/*`,
//! and host boot-time helper namespaces).

use std::sync::Arc;

use dsh_agent::{AgentDefaultModelService, AgentRegistry, ModelSelection};
use dsh_boot::{ConfigEditorService, EntryOptions};
use dsh_commands::CommandsService;
use dsh_connectors::ConnectorAccountsService;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{RemoteAccessResource, RemoteAccessService, RpcFailure, TypertGatewayService};
use dsh_goal::GoalService;
use dsh_host::PluginInventoryService;
use dsh_interaction::{UserQuestionAnswer, UserQuestionsService};
use dsh_llm::LlmRuntime;
use dsh_plugin_runtime::PluginRuntimeService;
use dsh_preset::AgentPresetRegistry;
use dsh_sandbox::PermissionPresetsService;
use dsh_session::{Session, SessionStore};
use dsh_skill::SkillService;
use dsh_util::SessionId;
use dsh_web::WebService;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::{get_service, require_gateway};

fn arg_or_key<'a>(params: &'a Value, idx: usize, keys: &[&str]) -> Option<&'a Value> {
    for k in keys {
        if let Some(v) = params.get(*k)
            && !v.is_null()
        {
            return Some(v);
        }
    }
    params
        .get("args")
        .and_then(|a| a.get(idx))
        .or_else(|| params.as_array().and_then(|a| a.get(idx)))
        .filter(|v| !v.is_null())
}

fn require_arg_str(params: &Value, idx: usize, keys: &[&str]) -> Result<String, RpcFailure> {
    arg_or_key(params, idx, keys)
        .and_then(|v| {
            v.as_str()
                .map(|s| s.trim().to_string())
                .or_else(|| {
                    v.get("id")
                        .and_then(|x| x.as_str())
                        .map(|s| s.trim().to_string())
                })
                .or_else(|| {
                    v.get("sessionId")
                        .and_then(|x| x.as_str())
                        .map(|s| s.trim().to_string())
                })
        })
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            RpcFailure::new(
                "gateway/bad-request",
                format!("missing string argument for {:?}", keys),
            )
        })
}

fn ensure_owner_if_present(ctx: &Context) -> Result<(), RpcFailure> {
    if let Some(ra) = get_service::<RemoteAccessService>(ctx, "remoteAccess")
        && !ra.current_is_owner()
    {
        return Err(RpcFailure::new("forbidden", "owner access required"));
    }
    Ok(())
}

fn check_session_access(ctx: &Context, sid: &str, method: &str) -> Result<(), RpcFailure> {
    if let Some(ra) = get_service::<RemoteAccessService>(ctx, "remoteAccess")
        && !ra.allows(&RemoteAccessResource::Session {
            id: sid.to_string(),
        })
    {
        return Err(RpcFailure::new(
            "remote-access/denied",
            format!("session access denied for {method}"),
        ));
    }
    Ok(())
}

async fn resolve_session_or_resume(
    ctx: &Context,
    sid_str: &str,
) -> Result<Arc<Session>, RpcFailure> {
    let store = get_service::<SessionStore>(ctx, "sessions")
        .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
    let sid = SessionId::new(sid_str.to_string());
    if let Some(s) = store.get(&sid) {
        return Ok(s);
    }
    store
        .resume(&sid, None)
        .await
        .map_err(|e| RpcFailure::new("session/not-found", e.to_string()))
}

fn resolve_live_session(ctx: &Context, sid_str: &str) -> Result<Arc<Session>, RpcFailure> {
    let store = get_service::<SessionStore>(ctx, "sessions")
        .ok_or_else(|| RpcFailure::new("unavailable", "sessions not mounted"))?;
    let sid = SessionId::new(sid_str.to_string());
    store.get(&sid).ok_or_else(|| {
        RpcFailure::new(
            "gateway/bad-request",
            format!("session {sid_str:?} is not open"),
        )
    })
}

fn goal_err_to_rpc(err: dsh_goal::GoalError) -> RpcFailure {
    RpcFailure::new(err.code, err.message)
}

pub struct WebPeripheralsPlugin;

impl Plugin for WebPeripheralsPlugin {
    fn name(&self) -> &'static str {
        "web-peripherals"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            register_peripherals(ctx, &gateway);
            Ok(())
        })
    }
}

/// Register all peripheral Web UI & host controller RPCs and streams on `gateway`.
/// Idempotent: calling from both `ApiRemotesPlugin` and `WebPeripheralsPlugin` cleanly overwrites.
pub fn register_peripherals(ctx: &Context, gateway: &Arc<TypertGatewayService>) {
    register_presets(ctx, gateway);
    register_web_and_llm(ctx, gateway);
    register_commands_and_skills(ctx, gateway);
    register_goals_and_questions(ctx, gateway);
    register_connectors_plugins_and_host(ctx, gateway);
}

fn register_presets(ctx: &Context, gateway: &Arc<TypertGatewayService>) {
    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("agentPresets/list", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let Some(reg) = get_service::<AgentPresetRegistry>(&ctx_c, "agentPresets") else {
                    return Ok(json!({ "presets": [] }));
                };
                let default_id = reg.effective_default_id();
                let presets: Vec<Value> = reg
                    .list_roster()
                    .into_iter()
                    .map(|row| {
                        json!({
                            "id": row.id,
                            "name": row.id,
                            "order": row.order,
                            "description": row.description,
                            "mounted": row.mounted,
                            "toolNames": row.tool_names,
                            "broken": row.broken,
                            "isDefault": row.id == default_id,
                        })
                    })
                    .collect();
                Ok(json!({ "presets": presets }))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("agentPresets/read", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let reg = get_service::<AgentPresetRegistry>(&ctx_c, "agentPresets")
                    .ok_or_else(|| RpcFailure::new("unavailable", "agentPresets not mounted"))?;
                let preset_id = require_arg_str(&params, 0, &["agentPreset", "id", "preset"])?;
                let def = reg.get_definition(&preset_id).ok_or_else(|| {
                    RpcFailure::new(
                        "agent-preset/not-found",
                        format!("Unknown agent preset: {preset_id}"),
                    )
                })?;
                let roster = reg.list_roster().into_iter().find(|r| r.id == preset_id);
                Ok(json!({
                    "id": def.id,
                    "order": def.order,
                    "description": def.description,
                    "plugins": def.plugins,
                    "toolNames": roster.map(|r| r.tool_names).unwrap_or_default(),
                }))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        let gw = Arc::clone(gateway);
        gateway.register_rpc("agentPresets/select", move |params| {
            let ctx_c = ctx_c.clone();
            let gw = Arc::clone(&gw);
            Box::pin(async move {
                let reg = get_service::<AgentPresetRegistry>(&ctx_c, "agentPresets")
                    .ok_or_else(|| RpcFailure::new("unavailable", "agentPresets not mounted"))?;
                let sid = require_arg_str(&params, 0, &["sessionId", "agent"])?;
                check_session_access(&ctx_c, &sid, "agentPresets/select")?;
                let preset_id = require_arg_str(&params, 1, &["agentPreset", "preset", "id"])?;
                let session = resolve_session_or_resume(&ctx_c, &sid).await?;
                reg.select_for_session(&session, &preset_id)
                    .map_err(|e| RpcFailure::new("gateway/bad-request", e.to_string()))?;
                gw.emit_remote_event(
                    "agent-preset/selected",
                    json!({ "sessionId": sid, "agentPreset": preset_id }),
                );
                Ok(Value::String(preset_id))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("permissionPresets/catalog", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let Some(svc) =
                    get_service::<PermissionPresetsService>(&ctx_c, "permissionPresets")
                else {
                    return Ok(json!({
                        "options": [],
                        "defaultOptions": [],
                        "defaultPreset": "default",
                    }));
                };
                let defs = svc.list();
                let opts: Vec<Value> = defs
                    .iter()
                    .map(|p| {
                        json!({
                            "name": p.name,
                            "mode": p.mode.as_str(),
                            "approval": p.approval.as_str(),
                            "description": p.description,
                        })
                    })
                    .collect();
                let default_preset = svc.default_preset_name().unwrap_or_else(|| {
                    defs.first()
                        .map(|d| d.name.clone())
                        .unwrap_or_else(|| "default".to_string())
                });
                Ok(json!({
                    "options": opts,
                    "defaultOptions": opts,
                    "defaultPreset": default_preset,
                }))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        let gw = Arc::clone(gateway);
        gateway.register_rpc("permissionPresets/set", move |params| {
            let ctx_c = ctx_c.clone();
            let gw = Arc::clone(&gw);
            Box::pin(async move {
                let svc = get_service::<PermissionPresetsService>(&ctx_c, "permissionPresets")
                    .ok_or_else(|| {
                        RpcFailure::new("unavailable", "permissionPresets not mounted")
                    })?;
                let sid = require_arg_str(&params, 0, &["sessionId"])?;
                check_session_access(&ctx_c, &sid, "permissionPresets/set")?;
                let preset = require_arg_str(&params, 1, &["preset", "name"])?;
                let session = resolve_live_session(&ctx_c, &sid)?;
                let applied = svc
                    .apply_preset(Some(&session), &preset)
                    .map_err(|e| RpcFailure::new("gateway/bad-request", e.to_string()))?;
                gw.emit_remote_event(
                    "permission-presets/catalog-changed",
                    json!({ "sessionId": sid, "currentValue": applied.name }),
                );
                Ok(json!({ "currentValue": applied.name }))
            })
        });
    }
}

fn register_web_and_llm(ctx: &Context, gateway: &Arc<TypertGatewayService>) {
    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("web/listProviders", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let mut search = Vec::new();
                let mut fetch = Vec::new();
                if let Some(web) = get_service::<WebService>(&ctx_c, "web") {
                    if web.has_search_provider() {
                        search.push(json!({ "id": "deepseek-search", "name": "DeepSeek Search" }));
                    }
                    if web.has_fetch_provider() {
                        fetch.push(json!({ "id": "http-fetch", "name": "HTTP Fetch" }));
                    }
                }
                Ok(json!({ "search": search, "fetch": fetch }))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("llm/listProviders", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let providers = get_service::<LlmRuntime>(&ctx_c, "llm")
                    .map(|l| l.list_providers())
                    .unwrap_or_default();
                Ok(serde_json::to_value(providers).unwrap_or_else(|_| json!([])))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("llm/listConfigurableProviders", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let providers = get_service::<LlmRuntime>(&ctx_c, "llm")
                    .map(|l| l.list_providers())
                    .unwrap_or_default();
                let mut out: Vec<Value> = providers
                    .into_iter()
                    .map(|p| {
                        let ns = if p.id == "deepseek-official" {
                            "llm-deepseek".to_string()
                        } else {
                            format!("llm-{}", p.id)
                        };
                        json!({
                            "provider": p.id,
                            "displayName": p.name,
                            "settingsNs": ns,
                            "settingsPath": ["apiKey"],
                            "models": [],
                        })
                    })
                    .collect();
                if out.is_empty() {
                    out.push(json!({
                        "provider": "deepseek-official",
                        "displayName": "DeepSeek",
                        "settingsNs": "llm-deepseek",
                        "settingsPath": ["apiKey"],
                        "models": [],
                    }));
                }
                Ok(Value::Array(out))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("llm/discoverModels", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let req = arg_or_key(&params, 1, &["request"]).unwrap_or(&params);
                let provider = req
                    .get("provider")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);
                let base_url = req
                    .get("baseURL")
                    .or_else(|| req.get("baseUrl"))
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string);
                if provider.as_deref().unwrap_or("").is_empty()
                    && base_url.as_deref().unwrap_or("").is_empty()
                {
                    return Err(RpcFailure::new(
                        "llm/model-discovery-rejected",
                        "model discovery needs a provider route or a baseURL",
                    ));
                }
                let Some(llm) = get_service::<LlmRuntime>(&ctx_c, "llm") else {
                    return Ok(json!([]));
                };
                if let Some(pid) = provider
                    && let Some(adapter) = llm.get_adapter(&pid)
                {
                    let models = adapter.list_models().await.map_err(|e| {
                        RpcFailure::new("llm/model-discovery-rejected", e.to_string())
                    })?;
                    return Ok(serde_json::to_value(models).unwrap_or_else(|_| json!([])));
                }
                Ok(json!([]))
            })
        });
    }
}

fn register_commands_and_skills(ctx: &Context, gateway: &Arc<TypertGatewayService>) {
    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("commands/list", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let Some(cmds) = get_service::<CommandsService>(&ctx_c, "commands") else {
                    return Ok(json!([]));
                };
                let target_ctx = if let Some(sid) =
                    arg_or_key(&params, 0, &["sessionId", "agent"]).and_then(|v| v.as_str())
                    && let Some(presets) =
                        get_service::<AgentPresetRegistry>(&ctx_c, "agentPresets")
                    && let Some(store) = get_service::<SessionStore>(&ctx_c, "sessions")
                    && let Some(sess) = store.get(&SessionId::new(sid.to_string()))
                {
                    presets.context_for_session(&sess)
                } else {
                    ctx_c.clone()
                };
                let items = cmds.list(&target_ctx);
                Ok(serde_json::to_value(items).unwrap_or_else(|_| json!([])))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("commands/execute", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let cmds = get_service::<CommandsService>(&ctx_c, "commands")
                    .ok_or_else(|| RpcFailure::new("unavailable", "commands not mounted"))?;
                let sid = require_arg_str(&params, 0, &["sessionId", "agent"])?;
                check_session_access(&ctx_c, &sid, "commands/execute")?;
                let line = require_arg_str(&params, 1, &["line"])?;
                let session = resolve_session_or_resume(&ctx_c, &sid).await?;
                let agents = get_service::<AgentRegistry>(&ctx_c, "agents")
                    .ok_or_else(|| RpcFailure::new("unavailable", "agents not mounted"))?;
                let sid_typed = SessionId::new(sid.clone());
                let agent = match agents.get(&sid_typed) {
                    Some(a) => a,
                    None => {
                        let selection =
                            get_service::<AgentDefaultModelService>(&ctx_c, "agentDefaultModel")
                                .map(|d| d.selection.clone())
                                .unwrap_or(ModelSelection {
                                    provider: "deepseek-official".to_string(),
                                    model: "deepseek-flash".to_string(),
                                    reasoning_effort: None,
                                });
                        agents
                            .create(session.clone(), selection)
                            .await
                            .map_err(|e| RpcFailure::new("agent_create_failed", e.to_string()))?
                    }
                };
                let target_ctx = get_service::<AgentPresetRegistry>(&ctx_c, "agentPresets")
                    .map(|p| p.context_for_session(&session))
                    .unwrap_or_else(|| ctx_c.clone());
                let exec = cmds
                    .execute(
                        &target_ctx,
                        agent,
                        &line,
                        "remote",
                        Vec::new(),
                        CancellationToken::new(),
                    )
                    .await
                    .map_err(|e| RpcFailure::new("gateway/bad-request", e.to_string()))?;
                Ok(serde_json::to_value(exec).unwrap_or(Value::Null))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("skills/list", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let Some(svc) = get_service::<SkillService>(&ctx_c, "skills") else {
                    return Ok(json!({ "skills": [] }));
                };
                Ok(json!({ "skills": svc.list() }))
            })
        });
    }
}

fn register_goals_and_questions(ctx: &Context, gateway: &Arc<TypertGatewayService>) {
    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("goals/get", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let svc = get_service::<GoalService>(&ctx_c, "goals")
                    .ok_or_else(|| RpcFailure::new("unavailable", "goals not mounted"))?;
                let sid = require_arg_str(&params, 0, &["sessionId", "agent"])?;
                check_session_access(&ctx_c, &sid, "goals/get")?;
                let session = resolve_live_session(&ctx_c, &sid)?;
                Ok(svc
                    .get(&session)
                    .map(|g| serde_json::to_value(g).unwrap_or(Value::Null))
                    .unwrap_or(Value::Null))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        let gw = Arc::clone(gateway);
        gateway.register_rpc("goals/create", move |params| {
            let ctx_c = ctx_c.clone();
            let gw = Arc::clone(&gw);
            Box::pin(async move {
                let svc = get_service::<GoalService>(&ctx_c, "goals")
                    .ok_or_else(|| RpcFailure::new("unavailable", "goals not mounted"))?;
                let sid = require_arg_str(&params, 0, &["sessionId", "agent"])?;
                check_session_access(&ctx_c, &sid, "goals/create")?;
                let req = arg_or_key(&params, 1, &["request"]).unwrap_or(&params);
                let objective = req
                    .get("objective")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing objective"))?;
                let max_rounds = req.get("maxGoalRounds").and_then(|v| v.as_u64());
                let session = resolve_live_session(&ctx_c, &sid)?;
                let goal = svc
                    .create(&session, objective, max_rounds)
                    .map_err(goal_err_to_rpc)?;
                gw.emit_remote_event(
                    "goal/activation-changed",
                    json!({ "sessionId": sid, "goal": goal }),
                );
                Ok(json!({ "ref": { "id": goal.id, "revision": goal.revision }, "goal": goal }))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        let gw = Arc::clone(gateway);
        gateway.register_rpc("goals/edit", move |params| {
            let ctx_c = ctx_c.clone();
            let gw = Arc::clone(&gw);
            Box::pin(async move {
                let svc = get_service::<GoalService>(&ctx_c, "goals")
                    .ok_or_else(|| RpcFailure::new("unavailable", "goals not mounted"))?;
                let sid = require_arg_str(&params, 0, &["sessionId", "agent"])?;
                check_session_access(&ctx_c, &sid, "goals/edit")?;
                let ref_val = arg_or_key(&params, 1, &["ref"]).unwrap_or(&params);
                let goal_id = ref_val
                    .get("id")
                    .or_else(|| params.get("goalId"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing goal id"))?;
                let rev = ref_val
                    .get("revision")
                    .or_else(|| params.get("revision"))
                    .and_then(|v| v.as_u64())
                    .ok_or_else(|| {
                        RpcFailure::new("gateway/bad-request", "missing goal revision")
                    })?;
                let req = arg_or_key(&params, 2, &["request"]).unwrap_or(&params);
                let objective = req.get("objective").and_then(|v| v.as_str());
                let max_rounds = req.get("maxGoalRounds").and_then(|v| v.as_u64());
                let session = resolve_live_session(&ctx_c, &sid)?;
                let goal = svc
                    .edit(&session, goal_id, rev, objective, max_rounds)
                    .map_err(goal_err_to_rpc)?;
                gw.emit_remote_event(
                    "goal/activation-changed",
                    json!({ "sessionId": sid, "goal": goal }),
                );
                Ok(serde_json::to_value(goal).unwrap_or(Value::Null))
            })
        });
    }

    for (endpoint, op) in [
        ("goals/pause", 0u8),
        ("goals/resume", 1u8),
        ("goals/complete", 2u8),
        ("goals/clear", 3u8),
    ] {
        let ctx_c = ctx.clone();
        let gw = Arc::clone(gateway);
        gateway.register_rpc(endpoint, move |params| {
            let ctx_c = ctx_c.clone();
            let gw = Arc::clone(&gw);
            Box::pin(async move {
                let svc = get_service::<GoalService>(&ctx_c, "goals")
                    .ok_or_else(|| RpcFailure::new("unavailable", "goals not mounted"))?;
                let sid = require_arg_str(&params, 0, &["sessionId", "agent"])?;
                check_session_access(&ctx_c, &sid, endpoint)?;
                let ref_val = arg_or_key(&params, 1, &["ref"]).unwrap_or(&params);
                let goal_id = ref_val
                    .get("id")
                    .or_else(|| params.get("goalId"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing goal id"))?;
                let rev = ref_val
                    .get("revision")
                    .or_else(|| params.get("revision"))
                    .and_then(|v| v.as_u64())
                    .ok_or_else(|| {
                        RpcFailure::new("gateway/bad-request", "missing goal revision")
                    })?;
                let session = resolve_live_session(&ctx_c, &sid)?;
                match op {
                    0 => {
                        let goal = svc.pause(&session, goal_id, rev).map_err(goal_err_to_rpc)?;
                        gw.emit_remote_event(
                            "goal/activation-changed",
                            json!({ "sessionId": sid, "goal": goal }),
                        );
                        Ok(serde_json::to_value(goal).unwrap_or(Value::Null))
                    }
                    1 => {
                        let goal = svc
                            .resume(&session, goal_id, rev)
                            .map_err(goal_err_to_rpc)?;
                        gw.emit_remote_event(
                            "goal/activation-changed",
                            json!({ "sessionId": sid, "goal": goal }),
                        );
                        Ok(serde_json::to_value(goal).unwrap_or(Value::Null))
                    }
                    2 => {
                        let goal = svc
                            .complete(&session, goal_id, rev)
                            .map_err(goal_err_to_rpc)?;
                        gw.emit_remote_event(
                            "goal/activation-changed",
                            json!({ "sessionId": sid, "goal": goal }),
                        );
                        Ok(serde_json::to_value(goal).unwrap_or(Value::Null))
                    }
                    _ => {
                        svc.clear(&session, goal_id, rev).map_err(goal_err_to_rpc)?;
                        gw.emit_remote_event(
                            "goal/activation-changed",
                            json!({ "sessionId": sid, "goal": Value::Null }),
                        );
                        Ok(json!({ "id": goal_id, "revision": rev }))
                    }
                }
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("userQuestions/answer", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let uq = get_service::<UserQuestionsService>(&ctx_c, "userQuestions")
                    .ok_or_else(|| RpcFailure::new("unavailable", "userQuestions not mounted"))?;
                let qid = require_arg_str(&params, 1, &["questionId", "callId"])?;
                let ans_val = arg_or_key(&params, 2, &["answers", "answer"])
                    .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing answers"))?;
                let answers: Vec<UserQuestionAnswer> = if ans_val.is_array() {
                    serde_json::from_value(ans_val.clone())
                        .map_err(|e| RpcFailure::new("gateway/bad-request", e.to_string()))?
                } else {
                    vec![
                        serde_json::from_value(ans_val.clone())
                            .map_err(|e| RpcFailure::new("gateway/bad-request", e.to_string()))?,
                    ]
                };
                Ok(Value::Bool(uq.answer(&qid, answers)))
            })
        });
    }

    {
        gateway.register_stream("userQuestions/attachWait", move |_params, _out, cancel| {
            Box::pin(async move {
                cancel.cancelled().await;
                Ok(())
            })
        });
    }
}

fn build_bundle_list(ctx: &Context) -> Value {
    let Some(ce) = get_service::<ConfigEditorService>(ctx, "configEditor") else {
        return json!([]);
    };
    let entries: Vec<EntryOptions> = ce
        .read_patches()
        .unwrap_or_default()
        .into_iter()
        .flat_map(|p| p.insert.into_iter().flatten())
        .collect();
    let list: Vec<Value> = entries
        .into_iter()
        .map(|e| {
            let id = e.id.or(e.name.clone()).unwrap_or_default();
            let is_disabled = e
                .disabled
                .as_ref()
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            json!({
                "id": id,
                "name": e.name.unwrap_or_else(|| id.clone()),
                "enabled": !is_disabled,
                "config": e.config,
            })
        })
        .collect();
    Value::Array(list)
}

fn connector_rpc_error(error: anyhow::Error) -> RpcFailure {
    let message = error.to_string();
    let code = if message.contains("not registered") || message.contains("no page operation") {
        "gateway/bad-request"
    } else {
        "connectorAccounts/failed"
    };
    RpcFailure::new(code, message)
}

fn register_connectors_plugins_and_host(ctx: &Context, gateway: &Arc<TypertGatewayService>) {
    {
        let ctx_c = ctx.clone();
        gateway.register_stream("connectorAccounts/watch", move |_params, out_tx, cancel| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                ensure_owner_if_present(&ctx_c)?;
                let Some(service) =
                    get_service::<ConnectorAccountsService>(&ctx_c, "connectorAccounts")
                else {
                    let _ = out_tx.send(json!({ "accounts": [] }));
                    cancel.cancelled().await;
                    return Ok(());
                };
                let mut subscription = service.subscribe();
                loop {
                    let snapshot = subscription.receiver.borrow().clone();
                    if out_tx.send(snapshot).is_err() {
                        break;
                    }
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = subscription.receiver.changed() => {}
                    }
                }
                Ok(())
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("connectorAccounts/start", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                ensure_owner_if_present(&ctx_c)?;
                let service = get_service::<ConnectorAccountsService>(&ctx_c, "connectorAccounts")
                    .ok_or_else(|| {
                        RpcFailure::new("unavailable", "connectorAccounts not mounted")
                    })?;
                let key = require_arg_str(&params, 0, &["key"])?;
                let operation = require_arg_str(&params, 1, &["operation"])?;
                let id = service
                    .start(&key, &operation)
                    .await
                    .map_err(connector_rpc_error)?;
                Ok(Value::String(id))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("connectorAccounts/cancel", move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                ensure_owner_if_present(&ctx_c)?;
                let service = get_service::<ConnectorAccountsService>(&ctx_c, "connectorAccounts")
                    .ok_or_else(|| {
                        RpcFailure::new("unavailable", "connectorAccounts not mounted")
                    })?;
                let key = require_arg_str(&params, 0, &["key"])?;
                let id = require_arg_str(&params, 1, &["id", "operationId"])?;
                service
                    .cancel(&key, &id)
                    .await
                    .map_err(connector_rpc_error)?;
                Ok(Value::Null)
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_stream("pluginEvents/follow", move |_params, out_tx, cancel| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                let _ = out_tx.send(json!({
                    "type": "baseline",
                    "graph": {
                        "rootModules": [],
                        "bundles": build_bundle_list(&ctx_c),
                    },
                }));
                cancel.cancelled().await;
                Ok(())
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("pluginManager/listBundles", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                ensure_owner_if_present(&ctx_c)?;
                Ok(build_bundle_list(&ctx_c))
            })
        });
    }

    {
        let ctx_c = ctx.clone();
        gateway.register_rpc("pluginManager/listPlugins", move |_| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                ensure_owner_if_present(&ctx_c)?;
                if let Some(inv) = get_service::<PluginInventoryService>(&ctx_c, "pluginInventory")
                {
                    return Ok(json!(inv.snapshot().runtime_entries));
                }
                if let Some(rt) = get_service::<PluginRuntimeService>(&ctx_c, "pluginRuntime") {
                    return Ok(json!(rt.list_plugins()));
                }
                Ok(json!([]))
            })
        });
    }

    for (endpoint, is_bundle) in [
        ("pluginManager/setPluginEnabled", false),
        ("pluginManager/setBundleEnabled", true),
    ] {
        let ctx_c = ctx.clone();
        gateway.register_rpc(endpoint, move |params| {
            let ctx_c = ctx_c.clone();
            Box::pin(async move {
                ensure_owner_if_present(&ctx_c)?;
                let id = require_arg_str(&params, 0, &["id", "name"])?;
                let enabled = arg_or_key(&params, 1, &["enabled"])
                    .and_then(|v| v.as_bool())
                    .ok_or_else(|| RpcFailure::new("gateway/bad-request", "missing enabled"))?;
                if !is_bundle
                    && let Some(rt) = get_service::<PluginRuntimeService>(&ctx_c, "pluginRuntime")
                {
                    let exists = rt.list_plugins().iter().any(|p| p.id == id);
                    if exists {
                        if enabled {
                            rt.enable_plugin(&id).await.map_err(|e| {
                                RpcFailure::new("plugin-manager/enable-failed", e.to_string())
                            })?;
                        } else {
                            rt.disable_plugin(&id).map_err(|e| {
                                RpcFailure::new("plugin-manager/disable-failed", e.to_string())
                            })?;
                        }
                        return Ok(json!({ "changed": true }));
                    }
                }
                let ce = get_service::<ConfigEditorService>(&ctx_c, "configEditor")
                    .ok_or_else(|| RpcFailure::new("unavailable", "configEditor not mounted"))?;
                let changed = ce
                    .set_plugin_enabled(&id, Some(&id), enabled)
                    .map_err(|e| RpcFailure::new("plugin-manager/edit-failed", e.to_string()))?;
                Ok(json!({ "changed": changed }))
            })
        });
    }

    {
        gateway.register_rpc("pluginManager/registries", move |_| {
            Box::pin(async move { Ok(json!({ "defaultRegistry": "npm", "registries": [] })) })
        });
        gateway.register_rpc("pluginManager/listVersionExemptions", move |_| {
            Box::pin(async move { Ok(json!({ "exemptions": {}, "warnings": [] })) })
        });
        gateway.register_rpc("pluginMarket/listIndexes", move |_| {
            Box::pin(async move { Ok(json!([])) })
        });
        gateway.register_rpc("pluginMarket/search", move |_| {
            Box::pin(async move { Ok(json!({ "items": [], "total": 0 })) })
        });
        gateway.register_rpc("remoteConnection/status", move |_| {
            Box::pin(async move { Ok(json!({ "state": "disconnected", "connected": false })) })
        });
        gateway.register_rpc("remoteConnection/loginUrl", move |_| {
            Box::pin(async move { Ok(Value::String(String::new())) })
        });
        gateway.register_rpc("dynamicCordisRunner/syncInspectManifest", move |_| {
            Box::pin(async move { Ok(json!({ "entries": [] })) })
        });
        gateway.register_rpc("dynamicCordisRunner/inventory", move |_| {
            Box::pin(async move { Ok(json!({ "items": [] })) })
        });
        gateway.register_rpc("productAnalytics/enabled", move |_| {
            Box::pin(async move { Ok(Value::Bool(false)) })
        });
        gateway.register_rpc("productAnalytics/report", move |_| {
            Box::pin(async move { Ok(Value::Null) })
        });
        gateway.register_stream(
            "productAnalytics/watchPolicy",
            move |_params, out, cancel| {
                Box::pin(async move {
                    let _ = out.send(Value::Bool(false));
                    cancel.cancelled().await;
                    Ok(())
                })
            },
        );
    }
}
