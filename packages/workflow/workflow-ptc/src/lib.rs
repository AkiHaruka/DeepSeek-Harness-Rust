#![forbid(unsafe_code)]
//! Programmatic workflow engine (`workflow-ptc`, `tool-workflow`) and iterative
//! autonomous `ralph` loop driver aligned with `@deepseek-ai/dsh-workflow-ptc`
//! and `@deepseek-ai/dsh-ralph`.

use std::collections::HashMap;
use std::sync::Arc;

use dsh_commands::{CommandDefinition, CommandInvocation, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_llm::{extract_text_content, ToolSchema};
use dsh_ptc_runtime::{PtcRuntimeService, SubToolDispatcher};
use dsh_session::{SessionEventData, SessionStore};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{now_millis, random_uuid, SessionId, ToolCallId};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowConfig {
    #[serde(default = "default_provider")]
    pub provider: String,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent_agents: usize,
    #[serde(default = "default_max_total")]
    pub max_total_agents: usize,
}

fn default_provider() -> String {
    "spawn".into()
}
fn default_max_concurrent() -> usize {
    4
}
fn default_max_total() -> usize {
    1000
}

impl Default for WorkflowConfig {
    fn default() -> Self {
        Self {
            provider: default_provider(),
            max_concurrent_agents: default_max_concurrent(),
            max_total_agents: default_max_total(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WorkflowRunStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRunInfo {
    pub run_id: String,
    pub name: String,
    pub status: WorkflowRunStatus,
    pub started_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

struct ActiveRun {
    info: WorkflowRunInfo,
    cancel: CancellationToken,
}

/// Shared workflow run registry (`ctx.workflow`).
pub struct WorkflowEngine {
    ctx: Context,
    cfg: WorkflowConfig,
    runs: Arc<RwLock<HashMap<String, ActiveRun>>>,
}

impl WorkflowEngine {
    pub fn new(ctx: &Context, cfg: WorkflowConfig) -> Arc<Self> {
        let eng = Arc::new(Self {
            ctx: ctx.clone(),
            cfg,
            runs: Arc::new(RwLock::new(HashMap::new())),
        });
        ctx.provide_named("workflow", Arc::clone(&eng));
        eng
    }

    pub fn validate_script(script: &str) -> anyhow::Result<()> {
        let trimmed = script.trim();
        if trimmed.is_empty() {
            anyhow::bail!("workflow script must not be empty");
        }
        if trimmed.starts_with("export const meta") {
            anyhow::bail!(
                "workflow meta rides the request field, not the script: remove `export const meta = ...`"
            );
        }
        Ok(())
    }

    pub async fn start_and_wait(
        &self,
        name: &str,
        script: &str,
        session_id: Option<&SessionId>,
        cancel: CancellationToken,
    ) -> anyhow::Result<WorkflowRunInfo> {
        Self::validate_script(script)?;
        let runtime = self
            .ctx
            .get::<PtcRuntimeService>()
            .ok_or_else(|| anyhow::anyhow!("workflow-ptc requires ptcRuntime service"))?;

        let run_id = format!("wf_{}", random_uuid());
        let child_cancel = cancel.child_token();
        let initial = WorkflowRunInfo {
            run_id: run_id.clone(),
            name: name.to_string(),
            status: WorkflowRunStatus::Running,
            started_at: now_millis(),
            ended_at: None,
            output: None,
            error: None,
        };
        self.runs.write().insert(
            run_id.clone(),
            ActiveRun {
                info: initial.clone(),
                cancel: child_cancel.clone(),
            },
        );

        let sess_opt = session_id.and_then(|sid| {
            self.ctx
                .get::<SessionStore>()
                .and_then(|s| s.get(sid))
        });
        if let Some(ref s) = sess_opt {
            let _ = s.append(
                SessionEventData::KnownOpaque {
                    event_type: "tool-workflow/run-start".into(),
                    data: json!({ "runId": run_id, "name": name }),
                },
                None,
                None,
            );
        }

        let ctx_c = self.ctx.clone();
        let sid_opt = session_id.cloned();
        let cc = child_cancel.clone();
        let disp: SubToolDispatcher = Arc::new(move |tool_name: String, args: Value| {
            let ctx_i = ctx_c.clone();
            let sid_i = sid_opt.clone().unwrap_or_else(|| SessionId::new("workflow"));
            let c_tok = cc.clone();
            Box::pin(async move {
                let Some(tools) = ctx_i.get::<ToolsService>() else {
                    return Err("ToolsService unavailable".into());
                };
                let prepared = tools
                    .prepare(ToolExecution {
                        call_id: ToolCallId::new(format!("wf_tc_{}", random_uuid())),
                        name: tool_name,
                        raw_arguments: serde_json::to_string(&args).unwrap_or_else(|_| "{}".into()),
                        arguments: args,
                        session_id: sid_i,
                        scope: None,
                        cancel: c_tok,
                        model_provider: None,
                        model_name: None,
                    })
                    .await;
                if let Some(ref pre) = prepared.pre_result {
                    let value = pre.clone();
                    return if value.is_error {
                        Err(extract_text_content(&value.content, "\n", true))
                    } else {
                        Ok(extract_text_content(&value.content, "\n", true).into())
                    };
                }
                let raw = tools.dispatch(&prepared).await;
                let (res, structured) = tools.settle_with_value(prepared, raw).await;
                let txt = extract_text_content(&res.content, "\n", true);
                if res.is_error {
                    Err(txt)
                } else {
                    Ok(structured.unwrap_or_else(|| txt.into()))
                }
            })
        });

        let exec_res = runtime.execute_program(script, child_cancel.clone(), disp).await;
        let final_info = {
            let mut map = self.runs.write();
            let entry = map.get_mut(&run_id).expect("run registered");
            entry.info.ended_at = Some(now_millis());
            match exec_res {
                Ok(out) => {
                    entry.info.status = WorkflowRunStatus::Completed;
                    let mut parts = out.inspected;
                    if let Some(rv) = out.return_value {
                        parts.push(rv.to_string());
                    }
                    entry.info.output = Some(parts.join("\n"));
                }
                Err(err) => {
                    entry.info.status = if child_cancel.is_cancelled() {
                        WorkflowRunStatus::Cancelled
                    } else {
                        WorkflowRunStatus::Failed
                    };
                    entry.info.error = Some(err);
                }
            }
            entry.info.clone()
        };

        if let Some(ref s) = sess_opt {
            let _ = s.append(
                SessionEventData::KnownOpaque {
                    event_type: "tool-workflow/run-end".into(),
                    data: serde_json::to_value(&final_info).unwrap_or(Value::Null),
                },
                None,
                None,
            );
        }

        Ok(final_info)
    }

    pub fn status(&self, run_id: &str) -> Option<WorkflowRunInfo> {
        self.runs.read().get(run_id).map(|r| r.info.clone())
    }

    pub fn list(&self) -> Vec<WorkflowRunInfo> {
        self.runs.read().values().map(|r| r.info.clone()).collect()
    }

    pub fn cancel(&self, run_id: &str) -> bool {
        if let Some(r) = self.runs.read().get(run_id) {
            r.cancel.cancel();
            true
        } else {
            false
        }
    }

    pub fn cancel_all_sync(&self) {
        for r in self.runs.read().values() {
            r.cancel.cancel();
        }
    }

    pub fn config(&self) -> &WorkflowConfig {
        &self.cfg
    }
}

pub struct WorkflowPtcPlugin;

impl Plugin for WorkflowPtcPlugin {
    fn name(&self) -> &'static str {
        "workflow-ptc"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["ptcRuntime"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: WorkflowConfig = if config.is_null() {
                WorkflowConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let eng = WorkflowEngine::new(ctx, cfg);
            let eng_drop = Arc::clone(&eng);
            ctx.fiber().add_disposer(Disposer::new(move || {
                eng_drop.cancel_all_sync();
            }));
            Ok(())
        })
    }
}

pub struct ToolWorkflowPlugin;

impl Plugin for ToolWorkflowPlugin {
    fn name(&self) -> &'static str {
        "tool-workflow"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "workflow"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service unavailable"))?;
            let d = tools.register(Arc::new(WorkflowRunTool { ctx: ctx.clone() }));
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

struct WorkflowRunTool {
    ctx: Context,
}

impl ToolDefinition for WorkflowRunTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "workflow_run".into(),
            description: "Execute a multi-step programmatic workflow script cleanly and await its outcome.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Workflow label" },
                    "script": { "type": "string", "description": "Async workflow JS body" }
                },
                "required": ["name", "script"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(name) = exec.arguments.get("name").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "workflow_run requires `name`");
            };
            let Some(script) = exec.arguments.get("script").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "workflow_run requires `script`");
            };
            let Some(eng) = self.ctx.get::<WorkflowEngine>() else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "WorkflowEngine unavailable");
            };
            match eng
                .start_and_wait(name, script, Some(&exec.session_id), exec.cancel.clone())
                .await
            {
                Ok(info) if info.status == WorkflowRunStatus::Completed => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    serde_json::to_string(&info).unwrap_or_default(),
                ),
                Ok(info) => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    info.error.unwrap_or_else(|| "workflow did not complete".into()),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
            }
        })
    }
}

// ── Ralph persistent autonomous loop plugin ────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RalphLoopState {
    pub active: bool,
    pub prompt: String,
    pub completion_promise: Option<String>,
    pub iteration: u32,
    pub max_iterations: u32,
}

pub struct RalphService {
    loops: RwLock<HashMap<SessionId, RalphLoopState>>,
}

impl RalphService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            loops: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("ralph", Arc::clone(&svc));
        svc
    }

    pub fn start(
        &self,
        session: &Arc<dsh_session::Session>,
        prompt: String,
        max_iterations: u32,
        completion_promise: Option<String>,
    ) -> anyhow::Result<RalphLoopState> {
        if prompt.trim().is_empty() {
            anyhow::bail!("ralph prompt must not be empty");
        }
        let st = RalphLoopState {
            active: true,
            prompt,
            completion_promise,
            iteration: 0,
            max_iterations: max_iterations.max(1),
        };
        self.loops.write().insert(session.id().clone(), st.clone());
        let _ = session.append(
            SessionEventData::KnownOpaque {
                event_type: "ralph/iteration".into(),
                data: serde_json::to_value(&st).unwrap_or(Value::Null),
            },
            None,
            None,
        );
        Ok(st)
    }

    pub fn advance(&self, session: &Arc<dsh_session::Session>, last_assistant_text: &str) -> Option<RalphLoopState> {
        let mut map = self.loops.write();
        let st = map.get_mut(session.id())?;
        if !st.active {
            return None;
        }
        if let Some(ref needle) = st.completion_promise
            && last_assistant_text.contains(needle)
        {
            st.active = false;
            return None;
        }
        if st.iteration >= st.max_iterations {
            st.active = false;
            return None;
        }
        st.iteration += 1;
        let out = st.clone();
        let _ = session.append(
            SessionEventData::KnownOpaque {
                event_type: "ralph/iteration".into(),
                data: serde_json::to_value(&out).unwrap_or(Value::Null),
            },
            None,
            None,
        );
        Some(out)
    }

    pub fn stop(&self, session_id: &SessionId) -> bool {
        if let Some(st) = self.loops.write().get_mut(session_id) {
            st.active = false;
            true
        } else {
            false
        }
    }
}

pub struct RalphPlugin;

impl Plugin for RalphPlugin {
    fn name(&self) -> &'static str {
        "ralph"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessions", "commands"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = RalphService::new(ctx);
            let cmds = ctx
                .get::<CommandsService>()
                .ok_or_else(|| anyhow::anyhow!("commands service unavailable"))?;
            let s_cmd = Arc::clone(&svc);
            let d = cmds.register(
                ctx,
                CommandDefinition {
                    definition_id: Some("@deepseek-ai/dsh-ralph".into()),
                    name: "ralph".into(),
                    description: "Start or stop iterative Ralph autonomous loop".into(),
                    input_hint: Some("<prompt | stop>".into()),
                    record_input: true,
                    handler: Arc::new(move |inv: CommandInvocation| {
                        let s = Arc::clone(&s_cmd);
                        Box::pin(async move {
                            let arg = inv.raw_input.trim();
                            if arg.eq_ignore_ascii_case("stop") {
                                s.stop(inv.agent.session().id());
                                return CommandResult::ok("Ralph loop stopped.");
                            }
                            match s.start(inv.agent.session(), arg.to_string(), 10, None) {
                                Ok(st) => CommandResult::ok(format!(
                                    "Ralph loop started (max {} iterations).",
                                    st.max_iterations
                                )),
                                Err(e) => CommandResult::err(e.to_string()),
                            }
                        })
                    }),
                },
            )?;
            ctx.fiber().add_disposer(d);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_ptc_runtime::PtcRuntimePlugin;
    use dsh_session::{SessionHeaderMeta, SessionPlugin};
    use dsh_tools::ToolsPlugin;

    #[tokio::test]
    async fn workflow_runs_script_and_ralph_honors_iterations_and_completion_token() {
        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        dsh_commands::CommandsPlugin.apply(&ctx, Value::Null).await.unwrap();
        PtcRuntimePlugin.apply(&ctx, Value::Null).await.unwrap();
        WorkflowPtcPlugin.apply(&ctx, Value::Null).await.unwrap();
        ToolWorkflowPlugin.apply(&ctx, Value::Null).await.unwrap();
        RalphPlugin.apply(&ctx, Value::Null).await.unwrap();

        let store = ctx.get::<SessionStore>().unwrap();
        let sess = store
            .create(SessionId::new("wf-s1"), SessionHeaderMeta::default())
            .unwrap();
        let tools = ctx.get::<ToolsService>().unwrap();
        let wf_res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("w1"),
                name: "workflow_run".into(),
                raw_arguments: "{}".into(),
                arguments: json!({
                    "name": "smoke",
                    "script": "inspect('step-a'); return { sum: 2 + 3 };"
                }),
                session_id: SessionId::new("wf-s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert!(!wf_res.is_error);
        let txt = extract_text_content(&wf_res.content, "\n", true);
        assert!(txt.contains("completed"));
        assert!(txt.contains("step-a"));

        let ralph = ctx.get::<RalphService>().unwrap();
        ralph
            .start(&sess, "Keep fixing tests".into(), 2, Some("ALL_DONE".into()))
            .unwrap();
        assert_eq!(ralph.advance(&sess, "working...").unwrap().iteration, 1);
        assert!(ralph.advance(&sess, "Finished! ALL_DONE").is_none());
    }
}
