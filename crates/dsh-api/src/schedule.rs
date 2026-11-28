use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_schedule::{CreateScheduleRequest, ScheduleService, ScheduleSpec};
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

pub struct ScheduleControllerPlugin;

impl Plugin for ScheduleControllerPlugin {
    fn name(&self) -> &'static str {
        "api-schedule-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/list", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules")
                            .ok_or_else(|| RpcFailure::new("unavailable", "schedules not mounted"))?;
                        let sid = params.get("sessionId").and_then(|v| v.as_str());
                        Ok(json!({ "schedules": svc.list(sid) }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/create", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules")
                            .ok_or_else(|| RpcFailure::new("unavailable", "schedules not mounted"))?;
                        let name = require_str(&params, "name")?;
                        let session_id = require_str(&params, "sessionId")?;
                        let prompt = require_str(&params, "prompt")?;
                        let spec: ScheduleSpec = serde_json::from_value(
                            params.get("spec").cloned().unwrap_or_else(|| params.clone()),
                        )
                        .map_err(|e| RpcFailure::new("invalid_params", e.to_string()))?;
                        let job = svc
                            .create(CreateScheduleRequest {
                                name,
                                session_id,
                                prompt,
                                spec,
                            })
                            .map_err(|e| RpcFailure::new("schedule_create_failed", e.to_string()))?;
                        Ok(json!({ "schedule": job }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/delete", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules")
                            .ok_or_else(|| RpcFailure::new("unavailable", "schedules not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let deleted = svc
                            .delete(&id)
                            .map_err(|e| RpcFailure::new("schedule_delete_failed", e.to_string()))?;
                        Ok(json!({ "deleted": deleted }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/pause", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules")
                            .ok_or_else(|| RpcFailure::new("unavailable", "schedules not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let job = svc
                            .pause(&id)
                            .map_err(|e| RpcFailure::new("schedule_pause_failed", e.to_string()))?;
                        Ok(json!({ "schedule": job }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/resume", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules")
                            .ok_or_else(|| RpcFailure::new("unavailable", "schedules not mounted"))?;
                        let id = require_str(&params, "id")?;
                        let job = svc
                            .resume(&id)
                            .map_err(|e| RpcFailure::new("schedule_resume_failed", e.to_string()))?;
                        Ok(json!({ "schedule": job }))
                    })
                });
            }

            Ok(())
        })
    }
}
