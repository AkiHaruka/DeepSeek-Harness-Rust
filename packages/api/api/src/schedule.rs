use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_schedule::{
    CreateScheduleRequest, ScheduleJob, ScheduleService, ScheduleSpec, ScheduleTarget,
};
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

fn schedule_status_label(job: &ScheduleJob) -> &'static str {
    if !job.enabled {
        "paused"
    } else if job.next_run_at_ms.is_none() {
        "ended"
    } else {
        "active"
    }
}

fn format_iso_ms(ms: u64) -> Option<String> {
    if ms == 0 {
        return None;
    }
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

fn schedule_catalog_entry(job: &ScheduleJob) -> Value {
    let mut v = serde_json::to_value(job).unwrap_or(Value::Null);
    if let Some(obj) = v.as_object_mut() {
        obj.insert("status".into(), json!(schedule_status_label(job)));
        obj.insert("involvedSessionIds".into(), json!([job.session_id]));
        if !obj.contains_key("target") || obj["target"].is_null() {
            obj.insert(
                "target".into(),
                json!({ "kind": "session", "sessionId": job.session_id }),
            );
        }
        if let Some(created) = format_iso_ms(job.created_at_ms) {
            obj.insert("createdAt".into(), json!(created));
        }
        let updated_ms = if job.updated_at_ms == 0 {
            job.created_at_ms
        } else {
            job.updated_at_ms
        };
        if let Some(updated) = format_iso_ms(updated_ms) {
            obj.insert("updatedAt".into(), json!(updated));
        }
    }
    v
}

pub struct ScheduleControllerPlugin;

impl Plugin for ScheduleControllerPlugin {
    fn name(&self) -> &'static str {
        "api-schedule-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/list", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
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
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let name = require_str(&params, "name")?;
                        let session_id = require_str(&params, "sessionId")?;
                        let prompt = require_str(&params, "prompt")?;
                        let spec: ScheduleSpec = serde_json::from_value(
                            params
                                .get("spec")
                                .cloned()
                                .unwrap_or_else(|| params.clone()),
                        )
                        .map_err(|e| RpcFailure::new("invalid_params", e.to_string()))?;
                        let job = svc
                            .create(CreateScheduleRequest {
                                name,
                                session_id,
                                prompt,
                                spec,
                            })
                            .map_err(|e| {
                                RpcFailure::new("schedule_create_failed", e.to_string())
                            })?;
                        Ok(json!({ "schedule": job }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/delete", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let id = require_str(&params, "id")?;
                        let deleted = svc.delete(&id).map_err(|e| {
                            RpcFailure::new("schedule_delete_failed", e.to_string())
                        })?;
                        Ok(json!({ "deleted": deleted }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/pause", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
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
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let id = require_str(&params, "id")?;
                        let job = svc.resume(&id).map_err(|e| {
                            RpcFailure::new("schedule_resume_failed", e.to_string())
                        })?;
                        Ok(json!({ "schedule": job }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/catalog", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let entries: Vec<Value> =
                            svc.list(None).iter().map(schedule_catalog_entry).collect();
                        Ok(Value::Array(entries))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/view", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let id = require_str(&params, "id")?;
                        match svc.view(&id) {
                            Some(job) => Ok(schedule_catalog_entry(&job)),
                            None => Ok(json!({ "id": id, "code": "schedule_not_found" })),
                        }
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/edit", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let id = require_str(&params, "id")?;
                        let title = params
                            .get("title")
                            .or_else(|| params.get("name"))
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string);
                        let prompt = params
                            .get("prompt")
                            .and_then(|v| v.as_str())
                            .map(ToString::to_string);
                        let spec: Option<ScheduleSpec> = params
                            .get("spec")
                            .cloned()
                            .map(serde_json::from_value)
                            .transpose()
                            .map_err(|e| RpcFailure::new("invalid_params", e.to_string()))?;
                        let target: Option<ScheduleTarget> = params
                            .get("target")
                            .cloned()
                            .map(serde_json::from_value)
                            .transpose()
                            .map_err(|e| RpcFailure::new("invalid_params", e.to_string()))?;
                        let active = params.get("active").and_then(|v| v.as_bool());
                        let expected = params.get("expectedUpdatedAt").and_then(|v| v.as_str());
                        let job = svc
                            .edit_task(&id, title, prompt, spec, target, active, expected)
                            .map_err(|(code, msg)| RpcFailure::new(code, msg))?;
                        Ok(schedule_catalog_entry(&job))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/history", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let id = require_str(&params, "id")?;
                        if svc.view(&id).is_none() {
                            return Ok(json!({ "id": id, "code": "schedule_not_found" }));
                        }
                        Ok(json!({
                            "id": id,
                            "deliveries": [],
                            "total": 0,
                            "hasMore": false,
                        }))
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/run", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules")
                            .ok_or_else(|| RpcFailure::new("unavailable", "schedules not mounted"))?;
                        let id = require_str(&params, "id")?;
                        match svc.view(&id) {
                            Some(job) => Ok(json!({ "ok": true, "id": job.id, "schedule": schedule_catalog_entry(&job) })),
                            None => Ok(json!({ "id": id, "code": "schedule_not_found" })),
                        }
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("schedule/deleteInactive", move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let svc = get_service::<ScheduleService>(&ctx_c, "schedules").ok_or_else(
                            || RpcFailure::new("unavailable", "schedules not mounted"),
                        )?;
                        let inactive_ids: Vec<String> = svc
                            .list(None)
                            .into_iter()
                            .filter(|j| !j.enabled || j.next_run_at_ms.is_none())
                            .map(|j| j.id)
                            .collect();
                        let mut deleted = 0usize;
                        for id in inactive_ids {
                            if svc.delete(&id).unwrap_or(false) {
                                deleted += 1;
                            }
                        }
                        Ok(json!({ "deleted": deleted }))
                    })
                });
            }

            {
                gateway.register_rpc("schedule/deliveryLimits", move |_| {
                    Box::pin(async move { Ok(json!({ "newSessionIntervalSeconds": 60 })) })
                });
            }

            Ok(())
        })
    }
}
