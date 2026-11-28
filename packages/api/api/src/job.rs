use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_subprocess::{JobStatus, JobsService};
use serde_json::{json, Value};

use crate::{get_service, require_gateway, require_str};

pub struct JobControllerPlugin;

impl Plugin for JobControllerPlugin {
    fn name(&self) -> &'static str {
        "job-controller"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;
            for endpoint in ["job/list", "jobs/list"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |_| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let jobs = get_service::<JobsService>(&ctx_c, "jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        Ok(json!({ "jobs": jobs.list() }))
                    })
                });
            }
            for endpoint in ["job/kill", "jobs/kill"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = params
                            .get("jobId")
                            .or_else(|| params.get("id"))
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing jobId/id"))?;
                        let jobs = get_service::<JobsService>(&ctx_c, "jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        Ok(json!({ "id": id, "killed": jobs.kill(&id) }))
                    })
                });
            }
            for endpoint in ["job/output", "jobs/output"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = params
                            .get("jobId")
                            .or_else(|| params.get("id"))
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing jobId/id"))?;
                        let jobs = get_service::<JobsService>(&ctx_c, "jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        let output = jobs
                            .snapshot_output(&id)
                            .ok_or_else(|| RpcFailure::new("job/not-found", "job not found"))?;
                        Ok(json!({ "id": id, "output": output }))
                    })
                });
            }
            for endpoint in ["job/follow", "jobs/follow"] {
                let ctx_c = ctx.clone();
                gateway.register_stream(endpoint, move |params, out_tx, cancel| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let id = params
                            .get("jobId")
                            .or_else(|| params.get("id"))
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                require_str(&params, "id").unwrap_err()
                            })?;
                        let jobs = get_service::<JobsService>(&ctx_c, "jobs")
                            .ok_or_else(|| RpcFailure::new("unavailable", "jobs not mounted"))?;
                        let mut interval = tokio::time::interval(Duration::from_millis(100));
                        loop {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = interval.tick() => {
                                    match jobs.read_delta(&id) {
                                        Some((summary, delta)) => {
                                            if !delta.is_empty()
                                                && out_tx.send(json!({
                                                    "id": id,
                                                    "summary": summary,
                                                    "delta": delta,
                                                })).is_err()
                                            {
                                                break;
                                            }
                                            if summary.status != JobStatus::Running {
                                                let _ = out_tx.send(json!({
                                                    "id": id,
                                                    "summary": summary,
                                                    "done": true,
                                                }));
                                                break;
                                            }
                                        }
                                        None => break,
                                    }
                                }
                            }
                        }
                        Ok(())
                    })
                });
            }
            Ok(())
        })
    }
}
