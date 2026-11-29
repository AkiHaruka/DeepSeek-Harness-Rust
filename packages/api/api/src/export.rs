use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use dsh_attachment::AttachmentStore;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::SessionStore;
use dsh_session_query::export::{
    DEFAULT_SESSION_LOG_COMPRESSION_LEVEL, build_session_zip_bytes, flatten_descendant_ids,
    flush_live_session_for_export, format_session_markdown, session_log_zip_filename,
};
use dsh_session_query::{SESSION_LOG_EXPORT_PATH, SESSION_MARKDOWN_EXPORT_PATH, get_query_engine};
use dsh_util::SessionId;
use serde_json::{Value, json};

use crate::{get_service, require_gateway};

fn parse_session_id_query(raw_query: &[u8]) -> Option<SessionId> {
    let qs = std::str::from_utf8(raw_query).ok()?;
    for pair in qs.split('&') {
        let mut it = pair.splitn(2, '=');
        let k = it.next()?;
        let v = it.next().unwrap_or("");
        if (k == "sessionId" || k == "id") && !v.trim().is_empty() {
            return Some(SessionId::new(v.trim().to_string()));
        }
    }
    None
}

pub struct SessionExportControllerPlugin;

impl Plugin for SessionExportControllerPlugin {
    fn name(&self) -> &'static str {
        "api-session-export-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            {
                let ctx_c = ctx.clone();
                gateway.register_http_route(
                    SESSION_LOG_EXPORT_PATH,
                    move |_headers, query_bytes| {
                        let ctx_c = ctx_c.clone();
                        Box::pin(async move {
                            let Some(sid) = parse_session_id_query(&query_bytes) else {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    axum::Json(
                                        json!({ "ok": false, "error": "missing sessionId" }),
                                    ),
                                )
                                    .into_response();
                            };
                            let Some(engine) = get_query_engine(&ctx_c) else {
                                return (
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    axum::Json(
                                        json!({ "ok": false, "error": "sessionQuery not mounted" }),
                                    ),
                                )
                                    .into_response();
                            };
                            let sessions = get_service::<SessionStore>(&ctx_c, "sessions");
                            let attachments = get_service::<AttachmentStore>(&ctx_c, "attachments");
                            flush_live_session_for_export(sessions.as_ref(), &sid).await;

                            let Ok(root_snap) = engine.read_session_log(&sid).await else {
                                return StatusCode::NOT_FOUND.into_response();
                            };
                            let mut sub_ids = Vec::new();
                            if let Ok(trace) = engine.trace_lineage(&sid).await {
                                flatten_descendant_ids(&trace.descendants, &mut sub_ids);
                            }
                            let mut sub_logs = Vec::new();
                            for sub_id in &sub_ids {
                                flush_live_session_for_export(sessions.as_ref(), sub_id).await;
                                if let Ok(sub_snap) = engine.read_session_log(sub_id).await {
                                    sub_logs.push((sub_snap.session, sub_snap.events));
                                }
                            }
                            let zip_bytes = match build_session_zip_bytes(
                                &root_snap.session,
                                &root_snap.events,
                                &sub_logs,
                                attachments.as_deref(),
                                DEFAULT_SESSION_LOG_COMPRESSION_LEVEL,
                            ) {
                                Ok(b) => b,
                                Err(e) => {
                                    return (
                                        StatusCode::INTERNAL_SERVER_ERROR,
                                        axum::Json(json!({ "ok": false, "error": e.to_string() })),
                                    )
                                        .into_response();
                                }
                            };
                            let fname = session_log_zip_filename(sid.as_str());
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/zip")
                                .header(
                                    header::CONTENT_DISPOSITION,
                                    format!("attachment; filename=\"{fname}\""),
                                )
                                .header(header::CACHE_CONTROL, "no-store")
                                .body(axum::body::Body::from(zip_bytes))
                                .unwrap()
                        })
                    },
                );
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_http_route(
                    SESSION_MARKDOWN_EXPORT_PATH,
                    move |_headers, query_bytes| {
                        let ctx_c = ctx_c.clone();
                        Box::pin(async move {
                            let Some(sid) = parse_session_id_query(&query_bytes) else {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    axum::Json(
                                        json!({ "ok": false, "error": "missing sessionId" }),
                                    ),
                                )
                                    .into_response();
                            };
                            let Some(engine) = get_query_engine(&ctx_c) else {
                                return (
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    axum::Json(
                                        json!({ "ok": false, "error": "sessionQuery not mounted" }),
                                    ),
                                )
                                    .into_response();
                            };
                            let sessions = get_service::<SessionStore>(&ctx_c, "sessions");
                            flush_live_session_for_export(sessions.as_ref(), &sid).await;
                            let Ok(snap) = engine.read_session_log(&sid).await else {
                                return StatusCode::NOT_FOUND.into_response();
                            };
                            let md = format_session_markdown(&snap.events, None);
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "text/markdown; charset=utf-8")
                                .header(header::CACHE_CONTROL, "no-store")
                                .body(axum::body::Body::from(md))
                                .unwrap()
                        })
                    },
                );
            }

            Ok(())
        })
    }
}
