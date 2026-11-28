use axum::http::StatusCode;
use axum::response::IntoResponse;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use dsh_attachment::FileUploadService;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::RpcFailure;
use dsh_util::SessionId;
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

pub struct UploadControllerPlugin;

impl Plugin for UploadControllerPlugin {
    fn name(&self) -> &'static str {
        "api-file-upload-controller"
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
                gateway.register_http_route("/api/file-upload", move |headers, body| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let Some(uploads) = get_service::<FileUploadService>(&ctx_c, "fileUploads")
                        else {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                axum::Json(json!({ "ok": false, "error": "fileUploads not mounted" })),
                            )
                                .into_response();
                        };

                        let content_type = headers
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("application/octet-stream");

                        let header_sid = headers
                            .get("x-session-id")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("default")
                            .to_string();

                        let (sid_str, bytes, mime, filename) =
                            if content_type.to_ascii_lowercase().contains("application/json") {
                                let Ok(val) = serde_json::from_slice::<Value>(&body) else {
                                    return (
                                        StatusCode::BAD_REQUEST,
                                        axum::Json(json!({ "ok": false, "error": "invalid JSON" })),
                                    )
                                        .into_response();
                                };
                                let b64 = val.get("data").and_then(|v| v.as_str()).unwrap_or("");
                                let Ok(decoded) = STANDARD.decode(b64) else {
                                    return (
                                        StatusCode::BAD_REQUEST,
                                        axum::Json(json!({ "ok": false, "error": "invalid base64" })),
                                    )
                                        .into_response();
                                };
                                let sid = val
                                    .get("sessionId")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or(&header_sid)
                                    .to_string();
                                let mime = val
                                    .get("mimeType")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("application/octet-stream")
                                    .to_string();
                                let filename = val
                                    .get("filename")
                                    .and_then(|v| v.as_str())
                                    .map(ToString::to_string);
                                (sid, decoded, mime, filename)
                            } else {
                                let filename = headers
                                    .get("x-file-name")
                                    .and_then(|v| v.to_str().ok())
                                    .map(ToString::to_string);
                                (header_sid, body.to_vec(), content_type.to_string(), filename)
                            };

                        let sid = SessionId::new(sid_str);
                        match uploads.upload_bytes(&sid, &bytes, Some(&mime), filename.as_deref()) {
                            Ok(receipt) => (
                                StatusCode::OK,
                                axum::Json(json!({ "ok": true, "receipt": receipt })),
                            )
                                .into_response(),
                            Err(err) => (
                                StatusCode::BAD_REQUEST,
                                axum::Json(json!({ "ok": false, "error": err.to_string() })),
                            )
                                .into_response(),
                        }
                    })
                });
            }

            {
                let ctx_c = ctx.clone();
                gateway.register_rpc("fileUpload/upload", move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let uploads = get_service::<FileUploadService>(&ctx_c, "fileUploads")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "fileUploads not mounted")
                            })?;
                        let sid = SessionId::new(require_str(&params, "sessionId").unwrap_or_else(|_| "default".to_string()));
                        let data = params
                            .get("data")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing data"))?;
                        let mime = params.get("mimeType").and_then(|v| v.as_str());
                        let filename = params.get("filename").and_then(|v| v.as_str());
                        let receipt = uploads
                            .upload_base64(&sid, data, mime, filename)
                            .map_err(|e| RpcFailure::new("upload_failed", e.to_string()))?;
                        Ok(json!({ "receipt": receipt }))
                    })
                });
            }

            Ok(())
        })
    }
}
