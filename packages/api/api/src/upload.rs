use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use dsh_attachment::{
    DEFAULT_MAX_IMAGE_BYTES, DEFAULT_MAX_IMAGE_DIMENSION, DEFAULT_MAX_IMAGE_PIXELS,
    FileUploadService, detect_image_mime,
};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_gateway::{
    RemoteAccessDecision, RemoteAccessService, RpcFailure, StreamingHttpEndpointContext,
};
use dsh_session::SessionStore;
use dsh_util::SessionId;
use serde_json::{Value, json};

use crate::{get_service, require_gateway, require_str};

const BINARY_UPLOAD_PATH: &str = "/api/session/uploadFileBinary";

pub struct UploadControllerPlugin;

impl Plugin for UploadControllerPlugin {
    fn name(&self) -> &'static str {
        "api-file-upload-controller"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let gateway = require_gateway(ctx)?;

            let binary_ctx = ctx.clone();
            gateway.register_streaming_http_endpoint(
                Method::POST,
                BINARY_UPLOAD_PATH,
                false,
                move |request| {
                    let ctx = binary_ctx.clone();
                    Box::pin(binary_upload(ctx, request))
                },
            );
            gateway.register_http_endpoint(Method::GET, BINARY_UPLOAD_PATH, false, |_| {
                Box::pin(async {
                    (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response()
                })
            });

            {
                let ctx_c = ctx.clone();
                gateway.register_http_route("/api/file-upload", move |headers, body| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let Some(uploads) = get_service::<FileUploadService>(&ctx_c, "fileUploads")
                        else {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                axum::Json(
                                    json!({ "ok": false, "error": "fileUploads not mounted" }),
                                ),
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

                        let (sid_str, bytes, mime, filename) = if content_type
                            .to_ascii_lowercase()
                            .contains("application/json")
                        {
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
                            (
                                header_sid,
                                body.to_vec(),
                                content_type.to_string(),
                                filename,
                            )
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

            for endpoint in ["fileUpload/upload", "fileUploads/upload"] {
                let ctx_c = ctx.clone();
                gateway.register_rpc(endpoint, move |params| {
                    let ctx_c = ctx_c.clone();
                    Box::pin(async move {
                        let uploads = get_service::<FileUploadService>(&ctx_c, "fileUploads")
                            .ok_or_else(|| {
                                RpcFailure::new("unavailable", "fileUploads not mounted")
                            })?;
                        let sid = SessionId::new(
                            require_str(&params, "sessionId")
                                .unwrap_or_else(|_| "default".to_string()),
                        );
                        let data = params
                            .get("data")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| RpcFailure::new("invalid_params", "missing data"))?;
                        let mime = params.get("mimeType").and_then(|v| v.as_str());
                        let filename = params
                            .get("filename")
                            .or_else(|| params.get("name"))
                            .and_then(|v| v.as_str());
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

async fn binary_upload(ctx: Context, request: StreamingHttpEndpointContext) -> Response {
    let content_type = request
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim);
    if !content_type.is_some_and(|value| value.eq_ignore_ascii_case("application/octet-stream")) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content type must be application/octet-stream",
        )
            .into_response();
    }

    let pairs: Vec<_> = url::form_urlencoded::parse(request.query.as_bytes()).collect();
    let param = |key: &str| {
        pairs
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_ref())
    };
    let Some(raw_id) = param("sessionId").filter(|id| !id.is_empty()) else {
        return (StatusCode::BAD_REQUEST, "sessionId is required").into_response();
    };
    if !request.principal.is_owner()
        && !ctx.get::<RemoteAccessService>().is_some_and(|access| {
            matches!(
                access.decide_rpc(
                    &request.principal,
                    "session/uploadFileBinary",
                    &json!({ "sessionId": raw_id })
                ),
                RemoteAccessDecision::Allow
            )
        })
    {
        return StatusCode::FORBIDDEN.into_response();
    }

    let session_id = SessionId::new(raw_id);
    if !ctx
        .get::<SessionStore>()
        .is_some_and(|store| store.get(&session_id).is_some())
    {
        return upload_error("session/not-found", "the receiving session is not open");
    }
    let Some(uploads) = ctx.get::<FileUploadService>() else {
        return upload_error("gateway/internal", "attachment storage is unavailable");
    };
    let name = param("name").map(upload_leaf_name);
    let media_type = param("mediaType").map(str::to_owned);
    match stage_binary_stream(
        &uploads,
        &session_id,
        request.body,
        media_type.as_deref(),
        name.as_deref(),
    )
    .await
    {
        Ok(value) => upload_result(json!({ "ok": true, "value": value })),
        Err(error) => upload_error("session/attachment-invalid", &error.to_string()),
    }
}

async fn stage_binary_stream(
    uploads: &FileUploadService,
    session_id: &SessionId,
    body: axum::body::Body,
    media_type: Option<&str>,
    name: Option<&str>,
) -> anyhow::Result<Value> {
    let stream = body.into_data_stream();
    if let Some(mime) = media_type {
        if !matches!(
            mime,
            "image/png" | "image/jpeg" | "image/gif" | "image/webp"
        ) {
            anyhow::bail!("unsupported image media type");
        }
        let expected_mime = mime.to_owned();
        let (guard, digest, total_bytes) = uploads
            .attachments()
            .stream_to_temp_with_digest(
                stream,
                Some(DEFAULT_MAX_IMAGE_BYTES),
                true,
                Some(&move |prefix| {
                    let detected = detect_image_mime(prefix)
                        .ok_or_else(|| anyhow::anyhow!("unsupported or invalid image magic bytes"))?;
                    if !expected_mime.eq_ignore_ascii_case(detected) {
                        anyhow::bail!(
                            "declared media type {expected_mime:?} does not match detected {detected:?}"
                        );
                    }
                    Ok(())
                }),
            )
            .await?;
        let probe_path = guard.path().to_path_buf();
        let size = tokio::task::spawn_blocking(move || imagesize::size(&probe_path))
            .await
            .map_err(|e| anyhow::anyhow!("image dimension probe task failed: {e}"))??;
        if size.width == 0
            || size.height == 0
            || size.width.max(size.height) > DEFAULT_MAX_IMAGE_DIMENSION
            || size.width.saturating_mul(size.height) > DEFAULT_MAX_IMAGE_PIXELS
        {
            anyhow::bail!("uploaded image exceeds the dimension limits");
        }
        let att = uploads
            .attachments()
            .commit_temp_blob(guard, "image", &digest, total_bytes, mime, name)
            .await?;
        let upload = uploads.stage_attachment_ref(session_id, att);
        let mut image = json!({
            "attachmentId": format!("sha256:{}", upload.attachment.id),
            "mediaType": upload.attachment.media_type,
            "bytes": upload.attachment.bytes,
            "width": size.width,
            "height": size.height,
        });
        if let Some(name) = name {
            image["name"] = json!(name);
        }
        Ok(json!({ "receiptId": upload.receipt_id, "image": image }))
    } else {
        let leaf = name.unwrap_or("file");
        let upload = uploads
            .stage_file_stream(
                session_id,
                stream,
                Some("application/octet-stream"),
                Some(leaf),
                None,
            )
            .await?;
        Ok(json!({
            "receiptId": upload.receipt_id,
            "file": {
                "attachmentId": format!("sha256:{}", upload.attachment.id),
                "name": leaf,
                "bytes": upload.attachment.bytes,
            },
        }))
    }
}

fn upload_leaf_name(raw: &str) -> String {
    let leaf = raw.rsplit(['/', '\\']).next().unwrap_or_default();
    let cleaned: String = leaf
        .chars()
        .filter(|ch| !ch.is_control())
        .map(|ch| if "<>:\"|?*".contains(ch) { '_' } else { ch })
        .collect();
    let cleaned = cleaned.trim().trim_end_matches(['.', ' ']);
    let stem = cleaned
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(['.', ' '])
        .to_ascii_lowercase();
    let is_device = matches!(stem.as_str(), "con" | "prn" | "aux" | "nul")
        || stem
            .strip_prefix("com")
            .or_else(|| stem.strip_prefix("lpt"))
            .is_some_and(|n| matches!(n.as_bytes(), [b'1'..=b'9']));
    let cleaned = if is_device {
        format!("_{cleaned}")
    } else {
        cleaned.to_owned()
    };
    let bounded = &cleaned[..cleaned.floor_char_boundary(255)];
    let bounded = bounded.trim_end_matches(['.', ' ']);
    if bounded.is_empty() {
        "file".to_owned()
    } else {
        bounded.to_owned()
    }
}

fn upload_result(value: Value) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], axum::Json(value)).into_response()
}

fn upload_error(code: &str, message: &str) -> Response {
    upload_result(
        json!({ "ok": false, "error": { "code": code, "message": message, "details": {} } }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_attachment::AttachmentStore;
    use dsh_gateway::{WebServerConfig, start_webserver};
    use dsh_llm::ContentBlock;
    use dsh_session::SessionHeaderMeta;

    #[tokio::test]
    async fn browser_binary_route_validates_and_issues_scoped_receipts() {
        let temp = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let sessions = SessionStore::new(ctx.clone());
        let sid = SessionId::new("receiving");
        sessions
            .create(sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        let store = AttachmentStore::new(&ctx, Some(temp.path().join("attachments")));
        let uploads = FileUploadService::new(&ctx, store);
        let server = start_webserver(
            &ctx,
            WebServerConfig {
                port: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        UploadControllerPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let endpoint = format!("{}{BINARY_UPLOAD_PATH}", server.base_url());
        let rejected = http
            .post(&endpoint)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .query(&[("sessionId", sid.as_str())])
            .body("test")
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::UNAUTHORIZED);
        let auth = http
            .post(format!("{}/connect", server.base_url()))
            .json(&json!({ "token": server.launch_token() }))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let token = auth["token"].as_str().unwrap();
        let wrong_type = http
            .post(&endpoint)
            .bearer_auth(token)
            .body("test")
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_type.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        let response = http
            .post(&endpoint)
            .bearer_auth(token)
            .header(
                header::CONTENT_TYPE,
                "application/octet-stream; charset=binary",
            )
            .query(&[
                ("sessionId", sid.as_str()),
                ("name", "C:\\client\\example & final.bin"),
            ])
            .body("abcd")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let file: Value = response.json().await.unwrap();
        assert_eq!(file["value"]["file"]["name"], "example & final.bin");
        assert_eq!(file["value"]["file"]["bytes"], 4);
        let receipt = json!({ "type": "file", "receiptId": file["value"]["receiptId"] });
        let receipt = std::slice::from_ref(&receipt);
        assert!(
            uploads
                .admit_prompt_parts(&SessionId::new("other"), receipt)
                .is_err()
        );
        assert!(matches!(
            uploads.admit_prompt_parts(&sid, receipt).unwrap()[0],
            ContentBlock::File { .. }
        ));

        let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jX3sAAAAASUVORK5CYII=").unwrap();
        let image: Value = http
            .post(&endpoint)
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .query(&[("sessionId", sid.as_str()), ("mediaType", "image/png")])
            .body(png)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(image["value"]["image"]["width"], 1);
        assert_eq!(image["value"]["image"]["height"], 1);
        assert!(image["value"]["image"].get("path").is_none());
        let receipt = json!({ "type": "file", "receiptId": image["value"]["receiptId"] });
        assert!(matches!(
            uploads.admit_prompt_parts(&sid, &[receipt]).unwrap()[0],
            ContentBlock::Image { .. }
        ));

        // Alias RPC `fileUploads/upload` works identically to `fileUpload/upload`.
        let alias_rpc: Value = http
            .post(format!("{}/api/fileUploads/upload", server.base_url()))
            .bearer_auth(token)
            .json(&json!({
                "type": "client-request",
                "rpcId": "u-alias",
                "method": "fileUploads/upload",
                "payload": {
                    "sessionId": sid.as_str(),
                    "data": STANDARD.encode(b"alias-ok"),
                    "filename": "alias.txt"
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(alias_rpc["result"]["ok"], true);
        assert_eq!(
            alias_rpc["result"]["value"]["receipt"]["attachment"]["name"],
            "alias.txt"
        );

        server.shutdown().await;
        ctx.dispose();
    }

    fn count_tmp_blobs(root: &std::path::Path) -> usize {
        let blobs = root.join("blobs");
        if !blobs.exists() {
            return 0;
        }
        std::fs::read_dir(blobs)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(".tmp-"))
            .count()
    }

    #[tokio::test]
    async fn browser_binary_route_streams_past_64mib_and_cleans_up_temp_files() {
        let temp = tempfile::tempdir().unwrap();
        let attach_root = temp.path().join("attachments");
        let ctx = Context::root();
        let sessions = SessionStore::new(ctx.clone());
        let sid = SessionId::new("stream-large");
        sessions
            .create(sid.clone(), SessionHeaderMeta::default())
            .unwrap();
        let store = AttachmentStore::new(&ctx, Some(attach_root.clone()));
        let uploads = FileUploadService::new(&ctx, store);
        let server = start_webserver(
            &ctx,
            WebServerConfig {
                port: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        UploadControllerPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        let http = reqwest::Client::new();
        let endpoint = format!("{}{BINARY_UPLOAD_PATH}", server.base_url());
        let auth = http
            .post(format!("{}/connect", server.base_url()))
            .json(&json!({ "token": server.launch_token() }))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let token = auth["token"].as_str().unwrap();

        // 1. Stream >64 MiB (65 MiB + 123 bytes) in 1 MiB chunks without 64 MiB body limit rejection.
        let total_size: usize = 65 * 1024 * 1024 + 123;
        let chunk_stream = futures::stream::unfold(total_size, |remaining| async move {
            if remaining == 0 {
                return None;
            }
            let take = remaining.min(1024 * 1024);
            let data = vec![b'Z'; take];
            Some((Ok::<Vec<u8>, std::io::Error>(data), remaining - take))
        });
        let resp = http
            .post(&endpoint)
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .query(&[("sessionId", sid.as_str()), ("name", "large.bin")])
            .body(reqwest::Body::wrap_stream(chunk_stream))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let large: Value = resp.json().await.unwrap();
        assert_eq!(large["ok"], true);
        assert_eq!(large["value"]["file"]["bytes"], total_size);
        assert_eq!(count_tmp_blobs(&attach_root), 0);

        // 2. Mid-stream client abort leaves zero `.tmp-*` blobs behind.
        let abort_stream = futures::stream::iter(vec![
            Ok::<Vec<u8>, std::io::Error>(vec![0x11; 64 * 1024]),
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "aborted",
            )),
        ]);
        let _ = http
            .post(&endpoint)
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .query(&[("sessionId", sid.as_str()), ("name", "aborted.bin")])
            .body(reqwest::Body::wrap_stream(abort_stream))
            .send()
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(count_tmp_blobs(&attach_root), 0);

        // 3. Corrupt image payload fails validation fast and cleans up `.tmp-*`.
        let bad_img: Value = http
            .post(&endpoint)
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .query(&[("sessionId", sid.as_str()), ("mediaType", "image/png")])
            .body(vec![0u8; 64])
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(bad_img["ok"], false);
        assert_eq!(bad_img["error"]["code"], "session/attachment-invalid");
        assert_eq!(count_tmp_blobs(&attach_root), 0);

        // 4. Oversized >50 MiB image rejected before committing and cleans up `.tmp-*`.
        let over_cap = DEFAULT_MAX_IMAGE_BYTES + 1024;
        let over_stream =
            futures::stream::unfold((true, over_cap), |(first, remaining)| async move {
                if remaining == 0 {
                    return None;
                }
                let take = remaining.min(1024 * 1024);
                let mut buf = vec![0xAA; take];
                if first && take >= 8 {
                    buf[..8].copy_from_slice(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]);
                }
                Some((
                    Ok::<Vec<u8>, std::io::Error>(buf),
                    (false, remaining - take),
                ))
            });
        let over_img: Value = http
            .post(&endpoint)
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .query(&[("sessionId", sid.as_str()), ("mediaType", "image/png")])
            .body(reqwest::Body::wrap_stream(over_stream))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(over_img["ok"], false);
        assert_eq!(over_img["error"]["code"], "session/attachment-invalid");
        assert_eq!(count_tmp_blobs(&attach_root), 0);
        let _ = uploads;

        server.shutdown().await;
        ctx.dispose();
    }
}
