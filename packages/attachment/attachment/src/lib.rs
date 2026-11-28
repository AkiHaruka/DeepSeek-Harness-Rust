//! Content-addressed attachment storage (`ctx.attachments`) and staged
//! per-session file/image upload receipts (`ctx.fileUploads`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ContentBlock;
use dsh_util::atomic_write::atomic_write_bytes;
use dsh_util::{dsh_home_path, random_uuid, SessionId};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const DEFAULT_MAX_IMAGE_BYTES: usize = 10 * 1024 * 1024;
pub const DEFAULT_MAX_MESSAGE_IMAGE_BYTES: usize = 20 * 1024 * 1024;
pub const DEFAULT_MAX_IMAGES_PER_MESSAGE: usize = 10;
const DEFAULT_MAX_FILE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentRef {
    pub id: String,
    pub kind: String,
    pub sha256: String,
    pub bytes: usize,
    pub media_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StagedUpload {
    pub receipt_id: String,
    pub attachment: AttachmentRef,
}

/// Content-addressed local attachment store (`ctx.attachments`).
pub struct AttachmentStore {
    root: PathBuf,
}

impl AttachmentStore {
    pub fn new(ctx: &Context, root: Option<PathBuf>) -> Arc<Self> {
        let dir = root.unwrap_or_else(|| dsh_home_path(&["attachments"]));
        let store = Arc::new(Self { root: dir });
        ctx.provide_named("attachments", Arc::clone(&store));
        store
    }

    pub fn save_image(
        &self,
        bytes: &[u8],
        declared_media_type: Option<&str>,
        name: Option<&str>,
    ) -> anyhow::Result<AttachmentRef> {
        if bytes.is_empty() || bytes.len() > DEFAULT_MAX_IMAGE_BYTES {
            anyhow::bail!("image size {} out of bounds (1..={DEFAULT_MAX_IMAGE_BYTES})", bytes.len());
        }
        let detected = detect_image_mime(bytes)
            .ok_or_else(|| anyhow::anyhow!("unsupported or invalid image magic bytes"))?;
        if let Some(decl) = declared_media_type
            && !decl.eq_ignore_ascii_case(detected)
        {
            anyhow::bail!("declared media type {decl:?} does not match detected {detected:?}");
        }
        self.persist_blob("image", bytes, detected, name)
    }

    pub fn save_file(
        &self,
        bytes: &[u8],
        media_type: Option<&str>,
        name: Option<&str>,
    ) -> anyhow::Result<AttachmentRef> {
        if bytes.len() > DEFAULT_MAX_FILE_BYTES {
            anyhow::bail!("file size {} exceeds limit {DEFAULT_MAX_FILE_BYTES}", bytes.len());
        }
        let mime = media_type.unwrap_or("application/octet-stream");
        self.persist_blob("file", bytes, mime, name)
    }

    pub fn read_blob(&self, id: &str) -> anyhow::Result<Vec<u8>> {
        if id.contains('/') || id.contains('\\') || id.contains("..") {
            anyhow::bail!("invalid attachment id");
        }
        let blob_path = self.root.join("blobs").join(id);
        Ok(std::fs::read(blob_path)?)
    }

    fn persist_blob(
        &self,
        kind: &str,
        bytes: &[u8],
        media_type: &str,
        name: Option<&str>,
    ) -> anyhow::Result<AttachmentRef> {
        let digest = hex_sha256(bytes);
        let blob_path = self.root.join("blobs").join(&digest);
        if !blob_path.exists() {
            atomic_write_bytes(&blob_path, bytes)?;
        }
        let att_ref = AttachmentRef {
            id: digest.clone(),
            kind: kind.to_string(),
            sha256: digest.clone(),
            bytes: bytes.len(),
            media_type: media_type.to_string(),
            name: name.map(ToString::to_string),
            path: blob_path.to_string_lossy().into_owned(),
        };
        let meta_path = self.root.join("meta").join(format!("{digest}.json"));
        if !meta_path.exists() {
            let meta_bytes = serde_json::to_vec_pretty(&att_ref)?;
            atomic_write_bytes(&meta_path, &meta_bytes)?;
        }
        Ok(att_ref)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
}

/// Session-scoped staged upload receipt registry (`ctx.fileUploads`).
pub struct FileUploadService {
    attachments: Arc<AttachmentStore>,
    staged: RwLock<HashMap<SessionId, HashMap<String, StagedUpload>>>,
}

impl FileUploadService {
    pub fn new(ctx: &Context, attachments: Arc<AttachmentStore>) -> Arc<Self> {
        let svc = Arc::new(Self {
            attachments,
            staged: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("fileUploads", Arc::clone(&svc));
        svc
    }

    pub fn upload_bytes(
        &self,
        session_id: &SessionId,
        bytes: &[u8],
        media_type: Option<&str>,
        name: Option<&str>,
    ) -> anyhow::Result<StagedUpload> {
        let att = if media_type.is_some_and(|m| m.starts_with("image/"))
            || (media_type.is_none() && detect_image_mime(bytes).is_some())
        {
            self.attachments.save_image(bytes, media_type, name)?
        } else {
            self.attachments.save_file(bytes, media_type, name)?
        };
        let receipt_id = format!("rcpt-{}", random_uuid());
        let upload = StagedUpload {
            receipt_id: receipt_id.clone(),
            attachment: att,
        };
        self.staged
            .write()
            .entry(session_id.clone())
            .or_default()
            .insert(receipt_id, upload.clone());
        Ok(upload)
    }

    pub fn upload_base64(
        &self,
        session_id: &SessionId,
        data_b64: &str,
        media_type: Option<&str>,
        name: Option<&str>,
    ) -> anyhow::Result<StagedUpload> {
        let bytes = base64::engine::general_purpose::STANDARD.decode(data_b64.trim())?;
        self.upload_bytes(session_id, &bytes, media_type, name)
    }

    /// Convert prompt content JSON array (supporting text, inline base64 image, and receiptId)
    /// into canonical `ContentBlock` entries, consuming staged receipts.
    pub fn admit_prompt_parts(
        &self,
        session_id: &SessionId,
        parts: &[Value],
    ) -> anyhow::Result<Vec<ContentBlock>> {
        let mut out = Vec::new();
        let mut img_count = 0usize;
        let mut img_bytes = 0usize;

        for part in parts {
            let kind = part.get("type").and_then(|v| v.as_str()).unwrap_or("");
            match kind {
                "text" => {
                    if let Some(t) = part.get("text").and_then(|v| v.as_str()) {
                        out.push(ContentBlock::Text { text: t.to_string() });
                    }
                }
                "image" => {
                    if let Some(receipt_id) = part.get("receiptId").and_then(|v| v.as_str()) {
                        let staged = self
                            .take_receipt(session_id, receipt_id)
                            .ok_or_else(|| anyhow::anyhow!("unknown upload receipt {receipt_id:?}"))?;
                        img_count += 1;
                        img_bytes += staged.attachment.bytes;
                        out.push(ContentBlock::Image {
                            attachment: serde_json::to_value(&staged.attachment)?,
                            offloaded: None,
                        });
                    } else if let Some(data_b64) = part.get("data").and_then(|v| v.as_str()) {
                        let bytes = base64::engine::general_purpose::STANDARD.decode(data_b64.trim())?;
                        let media = part.get("mediaType").and_then(|v| v.as_str());
                        let name = part.get("name").and_then(|v| v.as_str());
                        let att = self.attachments.save_image(&bytes, media, name)?;
                        img_count += 1;
                        img_bytes += att.bytes;
                        out.push(ContentBlock::Image {
                            attachment: serde_json::to_value(&att)?,
                            offloaded: None,
                        });
                    }
                }
                "file" => {
                    if let Some(receipt_id) = part.get("receiptId").and_then(|v| v.as_str()) {
                        let staged = self
                            .take_receipt(session_id, receipt_id)
                            .ok_or_else(|| anyhow::anyhow!("unknown upload receipt {receipt_id:?}"))?;
                        if staged.attachment.kind == "image" {
                            img_count += 1;
                            img_bytes += staged.attachment.bytes;
                            out.push(ContentBlock::Image {
                                attachment: serde_json::to_value(&staged.attachment)?,
                                offloaded: None,
                            });
                        } else {
                            out.push(ContentBlock::File {
                                attachment: serde_json::to_value(&staged.attachment)?,
                            });
                        }
                    } else if let Some(att_val) = part.get("attachment") {
                        out.push(ContentBlock::File {
                            attachment: att_val.clone(),
                        });
                    }
                }
                other => anyhow::bail!("unsupported prompt content part type {other:?}"),
            }
            if img_count > DEFAULT_MAX_IMAGES_PER_MESSAGE {
                anyhow::bail!("too many images in message (max {DEFAULT_MAX_IMAGES_PER_MESSAGE})");
            }
            if img_bytes > DEFAULT_MAX_MESSAGE_IMAGE_BYTES {
                anyhow::bail!("aggregate image bytes exceed {DEFAULT_MAX_MESSAGE_IMAGE_BYTES}");
            }
        }
        Ok(out)
    }

    fn take_receipt(&self, session_id: &SessionId, receipt_id: &str) -> Option<StagedUpload> {
        self.staged
            .write()
            .get_mut(session_id)
            .and_then(|m| m.remove(receipt_id))
    }

    pub fn read_attachment_base64(&self, id: &str) -> anyhow::Result<Value> {
        let bytes = self.attachments.read_blob(id)?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
        Ok(json!({
            "id": id,
            "bytes": bytes.len(),
            "dataBase64": b64,
        }))
    }
}

fn detect_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]) {
        return Some("image/png");
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut s = String::with_capacity(digest.len() * 2);
    for b in digest {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AttachmentConfig {
    root: Option<String>,
}

pub struct AttachmentLocalPlugin;
impl Plugin for AttachmentLocalPlugin {
    fn name(&self) -> &'static str {
        "attachment-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: AttachmentConfig = if config.is_null() {
                AttachmentConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            AttachmentStore::new(ctx, cfg.root.map(PathBuf::from));
            Ok(())
        })
    }
}

pub struct FileUploadPlugin;
impl Plugin for FileUploadPlugin {
    fn name(&self) -> &'static str {
        "file-upload"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["attachments"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let att = ctx
                .get_named("attachments")
                .and_then(|a| a.downcast::<AttachmentStore>().ok())
                .ok_or_else(|| anyhow::anyhow!("attachments service not mounted"))?;
            FileUploadService::new(ctx, att);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saves_valid_png_rejects_fake_png_and_redeems_receipt() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let store = AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));
        let uploads = FileUploadService::new(&ctx, store);
        let sid = SessionId::new("s-att");

        // Fake PNG bytes must fail magic check
        assert!(uploads.upload_bytes(&sid, b"not-a-png", Some("image/png"), None).is_err());

        // Real minimal PNG signature
        let png = [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00];
        let staged = uploads
            .upload_bytes(&sid, &png, Some("image/png"), Some("dot.png"))
            .unwrap();
        assert_eq!(staged.attachment.media_type, "image/png");

        let blocks = uploads
            .admit_prompt_parts(
                &sid,
                &[
                    json!({ "type": "text", "text": "look" }),
                    json!({ "type": "file", "receiptId": staged.receipt_id }),
                ],
            )
            .unwrap();
        assert_eq!(blocks.len(), 2);
        assert!(matches!(blocks[1], ContentBlock::Image { .. }));
        // Receipt consumed
        assert!(uploads
            .admit_prompt_parts(&sid, &[json!({ "type": "file", "receiptId": staged.receipt_id })])
            .is_err());
    }
}
