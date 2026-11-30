//! Content-addressed attachment storage (`ctx.attachments`) and staged
//! per-session file/image upload receipts (`ctx.fileUploads`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ContentBlock;
use dsh_util::atomic_write::atomic_write_bytes;
use dsh_util::{SessionId, dsh_home_path, random_uuid};
use futures::{Stream, StreamExt};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

pub const DEFAULT_MAX_IMAGE_BYTES: usize = 50 * 1024 * 1024;
pub const DEFAULT_MAX_MESSAGE_IMAGE_BYTES: usize = 200 * 1024 * 1024;
pub const DEFAULT_MAX_IMAGES_PER_MESSAGE: usize = 20;
pub const DEFAULT_MAX_IMAGE_PIXELS: usize = 64_000_000;
pub const DEFAULT_MAX_IMAGE_DIMENSION: usize = 65_535;
pub const DEFAULT_NORMALIZED_IMAGE_MAX_PIXELS: usize = 2048 * 2048;
pub const DEFAULT_NORMALIZED_IMAGE_MAX_DIMENSION: usize = 8192;
pub const DEFAULT_NORMALIZED_IMAGE_MAX_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_MAX_FILE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageNormalizationPolicy {
    pub max_pixels: usize,
    pub max_dimension: usize,
    pub max_bytes: usize,
}

impl Default for ImageNormalizationPolicy {
    fn default() -> Self {
        Self {
            max_pixels: DEFAULT_NORMALIZED_IMAGE_MAX_PIXELS,
            max_dimension: DEFAULT_NORMALIZED_IMAGE_MAX_DIMENSION,
            max_bytes: DEFAULT_NORMALIZED_IMAGE_MAX_BYTES,
        }
    }
}

/// Returns whether a validated image already fits the stored normalized target without re-encoding.
pub fn can_pass_through_normalization(
    media_type: &str,
    bytes: usize,
    width: usize,
    height: usize,
    policy: &ImageNormalizationPolicy,
) -> bool {
    matches!(
        media_type,
        "image/png" | "image/jpeg" | "image/webp" | "image/gif"
    ) && bytes <= policy.max_bytes
        && width > 0
        && height > 0
        && width.saturating_mul(height) <= policy.max_pixels
        && width.max(height) <= policy.max_dimension
}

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

/// Deployment-resolved image admission policy matching upstream `ImageAttachmentLimits`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageAttachmentLimits {
    pub max_image_bytes: usize,
    pub max_images_per_message: usize,
    pub max_message_image_bytes: usize,
    pub max_image_pixels: usize,
    pub max_image_dimension: usize,
    pub media_types: Vec<String>,
}

impl Default for ImageAttachmentLimits {
    fn default() -> Self {
        Self {
            max_image_bytes: DEFAULT_MAX_IMAGE_BYTES,
            max_images_per_message: DEFAULT_MAX_IMAGES_PER_MESSAGE,
            max_message_image_bytes: DEFAULT_MAX_MESSAGE_IMAGE_BYTES,
            max_image_pixels: DEFAULT_MAX_IMAGE_PIXELS,
            max_image_dimension: DEFAULT_MAX_IMAGE_DIMENSION,
            media_types: vec![
                "image/png".to_string(),
                "image/jpeg".to_string(),
                "image/webp".to_string(),
                "image/gif".to_string(),
            ],
        }
    }
}

/// Encoded image input for `AttachmentStore::save_images`.
#[derive(Debug, Clone)]
pub struct SaveImageAttachment {
    pub data: Vec<u8>,
    pub media_type: String,
    pub name: Option<String>,
}

/// Stable attachment failure matching upstream `@deepseek-ai/dsh-attachment/error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentError {
    pub code: &'static str,
    pub message: String,
}

impl AttachmentError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn is_image_admission_error(&self) -> bool {
        matches!(
            self.code,
            "TOO_MANY_IMAGES"
                | "IMAGES_TOO_LARGE"
                | "UNSUPPORTED_IMAGE_TYPE"
                | "INVALID_IMAGE_BASE64"
                | "INVALID_IMAGE"
                | "IMAGE_TYPE_MISMATCH"
                | "IMAGE_TOO_LARGE"
                | "IMAGE_TOO_MANY_PIXELS"
                | "IMAGE_DIMENSION_TOO_LARGE"
        )
    }
}

impl std::fmt::Display for AttachmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for AttachmentError {}

/// Canonical durable reference to one immutable normalized image.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageAttachmentRef {
    pub attachment_id: String,
    pub media_type: String,
    pub bytes: usize,
    pub width: usize,
    pub height: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Verified image bytes and their canonical durable reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredImageAttachment {
    pub image_ref: ImageAttachmentRef,
    pub data: Vec<u8>,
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

/// Optional callback validating the leading bytes of an uploaded stream before staging completes.
pub type PrefixInspector = dyn Fn(&[u8]) -> anyhow::Result<()> + Send + Sync;

/// Guard deleting an uncommitted temporary blob file when dropped.
pub struct TempBlobGuard {
    path: PathBuf,
    active: bool,
}

impl TempBlobGuard {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn defuse(mut self) {
        self.active = false;
    }
}

impl Drop for TempBlobGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = std::fs::remove_file(&self.path);
        }
    }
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
            anyhow::bail!(
                "image size {} out of bounds (1..={DEFAULT_MAX_IMAGE_BYTES})",
                bytes.len()
            );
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

    /// Validate and durably commit one ordered image batch using default limits.
    /// Validation failures start no writes.
    pub fn save_images(
        &self,
        inputs: &[SaveImageAttachment],
    ) -> Result<Vec<ImageAttachmentRef>, AttachmentError> {
        self.save_images_with_limits(inputs, &ImageAttachmentLimits::default())
    }

    /// Validate and durably commit one ordered image batch under explicit `limits`.
    /// Validation failures start no writes.
    pub fn save_images_with_limits(
        &self,
        inputs: &[SaveImageAttachment],
        limits: &ImageAttachmentLimits,
    ) -> Result<Vec<ImageAttachmentRef>, AttachmentError> {
        if inputs.len() > limits.max_images_per_message {
            return Err(AttachmentError::new(
                "TOO_MANY_IMAGES",
                "Image batch exceeds the configured image-count limit.",
            ));
        }
        let total_bytes = inputs
            .iter()
            .try_fold(0usize, |acc, input| acc.checked_add(input.data.len()))
            .unwrap_or(usize::MAX);
        if total_bytes > limits.max_message_image_bytes {
            return Err(AttachmentError::new(
                "IMAGES_TOO_LARGE",
                "Image batch exceeds the configured aggregate image-byte limit.",
            ));
        }

        let mut validated = Vec::with_capacity(inputs.len());
        for input in inputs {
            let media_lower = input.media_type.to_ascii_lowercase();
            if !limits
                .media_types
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(&media_lower))
            {
                return Err(AttachmentError::new(
                    "UNSUPPORTED_IMAGE_TYPE",
                    format!(
                        "Image type {} is not accepted by this deployment.",
                        input.media_type
                    ),
                ));
            }
            if input.data.is_empty() {
                return Err(AttachmentError::new(
                    "INVALID_IMAGE",
                    "Image data must not be empty.",
                ));
            }
            if input.data.len() > limits.max_image_bytes {
                return Err(AttachmentError::new(
                    "IMAGE_TOO_LARGE",
                    format!(
                        "Image byte length {} exceeds limit {}.",
                        input.data.len(),
                        limits.max_image_bytes
                    ),
                ));
            }
            let detected = detect_image_mime(&input.data).ok_or_else(|| {
                AttachmentError::new("INVALID_IMAGE", "unsupported or invalid image magic bytes")
            })?;
            if !detected.eq_ignore_ascii_case(&media_lower) {
                return Err(AttachmentError::new(
                    "IMAGE_TYPE_MISMATCH",
                    format!(
                        "declared media type {:?} does not match detected {:?}",
                        input.media_type, detected
                    ),
                ));
            }
            let size = imagesize::blob_size(&input.data).map_err(|err| {
                AttachmentError::new("INVALID_IMAGE", format!("invalid image dimensions: {err}"))
            })?;
            if size.width == 0 || size.height == 0 {
                return Err(AttachmentError::new(
                    "INVALID_IMAGE",
                    "image dimensions must be positive",
                ));
            }
            if size.width > limits.max_image_dimension || size.height > limits.max_image_dimension {
                return Err(AttachmentError::new(
                    "IMAGE_DIMENSION_TOO_LARGE",
                    format!(
                        "image dimensions {}x{} exceed max dimension {}",
                        size.width, size.height, limits.max_image_dimension
                    ),
                ));
            }
            if size.width.saturating_mul(size.height) > limits.max_image_pixels {
                return Err(AttachmentError::new(
                    "IMAGE_TOO_MANY_PIXELS",
                    format!(
                        "image pixel count {} exceeds max pixels {}",
                        size.width.saturating_mul(size.height),
                        limits.max_image_pixels
                    ),
                ));
            }
            validated.push((input, detected, size.width, size.height));
        }

        let mut refs = Vec::with_capacity(validated.len());
        for (input, detected, width, height) in validated {
            let att = self
                .persist_blob("image", &input.data, detected, input.name.as_deref())
                .map_err(|err| {
                    AttachmentError::new(
                        "ATTACHMENT_WRITE_FAILED",
                        format!("failed to persist image attachment: {err}"),
                    )
                })?;
            refs.push(ImageAttachmentRef {
                attachment_id: format!("sha256:{}", att.sha256),
                media_type: att.media_type,
                bytes: att.bytes,
                width,
                height,
                name: att.name,
            });
        }
        Ok(refs)
    }

    pub fn save_file(
        &self,
        bytes: &[u8],
        media_type: Option<&str>,
        name: Option<&str>,
    ) -> anyhow::Result<AttachmentRef> {
        if bytes.len() > DEFAULT_MAX_FILE_BYTES {
            anyhow::bail!(
                "file size {} exceeds limit {DEFAULT_MAX_FILE_BYTES}",
                bytes.len()
            );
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

    /// Parse canonical and legacy local image references without trusting paths.
    pub fn parse_image_ref(value: &Value) -> anyhow::Result<ImageAttachmentRef> {
        let object = value
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("image attachment must be an object"))?;
        let raw_id = object
            .get("attachmentId")
            .or_else(|| object.get("id"))
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("image attachment is missing attachmentId"))?;
        let digest = raw_id.strip_prefix("sha256:").unwrap_or(raw_id);
        if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            anyhow::bail!("image attachment id must be a sha256 digest");
        }
        let digest = digest.to_ascii_lowercase();
        let media_type = object
            .get("mediaType")
            .or_else(|| object.get("media_type"))
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("image attachment is missing mediaType"))?
            .to_ascii_lowercase();
        if !matches!(
            media_type.as_str(),
            "image/png" | "image/jpeg" | "image/webp" | "image/gif"
        ) {
            anyhow::bail!("unsupported image media type {media_type}");
        }
        let bytes = object
            .get("bytes")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0)
            .ok_or_else(|| anyhow::anyhow!("image attachment has invalid bytes"))?;
        let width = object
            .get("width")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(0);
        let height = object
            .get("height")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(0);
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        Ok(ImageAttachmentRef {
            attachment_id: format!("sha256:{digest}"),
            media_type,
            bytes,
            width,
            height,
            name,
        })
    }

    /// Read and verify one image against its durable content-addressed reference.
    pub fn read_image(
        &self,
        image_ref: &ImageAttachmentRef,
    ) -> anyhow::Result<StoredImageAttachment> {
        let digest = image_ref
            .attachment_id
            .strip_prefix("sha256:")
            .ok_or_else(|| anyhow::anyhow!("image attachment id must start with sha256:"))?;
        if digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            anyhow::bail!("image attachment id must be a sha256 digest");
        }
        let data = self.read_blob(digest)?;
        if data.is_empty() || data.len() > DEFAULT_MAX_IMAGE_BYTES {
            anyhow::bail!("stored image size {} is out of bounds", data.len());
        }
        if data.len() != image_ref.bytes {
            anyhow::bail!(
                "stored image byte length {} does not match reference {}",
                data.len(),
                image_ref.bytes
            );
        }
        if hex_sha256(&data) != digest.to_ascii_lowercase() {
            anyhow::bail!("stored image digest does not match attachmentId");
        }
        let detected = detect_image_mime(&data).ok_or_else(|| {
            anyhow::anyhow!("stored image has unsupported or invalid magic bytes")
        })?;
        if !detected.eq_ignore_ascii_case(&image_ref.media_type) {
            anyhow::bail!(
                "stored image media type {detected} does not match reference {}",
                image_ref.media_type
            );
        }
        let size = imagesize::blob_size(&data)
            .map_err(|error| anyhow::anyhow!("stored image dimensions are invalid: {error}"))?;
        if size.width == 0 || size.height == 0 {
            anyhow::bail!("stored image dimensions must be positive");
        }
        if (image_ref.width != 0 && image_ref.width != size.width)
            || (image_ref.height != 0 && image_ref.height != size.height)
        {
            anyhow::bail!(
                "stored image dimensions {}x{} do not match reference {}x{}",
                size.width,
                size.height,
                image_ref.width,
                image_ref.height
            );
        }
        let mut verified = image_ref.clone();
        verified.width = size.width;
        verified.height = size.height;
        Ok(StoredImageAttachment {
            image_ref: verified,
            data,
        })
    }

    /// Read one canonical or legacy image reference and return verified bytes.
    pub fn read_image_value(&self, value: &Value) -> anyhow::Result<StoredImageAttachment> {
        self.read_image(&Self::parse_image_ref(value)?)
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

    /// Stream chunks to an uncommitted temporary file while computing incremental SHA-256.
    /// The returned `TempBlobGuard` removes the temp file automatically if dropped before commit.
    pub async fn stream_to_temp_with_digest<S, B, E>(
        &self,
        mut stream: S,
        max_bytes: Option<usize>,
        require_non_empty: bool,
        inspect_prefix: Option<&PrefixInspector>,
    ) -> anyhow::Result<(TempBlobGuard, String, usize)>
    where
        S: Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]>,
        E: std::fmt::Display,
    {
        let blobs_dir = self.root.join("blobs");
        tokio::fs::create_dir_all(&blobs_dir).await?;
        let tmp_path = blobs_dir.join(format!(".tmp-{}", random_uuid()));
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        let guard = TempBlobGuard {
            path: tmp_path,
            active: true,
        };

        let mut hasher = Sha256::new();
        let mut total_bytes: usize = 0;
        let mut prefix_buf = Vec::with_capacity(64);
        let mut prefix_checked = false;

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| anyhow::anyhow!("stream read failed: {e}"))?;
            let bytes = chunk.as_ref();
            if bytes.is_empty() {
                continue;
            }
            let next_total = total_bytes
                .checked_add(bytes.len())
                .ok_or_else(|| anyhow::anyhow!("uploaded attachment size overflow"))?;
            if let Some(cap) = max_bytes
                && next_total > cap
            {
                anyhow::bail!("uploaded attachment exceeds the {cap}-byte size limit");
            }
            if prefix_buf.len() < 64 {
                let take = (64 - prefix_buf.len()).min(bytes.len());
                prefix_buf.extend_from_slice(&bytes[..take]);
            }
            if !prefix_checked
                && prefix_buf.len() >= 16
                && let Some(check) = inspect_prefix
            {
                check(&prefix_buf)?;
                prefix_checked = true;
            }
            hasher.update(bytes);
            file.write_all(bytes).await?;
            total_bytes = next_total;
        }

        if require_non_empty && total_bytes == 0 {
            anyhow::bail!("uploaded attachment must not be empty");
        }
        if !prefix_checked && let Some(check) = inspect_prefix {
            check(&prefix_buf)?;
        }

        file.flush().await?;
        drop(file);
        let digest = format!("{:x}", hasher.finalize());
        Ok((guard, digest, total_bytes))
    }

    /// Commit a validated temporary blob to `<root>/blobs/<sha256>` and write its metadata JSON.
    pub async fn commit_temp_blob(
        &self,
        guard: TempBlobGuard,
        kind: &str,
        digest: &str,
        byte_len: usize,
        media_type: &str,
        name: Option<&str>,
    ) -> anyhow::Result<AttachmentRef> {
        let blobs_dir = self.root.join("blobs");
        let meta_dir = self.root.join("meta");
        tokio::fs::create_dir_all(&meta_dir).await?;
        let blob_path = blobs_dir.join(digest);
        if !blob_path.exists() {
            match tokio::fs::rename(guard.path(), &blob_path).await {
                Ok(()) => guard.defuse(),
                Err(_) if blob_path.exists() => drop(guard),
                Err(e) => return Err(e.into()),
            }
        } else {
            drop(guard);
        }
        let att_ref = AttachmentRef {
            id: digest.to_string(),
            kind: kind.to_string(),
            sha256: digest.to_string(),
            bytes: byte_len,
            media_type: media_type.to_string(),
            name: name.map(ToString::to_string),
            path: blob_path.to_string_lossy().into_owned(),
        };
        let meta_path = meta_dir.join(format!("{digest}.json"));
        if !meta_path.exists() {
            let meta_bytes = serde_json::to_vec_pretty(&att_ref)?;
            tokio::task::spawn_blocking(move || atomic_write_bytes(&meta_path, &meta_bytes))
                .await??;
        }
        Ok(att_ref)
    }

    /// Stream an arbitrary-size file blob directly to content-addressed disk storage.
    pub async fn save_file_stream<S, B, E>(
        &self,
        stream: S,
        media_type: Option<&str>,
        name: Option<&str>,
        max_bytes: Option<usize>,
    ) -> anyhow::Result<AttachmentRef>
    where
        S: Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]>,
        E: std::fmt::Display,
    {
        let (guard, digest, total_bytes) = self
            .stream_to_temp_with_digest(stream, max_bytes, false, None)
            .await?;
        let mime = media_type.unwrap_or("application/octet-stream");
        self.commit_temp_blob(guard, "file", &digest, total_bytes, mime, name)
            .await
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

    pub fn attachments(&self) -> &Arc<AttachmentStore> {
        &self.attachments
    }

    pub fn stage_attachment_ref(&self, session_id: &SessionId, att: AttachmentRef) -> StagedUpload {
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
        upload
    }

    pub async fn stage_file_stream<S, B, E>(
        &self,
        session_id: &SessionId,
        stream: S,
        media_type: Option<&str>,
        name: Option<&str>,
        max_bytes: Option<usize>,
    ) -> anyhow::Result<StagedUpload>
    where
        S: Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]>,
        E: std::fmt::Display,
    {
        let att = self
            .attachments
            .save_file_stream(stream, media_type, name, max_bytes)
            .await?;
        Ok(self.stage_attachment_ref(session_id, att))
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
                        out.push(ContentBlock::Text {
                            text: t.to_string(),
                        });
                    }
                }
                "image" => {
                    if let Some(receipt_id) = part.get("receiptId").and_then(|v| v.as_str()) {
                        let staged =
                            self.take_receipt(session_id, receipt_id).ok_or_else(|| {
                                anyhow::anyhow!("unknown upload receipt {receipt_id:?}")
                            })?;
                        img_count += 1;
                        img_bytes += staged.attachment.bytes;
                        out.push(ContentBlock::Image {
                            attachment: serde_json::to_value(&staged.attachment)?,
                            offloaded: None,
                        });
                    } else if let Some(data_b64) = part.get("data").and_then(|v| v.as_str()) {
                        let bytes =
                            base64::engine::general_purpose::STANDARD.decode(data_b64.trim())?;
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
                        let staged =
                            self.take_receipt(session_id, receipt_id).ok_or_else(|| {
                                anyhow::anyhow!("unknown upload receipt {receipt_id:?}")
                            })?;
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

pub fn detect_image_mime(bytes: &[u8]) -> Option<&'static str> {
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
        assert!(
            uploads
                .upload_bytes(&sid, b"not-a-png", Some("image/png"), None)
                .is_err()
        );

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
        assert!(
            uploads
                .admit_prompt_parts(
                    &sid,
                    &[json!({ "type": "file", "receiptId": staged.receipt_id })]
                )
                .is_err()
        );
    }

    #[test]
    fn save_images_validates_batch_before_persisting_and_returns_refs() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let store = AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));
        let png = base64::engine::general_purpose::STANDARD
            .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=")
            .unwrap();

        // Batch failure (second item invalid) must not persist the first item.
        let err = store
            .save_images(&[
                SaveImageAttachment {
                    data: png.clone(),
                    media_type: "image/png".to_string(),
                    name: None,
                },
                SaveImageAttachment {
                    data: b"not-an-image".to_vec(),
                    media_type: "image/png".to_string(),
                    name: None,
                },
            ])
            .unwrap_err();
        assert_eq!(err.code, "INVALID_IMAGE");
        assert!(err.is_image_admission_error());
        assert!(!dir.path().join("blobs").exists());

        // Valid batch persists and returns ImageAttachmentRef with dimensions.
        let refs = store
            .save_images(&[SaveImageAttachment {
                data: png.clone(),
                media_type: "image/png".to_string(),
                name: Some("pixel.png".to_string()),
            }])
            .unwrap();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].media_type, "image/png");
        assert_eq!(refs[0].bytes, png.len());
        assert_eq!(refs[0].width, 1);
        assert_eq!(refs[0].height, 1);
        assert!(refs[0].attachment_id.starts_with("sha256:"));
        let stored = store.read_image(&refs[0]).unwrap();
        assert_eq!(stored.data, png);
    }
}
