//! DeepSeek Files upload reuse, invalidation, retry, and quota recovery.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;

use crate::files_api::{DeepSeekFilesClient, FileConnection, is_files_quota_error};
use crate::images::InlineImage;
use crate::upload_index::{DeepSeekUploadIndex, DeepSeekUploadRecord, deep_seek_file_scope};
use dsh_llm::LlmError;

pub const DEFAULT_FILE_EXPIRY_SECONDS: u64 = 7 * 24 * 60 * 60;
pub const DEFAULT_FILE_REFRESH_MARGIN_SECONDS: u64 = 60 * 60;
pub const DEFAULT_FILE_QUOTA_CLEANUP_BATCH: usize = 100;
pub const DEFAULT_FILE_UPLOAD_CONCURRENCY: usize = 3;
pub const DEFAULT_FILE_UPLOAD_MAX_RETRIES: usize = 2;
pub const DEFAULT_FILE_UPLOAD_RETRY_DELAY_MS: u64 = 500;
pub const DEFAULT_FILES_API_TIMEOUT_MS: u64 = 20_000;
pub const DEFAULT_MAX_REQUEST_FILES_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct DeepSeekFilePolicy {
    pub expires_after_seconds: u64,
    pub refresh_margin_seconds: u64,
    pub quota_cleanup_batch: usize,
    pub upload_concurrency: usize,
    pub upload_timeout_ms: u64,
    pub upload_max_retries: usize,
    pub upload_retry_delay_ms: u64,
}

impl Default for DeepSeekFilePolicy {
    fn default() -> Self {
        Self {
            expires_after_seconds: DEFAULT_FILE_EXPIRY_SECONDS,
            refresh_margin_seconds: DEFAULT_FILE_REFRESH_MARGIN_SECONDS,
            quota_cleanup_batch: DEFAULT_FILE_QUOTA_CLEANUP_BATCH,
            upload_concurrency: DEFAULT_FILE_UPLOAD_CONCURRENCY,
            upload_timeout_ms: DEFAULT_FILES_API_TIMEOUT_MS,
            upload_max_retries: DEFAULT_FILE_UPLOAD_MAX_RETRIES,
            upload_retry_delay_ms: DEFAULT_FILE_UPLOAD_RETRY_DELAY_MS,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeepSeekFileReference {
    pub record: DeepSeekUploadRecord,
    pub uploaded: bool,
}

struct SharedUpload {
    tx: watch::Sender<Option<Result<DeepSeekFileReference, LlmError>>>,
}

pub struct DeepSeekFileStore {
    index: Arc<DeepSeekUploadIndex>,
    client: Client,
    inflight: Arc<Mutex<HashMap<String, Arc<SharedUpload>>>>,
}

impl DeepSeekFileStore {
    pub fn new(index: Arc<DeepSeekUploadIndex>, client: Client) -> Self {
        Self {
            index,
            client,
            inflight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn ensure_uploaded(
        &self,
        version: &InlineImage,
        connection: &FileConnection,
        policy: &DeepSeekFilePolicy,
        cancel: &CancellationToken,
    ) -> Result<DeepSeekFileReference, LlmError> {
        if version.data.len() > 32 * 1024 * 1024 {
            return Err(LlmError::new(
                "DeepSeek image exceeds the 32 MiB per-image limit.",
                "INVALID_REQUEST",
            ));
        }
        let scope = deep_seek_file_scope(connection);
        let now = now_ms();
        let margin = policy.refresh_margin_seconds.saturating_mul(1_000);
        if let Some(record) = self
            .index
            .get(&scope, &version.variant_id, now, margin)
            .await
            .map_err(|error| LlmError::new(error, "FILES_API"))?
        {
            return Ok(DeepSeekFileReference {
                record,
                uploaded: false,
            });
        }
        let key = format!("{}\0{}", scope, version.variant_id);
        let shared = {
            let mut inflight = self.inflight.lock().await;
            if let Some(shared) = inflight.get(&key) {
                Arc::clone(shared)
            } else {
                let (tx, _) = watch::channel(None);
                let shared = Arc::new(SharedUpload { tx });
                inflight.insert(key.clone(), Arc::clone(&shared));
                let store = self.clone_for_upload();
                let version = version.clone();
                let connection = connection.clone();
                let policy = policy.clone();
                let cancel = cancel.clone();
                let task_shared = Arc::clone(&shared);
                tokio::spawn(async move {
                    let result = store
                        .upload_once(&version, &connection, &policy, &scope, &cancel)
                        .await;
                    let _ = task_shared.tx.send(Some(result));
                    store.inflight.lock().await.remove(&key);
                });
                shared
            }
        };
        let mut rx = shared.tx.subscribe();
        loop {
            if let Some(result) = rx.borrow_and_update().clone() {
                return result;
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(LlmError::new("DeepSeek file upload cancelled", "ABORTED")),
                changed = rx.changed() => if changed.is_err() { return Err(LlmError::new("DeepSeek file upload task ended without a result", "TRANSPORT")); }
            }
        }
    }

    fn clone_for_upload(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
            client: self.client.clone(),
            inflight: Arc::clone(&self.inflight),
        }
    }

    async fn upload_once(
        &self,
        version: &InlineImage,
        connection: &FileConnection,
        policy: &DeepSeekFilePolicy,
        scope: &str,
        cancel: &CancellationToken,
    ) -> Result<DeepSeekFileReference, LlmError> {
        let client = DeepSeekFilesClient::new(connection.clone(), self.client.clone());
        let mut attempt = 0usize;
        loop {
            if cancel.is_cancelled() {
                return Err(LlmError::new("DeepSeek file upload cancelled", "ABORTED"));
            }
            let filename = filename(version);
            let upload = tokio::select! {
                _ = cancel.cancelled() => return Err(LlmError::new("DeepSeek file upload cancelled", "ABORTED")),
                upload = client.upload(
                    &version.data,
                    &version.image_ref.media_type,
                    &filename,
                    policy.expires_after_seconds,
                ) => upload,
            };
            match upload {
                Ok(uploaded) => {
                    let record = DeepSeekUploadRecord {
                        scope: scope.to_string(),
                        attachment_id: version.image_ref.attachment_id.clone(),
                        variant_id: version.variant_id.clone(),
                        file_id: uploaded.file.id,
                        bytes: uploaded.file.bytes,
                        created_at: uploaded.file.created_at.saturating_mul(1_000),
                        expires_at: uploaded.expires_at.saturating_mul(1_000),
                    };
                    let committed = self
                        .index
                        .commit(
                            record,
                            now_ms(),
                            policy.refresh_margin_seconds.saturating_mul(1_000),
                        )
                        .await
                        .map_err(|error| LlmError::new(error, "FILES_API"))?;
                    return Ok(DeepSeekFileReference {
                        record: committed.record,
                        uploaded: committed.accepted,
                    });
                }
                Err(error) => {
                    if attempt >= policy.upload_max_retries {
                        return Err(error.into_llm());
                    }
                    attempt += 1;
                    if error.status == Some(429) {
                        let wait = error
                            .retry_after_ms
                            .unwrap_or(policy.upload_retry_delay_ms)
                            .max(policy.upload_retry_delay_ms);
                        tokio::time::sleep(Duration::from_millis(wait)).await;
                        continue;
                    }
                    if is_files_quota_error(&error) {
                        let reclaimed = self
                            .cleanup_quota(&client, policy.quota_cleanup_batch)
                            .await;
                        if !reclaimed {
                            return Err(error.into_llm());
                        }
                        tokio::time::sleep(Duration::from_millis(policy.upload_retry_delay_ms))
                            .await;
                        continue;
                    }
                    return Err(error.into_llm());
                }
            }
        }
    }

    async fn cleanup_quota(&self, client: &DeepSeekFilesClient, batch: usize) -> bool {
        let mut files = Vec::new();
        let mut after = None;
        loop {
            let page = match client.list(after.as_deref(), Some(100)).await {
                Ok(page) => page,
                Err(_) => return false,
            };
            files.extend(
                page.data
                    .into_iter()
                    .filter(|file| file.filename.starts_with("dsh-")),
            );
            if !page.has_more || files.len() >= batch {
                break;
            }
            after = page.last_id;
        }
        files.sort_by_key(|file| file.created_at);
        files.truncate(batch);
        let mut reclaimed = false;
        for file in files {
            if client.delete(&file.id).await.is_ok() {
                reclaimed = true;
            }
        }
        reclaimed
    }

    pub async fn invalidate(
        &self,
        connection: &FileConnection,
        generations: &[(String, String)],
    ) -> Result<(), LlmError> {
        self.index
            .remove(&deep_seek_file_scope(connection), generations)
            .await
            .map_err(|error| LlmError::new(error, "FILES_API"))
    }
}

fn filename(version: &InlineImage) -> String {
    let attachment = version
        .image_ref
        .attachment_id
        .strip_prefix("sha256:")
        .unwrap_or(&version.image_ref.attachment_id);
    let variant = version
        .variant_id
        .strip_prefix("sha256:")
        .unwrap_or(&version.variant_id);
    let extension = match version.image_ref.media_type.as_str() {
        "image/png" => "png",
        "image/jpeg" => "jpeg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        _ => "bin",
    };
    format!(
        "dsh-{}-{}.{}",
        attachment.chars().take(16).collect::<String>(),
        variant.chars().take(8).collect::<String>(),
        extension
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::routing::{delete, get, post};
    use axum::{Json, Router, extract::State, response::IntoResponse};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    fn image() -> InlineImage {
        InlineImage {
            image_ref: dsh_attachment::ImageAttachmentRef {
                attachment_id: format!("sha256:{}", "a".repeat(64)),
                media_type: "image/png".into(),
                bytes: 3,
                width: 1,
                height: 1,
                name: None,
            },
            data: b"abc".to_vec(),
            variant_id: format!("sha256:{}", "b".repeat(64)),
            has_alpha: false,
        }
    }

    #[test]
    fn owned_filename_is_deterministic() {
        let image = image();
        assert_eq!(
            filename(&image),
            format!("dsh-{}-{}.png", "a".repeat(16), "b".repeat(8))
        );
    }

    #[tokio::test]
    async fn upload_retries_rate_limit_and_reclaims_quota() {
        #[derive(Clone, Default)]
        struct Fixture {
            mode: Arc<AtomicUsize>,
            uploads: Arc<AtomicUsize>,
            deletes: Arc<AtomicUsize>,
        }
        let state = Fixture::default();
        let app = Router::new()
            .route("/v1/files", post(|State(state): State<Fixture>| async move {
                let count = state.uploads.fetch_add(1, Ordering::SeqCst);
                if state.mode.load(Ordering::SeqCst) == 0 && count == 0 {
                    return (StatusCode::TOO_MANY_REQUESTS, [(axum::http::header::RETRY_AFTER, "0")], Json(serde_json::json!({
                        "error": { "message": "slow down" }
                    }))).into_response();
                }
                if state.mode.load(Ordering::SeqCst) == 1 && count == 0 {
                    return (StatusCode::BAD_REQUEST, Json(serde_json::json!({
                        "error": { "message": "stored files quota exceeded" }
                    }))).into_response();
                }
                if state.mode.load(Ordering::SeqCst) == 2 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Json(serde_json::json!({
                    "id": format!("file-{}", count + 1), "type": "file", "mime_type": "image/png",
                    "size_bytes": 3, "created_at": "Fri, 01 Jan 2100 00:00:00 GMT", "filename": "dsh-test.png"
                })).into_response()
            }))
            .route("/v1/files", get(|| async {
                Json(serde_json::json!({
                    "data": [{ "id": "old", "type": "file", "mime_type": "image/png", "size_bytes": 1,
                        "created_at": "Thu, 01 Jan 1970 00:00:00 GMT", "filename": "dsh-old.png" }],
                    "first_id": "old", "last_id": "old", "has_more": false
                }))
            }))
            .route("/v1/files/old", delete(|State(state): State<Fixture>| async move {
                state.deletes.fetch_add(1, Ordering::SeqCst);
                Json(serde_json::json!({ "id": "old", "type": "file_deleted" }))
            }))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let connection = FileConnection {
            base_url: format!("http://{addr}"),
            headers: vec![],
        };
        let policy = DeepSeekFilePolicy {
            upload_max_retries: 1,
            upload_retry_delay_ms: 1,
            ..Default::default()
        };
        let client = reqwest::Client::new();
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(DeepSeekUploadIndex::new(Some(dir.path().join("rate.json"))));
        let store = DeepSeekFileStore::new(index, client.clone());
        let first = store
            .ensure_uploaded(&image(), &connection, &policy, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(first.record.file_id, "file-2");
        assert_eq!(state.uploads.load(Ordering::SeqCst), 2);

        state.mode.store(1, Ordering::SeqCst);
        state.uploads.store(0, Ordering::SeqCst);
        let index = Arc::new(DeepSeekUploadIndex::new(Some(
            dir.path().join("quota.json"),
        )));
        let store = DeepSeekFileStore::new(index, client.clone());
        let second = store
            .ensure_uploaded(&image(), &connection, &policy, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(second.record.file_id, "file-2");
        assert_eq!(state.uploads.load(Ordering::SeqCst), 2);
        assert_eq!(state.deletes.load(Ordering::SeqCst), 1);

        state.mode.store(2, Ordering::SeqCst);
        state.uploads.store(0, Ordering::SeqCst);
        let index = Arc::new(DeepSeekUploadIndex::new(Some(
            dir.path().join("dedupe.json"),
        )));
        let store = DeepSeekFileStore::new(index, client);
        let image = image();
        let cancel = CancellationToken::new();
        let (left, right) = tokio::join!(
            store.ensure_uploaded(&image, &connection, &policy, &cancel),
            store.ensure_uploaded(&image, &connection, &policy, &cancel),
        );
        assert_eq!(left.unwrap().record.file_id, "file-1");
        assert_eq!(right.unwrap().record.file_id, "file-1");
        assert_eq!(state.uploads.load(Ordering::SeqCst), 1);
    }
}
