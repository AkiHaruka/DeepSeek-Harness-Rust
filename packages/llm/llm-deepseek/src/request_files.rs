//! Request-scoped DeepSeek Files resolution and one stale-id retry.

use std::collections::{HashMap, HashSet};

use futures::{StreamExt, stream};
use tokio_util::sync::CancellationToken;

use crate::file_store::{DeepSeekFilePolicy, DeepSeekFileStore};
use crate::files_api::FileConnection;
use crate::images::InlineImage;
use dsh_llm::{ContentBlock, LlmError, RequestMessage};

#[derive(Debug, Clone)]
pub struct ImageWireLocation {
    pub message: usize,
    pub image: usize,
}

#[derive(Debug, Clone)]
struct UsedRequestFile {
    version: InlineImage,
    file_id: String,
    location: ImageWireLocation,
}

pub struct RequestFiles {
    files: std::sync::Arc<DeepSeekFileStore>,
    connection: FileConnection,
    policy: DeepSeekFilePolicy,
    cancel: CancellationToken,
    used: std::sync::Mutex<Vec<UsedRequestFile>>,
    retried: std::sync::atomic::AtomicBool,
}

impl RequestFiles {
    pub fn new(
        files: std::sync::Arc<DeepSeekFileStore>,
        connection: FileConnection,
        policy: DeepSeekFilePolicy,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            files,
            connection,
            policy,
            cancel,
            used: std::sync::Mutex::new(Vec::new()),
            retried: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn begin_attempt(&mut self) {
        self.used.lock().unwrap().clear();
    }

    pub async fn resolve_all(
        self: &std::sync::Arc<Self>,
        versions: &HashMap<String, InlineImage>,
    ) -> Result<HashMap<String, String>, LlmError> {
        let entries = versions
            .iter()
            .map(|(id, version)| (id.clone(), version.clone()))
            .collect::<Vec<_>>();
        let concurrency = self.policy.upload_concurrency.max(1);
        let results = stream::iter(entries.into_iter().map(|(id, version)| {
            let files = std::sync::Arc::clone(&self.files);
            let connection = self.connection.clone();
            let policy = self.policy.clone();
            let cancel = self.cancel.clone();
            async move {
                (
                    id,
                    files
                        .ensure_uploaded(&version, &connection, &policy, &cancel)
                        .await,
                )
            }
        }))
        .buffer_unordered(concurrency)
        .collect::<Vec<_>>()
        .await;
        let mut ids = HashMap::new();
        for (id, result) in results {
            match result {
                Ok(reference) => {
                    ids.insert(id, reference.record.file_id);
                }
                Err(error) => return Err(error),
            }
        }
        if self.cancel.is_cancelled() {
            return Err(LlmError::new("DeepSeek file resolution aborted", "ABORTED"));
        }
        Ok(ids)
    }

    pub fn record_prepared(
        &self,
        messages: &[RequestMessage],
        versions: &HashMap<String, InlineImage>,
        file_ids: &HashMap<String, String>,
    ) {
        for (message_index, message) in messages.iter().enumerate() {
            let mut image_index = 0;
            for block in message.content() {
                if let ContentBlock::Image {
                    attachment,
                    offloaded,
                } = block
                {
                    if *offloaded != Some(true)
                        && let Ok(image_ref) =
                            dsh_attachment::AttachmentStore::parse_image_ref(attachment)
                        && let (Some(version), Some(file_id)) = (
                            versions.get(&image_ref.attachment_id),
                            file_ids.get(&image_ref.attachment_id),
                        )
                    {
                        self.record(
                            version.clone(),
                            file_id.clone(),
                            ImageWireLocation {
                                message: message_index,
                                image: image_index,
                            },
                        );
                    }
                    image_index += 1;
                }
            }
        }
    }

    pub fn record(&self, version: InlineImage, file_id: String, location: ImageWireLocation) {
        self.used.lock().unwrap().push(UsedRequestFile {
            version,
            file_id,
            location,
        });
    }

    pub async fn retry(&self, detail: &str) -> Result<bool, LlmError> {
        let used = self.used.lock().unwrap().clone();
        if used.is_empty() || !provider_rejected_file_id(detail) {
            return Ok(false);
        }
        let mut unique = HashMap::new();
        for file in &used {
            unique
                .entry((file.version.variant_id.clone(), file.file_id.clone()))
                .or_insert_with(|| (file.version.variant_id.clone(), file.file_id.clone()));
        }
        let exact = used
            .iter()
            .filter(|file| detail_names_file_id(detail, &file.file_id))
            .map(|file| (file.version.variant_id.clone(), file.file_id.clone()))
            .collect::<Vec<_>>();
        let generations = if exact.is_empty() {
            unique.into_values().collect()
        } else {
            exact
        };
        self.files
            .invalidate(&self.connection, &generations)
            .await?;
        Ok(!self.retried.swap(true, std::sync::atomic::Ordering::SeqCst))
    }

    pub fn error_message(&self, status: u16, message: &str, detail: &str) -> String {
        let used = self.used.lock().unwrap();
        if status != 400 || used.is_empty() || !provider_rejected_normalized_image(detail) {
            return message.to_string();
        }
        let target = used
            .iter()
            .find(|file| detail_names_file_id(detail, &file.file_id))
            .or_else(|| (used.len() == 1).then(|| &used[0]));
        if let Some(target) = target {
            return format!(
                "DeepSeek rejected normalized image {}: {message}. The provider rejected bytes already normalized by the harness; PNG, JPEG, WebP, and GIF remain supported input formats.",
                normalized_image_facts(target)
            );
        }
        let mut seen = HashSet::new();
        let candidates = used
            .iter()
            .filter(|file| {
                seen.insert((
                    file.version.variant_id.clone(),
                    file.location.message,
                    file.location.image,
                ))
            })
            .map(normalized_image_facts)
            .collect::<Vec<_>>()
            .join("; ");
        format!(
            "DeepSeek rejected a normalized request image: {message}. Candidate images: {candidates}. The provider rejected bytes already normalized by the harness; PNG, JPEG, WebP, and GIF remain supported input formats."
        )
    }
}

fn normalized_image_facts(file: &UsedRequestFile) -> String {
    let name = file
        .version
        .image_ref
        .name
        .as_deref()
        .unwrap_or(&file.version.image_ref.attachment_id);
    let colour = if file.version.has_alpha {
        "sRGBA"
    } else {
        "sRGB"
    };
    format!(
        "\"{name}\" at message {}, image {} ({}, 8-bit {colour}, {}x{})",
        file.location.message,
        file.location.image,
        file.version.image_ref.media_type,
        file.version.image_ref.width,
        file.version.image_ref.height
    )
}

fn provider_rejected_file_id(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    let file = detail.contains("file");
    let missing = [
        "expired",
        "not found",
        "not_found",
        "deleted",
        "does not exist",
        "not created under this account",
        "not created under your account",
    ]
    .iter()
    .any(|value| detail.contains(value));
    let invalid = (detail.contains("invalid")
        && (detail.contains("file id")
            || detail.contains("file_id")
            || detail.contains("file api")
            || detail.contains("file-api")
            || detail.contains("file_api")))
        || ((detail.contains("file id")
            || detail.contains("file_id")
            || detail.contains("file api")
            || detail.contains("file_api"))
            && detail.contains("invalid"));
    file && (missing || invalid)
}

fn provider_rejected_normalized_image(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    let reason = [
        "unsupported",
        "invalid",
        "cannot read",
        "failed to decode",
        "failed to process",
    ];
    reason.iter().any(|value| {
        detail.find(value).is_some_and(|index| {
            detail[index..].chars().take(40).any(|ch| ch == 'i')
                && detail[index..].to_ascii_lowercase().contains("image")
        })
    }) || (detail.contains("image")
        && ["unsupported", "invalid", "cannot be decoded"]
            .iter()
            .any(|value| detail.contains(value)))
}

fn detail_names_file_id(detail: &str, file_id: &str) -> bool {
    let mut offset = 0;
    while let Some(index) = detail[offset..].find(file_id) {
        let index = offset + index;
        let before = detail[..index].chars().next_back();
        let after = detail[index + file_id.len()..].chars().next();
        if before.is_none_or(|ch| !ch.is_alphanumeric() && ch != '_' && ch != '-')
            && after.is_none_or(|ch| !ch.is_alphanumeric() && ch != '_' && ch != '-')
        {
            return true;
        }
        offset = index + file_id.len();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_stale_file_and_normalized_image_errors() {
        assert!(provider_rejected_file_id("file_id not found"));
        assert!(provider_rejected_file_id("invalid file-api"));
        assert!(!provider_rejected_file_id("invalid request"));
        assert!(provider_rejected_normalized_image(
            "unsupported image format"
        ));
        assert!(provider_rejected_normalized_image(
            "image cannot be decoded"
        ));
        assert!(detail_names_file_id("file file-1 was deleted", "file-1"));
        assert!(!detail_names_file_id("prefixfile-1suffix", "file-1"));
    }
}
