//! Inline image preparation and canonical model-facing image text.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dsh_attachment::{AttachmentStore, ImageAttachmentRef, StoredImageAttachment};
use dsh_llm::{ContentBlock, LlmError, Message, RequestMessage};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::types::DeepSeekConnectionOptions;

#[derive(Debug, Clone)]
pub struct InlineImage {
    pub image_ref: ImageAttachmentRef,
    pub data: Vec<u8>,
    pub variant_id: String,
    pub has_alpha: bool,
}

#[derive(Debug, Clone, Default)]
pub struct PreparedImages {
    pub messages: Vec<RequestMessage>,
    pub images: HashMap<String, InlineImage>,
    pub file_ids: HashMap<String, String>,
}

fn quoted(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".into())
}

fn image_identity(image_ref: &ImageAttachmentRef) -> String {
    match &image_ref.name {
        Some(name) => format!("{} ({})", quoted(name), image_ref.attachment_id),
        None => image_ref.attachment_id.clone(),
    }
}

/// Stable text shown when a model cannot accept an image.
pub fn text_only_image_text(image_ref: &ImageAttachmentRef) -> String {
    let digest = image_ref
        .attachment_id
        .strip_prefix("sha256:")
        .unwrap_or(&image_ref.attachment_id);
    let short = digest.chars().take(8).collect::<String>();
    format!("[image omitted because this model accepts text only; attachment sha256:{short}]")
}

/// Stable placeholder for an image omitted to fit request limits.
pub fn offloaded_image_text(image_ref: &ImageAttachmentRef) -> String {
    format!(
        "[image omitted to fit request image limits; {}. No local normalized image path is available; ask the user to attach it again if needed.]",
        image_identity(image_ref)
    )
}

/// Canonical handle placed immediately before one inline image block.
pub fn request_image_handle_text(
    image_ref: &ImageAttachmentRef,
    width: usize,
    height: usize,
) -> String {
    format!(
        "Image {}; request preview {width}x{height}px. It may be resized or re-encoded; source dimensions, format, and byte size may differ.",
        image_identity(image_ref)
    )
}

fn parse_ref(value: &Value) -> Result<ImageAttachmentRef, LlmError> {
    AttachmentStore::parse_image_ref(value)
        .map_err(|error| LlmError::new(error.to_string(), "INVALID_REQUEST"))
}

fn project_content(
    blocks: &[ContentBlock],
    text_only: bool,
) -> Result<Vec<ContentBlock>, LlmError> {
    let mut projected = Vec::with_capacity(blocks.len());
    for block in blocks {
        match block {
            ContentBlock::Image {
                attachment,
                offloaded,
            } => {
                if *offloaded == Some(true) {
                    projected.push(ContentBlock::Text {
                        text: offloaded_image_text(&parse_ref(attachment)?),
                    });
                } else if text_only {
                    projected.push(ContentBlock::Text {
                        text: text_only_image_text(&parse_ref(attachment)?),
                    });
                } else {
                    projected.push(block.clone());
                }
            }
            _ => projected.push(block.clone()),
        }
    }
    Ok(projected)
}

fn project_messages(
    messages: &[RequestMessage],
    text_only: bool,
) -> Result<Vec<RequestMessage>, LlmError> {
    messages
        .iter()
        .map(|message| match message {
            RequestMessage::Durable(Message::System(message)) => {
                let mut copy = message.clone();
                copy.content = project_content(&message.content, text_only)?;
                Ok(RequestMessage::Durable(Message::System(copy)))
            }
            RequestMessage::Durable(Message::Developer(message)) => {
                let mut copy = message.clone();
                copy.content = project_content(&message.content, text_only)?;
                Ok(RequestMessage::Durable(Message::Developer(copy)))
            }
            RequestMessage::Durable(Message::User(message)) => {
                let mut copy = message.clone();
                copy.content = project_content(&message.content, text_only)?;
                Ok(RequestMessage::Durable(Message::User(copy)))
            }
            RequestMessage::Durable(Message::Assistant(message)) => {
                let mut copy = message.clone();
                copy.content = project_content(&message.content, text_only)?;
                Ok(RequestMessage::Durable(Message::Assistant(copy)))
            }
            RequestMessage::Durable(Message::Tool(message)) => {
                let mut copy = message.clone();
                copy.content = project_content(&message.content, text_only)?;
                Ok(RequestMessage::Durable(Message::Tool(copy)))
            }
            RequestMessage::Input(input) => {
                let mut copy = input.clone();
                copy.content = project_content(&input.content, text_only)?;
                Ok(RequestMessage::Input(copy))
            }
        })
        .collect()
}

fn base64_length(bytes: usize) -> usize {
    bytes.div_ceil(3).saturating_mul(4)
}

fn required_offload_count(
    messages: &[RequestMessage],
    images: &HashMap<String, InlineImage>,
    connection: &DeepSeekConnectionOptions,
) -> usize {
    let mut lengths = Vec::new();
    for message in messages {
        for block in message.content() {
            if let ContentBlock::Image {
                attachment,
                offloaded,
            } = block
                && *offloaded != Some(true)
            {
                let image_ref = match parse_ref(attachment) {
                    Ok(image_ref) => image_ref,
                    Err(_) => continue,
                };
                if let Some(image) = images.get(&image_ref.attachment_id) {
                    lengths.push(base64_length(image.data.len()));
                }
            }
        }
    }
    let excess_count = lengths
        .len()
        .saturating_sub(connection.max_images_per_request);
    let total = lengths
        .iter()
        .fold(0usize, |sum, value| sum.saturating_add(*value));
    let excess_bytes = total.saturating_sub(connection.max_inline_request_image_bytes);
    if excess_count == 0 && excess_bytes == 0 {
        return 0;
    }
    let count_quantum = connection.image_offload_count_quantum.max(1);
    let byte_quantum = connection.inline_image_offload_byte_quantum.max(1);
    let count_target = if excess_count == 0 {
        0
    } else {
        excess_count
            .div_ceil(count_quantum)
            .saturating_mul(count_quantum)
    };
    let byte_target = if excess_bytes == 0 {
        0
    } else {
        excess_bytes
            .div_ceil(byte_quantum)
            .saturating_mul(byte_quantum)
    };
    let mut count = 0usize;
    let mut removed_bytes = 0usize;
    for bytes in lengths {
        let byte_target_met = byte_target == 0
            || if byte_quantum == 1 {
                removed_bytes >= byte_target
            } else {
                removed_bytes > byte_target
            };
        if count >= count_target && byte_target_met {
            break;
        }
        removed_bytes = removed_bytes.saturating_add(bytes);
        count += 1;
    }
    count
}

fn required_raw_offload_count(
    messages: &[RequestMessage],
    images: &HashMap<String, InlineImage>,
    connection: &DeepSeekConnectionOptions,
) -> usize {
    let mut lengths = Vec::new();
    for message in messages {
        for block in message.content() {
            if let ContentBlock::Image {
                attachment,
                offloaded,
            } = block
                && *offloaded != Some(true)
                && let Ok(image_ref) = parse_ref(attachment)
                && let Some(image) = images.get(&image_ref.attachment_id)
            {
                lengths.push(image.data.len());
            }
        }
    }
    let excess_count = lengths
        .len()
        .saturating_sub(connection.max_images_per_request);
    let total = lengths
        .iter()
        .fold(0usize, |sum, value| sum.saturating_add(*value));
    let excess_bytes = total.saturating_sub(connection.max_request_files_bytes);
    if excess_count == 0 && excess_bytes == 0 {
        return 0;
    }
    let count_quantum = connection.image_offload_count_quantum.max(1);
    let byte_quantum = connection.image_offload_byte_quantum.max(1);
    let count_target = excess_count
        .div_ceil(count_quantum)
        .saturating_mul(count_quantum);
    let byte_target = excess_bytes
        .div_ceil(byte_quantum)
        .saturating_mul(byte_quantum);
    let mut count = 0usize;
    let mut removed_bytes = 0usize;
    for bytes in lengths {
        let byte_target_met = byte_target == 0
            || if byte_quantum == 1 {
                removed_bytes >= byte_target
            } else {
                removed_bytes > byte_target
            };
        if count >= count_target && byte_target_met {
            break;
        }
        removed_bytes = removed_bytes.saturating_add(bytes);
        count += 1;
    }
    count
}

/// Project logged offloads/text-only routes and read each retained image once.
pub async fn prepare_images(
    messages: &[RequestMessage],
    connection: &DeepSeekConnectionOptions,
    model_id: &str,
    attachments: Option<&Arc<AttachmentStore>>,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<PreparedImages, LlmError> {
    let model = connection.models.iter().find(|model| model.id == model_id);
    let vision =
        model.is_some_and(|model| model.input_modalities.iter().any(|value| value == "image"));
    let projected = project_messages(messages, !vision)?;
    let mut refs = Vec::new();
    let mut seen = HashSet::new();
    for message in &projected {
        for block in message.content() {
            if let ContentBlock::Image {
                attachment,
                offloaded,
            } = block
                && *offloaded != Some(true)
            {
                let image_ref = parse_ref(attachment)?;
                if seen.insert(image_ref.attachment_id.clone()) {
                    refs.push(image_ref);
                }
            }
        }
    }
    if refs.is_empty() {
        return Ok(PreparedImages {
            messages: projected,
            images: HashMap::new(),
            file_ids: HashMap::new(),
        });
    }
    if !vision || attachments.is_none() {
        return Err(LlmError::new(
            "DeepSeek Messages image input requires a vision model and attachment service",
            "UNSUPPORTED_CONTENT",
        ));
    }
    for message in &projected {
        if !matches!(message.role(), "user" | "tool")
            && message
                .content()
                .iter()
                .any(|block| matches!(block, ContentBlock::Image { .. }))
        {
            return Err(LlmError::new(
                "DeepSeek Messages supports images only in user messages and tool results",
                "UNSUPPORTED_CONTENT",
            ));
        }
    }
    let store = attachments.expect("checked above");
    let mut images = HashMap::with_capacity(refs.len());
    for image_ref in refs {
        if cancel.is_cancelled() {
            return Err(LlmError::new(
                "DeepSeek Messages request aborted",
                "ABORTED",
            ));
        }
        let stored: StoredImageAttachment = tokio::task::spawn_blocking({
            let store = Arc::clone(store);
            let image_ref = image_ref.clone();
            move || store.read_image(&image_ref)
        })
        .await
        .map_err(|error| {
            LlmError::new(
                format!("DeepSeek image read task failed: {error}"),
                "TRANSPORT",
            )
        })?
        .map_err(|error| {
            LlmError::new(
                format!("DeepSeek Messages image attachment is unavailable: {error}"),
                "INVALID_REQUEST",
            )
        })?;
        if cancel.is_cancelled() {
            return Err(LlmError::new(
                "DeepSeek Messages request aborted",
                "ABORTED",
            ));
        }
        images.insert(
            stored.image_ref.attachment_id.clone(),
            InlineImage {
                variant_id: format!("sha256:{}", hex(&Sha256::digest(&stored.data))),
                image_ref: stored.image_ref,
                data: stored.data,
                has_alpha: false,
            },
        );
    }
    let offload = required_raw_offload_count(&projected, &images, connection);
    if offload > 0 {
        return Err(LlmError {
            message: format!(
                "DeepSeek Messages raw request images exceed the route budget; {offload} more oldest occurrence(s) must be offloaded."
            ),
            code: "IMAGE_OFFLOAD_REQUIRED".into(),
            status: None,
            provider_retry_after_ms: None,
            request_id: None,
            offload_images: Some(offload as u32),
        });
    }
    Ok(PreparedImages {
        messages: projected,
        images,
        file_ids: HashMap::new(),
    })
}

/// Require the complete inline representation to fit after Files resolution fell back.
pub fn assert_inline_images_fit(
    messages: &[RequestMessage],
    images: &HashMap<String, InlineImage>,
    connection: &DeepSeekConnectionOptions,
) -> Result<(), LlmError> {
    let offload = required_offload_count(messages, images, connection);
    if offload > 0 {
        return Err(LlmError {
            message: format!(
                "DeepSeek Messages base64 request images exceed the route budget; {offload} more oldest occurrence(s) must be offloaded."
            ),
            code: "IMAGE_OFFLOAD_REQUIRED".into(),
            status: None,
            provider_retry_after_ms: None,
            request_id: None,
            offload_images: Some(offload as u32),
        });
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::Context;
    use dsh_llm::{MessageSource, RequestUserInput};
    use dsh_util::SessionId;
    use serde_json::json;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89";

    fn fixture() -> (
        tempfile::TempDir,
        Context,
        Arc<AttachmentStore>,
        ImageAttachmentRef,
        Value,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let store = AttachmentStore::new(&ctx, Some(dir.path().to_path_buf()));
        let uploads = dsh_attachment::FileUploadService::new(&ctx, Arc::clone(&store));
        let staged = uploads
            .upload_bytes(
                &SessionId::new("images"),
                PNG,
                Some("image/png"),
                Some("dot.png"),
            )
            .unwrap();
        let value = serde_json::to_value(staged.attachment).unwrap();
        let image_ref = AttachmentStore::parse_image_ref(&value).unwrap();
        (dir, ctx, store, image_ref, value)
    }

    fn connection() -> DeepSeekConnectionOptions {
        crate::config::resolve_adapter_options(
            "https://api.deepseek.com/anthropic".into(),
            None,
            None,
            256_000,
            None,
            None,
            300_000,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap()
    }

    fn input(image_ref: &ImageAttachmentRef, offloaded: Option<bool>) -> RequestMessage {
        RequestMessage::Input(RequestUserInput {
            role: "user".into(),
            content: vec![
                ContentBlock::Text {
                    text: "before".into(),
                },
                ContentBlock::Image {
                    attachment: serde_json::to_value(image_ref).unwrap(),
                    offloaded,
                },
                ContentBlock::Text {
                    text: "after".into(),
                },
            ],
        })
    }

    #[tokio::test]
    async fn canonical_handle_text_matches_upstream_without_access() {
        let image_ref = ImageAttachmentRef {
            attachment_id: format!("sha256:{}", "e".repeat(64)),
            media_type: "image/png".into(),
            bytes: 3,
            width: 1,
            height: 1,
            name: Some("dot.png".into()),
        };
        let digest = "e".repeat(64);
        assert_eq!(
            request_image_handle_text(&image_ref, 1, 1),
            format!(
                "Image \"dot.png\" (sha256:{digest}); request preview 1x1px. It may be resized or re-encoded; source dimensions, format, and byte size may differ."
            )
        );
        assert_eq!(
            offloaded_image_text(&image_ref),
            format!(
                "[image omitted to fit request image limits; \"dot.png\" (sha256:{digest}). No local normalized image path is available; ask the user to attach it again if needed.]"
            )
        );
    }

    #[tokio::test]
    async fn reads_legacy_and_canonical_refs_and_rejects_digest_mismatch() {
        let (_dir, _ctx, store, image_ref, legacy) = fixture();
        let stored = store.read_image_value(&legacy).unwrap();
        assert_eq!(stored.data, PNG);
        assert_eq!(stored.image_ref.attachment_id, image_ref.attachment_id);
        assert_eq!((stored.image_ref.width, stored.image_ref.height), (1, 1));
        let canonical = serde_json::to_value(stored.image_ref.clone()).unwrap();
        assert_eq!(store.read_image_value(&canonical).unwrap().data, PNG);
        let mut damaged = canonical;
        damaged["attachmentId"] = json!(format!("sha256:{}", "0".repeat(64)));
        assert!(store.read_image_value(&damaged).is_err());
    }

    #[tokio::test]
    async fn prepares_retained_images_once_and_preserves_order() {
        let (_dir, _ctx, store, image_ref, _) = fixture();
        let message = input(&image_ref, None);
        let prepared = prepare_images(
            std::slice::from_ref(&message),
            &connection(),
            "deepseek-flash",
            Some(&store),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(prepared.messages[0].content().len(), 3);
        assert_eq!(prepared.images.len(), 1);
        assert!(matches!(
            prepared.messages[0].content()[1],
            ContentBlock::Image { .. }
        ));
    }

    #[tokio::test]
    async fn projects_offloaded_and_text_only_images_to_canonical_text() {
        let (_dir, _ctx, _store, image_ref, _) = fixture();
        let offloaded = prepare_images(
            &[input(&image_ref, Some(true))],
            &connection(),
            "deepseek-flash",
            None,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(offloaded.images.is_empty());
        assert!(
            matches!(&offloaded.messages[0].content()[1], ContentBlock::Text { text } if text.starts_with("[image omitted to fit request image limits;"))
        );
        let text_only = prepare_images(
            &[input(&image_ref, None)],
            &connection(),
            "deepseek-v4-pro",
            None,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(text_only.images.is_empty());
        assert!(
            matches!(&text_only.messages[0].content()[1], ContentBlock::Text { text } if text.starts_with("[image omitted because this model accepts text only;"))
        );
    }

    #[tokio::test]
    async fn missing_store_and_non_vision_retained_images_fail_explicitly() {
        let (_dir, _ctx, _store, image_ref, _) = fixture();
        let error = prepare_images(
            &[input(&image_ref, None)],
            &connection(),
            "deepseek-flash",
            None,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_CONTENT");
    }

    #[tokio::test]
    async fn offload_budget_counts_repeated_occurrences() {
        let (_dir, _ctx, store, image_ref, _) = fixture();
        let message = RequestMessage::Durable(Message::User(dsh_llm::create_user_message(
            vec![
                ContentBlock::Image {
                    attachment: serde_json::to_value(&image_ref).unwrap(),
                    offloaded: None,
                },
                ContentBlock::Image {
                    attachment: serde_json::to_value(&image_ref).unwrap(),
                    offloaded: None,
                },
            ],
            MessageSource::User,
        )));
        let mut options = connection();
        options.max_inline_request_image_bytes = 1;
        let messages = vec![message];
        let prepared = prepare_images(
            &messages,
            &options,
            "deepseek-flash",
            Some(&store),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        let error =
            assert_inline_images_fit(&prepared.messages, &prepared.images, &options).unwrap_err();
        assert_eq!(error.code, "IMAGE_OFFLOAD_REQUIRED");
        assert!(error.offload_images.is_some());
    }
}
