use dsh_attachment::AttachmentStore;
use dsh_llm::LlmError;
use serde_json::Value;

pub const DEFAULT_MAX_REQUEST_IMAGE_BYTES: usize = 20 * 1024 * 1024;
pub const DEFAULT_MAX_REQUEST_IMAGES: usize = 50;
pub const DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM: usize = 10;
pub const DEFAULT_REQUEST_IMAGE_BUDGET_COUNT: usize = 20;
pub const DEFAULT_REQUEST_IMAGE_PIXEL_BUDGET: usize = 2048 * 2048;
pub const DEFAULT_REQUEST_IMAGE_MAX_BYTES: usize = 1024 * 1024;

pub fn validate_capability(has_image: bool, modalities: Option<&[String]>, has_attachment_service: bool) -> Result<(), LlmError> {
    if !has_image { return Ok(()); }
    if modalities.is_some_and(|values| !values.iter().any(|value| value == "image")) {
        return Err(LlmError::new("pi-ai model does not support image input", "UNSUPPORTED_CONTENT"));
    }
    if !has_attachment_service {
        return Err(LlmError::new("pi-ai image input requires the durable attachment service", "UNSUPPORTED_CONTENT"));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImagePolicy {
    pub max_request_image_bytes: usize,
    pub max_request_images: usize,
    pub image_offload_count_quantum: usize,
    pub request_image_budget_count: usize,
    pub request_image_pixel_budget: usize,
    pub request_image_max_dimension: Option<usize>,
    pub catalog_max_width: Option<usize>,
    pub catalog_max_height: Option<usize>,
    pub request_image_max_bytes: Option<usize>,
}

impl Default for ImagePolicy {
    fn default() -> Self {
        Self {
            max_request_image_bytes: DEFAULT_MAX_REQUEST_IMAGE_BYTES,
            max_request_images: DEFAULT_MAX_REQUEST_IMAGES,
            image_offload_count_quantum: DEFAULT_IMAGE_OFFLOAD_COUNT_QUANTUM,
            request_image_budget_count: DEFAULT_REQUEST_IMAGE_BUDGET_COUNT,
            request_image_pixel_budget: DEFAULT_REQUEST_IMAGE_PIXEL_BUDGET,
            request_image_max_dimension: None,
            catalog_max_width: None,
            catalog_max_height: None,
            request_image_max_bytes: None,
        }
    }
}

impl ImagePolicy {
    pub fn max_image_bytes(self, catalog_max_bytes: Option<usize>) -> usize {
        let allocated = (self.max_request_image_bytes / self.request_image_budget_count.max(1) / 4) * 3;
        let catalog = catalog_max_bytes.map(|bytes| bytes / 4 * 3);
        allocated.min(self.request_image_max_bytes.or(catalog).unwrap_or(DEFAULT_REQUEST_IMAGE_MAX_BYTES))
    }

    fn overflow_offload_count(self, overflow_count: usize) -> usize {
        if overflow_count == 0 { return 0; }
        let quantum = self.image_offload_count_quantum.max(1);
        overflow_count.div_ceil(quantum) * quantum
    }

    pub fn with_model_limits(mut self, input_limits: Option<&Value>) -> Self {
        let resize = input_limits.and_then(|limits| limits.get("images")).and_then(|images| images.get("resize"));
        self.catalog_max_width = resize.and_then(|value| value.get("maxWidth")).and_then(Value::as_u64).and_then(|value| usize::try_from(value).ok());
        self.catalog_max_height = resize.and_then(|value| value.get("maxHeight")).and_then(Value::as_u64).and_then(|value| usize::try_from(value).ok());
        if self.request_image_max_bytes.is_none() {
            self.request_image_max_bytes = resize.and_then(|value| value.get("maxBytes")).and_then(Value::as_u64).and_then(|value| usize::try_from(value).ok());
        }
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageRequestBudget {
    pub max_bytes: usize,
    pub max_image_bytes: usize,
    pub max_images: usize,
    pub max_pixels: usize,
    pub max_width: Option<usize>,
    pub max_height: Option<usize>,
    offload_count_quantum: usize,
    used_bytes: usize,
    used_images: usize,
    overflow_count: usize,
}

impl ImageRequestBudget {
    pub fn new(policy: ImagePolicy, catalog_max_bytes: Option<usize>) -> Self {
        Self {
            max_bytes: policy.max_request_image_bytes,
            max_image_bytes: policy.max_image_bytes(catalog_max_bytes),
            max_images: policy.max_request_images,
            max_pixels: policy.request_image_pixel_budget,
            max_width: policy.request_image_max_dimension.or(policy.catalog_max_width),
            max_height: policy.request_image_max_dimension.or(policy.catalog_max_height),
            offload_count_quantum: policy.image_offload_count_quantum.max(1),
            used_bytes: 0,
            used_images: 0,
            overflow_count: 0,
        }
    }

    pub fn retain(&mut self, width: usize, height: usize, raw_bytes: usize, encoded_bytes: usize) -> bool {
        let pixels = width.saturating_mul(height);
        if width == 0 || height == 0 || pixels > self.max_pixels || raw_bytes > self.max_image_bytes
            || self.max_width.is_some_and(|limit| width > limit)
            || self.max_height.is_some_and(|limit| height > limit)
            || self.used_images >= self.max_images
            || self.used_bytes.saturating_add(encoded_bytes) > self.max_bytes
        {
            self.overflow_count += 1;
            return false;
        }
        self.used_images += 1;
        self.used_bytes += encoded_bytes;
        true
    }

    pub fn offload_images(&self) -> usize {
        ImagePolicy {
            image_offload_count_quantum: self.offload_count_quantum,
            ..ImagePolicy::default()
        }
        .overflow_offload_count(self.overflow_count)
    }
}

/// Number of oldest retained image occurrences that must be offloaded so the
/// remaining base64 payloads fit within `max_images` and `max_bytes`, matching
/// upstream `offloadedImagePrefixCount` in `packages/llm/llm/src/request-images.ts`.
pub fn offloaded_image_prefix_count(
    lengths: &[usize],
    max_images: usize,
    max_bytes: usize,
    count_quantum: usize,
) -> usize {
    let total = lengths.iter().copied().fold(0usize, usize::saturating_add);
    let excess_count = lengths.len().saturating_sub(max_images);
    let excess_bytes = total.saturating_sub(max_bytes);
    if excess_count == 0 && excess_bytes == 0 {
        return 0;
    }
    let quantum = count_quantum.max(1);
    let remove_count = if excess_count == 0 {
        0
    } else {
        excess_count.div_ceil(quantum) * quantum
    };
    let mut count = 0usize;
    let mut removed_bytes = 0usize;
    for &image_bytes in lengths {
        let byte_target_met = excess_bytes == 0 || removed_bytes >= excess_bytes;
        if count >= remove_count && byte_target_met {
            break;
        }
        removed_bytes = removed_bytes.saturating_add(image_bytes);
        count += 1;
    }
    count
}

/// Stable text placeholder for an offloaded image occurrence.
pub fn offloaded_image_text(attachment: &Value) -> String {
    let Ok(image_ref) = AttachmentStore::parse_image_ref(attachment) else {
        return "[image omitted]".to_string();
    };
    let identity = match &image_ref.name {
        Some(name) => format!(
            "{} ({})",
            serde_json::to_string(name).unwrap_or_else(|_| "\"\"".into()),
            image_ref.attachment_id
        ),
        None => image_ref.attachment_id,
    };
    format!(
        "[image omitted to fit request image limits; {identity}. No local normalized image path is available; ask the user to attach it again if needed.]"
    )
}

/// Structured `IMAGE_OFFLOAD_REQUIRED` failure for `compaction-image-offload`.
pub fn image_offload_required_error(offload_images: usize) -> LlmError {
    LlmError {
        message: format!(
            "pi-ai request images exceed the route image budget; {offload_images} more oldest occurrence(s) must be offloaded."
        ),
        code: "IMAGE_OFFLOAD_REQUIRED".into(),
        status: None,
        provider_retry_after_ms: None,
        request_id: None,
        offload_images: Some(u32::try_from(offload_images).unwrap_or(u32::MAX)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolves_model_resize_and_encoded_byte_caps() {
        let policy = ImagePolicy { request_image_max_bytes: Some(101), ..ImagePolicy::default() }
            .with_model_limits(Some(&json!({"images":{"resize":{"maxWidth":1024,"maxBytes":100}}})));
        assert_eq!(policy.catalog_max_width, Some(1024));
        assert_eq!(policy.max_image_bytes(Some(100)), 101);
        assert_eq!(ImagePolicy { max_request_image_bytes: 4096, ..ImagePolicy::default() }.max_image_bytes(Some(100)), 75);
    }

    #[test]
    fn enforces_count_byte_pixel_and_dimension_budgets() {
        let policy = ImagePolicy {
            max_request_image_bytes: 12, max_request_images: 2, request_image_budget_count: 1,
            request_image_pixel_budget: 16, request_image_max_dimension: Some(4), request_image_max_bytes: Some(12),
            ..ImagePolicy::default()
        };
        let mut budget = ImageRequestBudget::new(policy, None);
        assert!(budget.retain(4, 4, 6, 6));
        assert!(budget.retain(2, 2, 6, 6));
        assert!(!budget.retain(1, 1, 1, 1));
        assert_eq!(budget.offload_images(), 10);
        assert!(!ImageRequestBudget::new(policy, None).retain(4, 4, 13, 1));
        assert!(!ImageRequestBudget::new(policy, None).retain(5, 2, 1, 1));
        assert!(!ImageRequestBudget::new(policy, None).retain(4, 5, 1, 1));
    }

    #[test]
    fn honors_distinct_catalog_width_and_height_limits() {
        let policy = ImagePolicy::default()
            .with_model_limits(Some(&json!({"images":{"resize":{"maxWidth":1024,"maxHeight":768}}})));
        let budget = ImageRequestBudget::new(policy, None);
        assert_eq!(budget.max_width, Some(1024));
        assert_eq!(budget.max_height, Some(768));
        assert!(!ImageRequestBudget::new(policy, None).retain(800, 769, 1, 1));
    }

    #[test]
    fn rounds_overflow_by_configured_offload_quantum() {
        let policy = ImagePolicy { image_offload_count_quantum: 10, ..ImagePolicy::default() };
        assert_eq!(policy.overflow_offload_count(0), 0);
        assert_eq!(policy.overflow_offload_count(1), 10);
        assert_eq!(policy.overflow_offload_count(11), 20);
    }

    #[test]
    fn checks_image_modality_and_attachment_service_only_when_needed() {
        let image = vec!["image".to_string()];
        let text = vec!["text".to_string()];
        assert!(validate_capability(false, Some(&text), false).is_ok());
        assert!(validate_capability(true, Some(&image), true).is_ok());
        assert_eq!(validate_capability(true, Some(&text), true).unwrap_err().code, "UNSUPPORTED_CONTENT");
        assert_eq!(validate_capability(true, Some(&image), false).unwrap_err().code, "UNSUPPORTED_CONTENT");
    }

    #[test]
    fn offloaded_image_prefix_count_handles_byte_count_and_quantum_overflows() {
        assert_eq!(offloaded_image_prefix_count(&[100, 100], 2, 200, 10), 0);
        assert_eq!(offloaded_image_prefix_count(&[100, 100, 100], 5, 200, 10), 1);
        assert_eq!(offloaded_image_prefix_count(&[10, 10, 10], 2, 1000, 10), 3);
        assert_eq!(offloaded_image_prefix_count(&[10; 12], 10, 1000, 10), 10);
        assert_eq!(offloaded_image_prefix_count(&[80, 40, 80], 2, 100, 1), 2);
    }

    #[test]
    fn offloaded_image_text_formats_canonical_and_fallback_placeholders() {
        let att = json!({
            "attachmentId": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "mediaType": "image/png",
            "bytes": 68,
            "width": 1,
            "height": 1,
            "name": "shot.png"
        });
        assert_eq!(
            offloaded_image_text(&att),
            "[image omitted to fit request image limits; \"shot.png\" (sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef). No local normalized image path is available; ask the user to attach it again if needed.]"
        );
        assert_eq!(offloaded_image_text(&json!({})), "[image omitted]");
    }
}
