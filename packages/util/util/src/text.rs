//! UTF-8 and UTF-16 text budgeting helpers shared by model-facing tools.

/// Return the UTF-8 byte length of `text`.
pub fn utf8_len(text: &str) -> usize {
    text.len()
}

/// Return the JavaScript-compatible UTF-16 code unit length of `text`.
pub fn utf16_units(text: &str) -> usize {
    text.encode_utf16().count()
}

/// Keep the longest prefix whose UTF-8 byte length is at most `max_bytes`.
pub fn truncate_head_to_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

/// Keep the longest suffix whose UTF-8 byte length is at most `max_bytes`.
pub fn truncate_tail_to_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut start = text.len().saturating_sub(max_bytes);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_string()
}

/// Keep the longest UTF-16 prefix whose code unit length is at most `max_units`.
pub fn truncate_head_to_utf16(text: &str, max_units: usize) -> String {
    if utf16_units(text) <= max_units {
        return text.to_string();
    }
    let mut units = 0usize;
    for (idx, ch) in text.char_indices() {
        let next = units + ch.len_utf16();
        if next > max_units {
            return text[..idx].to_string();
        }
        units = next;
    }
    text.to_string()
}

/// Fit a prefix plus a head-truncated body inside one UTF-8 byte budget.
pub fn fit_with_prefix(prefix: &str, body: &str, max_bytes: usize) -> String {
    if prefix.len() >= max_bytes {
        return truncate_head_to_bytes(prefix, max_bytes);
    }
    let mut out = String::with_capacity(max_bytes);
    out.push_str(prefix);
    out.push_str(&truncate_head_to_bytes(body, max_bytes - prefix.len()));
    out
}

/// Fit a head-truncated body plus a suffix inside one UTF-8 byte budget.
pub fn fit_with_suffix(body: &str, suffix: &str, max_bytes: usize) -> String {
    if suffix.len() >= max_bytes {
        return truncate_tail_to_bytes(suffix, max_bytes);
    }
    let mut out = String::with_capacity(max_bytes);
    out.push_str(&truncate_head_to_bytes(body, max_bytes - suffix.len()));
    out.push_str(suffix);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_truncation_preserves_utf8_boundaries() {
        let text = "a中🙂z";
        assert_eq!(utf8_len(text), 9);
        assert_eq!(utf16_units(text), 5);
        assert_eq!(truncate_head_to_bytes(text, 4), "a中");
        assert_eq!(truncate_head_to_bytes(text, 7), "a中");
        assert_eq!(truncate_tail_to_bytes(text, 4), "z");
        assert_eq!(truncate_tail_to_bytes(text, 7), "🙂z");
    }

    #[test]
    fn utf16_truncation_does_not_split_surrogate_pairs() {
        let text = "a🙂b";
        assert_eq!(truncate_head_to_utf16(text, 1), "a");
        assert_eq!(truncate_head_to_utf16(text, 2), "a");
        assert_eq!(truncate_head_to_utf16(text, 3), "a🙂");
        assert_eq!(truncate_head_to_utf16(text, 4), "a🙂b");
    }

    #[test]
    fn wrappers_reserve_space_for_fixed_parts() {
        assert_eq!(fit_with_prefix("<x>", "abcdef", 6), "<x>abc");
        assert_eq!(fit_with_suffix("abcdef", "</x>", 6), "ab</x>");
        assert_eq!(fit_with_prefix("123456", "x", 3), "123");
        assert_eq!(fit_with_suffix("x", "123456", 3), "456");
    }
}
