use std::sync::LazyLock;

use regex::Regex;

pub const CONTEXT_WINDOW_EXCEEDED_CODE: &str = "CONTEXT_WINDOW_EXCEEDED";
pub const QUOTA_EXCEEDED_CODE: &str = "QUOTA";
pub const EMPTY_RESPONSE_CODE: &str = "EMPTY_RESPONSE";
pub const INVALID_TOOL_ARGUMENTS_CODE: &str = "INVALID_TOOL_ARGUMENTS";

static STRUCTURED_CONTEXT_OVERFLOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])context[\s_-](?:length|window)[\s_-](?:exceed(?:ed|s)?|overflow(?:ed)?|limit[\s_-]exceeded)(?:$|[^a-z0-9])").unwrap()
});

static TOO_LARGE_FOR_CONTEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:request|prompt|input|messages?)\s+(?:is\s+|are\s+)?too\s+(?:large|long)\s+for\s+(?:(?:this|the)\s+)?(?:model(?:'s)?\s+)?context(?:\s+window)?\b").unwrap()
});

static EXCEEDS_MODEL_CONTEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:input|prompt|request|messages?)\b.{0,40}\b(?:exceed(?:s|ed)?|overflows?|is\s+larger\s+than)\b.{0,40}\b(?:the\s+)?(?:model(?:'s)?\s+)?context(?:\s+(?:length|window))?\b").unwrap()
});

static MAXIMUM_CONTEXT_LENGTH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\b(?:maximum|max)(?:\s+(?:allowed|supported))?\s+context\s+(?:length|window)\b",
    )
    .unwrap()
});

static TOO_LONG_FOR_MODEL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:input|prompt|request)\s+(?:is\s+)?too\s+(?:long|large)\s+for\s+(?:this|the)\s+model\b").unwrap()
});

static INSUFFICIENT_QUOTA: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\binsufficient[\s_-]+(?:quota|balance|credits?)\b").unwrap());

static EXCEEDED_QUOTA: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:quota|usage[\s_-]+limit)[\s_-]+(?:exceeded|exhausted|reached)\b").unwrap()
});

static EXCEEDS_CURRENT_QUOTA: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\bexceed(?:ed|s)?[\s_-]+(?:(?:your|the)[\s_-]+)?(?:current[\s_-]+)?quota\b")
        .unwrap()
});

static EXHAUSTED_BALANCE_OR_CREDITS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:balance|credits?)[\s_-]+(?:exhausted|depleted)\b").unwrap()
});

static OUT_OF_CREDITS_OR_BUDGET: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bout[\s_-]+of[\s_-]+(?:credits?|budget)\b").unwrap());

pub fn is_context_window_exceeded_error(detail: &str) -> bool {
    STRUCTURED_CONTEXT_OVERFLOW.is_match(detail)
        || MAXIMUM_CONTEXT_LENGTH.is_match(detail)
        || TOO_LARGE_FOR_CONTEXT.is_match(detail)
        || TOO_LONG_FOR_MODEL.is_match(detail)
        || EXCEEDS_MODEL_CONTEXT.is_match(detail)
}

pub fn is_quota_exceeded_error(detail: &str) -> bool {
    INSUFFICIENT_QUOTA.is_match(detail)
        || EXCEEDED_QUOTA.is_match(detail)
        || EXCEEDS_CURRENT_QUOTA.is_match(detail)
        || EXHAUSTED_BALANCE_OR_CREDITS.is_match(detail)
        || OUT_OF_CREDITS_OR_BUDGET.is_match(detail)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_patterns_match_and_reject_near_misses() {
        for (pattern, matching, nonmatching) in [
            (
                &*STRUCTURED_CONTEXT_OVERFLOW,
                "context_length_exceeded",
                "context_size_exceeded",
            ),
            (
                &*MAXIMUM_CONTEXT_LENGTH,
                "maximum allowed context window",
                "maximum request window",
            ),
            (
                &*TOO_LARGE_FOR_CONTEXT,
                "request is too large for the model context window",
                "request is too large for the model",
            ),
            (
                &*TOO_LONG_FOR_MODEL,
                "prompt too long for this model",
                "prompt too long for that model",
            ),
            (
                &*EXCEEDS_MODEL_CONTEXT,
                "input exceeds the model context",
                "rate exceeds the model limit",
            ),
        ] {
            assert!(pattern.is_match(matching), "expected match: {matching}");
            assert!(
                !pattern.is_match(nonmatching),
                "unexpected match: {nonmatching}"
            );
        }
        assert!(is_context_window_exceeded_error(
            "MAXIMUM CONTEXT LENGTH reached"
        ));
        assert!(!is_context_window_exceeded_error("rate limit exceeded"));
    }

    #[test]
    fn quota_patterns_match_and_reject_near_misses() {
        for (pattern, matching, nonmatching) in [
            (
                &*INSUFFICIENT_QUOTA,
                "insufficient credits",
                "sufficient credits",
            ),
            (
                &*EXCEEDED_QUOTA,
                "usage-limit exhausted",
                "usage limit active",
            ),
            (
                &*EXCEEDS_CURRENT_QUOTA,
                "exceeded your current quota",
                "exceeded your current limit",
            ),
            (
                &*EXHAUSTED_BALANCE_OR_CREDITS,
                "balance depleted",
                "balance low",
            ),
            (
                &*OUT_OF_CREDITS_OR_BUDGET,
                "out of budget",
                "out of capacity",
            ),
        ] {
            assert!(pattern.is_match(matching), "expected match: {matching}");
            assert!(
                !pattern.is_match(nonmatching),
                "unexpected match: {nonmatching}"
            );
        }
        assert!(is_quota_exceeded_error("INSUFFICIENT_QUOTA"));
        assert!(!is_quota_exceeded_error("rate limit exceeded"));
    }
}
