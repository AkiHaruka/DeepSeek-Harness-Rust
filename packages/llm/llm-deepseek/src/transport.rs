//! Provider error normalization shared by HTTP and in-band Messages failures.

use dsh_llm::LlmError;
use dsh_util::ProviderRequestId;
use reqwest::header::HeaderMap;
use serde_json::Value;

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub fn provider_error_detail(raw: &Value) -> String {
    let Some(error) = raw.get("error").and_then(Value::as_object) else {
        return String::new();
    };
    ["code", "type", "message"]
        .iter()
        .filter_map(|key| error.get(*key).and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalized_detail(detail: &str) -> String {
    detail
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn contains_sequence(detail: &str, words: &[&str]) -> bool {
    let tokens: Vec<&str> = detail.split_whitespace().collect();
    tokens.windows(words.len()).any(|window| window == words)
}

fn is_quota_exceeded(detail: &str) -> bool {
    let detail = normalized_detail(detail);
    let tokens: Vec<&str> = detail.split_whitespace().collect();
    for (index, token) in tokens.iter().enumerate() {
        if *token == "insufficient"
            && tokens
                .get(index + 1)
                .is_some_and(|next| matches!(*next, "quota" | "balance" | "credit" | "credits"))
        {
            return true;
        }
        if matches!(*token, "quota" | "balance" | "credit" | "credits")
            && tokens
                .get(index + 1)
                .is_some_and(|next| matches!(*next, "exhausted" | "depleted"))
        {
            return true;
        }
        if *token == "quota"
            && tokens
                .get(index + 1)
                .is_some_and(|next| matches!(*next, "exceeded" | "exhausted" | "reached"))
        {
            return true;
        }
        if matches!(*token, "exceed" | "exceeded" | "exceeds") {
            let mut next = index + 1;
            if tokens
                .get(next)
                .is_some_and(|token| matches!(*token, "your" | "the"))
            {
                next += 1;
            }
            if tokens.get(next).is_some_and(|token| *token == "current") {
                next += 1;
            }
            if tokens.get(next).is_some_and(|token| *token == "quota") {
                return true;
            }
        }
    }
    contains_sequence(&detail, &["usage", "limit", "exceeded"])
        || contains_sequence(&detail, &["usage", "limit", "exhausted"])
        || contains_sequence(&detail, &["usage", "limit", "reached"])
        || contains_sequence(&detail, &["out", "of", "credit"])
        || contains_sequence(&detail, &["out", "of", "credits"])
        || contains_sequence(&detail, &["out", "of", "budget"])
}

fn is_request_subject(token: &str) -> bool {
    matches!(
        token,
        "request" | "prompt" | "input" | "message" | "messages"
    )
}

fn is_context_overflow_verb(token: &str) -> bool {
    matches!(
        token,
        "exceed" | "exceeded" | "exceeds" | "overflow" | "overflowed" | "overflows"
    )
}

fn is_context_window_exceeded(detail: &str) -> bool {
    let detail = normalized_detail(detail);
    let tokens: Vec<&str> = detail.split_whitespace().collect();
    for (index, token) in tokens.iter().enumerate() {
        if matches!(*token, "maximum" | "max") {
            let mut next = index + 1;
            if tokens
                .get(next)
                .is_some_and(|token| matches!(*token, "allowed" | "supported"))
            {
                next += 1;
            }
            if tokens.get(next).is_some_and(|token| *token == "context")
                && tokens
                    .get(next + 1)
                    .is_some_and(|token| matches!(*token, "length" | "window"))
            {
                return true;
            }
        }
        if *token == "context"
            && tokens
                .get(index + 1)
                .is_some_and(|next| matches!(*next, "length" | "window"))
        {
            let next = index + 2;
            if tokens
                .get(next)
                .is_some_and(|next| is_context_overflow_verb(next))
                || tokens.get(next).is_some_and(|next| *next == "limit")
                    && tokens.get(next + 1).is_some_and(|next| *next == "exceeded")
            {
                return true;
            }
        }
        if is_request_subject(token) {
            let mut next = index + 1;
            if tokens
                .get(next)
                .is_some_and(|next| matches!(*next, "is" | "are"))
            {
                next += 1;
            }
            if tokens.get(next).is_some_and(|next| *next == "too")
                && tokens
                    .get(next + 1)
                    .is_some_and(|next| matches!(*next, "large" | "long"))
                && tokens.get(next + 2).is_some_and(|next| *next == "for")
            {
                let mut target = next + 3;
                if tokens
                    .get(target)
                    .is_some_and(|next| matches!(*next, "this" | "the"))
                {
                    target += 1;
                }
                if tokens.get(target).is_some_and(|next| *next == "context") {
                    return true;
                }
                if tokens.get(target).is_some_and(|next| *next == "model") {
                    if matches!(*token, "input" | "prompt" | "request") {
                        return true;
                    }
                    target += 1;
                    if tokens.get(target).is_some_and(|next| *next == "s") {
                        target += 1;
                    }
                    if tokens.get(target).is_some_and(|next| *next == "context") {
                        return true;
                    }
                }
            }
            for verb in index + 1..tokens.len().min(index + 10) {
                let verb_matches = is_context_overflow_verb(tokens[verb])
                    || tokens[verb] == "is"
                        && tokens.get(verb + 1).is_some_and(|next| *next == "larger")
                        && tokens.get(verb + 2).is_some_and(|next| *next == "than");
                if !verb_matches {
                    continue;
                }
                for token in tokens
                    .iter()
                    .take(tokens.len().min(verb + 11))
                    .skip(verb + 1)
                {
                    if *token == "context" {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn parse_http_date(value: &str) -> Option<u64> {
    let value = value.trim();
    let (date, time) = value.split_once(' ')?;
    let time = time.split_whitespace().next()?;
    let mut date_parts = date.split('-');
    let year: i64 = date_parts.next()?.parse().ok()?;
    let month: i64 = date_parts.next()?.parse().ok()?;
    let day: i64 = date_parts.next()?.parse().ok()?;
    let mut time_parts = time.split(':');
    let hour: i64 = time_parts.next()?.parse().ok()?;
    let minute: i64 = time_parts.next()?.parse().ok()?;
    let second: i64 = time_parts.next()?.parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let yoe = adjusted_year - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    u64::try_from(seconds).ok()
}

pub(crate) fn parse_rfc1123_date(value: &str) -> Option<u64> {
    let mut parts = value.split_whitespace();
    let _weekday = parts.next()?;
    let day: i64 = parts.next()?.parse().ok()?;
    let month_name = parts.next()?;
    let month = match month_name {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let time = parts.next()?;
    let _zone = parts.next()?;
    let mut time_parts = time.split(':');
    let hour: i64 = time_parts.next()?.parse().ok()?;
    let minute: i64 = time_parts.next()?.parse().ok()?;
    let second: i64 = time_parts.next()?.parse().ok()?;
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let yoe = adjusted_year - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    u64::try_from(seconds).ok()
}

fn parse_retry_after_seconds(value: &str) -> Option<f64> {
    let bytes = value.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut decimal = false;
    let mut before = 0usize;
    let mut after = 0usize;
    for byte in bytes {
        if byte.is_ascii_digit() {
            if decimal { after += 1 } else { before += 1 }
        } else if *byte == b'.' && !decimal {
            decimal = true;
        } else {
            return None;
        }
    }
    if before == 0 || (decimal && after == 0) {
        return None;
    }
    value.parse().ok()
}

pub fn retry_after_ms(headers: Option<&HeaderMap>) -> Option<u64> {
    let value = headers?.get("retry-after")?.to_str().ok()?.trim();
    if let Some(seconds) = parse_retry_after_seconds(value) {
        let millis = seconds * 1000.0;
        return (millis.is_finite() && millis > 0.0 && millis <= MAX_SAFE_INTEGER as f64)
            .then_some(millis as u64);
    }
    let timestamp = parse_http_date(value).or_else(|| parse_rfc1123_date(value))?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    timestamp
        .checked_sub(now)
        .map(|seconds| seconds.saturating_mul(1000))
        .filter(|delay| *delay > 0)
}

pub fn provider_error(raw: &Value, status: Option<u16>, headers: Option<&HeaderMap>) -> LlmError {
    let error = raw.get("error").and_then(Value::as_object);
    let message = error
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            format!(
                "DeepSeek Messages request failed ({})",
                status
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "stream error".into())
            )
        });
    let error_type = error
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let detail = provider_error_detail(raw);
    let code = if status == Some(401)
        || status == Some(403)
        || matches!(error_type, "authentication_error" | "permission_error")
    {
        "AUTH"
    } else if status == Some(402) || is_quota_exceeded(&detail) {
        "QUOTA"
    } else if status == Some(429) || error_type == "rate_limit_error" {
        "RATE_LIMIT"
    } else if is_context_window_exceeded(&detail) {
        "CONTEXT_WINDOW_EXCEEDED"
    } else if matches!(status, Some(400 | 413)) || error_type == "invalid_request_error" {
        "INVALID_REQUEST"
    } else if status.is_some_and(|value| value >= 500)
        || matches!(error_type, "api_error" | "overloaded_error")
    {
        "SERVER"
    } else if let Some(status) = status {
        return LlmError {
            code: format!("HTTP_{status}"),
            message,
            status: Some(status),
            provider_retry_after_ms: retry_after_ms(headers),
            request_id: headers.and_then(request_id),
            offload_images: None,
        };
    } else {
        "SERVER"
    };
    LlmError {
        code: code.into(),
        message,
        status,
        provider_retry_after_ms: retry_after_ms(headers),
        request_id: headers.and_then(request_id),
        offload_images: None,
    }
}

fn request_id(headers: &HeaderMap) -> Option<ProviderRequestId> {
    ["request-id", "x-request-id", "x-deepseek-request-id"]
        .iter()
        .find_map(|name| headers.get(*name))
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .map(ProviderRequestId::new)
}

pub fn classify_http_error(status: u16, headers: &HeaderMap, body_text: &str) -> LlmError {
    let raw = serde_json::from_str(body_text).unwrap_or(Value::Null);
    provider_error(&raw, Some(status), Some(headers))
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderMap, HeaderValue};
    use serde_json::json;

    #[test]
    fn classifies_terminal_quota_and_context_errors() {
        assert_eq!(
            provider_error(
                &json!({ "error": { "message": "insufficient balance" } }),
                Some(400),
                None
            )
            .code,
            "QUOTA"
        );
        assert_eq!(
            provider_error(
                &json!({ "error": { "message": "maximum context length exceeded" } }),
                Some(400),
                None
            )
            .code,
            "CONTEXT_WINDOW_EXCEEDED"
        );
        assert_eq!(
            provider_error(
                &json!({ "error": { "message": "quota resets tomorrow" } }),
                Some(400),
                None
            )
            .code,
            "INVALID_REQUEST"
        );
    }

    #[test]
    fn recognizes_structured_context_and_quota_wordings() {
        for (message, expected) in [
            ("context length limit exceeded", "CONTEXT_WINDOW_EXCEEDED"),
            (
                "request is too large for context",
                "CONTEXT_WINDOW_EXCEEDED",
            ),
            (
                "input is too long for this model",
                "CONTEXT_WINDOW_EXCEEDED",
            ),
            (
                "messages are too large for the model context window",
                "CONTEXT_WINDOW_EXCEEDED",
            ),
            ("input exceeds the model context", "CONTEXT_WINDOW_EXCEEDED"),
            ("usage limit exhausted", "QUOTA"),
            ("exceeded your current quota", "QUOTA"),
            ("quota resets tomorrow", "INVALID_REQUEST"),
        ] {
            assert_eq!(
                provider_error(&json!({ "error": { "message": message } }), Some(400), None).code,
                expected,
                "message: {message}"
            );
        }
    }

    #[test]
    fn retains_numeric_and_http_date_retry_after() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("2.5"));
        assert_eq!(retry_after_ms(Some(&headers)), Some(2500));
        headers.insert(
            "retry-after",
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        );
        assert_eq!(
            parse_rfc1123_date("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(1_445_412_480)
        );
    }

    #[test]
    fn in_band_errors_share_http_classifier() {
        let error = provider_error(
            &json!({ "error": { "type": "rate_limit_error", "message": "slow" } }),
            None,
            None,
        );
        assert_eq!(error.code, "RATE_LIMIT");
        assert_eq!(error.status, None);
    }
}
