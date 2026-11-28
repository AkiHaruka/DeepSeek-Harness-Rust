#![forbid(unsafe_code)]
//! Deterministic integer ranking & snippet extraction ported from `opencode-rune/crates/opencode-search`.

use std::ops::Range;

/// Compute deterministic integer BM25-like relevance score over FTS text (no floats).
pub fn score_match(query: &str, text: &str, match_count: usize) -> i64 {
    let q_trim = query.trim().to_lowercase();
    if q_trim.is_empty() {
        return 0;
    }
    let hay = text.to_lowercase();
    let mut score: i64 = (match_count as i64) * 50;
    if hay.contains(&q_trim) {
        score += 400;
    }
    if hay == q_trim {
        score += 600;
    }
    for word in q_trim.split_whitespace() {
        if word.is_empty() {
            continue;
        }
        let occ = hay.matches(word).count() as i64;
        score += occ * 80;
        if hay
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .any(|tok| tok == word)
        {
            score += 120;
        }
    }
    score
}

/// Extract at most `max_chars` Unicode characters centered around the first match in `body`.
pub fn extract_snippet(body: &str, query: &str, max_chars: usize) -> (String, usize) {
    let max_chars = max_chars.max(20);
    let q = query.trim().to_lowercase();
    if q.is_empty() {
        let s: String = body
            .chars()
            .take(max_chars)
            .map(|c| if c == '\n' || c == '\r' || c == '\t' { ' ' } else { c })
            .collect();
        return (s, 1);
    }

    let hay_lc = body.to_lowercase();
    let mut first_byte: Option<usize> = hay_lc.find(&q);
    let mut total_hits = if first_byte.is_some() {
        hay_lc.matches(&q).count()
    } else {
        0
    };

    if first_byte.is_none() {
        for word in q.split_whitespace() {
            if let Some(pos) = hay_lc.find(word) {
                first_byte = Some(first_byte.map_or(pos, |cur| cur.min(pos)));
                total_hits += hay_lc.matches(word).count();
            }
        }
    }

    let chars: Vec<(usize, char)> = body.char_indices().collect();
    if chars.is_empty() {
        return (String::new(), 0);
    }

    let anchor_char = first_byte
        .map(|b| chars.partition_point(|&(idx, _)| idx < b))
        .unwrap_or(0);
    let lead = max_chars / 3;
    let start_char = anchor_char.saturating_sub(lead);
    let end_char = (start_char + max_chars).min(chars.len());
    let start_byte = chars[start_char].0;
    let end_byte = if end_char < chars.len() {
        chars[end_char].0
    } else {
        body.len()
    };

    let range: Range<usize> = start_byte..end_byte;
    let slice: String = body[range]
        .chars()
        .map(|c| if c == '\n' || c == '\r' || c == '\t' { ' ' } else { c })
        .collect();
    let mut snippet = String::new();
    if start_char > 0 {
        snippet.push('…');
    }
    snippet.push_str(&slice);
    if end_char < chars.len() {
        snippet.push('…');
    }
    (snippet, total_hits.max(1))
}
