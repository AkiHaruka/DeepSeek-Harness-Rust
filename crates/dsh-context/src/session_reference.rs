//! Canonical `dsh-session:<base64url>` URI codec, inline mention parsing, and
//! referenced session snapshot preparation aligned with `@deepseek-ai/dsh-context-session-reference`.

use std::collections::HashSet;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_session::SessionStore;
use dsh_session_query::get_query_engine;
use dsh_util::SessionId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SESSION_REFERENCE_SCHEME: &str = "dsh-session:";
pub const DEFAULT_SNAPSHOT_MAX_BYTES: usize = 32_768;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionReferenceInput {
    pub session_id: String,
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSessionReferenceText {
    pub text: String,
    pub references: Vec<SessionReferenceInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionReferenceSnapshot {
    pub session_id: String,
    pub summary_markdown: String,
    pub event_count: usize,
}

pub fn encode_session_reference_uri(session_id: &str) -> String {
    let json_bytes = serde_json::to_vec(session_id).unwrap_or_default();
    let payload = URL_SAFE_NO_PAD.encode(json_bytes);
    format!("{SESSION_REFERENCE_SCHEME}{payload}")
}

pub fn decode_session_reference_uri(uri: &str) -> anyhow::Result<String> {
    let Some(payload) = uri.strip_prefix(SESSION_REFERENCE_SCHEME) else {
        anyhow::bail!("invalid session reference URI {uri:?}");
    };
    if payload.is_empty()
        || !payload
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        anyhow::bail!("invalid session reference URI {uri:?}");
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| anyhow::anyhow!("invalid session reference URI {uri:?}"))?;
    let parsed: String = serde_json::from_slice(&decoded)
        .map_err(|_| anyhow::anyhow!("invalid session reference URI {uri:?}"))?;
    if encode_session_reference_uri(&parsed) != uri {
        anyhow::bail!("session reference URI is not canonical: {uri:?}");
    }
    Ok(parsed)
}

pub fn format_session_reference_mention(session_id: &str, label: Option<&str>) -> String {
    let raw = label.unwrap_or(session_id);
    let mut escaped = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch == '\\' || ch == ']' {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    format!("@[{}]({})", escaped, encode_session_reference_uri(session_id))
}

fn unescape_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\'
            && let Some(next) = chars.next()
        {
            out.push(next);
            continue;
        }
        out.push(c);
    }
    out
}

/// Extract `@[label](dsh-session:...)` mentions and bare `dsh-session:...` URIs.
pub fn parse_session_reference_text(text: &str) -> anyhow::Result<ParsedSessionReferenceText> {
    let mut out = String::with_capacity(text.len());
    let mut refs = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        if text[i..].starts_with("@[") {
            let mut j = i + 2;
            let mut found_close = None;
            while j < bytes.len() {
                if bytes[j] == b'\\' && j + 1 < bytes.len() {
                    let ch_len = text[j + 1..].chars().next().map_or(1, char::len_utf8);
                    j += 1 + ch_len;
                    continue;
                }
                if bytes[j] == b']' {
                    found_close = Some(j);
                    break;
                }
                j += 1;
            }
            if let Some(close_bracket) = found_close
                && text[close_bracket + 1..].starts_with('(')
            {
                let uri_start = close_bracket + 2;
                let mut k = uri_start;
                while k < bytes.len() && bytes[k] != b')' && !bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                if k < bytes.len() && bytes[k] == b')' {
                    let uri = &text[uri_start..k];
                    if uri.starts_with(SESSION_REFERENCE_SCHEME) {
                        let sid = decode_session_reference_uri(uri)?;
                        let label = unescape_label(&text[i + 2..close_bracket]);
                        refs.push(SessionReferenceInput {
                            session_id: sid,
                            label: label.clone(),
                        });
                        out.push('@');
                        out.push_str(&label);
                        i = k + 1;
                        continue;
                    }
                }
            }
        }

        if text[i..].starts_with(SESSION_REFERENCE_SCHEME) {
            let payload_start = i + SESSION_REFERENCE_SCHEME.len();
            let mut k = payload_start;
            while k < bytes.len()
                && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'-' || bytes[k] == b'_')
            {
                k += 1;
            }
            if k > payload_start {
                let uri = &text[i..k];
                let sid = decode_session_reference_uri(uri)?;
                refs.push(SessionReferenceInput {
                    session_id: sid.clone(),
                    label: sid.clone(),
                });
                out.push('@');
                out.push_str(&sid);
                i = k;
                continue;
            }
        }

        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    Ok(ParsedSessionReferenceText {
        text: out,
        references: refs,
    })
}

pub struct SessionReferenceService {
    ctx: Context,
    max_bytes: usize,
}

impl SessionReferenceService {
    pub fn new(ctx: &Context, max_bytes: usize) -> Arc<Self> {
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            max_bytes,
        });
        ctx.provide_named("sessionReferences", Arc::clone(&svc));
        svc
    }

    pub async fn resolve_snapshot(
        &self,
        session_id: &str,
    ) -> anyhow::Result<Option<SessionReferenceSnapshot>> {
        let mut events = if let Some(store) = self.ctx.get::<SessionStore>()
            && let Some(sess) = store.get(&SessionId::new(session_id.to_string()))
        {
            sess.snapshot_events()
        } else if let Some(q) = get_query_engine(&self.ctx) {
            let Ok(log) = q
                .read_session_log(&SessionId::new(session_id.to_string()))
                .await
            else {
                return Ok(None);
            };
            log.events
        } else {
            return Ok(None);
        };

        let total = events.len();
        if events.len() > 40 {
            let drain_to = events.len() - 40;
            events.drain(..drain_to);
        }

        let mut lines = vec![format!("### Referenced Session `{session_id}` ({total} events)")];
        let mut used = lines[0].len();
        for ev in &events {
            let line = match &ev.payload {
                dsh_session::SessionEventData::UserMessage(m) => {
                    format!(
                        "- [user#{}] {}",
                        ev.seq.as_u64(),
                        dsh_llm::extract_text_content(&m.content, "\n", true)
                    )
                }
                dsh_session::SessionEventData::AssistantMessage { message, .. } => {
                    format!(
                        "- [assistant#{}] {}",
                        ev.seq.as_u64(),
                        dsh_llm::extract_text_content(&message.content, "\n", true)
                    )
                }
                dsh_session::SessionEventData::SessionTitle { title, .. } => {
                    format!("- [title] {title}")
                }
                _ => continue,
            };
            let truncated = if line.len() > 600 {
                let mut end = 600;
                while !line.is_char_boundary(end) {
                    end -= 1;
                }
                format!("{}...", &line[..end])
            } else {
                line
            };
            if used + truncated.len() + 1 > self.max_bytes {
                break;
            }
            used += truncated.len() + 1;
            lines.push(truncated);
        }

        Ok(Some(SessionReferenceSnapshot {
            session_id: session_id.to_string(),
            summary_markdown: lines.join("\n"),
            event_count: total,
        }))
    }

    pub async fn resolve_from_text(&self, text: &str) -> anyhow::Result<Vec<SessionReferenceSnapshot>> {
        let parsed = parse_session_reference_text(text)?;
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for r in parsed.references {
            if seen.insert(r.session_id.clone())
                && let Some(snap) = self.resolve_snapshot(&r.session_id).await?
            {
                out.push(snap);
            }
        }
        Ok(out)
    }
}

pub struct SessionReferencePlugin;

impl Plugin for SessionReferencePlugin {
    fn name(&self) -> &'static str {
        "session-reference"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let max_bytes = config
                .get("maxSnapshotBytes")
                .and_then(|v| v.as_u64())
                .map(|n| n as usize)
                .filter(|n| *n > 0)
                .unwrap_or(DEFAULT_SNAPSHOT_MAX_BYTES);
            SessionReferenceService::new(ctx, max_bytes);
            Ok(())
        })
    }
}
