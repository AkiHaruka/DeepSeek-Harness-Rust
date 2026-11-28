//! Byte-accurate SSE framing and Anthropic/DeepSeek Messages stream translation
//! to `StreamChunk` (UTF-8 chunk-boundary safe, earliest-delimiter scan, idle watchdog).

use std::collections::HashMap;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use bytes::Bytes;
use dsh_llm::types::ContentBlockType;
use dsh_llm::{
    ContentBlock, FinishReason, LlmError, ReplayEnvelope, StreamChunk, TokenUsage,
};
use dsh_util::ToolCallId;
use futures::{Stream, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct MpscStream<T>(mpsc::Receiver<T>);

impl<T> Stream for MpscStream<T> {
    type Item = T;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

struct OpenBlock {
    index: usize,
    kind: ContentBlockType,
    text: String,
    tool_id: Option<ToolCallId>,
    tool_name: Option<String>,
    tool_json: String,
    signature: Option<String>,
    closed: bool,
}

/// Find the earliest SSE frame boundary (`\r\n\r\n` or `\n\n`) in raw bytes.
fn find_sse_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    let lf = buf.windows(2).position(|w| w == b"\n\n");
    let crlf = buf.windows(4).position(|w| w == b"\r\n\r\n");
    match (lf, crlf) {
        (Some(a), Some(b)) => {
            if a < b {
                Some((a, 2))
            } else {
                Some((b, 4))
            }
        }
        (Some(a), None) => Some((a, 2)),
        (None, Some(b)) => Some((b, 4)),
        (None, None) => None,
    }
}

pub fn translate_sse_stream<S>(
    mut byte_stream: S,
    model: String,
    cancel: CancellationToken,
    idle_timeout_ms: u64,
) -> impl Stream<Item = Result<StreamChunk, LlmError>> + Send
where
    S: Stream<Item = Result<Bytes, LlmError>> + Unpin + Send + 'static,
{
    let (tx, rx) = mpsc::channel::<Result<StreamChunk, LlmError>>(64);

    tokio::spawn(async move {
        let mut buf: Vec<u8> = Vec::new();
        let mut state = Translator::new(model);
        let timeout_dur = Duration::from_millis(idle_timeout_ms.max(1));

        loop {
            let next_chunk = tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = tx.send(Err(LlmError::new("DeepSeek Messages request aborted", "ABORTED"))).await;
                    return;
                }
                res = tokio::time::timeout(timeout_dur, byte_stream.next()) => {
                    match res {
                        Ok(item) => item,
                        Err(_) => {
                            let _ = tx.send(Err(LlmError::new("DeepSeek Messages stream idle timeout", "TIMEOUT"))).await;
                            return;
                        }
                    }
                }
            };

            match next_chunk {
                Some(Ok(bytes)) => {
                    buf.extend_from_slice(&bytes);
                    while let Some((pos, sep_len)) = find_sse_boundary(&buf) {
                        let frame_bytes = buf[..pos].to_vec();
                        buf.drain(..pos + sep_len);

                        let frame_str = match std::str::from_utf8(&frame_bytes) {
                            Ok(s) => s,
                            Err(_) => {
                                let _ = tx
                                    .send(Err(LlmError::new(
                                        "DeepSeek SSE frame contains invalid UTF-8",
                                        "MALFORMED_RESPONSE",
                                    )))
                                    .await;
                                return;
                            }
                        };

                        if let Some((event_name, data)) = extract_sse_frame(frame_str) {
                            match state.handle_event(event_name.as_deref(), &data) {
                                Ok((chunks, done)) => {
                                    for c in chunks {
                                        if tx.send(Ok(c)).await.is_err() {
                                            return;
                                        }
                                    }
                                    if done {
                                        return;
                                    }
                                }
                                Err(e) => {
                                    let _ = tx.send(Err(e)).await;
                                    return;
                                }
                            }
                        }
                    }
                }
                Some(Err(e)) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
                None => {
                    if !state.finished {
                        let _ = tx
                            .send(Err(LlmError::new(
                                "DeepSeek Messages stream ended before message_stop",
                                "STREAM_CLOSED",
                            )))
                            .await;
                    }
                    return;
                }
            }
        }
    });

    MpscStream(rx)
}

fn extract_sse_frame(frame: &str) -> Option<(Option<String>, String)> {
    let mut event_name: Option<String> = None;
    let mut data_lines = Vec::new();
    for raw_line in frame.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("event:") {
            event_name = Some(rest.strip_prefix(' ').unwrap_or(rest).to_string());
        } else if let Some(rest) = line.strip_prefix("data:") {
            data_lines.push(rest.strip_prefix(' ').unwrap_or(rest));
        }
    }
    if data_lines.is_empty() {
        None
    } else {
        Some((event_name, data_lines.join("\n")))
    }
}

struct Translator {
    model: String,
    started: bool,
    finished: bool,
    blocks: HashMap<usize, OpenBlock>,
    order: Vec<usize>,
    usage: TokenUsage,
    reason: Option<FinishReason>,
    refused: Option<LlmError>,
}

impl Translator {
    fn new(model: String) -> Self {
        Self {
            model,
            started: false,
            finished: false,
            blocks: HashMap::new(),
            order: Vec::new(),
            usage: TokenUsage::default(),
            reason: None,
            refused: None,
        }
    }

    fn handle_event(
        &mut self,
        sse_event: Option<&str>,
        raw: &str,
    ) -> Result<(Vec<StreamChunk>, bool), LlmError> {
        let ev: Value = serde_json::from_str(raw)
            .map_err(|_| LlmError::new("DeepSeek SSE invalid JSON", "MALFORMED_RESPONSE"))?;
        let ev_type = ev
            .get("type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| LlmError::new("DeepSeek SSE missing event type", "MALFORMED_RESPONSE"))?;

        if let Some(ev_header) = sse_event
            && ev_header != ev_type {
                return Err(LlmError::new(
                    "DeepSeek Messages SSE event type mismatch",
                    "MALFORMED_RESPONSE",
                ));
            }

        let mut out = Vec::new();
        match ev_type {
            "error" => {
                let msg = ev
                    .pointer("/error/message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("DeepSeek stream error");
                let err_type = ev
                    .pointer("/error/type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let code = match err_type {
                    "rate_limit_error" => "RATE_LIMIT",
                    "invalid_request_error" => "INVALID_REQUEST",
                    "authentication_error" | "permission_error" => "AUTH",
                    _ => "SERVER",
                };
                return Err(LlmError::new(msg, code));
            }
            "message_start" => {
                if self.started {
                    return Err(LlmError::new("duplicate message_start", "MALFORMED_RESPONSE"));
                }
                if let Some(u) = ev.pointer("/message/usage") {
                    update_usage(&mut self.usage, u);
                }
                self.started = true;
            }
            "content_block_start" | "content_block_delta" | "content_block_stop"
            | "message_delta" | "message_stop" => {
                if !self.started {
                    return Err(LlmError::new(
                        "event precedes message_start",
                        "MALFORMED_RESPONSE",
                    ));
                }
                match ev_type {
                    "content_block_start" => {
                        let wire_idx = ev
                            .get("index")
                            .and_then(|v| v.as_u64())
                            .ok_or_else(|| {
                                LlmError::new("invalid block index", "MALFORMED_RESPONSE")
                            })? as usize;
                        if self.blocks.contains_key(&wire_idx) || self.reason.is_some() {
                            return Err(LlmError::new(
                                "block starts after settlement or repeats index",
                                "MALFORMED_RESPONSE",
                            ));
                        }
                        let cb = ev.get("content_block").ok_or_else(|| {
                            LlmError::new("missing content_block", "MALFORMED_RESPONSE")
                        })?;
                        let cb_type = cb.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        let local_idx = self.order.len();
                        self.order.push(wire_idx);

                        let block = match cb_type {
                            "text" => {
                                let text = cb
                                    .get("text")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                out.push(StreamChunk::BlockStart {
                                    index: local_idx,
                                    block_type: ContentBlockType::Text,
                                });
                                if !text.is_empty() {
                                    out.push(StreamChunk::TextDelta {
                                        index: local_idx,
                                        text: text.clone(),
                                    });
                                }
                                OpenBlock {
                                    index: local_idx,
                                    kind: ContentBlockType::Text,
                                    text,
                                    tool_id: None,
                                    tool_name: None,
                                    tool_json: String::new(),
                                    signature: None,
                                    closed: false,
                                }
                            }
                            "thinking" => {
                                let text = cb
                                    .get("thinking")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let sig = cb
                                    .get("signature")
                                    .and_then(|v| v.as_str())
                                    .map(|s| s.to_string());
                                out.push(StreamChunk::BlockStart {
                                    index: local_idx,
                                    block_type: ContentBlockType::Reasoning,
                                });
                                if !text.is_empty() {
                                    out.push(StreamChunk::ReasoningDelta {
                                        index: local_idx,
                                        text: text.clone(),
                                    });
                                }
                                OpenBlock {
                                    index: local_idx,
                                    kind: ContentBlockType::Reasoning,
                                    text,
                                    tool_id: None,
                                    tool_name: None,
                                    tool_json: String::new(),
                                    signature: sig,
                                    closed: false,
                                }
                            }
                            "tool_use" => {
                                let id_str = cb.get("id").and_then(|v| v.as_str()).unwrap_or("");
                                let name = cb
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                if id_str.is_empty() || name.is_empty() {
                                    return Err(LlmError::new(
                                        "empty tool identity",
                                        "MALFORMED_RESPONSE",
                                    ));
                                }
                                let id = ToolCallId::new(id_str);
                                let initial_input = cb
                                    .get("input")
                                    .filter(|v| v.is_object())
                                    .and_then(|v| serde_json::to_string(v).ok())
                                    .unwrap_or_else(|| "{}".to_string());
                                out.push(StreamChunk::BlockStart {
                                    index: local_idx,
                                    block_type: ContentBlockType::ToolCall,
                                });
                                out.push(StreamChunk::ToolCallDelta {
                                    index: local_idx,
                                    id: id.clone(),
                                    name: Some(name.clone()),
                                    arguments_delta: String::new(),
                                });
                                OpenBlock {
                                    index: local_idx,
                                    kind: ContentBlockType::ToolCall,
                                    text: String::new(),
                                    tool_id: Some(id),
                                    tool_name: Some(name),
                                    tool_json: if initial_input == "{}" {
                                        String::new()
                                    } else {
                                        initial_input
                                    },
                                    signature: None,
                                    closed: false,
                                }
                            }
                            other => {
                                return Err(LlmError::new(
                                    format!("unsupported response block {other}"),
                                    "UNSUPPORTED_CONTENT",
                                ));
                            }
                        };
                        self.blocks.insert(wire_idx, block);
                    }
                    "content_block_delta" => {
                        let wire_idx = ev
                            .get("index")
                            .and_then(|v| v.as_u64())
                            .ok_or_else(|| {
                                LlmError::new("invalid block index", "MALFORMED_RESPONSE")
                            })? as usize;
                        let block = self.blocks.get_mut(&wire_idx).ok_or_else(|| {
                            LlmError::new("delta without open block", "MALFORMED_RESPONSE")
                        })?;
                        if block.closed {
                            return Err(LlmError::new(
                                "delta after content_block_stop",
                                "MALFORMED_RESPONSE",
                            ));
                        }
                        let delta = ev.get("delta").unwrap_or(&Value::Null);
                        let dt = delta.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        match dt {
                            "text_delta" if block.kind == ContentBlockType::Text => {
                                let t = delta.get("text").and_then(|v| v.as_str()).unwrap_or("");
                                block.text.push_str(t);
                                out.push(StreamChunk::TextDelta {
                                    index: block.index,
                                    text: t.to_string(),
                                });
                            }
                            "thinking_delta" if block.kind == ContentBlockType::Reasoning => {
                                let t =
                                    delta.get("thinking").and_then(|v| v.as_str()).unwrap_or("");
                                block.text.push_str(t);
                                out.push(StreamChunk::ReasoningDelta {
                                    index: block.index,
                                    text: t.to_string(),
                                });
                            }
                            "signature_delta" if block.kind == ContentBlockType::Reasoning => {
                                let s = delta
                                    .get("signature")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                let cur = block.signature.get_or_insert_with(String::new);
                                cur.push_str(s);
                            }
                            "input_json_delta" if block.kind == ContentBlockType::ToolCall => {
                                let pj = delta
                                    .get("partial_json")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                block.tool_json.push_str(pj);
                                if let Some(ref id) = block.tool_id {
                                    out.push(StreamChunk::ToolCallDelta {
                                        index: block.index,
                                        id: id.clone(),
                                        name: None,
                                        arguments_delta: pj.to_string(),
                                    });
                                }
                            }
                            other => {
                                return Err(LlmError::new(
                                    format!("unsupported delta {other:?} for {:?}", block.kind),
                                    "MALFORMED_RESPONSE",
                                ));
                            }
                        }
                    }
                    "content_block_stop" => {
                        let wire_idx = ev
                            .get("index")
                            .and_then(|v| v.as_u64())
                            .ok_or_else(|| {
                                LlmError::new("invalid block index", "MALFORMED_RESPONSE")
                            })? as usize;
                        let block = self.blocks.get_mut(&wire_idx).ok_or_else(|| {
                            LlmError::new("stop without open block", "MALFORMED_RESPONSE")
                        })?;
                        if block.closed {
                            return Err(LlmError::new(
                                "duplicate content_block_stop",
                                "MALFORMED_RESPONSE",
                            ));
                        }
                        block.closed = true;
                        let content = match block.kind {
                            ContentBlockType::Text => ContentBlock::Text {
                                text: block.text.clone(),
                            },
                            ContentBlockType::Reasoning => ContentBlock::Reasoning {
                                text: block.text.clone(),
                            },
                            ContentBlockType::ToolCall => ContentBlock::ToolCall {
                                id: block.tool_id.clone().unwrap_or_else(|| ToolCallId::new("")),
                                name: block.tool_name.clone().unwrap_or_default(),
                                arguments: if block.tool_json.is_empty() {
                                    "{}".to_string()
                                } else {
                                    block.tool_json.clone()
                                },
                            },
                            _ => unreachable!(),
                        };
                        out.push(StreamChunk::BlockEnd {
                            index: block.index,
                            block: content,
                        });
                    }
                    "message_delta" => {
                        if let Some(sr) =
                            ev.pointer("/delta/stop_reason").and_then(|v| v.as_str())
                        {
                            if sr == "refusal" {
                                let explanation = ev
                                    .pointer("/delta/stop_details/explanation")
                                    .and_then(|v| v.as_str())
                                    .filter(|s| !s.is_empty());
                                let msg = match explanation {
                                    Some(e) => format!(
                                        "DeepSeek refused to answer under its content safety review: {e}"
                                    ),
                                    None => {
                                        "DeepSeek refused to answer under its content safety review"
                                            .to_string()
                                    }
                                };
                                self.refused = Some(LlmError::new(msg, "CONTENT_REFUSED"));
                            } else {
                                self.reason = Some(match sr {
                                    "end_turn" | "stop_sequence" => FinishReason::Stop,
                                    "tool_use" => FinishReason::ToolCalls,
                                    "max_tokens" => FinishReason::MaxTokens,
                                    other => {
                                        return Err(LlmError::new(
                                            format!("unsupported stop reason {other:?}"),
                                            "MALFORMED_RESPONSE",
                                        ));
                                    }
                                });
                            }
                        }
                        if let Some(u) = ev.get("usage") {
                            update_usage(&mut self.usage, u);
                        }
                    }
                    "message_stop" => {
                        self.usage.total_tokens = Some(
                            self.usage.input_tokens
                                + self.usage.output_tokens
                                + self.usage.cache_read_tokens.unwrap_or(0)
                                + self.usage.cache_write_tokens.unwrap_or(0),
                        );
                        if let Some(refused) = self.refused.take() {
                            return Err(refused);
                        }
                        let reason = self.reason.clone().ok_or_else(|| {
                            LlmError::new(
                                "message_stop without stop reason",
                                "MALFORMED_RESPONSE",
                            )
                        })?;
                        if self.blocks.values().any(|b| !b.closed) {
                            return Err(LlmError::new(
                                "message_stop with unclosed blocks",
                                "MALFORMED_RESPONSE",
                            ));
                        }
                        if self.blocks.is_empty() && matches!(reason, FinishReason::Stop) {
                            return Err(LlmError::new(
                                "DeepSeek Messages returned no content",
                                "EMPTY_RESPONSE",
                            ));
                        }
                        if !matches!(reason, FinishReason::MaxTokens) {
                            for b in self.blocks.values() {
                                if b.kind == ContentBlockType::ToolCall {
                                    let args = if b.tool_json.is_empty() {
                                        "{}"
                                    } else {
                                        b.tool_json.as_str()
                                    };
                                    let parsed: Value = serde_json::from_str(args).map_err(|_| {
                                        LlmError::new(
                                            "tool input is invalid JSON",
                                            "MALFORMED_RESPONSE",
                                        )
                                    })?;
                                    if !parsed.is_object() {
                                        return Err(LlmError::new(
                                            "tool input must be a JSON object",
                                            "MALFORMED_RESPONSE",
                                        ));
                                    }
                                }
                            }
                        }

                        let replay_blocks: Vec<Value> = self
                            .order
                            .iter()
                            .filter_map(|w| self.blocks.get(w))
                            .map(|b| match b.kind {
                                ContentBlockType::Text => json!({ "type": "text" }),
                                ContentBlockType::ToolCall => json!({ "type": "tool-call" }),
                                ContentBlockType::Reasoning => {
                                    let mut obj = json!({ "type": "reasoning" });
                                    if let Some(ref sig) = b.signature {
                                        obj["signature"] = json!(sig);
                                    }
                                    obj
                                }
                                _ => json!({}),
                            })
                            .collect();

                        out.push(StreamChunk::Usage {
                            usage: self.usage.clone(),
                        });
                        out.push(StreamChunk::Finish {
                            reason,
                            replay_state: Some(ReplayEnvelope {
                                response: json!({
                                    "kind": "deepseek-messages",
                                    "version": 1,
                                    "model": self.model,
                                }),
                                blocks: Some(replay_blocks),
                            }),
                        });
                        self.finished = true;
                        return Ok((out, true));
                    }
                    _ => unreachable!(),
                }
            }
            _ => {}
        }
        Ok((out, false))
    }
}

fn update_usage(usage: &mut TokenUsage, raw: &Value) {
    if let Some(v) = raw.get("input_tokens").and_then(|v| v.as_u64()) {
        usage.input_tokens = v;
    }
    if let Some(v) = raw.get("output_tokens").and_then(|v| v.as_u64()) {
        usage.output_tokens = v;
    }
    if let Some(v) = raw.get("cache_read_input_tokens").and_then(|v| v.as_u64()) {
        usage.cache_read_tokens = Some(v);
    }
    if let Some(v) = raw.get("cache_creation_input_tokens").and_then(|v| v.as_u64()) {
        usage.cache_write_tokens = Some(v);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;

    #[tokio::test]
    async fn utf8_multibyte_split_across_chunks_and_crlf_delimiters() {
        // Split a 3-byte Chinese character '好' (0xE5 0xA5 0xBD) across two TCP chunks,
        // and mix \r\n\r\n with \n\n delimiters.
        let part1 = b": ping\r\n\r\nevent: message_start\r\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\r\n\r\n";
        let part2_prefix = b"data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"\xE5\xA5";
        let part3_suffix = b"\xBD\"}}\r\n\r\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\ndata: {\"type\":\"message_stop\"}\n\n";

        let raw_chunks: Vec<Result<Bytes, LlmError>> = vec![
            Ok(Bytes::from_static(part1)),
            Ok(Bytes::from_static(part2_prefix)),
            Ok(Bytes::from_static(part3_suffix)),
        ];
        let s = translate_sse_stream(
            stream::iter(raw_chunks),
            "deepseek-flash".into(),
            CancellationToken::new(),
            5_000,
        );
        let collected: Vec<StreamChunk> = s.map(|r| r.unwrap()).collect().await;
        assert!(collected.iter().any(|c| matches!(c, StreamChunk::TextDelta { text, .. } if text == "好")));
        assert!(collected.iter().any(|c| matches!(c, StreamChunk::Finish { reason: FinishReason::Stop, .. })));
    }
}
