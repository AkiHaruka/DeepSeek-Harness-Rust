//! Strict SSE framing and Anthropic/DeepSeek Messages stream translation.

use std::collections::HashMap;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use bytes::Bytes;
use dsh_llm::types::ContentBlockType;
use dsh_llm::{ContentBlock, FinishReason, LlmError, ReplayEnvelope, StreamChunk, TokenUsage};
use dsh_util::ToolCallId;
use futures::{Stream, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::transport::provider_error;

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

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
    initial_arguments: String,
    tool_json: String,
    signature: Option<String>,
    closed: bool,
}

impl OpenBlock {
    fn arguments(&self) -> String {
        if self.tool_json.is_empty() {
            self.initial_arguments.clone()
        } else {
            self.tool_json.clone()
        }
    }
}

struct EventOutput {
    chunks: Vec<StreamChunk>,
    done: bool,
    error: Option<LlmError>,
}

impl EventOutput {
    fn next() -> Self {
        Self {
            chunks: Vec::new(),
            done: false,
            error: None,
        }
    }

    fn terminal(chunks: Vec<StreamChunk>, error: Option<LlmError>) -> Self {
        Self {
            chunks,
            done: true,
            error,
        }
    }
}

fn malformed(detail: impl std::fmt::Display) -> LlmError {
    LlmError::new(
        format!("DeepSeek Messages stream: {detail}"),
        "MALFORMED_RESPONSE",
    )
}

fn object(value: &Value) -> Result<&serde_json::Map<String, Value>, LlmError> {
    value
        .as_object()
        .ok_or_else(|| malformed("expected a JSON object"))
}

fn string(value: &Value) -> Result<&str, LlmError> {
    value
        .as_str()
        .ok_or_else(|| malformed("expected a string field"))
}

fn index_of(event: &serde_json::Map<String, Value>) -> Result<usize, LlmError> {
    let value = event
        .get("index")
        .and_then(Value::as_u64)
        .filter(|value| *value <= MAX_SAFE_INTEGER);
    usize::try_from(value.ok_or_else(|| malformed("invalid block index"))?)
        .map_err(|_| malformed("invalid block index"))
}

fn update_usage(usage: &mut TokenUsage, raw: &Value) -> Result<(), LlmError> {
    let fields = object(raw)?;
    for (wire, local) in [
        ("input_tokens", "input"),
        ("output_tokens", "output"),
        ("cache_read_input_tokens", "cache_read"),
        ("cache_creation_input_tokens", "cache_write"),
    ] {
        let Some(value) = fields.get(wire) else {
            continue;
        };
        let value = value
            .as_u64()
            .filter(|value| *value <= MAX_SAFE_INTEGER)
            .ok_or_else(|| malformed(format!("invalid {wire}")))?;
        match local {
            "input" => usage.input_tokens = value,
            "output" => usage.output_tokens = value,
            "cache_read" => usage.cache_read_tokens = Some(value),
            "cache_write" => usage.cache_write_tokens = Some(value),
            _ => unreachable!(),
        }
    }
    Ok(())
}

fn find_sse_boundary(buf: &[u8]) -> Option<(usize, usize)> {
    let candidates = [
        (buf.windows(2).position(|window| window == b"\n\n"), 2),
        (buf.windows(2).position(|window| window == b"\r\r"), 2),
        (buf.windows(4).position(|window| window == b"\r\n\r\n"), 4),
        (buf.windows(3).position(|window| window == b"\r\n\n"), 3),
        (buf.windows(3).position(|window| window == b"\n\r\n"), 3),
    ];
    candidates
        .into_iter()
        .filter_map(|(position, length)| position.map(|position| (position, length)))
        .min_by_key(|(position, _)| *position)
}

fn extract_sse_frame(frame: &str) -> Option<(Option<String>, String)> {
    let frame = frame.strip_prefix('\u{feff}').unwrap_or(frame);
    let mut event_name = None;
    let mut data_lines = Vec::new();
    for line in frame.split(['\n', '\r']) {
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event_name = Some(value.to_string()),
            "data" => data_lines.push(value),
            _ => {}
        }
    }
    (!data_lines.is_empty()).then(|| (event_name, data_lines.join("\n")))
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
        let mut buf = Vec::new();
        let mut state = Translator::new(model);
        let timeout = Duration::from_millis(idle_timeout_ms.max(1));
        let mut idle_deadline = tokio::time::Instant::now() + timeout;
        loop {
            let next = tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = tx.send(Err(LlmError::new("DeepSeek Messages request aborted", "ABORTED"))).await;
                    return;
                }
                _ = tokio::time::sleep_until(idle_deadline) => {
                    let _ = tx.send(Err(LlmError::new("DeepSeek Messages stream idle timeout", "TIMEOUT"))).await;
                    return;
                }
                result = byte_stream.next() => result,
            };
            match next {
                Some(Ok(bytes)) => {
                    buf.extend_from_slice(&bytes);
                    while let Some((position, length)) = find_sse_boundary(&buf) {
                        idle_deadline = tokio::time::Instant::now() + timeout;
                        let frame = buf[..position].to_vec();
                        buf.drain(..position + length);
                        let frame = match std::str::from_utf8(&frame) {
                            Ok(frame) => frame,
                            Err(_) => {
                                let _ = tx
                                    .send(Err(malformed("SSE frame contains invalid UTF-8")))
                                    .await;
                                return;
                            }
                        };
                        let Some((event_name, data)) = extract_sse_frame(frame) else {
                            continue;
                        };
                        match state.handle_event(event_name.as_deref(), &data) {
                            Ok(output) => {
                                for chunk in output.chunks {
                                    if tx.send(Ok(chunk)).await.is_err() {
                                        return;
                                    }
                                }
                                if let Some(error) = output.error {
                                    let _ = tx.send(Err(error)).await;
                                    return;
                                }
                                if output.done {
                                    return;
                                }
                            }
                            Err(error) => {
                                let _ = tx.send(Err(error)).await;
                                return;
                            }
                        }
                    }
                }
                Some(Err(error)) => {
                    let _ = tx.send(Err(error)).await;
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
    ) -> Result<EventOutput, LlmError> {
        let value: Value =
            serde_json::from_str(raw).map_err(|_| malformed("SSE contains invalid JSON"))?;
        let event = object(&value)?;
        let event_type = string(event.get("type").unwrap_or(&Value::Null))?;
        if sse_event.is_some_and(|name| name != event_type) {
            return Err(malformed("SSE event type mismatch"));
        }
        if event_type == "error" {
            return Err(provider_error(&value, None, None));
        }
        let mut output = EventOutput::next();
        match event_type {
            "message_start" => {
                if self.started {
                    return Err(malformed("duplicate message_start"));
                }
                let message = object(event.get("message").unwrap_or(&Value::Null))?;
                update_usage(
                    &mut self.usage,
                    message.get("usage").unwrap_or(&Value::Null),
                )?;
                self.started = true;
            }
            "content_block_start"
            | "content_block_delta"
            | "content_block_stop"
            | "message_delta"
            | "message_stop" => {
                if !self.started {
                    return Err(malformed("event precedes message_start"));
                }
                match event_type {
                    "content_block_start" => self.start_block(event, &mut output)?,
                    "content_block_delta" => self.block_delta(event, &mut output)?,
                    "content_block_stop" => self.stop_block(event, &mut output)?,
                    "message_delta" => self.message_delta(event)?,
                    "message_stop" => return self.message_stop(),
                    _ => unreachable!(),
                }
            }
            _ => {}
        }
        Ok(output)
    }

    fn start_block(
        &mut self,
        event: &serde_json::Map<String, Value>,
        output: &mut EventOutput,
    ) -> Result<(), LlmError> {
        let wire_index = index_of(event)?;
        if self.blocks.contains_key(&wire_index) || self.reason.is_some() {
            return Err(malformed(
                "block starts after settlement or repeats an index",
            ));
        }
        let block = object(event.get("content_block").unwrap_or(&Value::Null))?;
        let block_type = string(block.get("type").unwrap_or(&Value::Null))?;
        let local_index = self.order.len();
        self.order.push(wire_index);
        let open = match block_type {
            "text" => {
                let text = string(block.get("text").unwrap_or(&Value::Null))?.to_string();
                output.chunks.push(StreamChunk::BlockStart {
                    index: local_index,
                    block_type: ContentBlockType::Text,
                });
                if !text.is_empty() {
                    output.chunks.push(StreamChunk::TextDelta {
                        index: local_index,
                        text: text.clone(),
                    });
                }
                OpenBlock {
                    index: local_index,
                    kind: ContentBlockType::Text,
                    text,
                    tool_id: None,
                    tool_name: None,
                    initial_arguments: String::new(),
                    tool_json: String::new(),
                    signature: None,
                    closed: false,
                }
            }
            "thinking" => {
                let text = string(block.get("thinking").unwrap_or(&Value::Null))?.to_string();
                let signature = block
                    .get("signature")
                    .map(string)
                    .transpose()?
                    .map(str::to_string);
                output.chunks.push(StreamChunk::BlockStart {
                    index: local_index,
                    block_type: ContentBlockType::Reasoning,
                });
                if !text.is_empty() {
                    output.chunks.push(StreamChunk::ReasoningDelta {
                        index: local_index,
                        text: text.clone(),
                    });
                }
                OpenBlock {
                    index: local_index,
                    kind: ContentBlockType::Reasoning,
                    text,
                    tool_id: None,
                    tool_name: None,
                    initial_arguments: String::new(),
                    tool_json: String::new(),
                    signature,
                    closed: false,
                }
            }
            "tool_use" => {
                let id = string(block.get("id").unwrap_or(&Value::Null))?;
                let name = string(block.get("name").unwrap_or(&Value::Null))?;
                if id.is_empty() || name.is_empty() {
                    return Err(malformed("empty tool identity"));
                }
                let input = object(block.get("input").unwrap_or(&Value::Null))?;
                let initial_arguments = serde_json::to_string(input)
                    .map_err(|_| malformed("tool input is not serializable"))?;
                let id = ToolCallId::new(id);
                output.chunks.push(StreamChunk::BlockStart {
                    index: local_index,
                    block_type: ContentBlockType::ToolCall,
                });
                output.chunks.push(StreamChunk::ToolCallDelta {
                    index: local_index,
                    id: id.clone(),
                    name: Some(name.into()),
                    arguments_delta: String::new(),
                });
                OpenBlock {
                    index: local_index,
                    kind: ContentBlockType::ToolCall,
                    text: String::new(),
                    tool_id: Some(id),
                    tool_name: Some(name.into()),
                    initial_arguments,
                    tool_json: String::new(),
                    signature: None,
                    closed: false,
                }
            }
            other => {
                return Err(LlmError::new(
                    format!("DeepSeek Messages does not support response block {other}"),
                    "UNSUPPORTED_CONTENT",
                ));
            }
        };
        self.blocks.insert(wire_index, open);
        Ok(())
    }

    fn block_delta(
        &mut self,
        event: &serde_json::Map<String, Value>,
        output: &mut EventOutput,
    ) -> Result<(), LlmError> {
        let wire_index = index_of(event)?;
        let block = self
            .blocks
            .get_mut(&wire_index)
            .ok_or_else(|| malformed("delta without an open block"))?;
        if block.closed {
            return Err(malformed("delta/stop without an open block"));
        }
        let delta = object(event.get("delta").unwrap_or(&Value::Null))?;
        let delta_type = string(delta.get("type").unwrap_or(&Value::Null))?;
        match delta_type {
            "text_delta" if block.kind == ContentBlockType::Text => {
                let text = string(delta.get("text").unwrap_or(&Value::Null))?;
                block.text.push_str(text);
                output.chunks.push(StreamChunk::TextDelta {
                    index: block.index,
                    text: text.into(),
                });
            }
            "thinking_delta" if block.kind == ContentBlockType::Reasoning => {
                let text = string(delta.get("thinking").unwrap_or(&Value::Null))?;
                block.text.push_str(text);
                output.chunks.push(StreamChunk::ReasoningDelta {
                    index: block.index,
                    text: text.into(),
                });
            }
            "signature_delta" if block.kind == ContentBlockType::Reasoning => {
                let signature = string(delta.get("signature").unwrap_or(&Value::Null))?;
                block
                    .signature
                    .get_or_insert_with(String::new)
                    .push_str(signature);
            }
            "input_json_delta" if block.kind == ContentBlockType::ToolCall => {
                let partial = string(delta.get("partial_json").unwrap_or(&Value::Null))?;
                block.tool_json.push_str(partial);
                if let Some(id) = &block.tool_id {
                    output.chunks.push(StreamChunk::ToolCallDelta {
                        index: block.index,
                        id: id.clone(),
                        name: None,
                        arguments_delta: partial.into(),
                    });
                }
            }
            other => {
                return Err(malformed(format!(
                    "unsupported delta {other} for {:?}",
                    block.kind
                )));
            }
        }
        Ok(())
    }

    fn stop_block(
        &mut self,
        event: &serde_json::Map<String, Value>,
        output: &mut EventOutput,
    ) -> Result<(), LlmError> {
        let wire_index = index_of(event)?;
        let block = self
            .blocks
            .get_mut(&wire_index)
            .ok_or_else(|| malformed("delta/stop without an open block"))?;
        if block.closed {
            return Err(malformed("delta/stop without an open block"));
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
                arguments: block.arguments(),
            },
            _ => unreachable!(),
        };
        output.chunks.push(StreamChunk::BlockEnd {
            index: block.index,
            block: content,
        });
        Ok(())
    }

    fn message_delta(&mut self, event: &serde_json::Map<String, Value>) -> Result<(), LlmError> {
        let delta = object(event.get("delta").unwrap_or(&Value::Null))?;
        if let Some(stop_reason) = delta.get("stop_reason").filter(|value| !value.is_null()) {
            let stop_reason = string(stop_reason)?;
            if stop_reason == "refusal" {
                let explanation = delta
                    .get("stop_details")
                    .and_then(|details| details.get("explanation"))
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty());
                let message = match explanation {
                    Some(explanation) => format!(
                        "DeepSeek refused to answer under its content safety review: {explanation}"
                    ),
                    None => "DeepSeek refused to answer under its content safety review".into(),
                };
                self.refused = Some(LlmError::new(message, "CONTENT_REFUSED"));
            } else {
                self.reason = Some(match stop_reason {
                    "end_turn" | "stop_sequence" => FinishReason::Stop,
                    "tool_use" => FinishReason::ToolCalls,
                    "max_tokens" => FinishReason::MaxTokens,
                    other => return Err(malformed(format!("unsupported stop reason {other}"))),
                });
            }
        }
        if let Some(usage) = event.get("usage") {
            update_usage(&mut self.usage, usage)?;
        }
        Ok(())
    }

    fn message_stop(&mut self) -> Result<EventOutput, LlmError> {
        self.usage.total_tokens = Some(
            self.usage
                .input_tokens
                .saturating_add(self.usage.output_tokens)
                .saturating_add(self.usage.cache_read_tokens.unwrap_or(0))
                .saturating_add(self.usage.cache_write_tokens.unwrap_or(0)),
        );
        if let Some(refused) = self.refused.take() {
            self.finished = true;
            return Ok(EventOutput::terminal(
                vec![StreamChunk::Usage {
                    usage: self.usage.clone(),
                }],
                Some(refused),
            ));
        }
        let reason = self
            .reason
            .clone()
            .ok_or_else(|| malformed("message_stop without settled blocks and stop reason"))?;
        if self.blocks.values().any(|block| !block.closed) {
            return Err(malformed(
                "message_stop without settled blocks and stop reason",
            ));
        }
        if self.blocks.is_empty() && reason == FinishReason::Stop {
            return Err(LlmError::new(
                "DeepSeek Messages returned no content",
                "EMPTY_RESPONSE",
            ));
        }
        if reason != FinishReason::MaxTokens {
            for block in self
                .blocks
                .values()
                .filter(|block| block.kind == ContentBlockType::ToolCall)
            {
                let parsed: Value = serde_json::from_str(&block.arguments())
                    .map_err(|_| malformed("tool input is invalid JSON"))?;
                if !parsed.is_object() {
                    return Err(malformed("tool input is invalid JSON"));
                }
            }
        }
        let replay_blocks = self
            .order
            .iter()
            .filter_map(|index| self.blocks.get(index))
            .map(|block| match block.kind {
                ContentBlockType::Text => json!({ "type": "text" }),
                ContentBlockType::ToolCall => json!({ "type": "tool-call" }),
                ContentBlockType::Reasoning => {
                    let mut value = json!({ "type": "reasoning" });
                    if let Some(signature) = &block.signature {
                        value["signature"] = json!(signature);
                    }
                    value
                }
                _ => json!({}),
            })
            .collect::<Vec<_>>();
        let chunks = vec![
            StreamChunk::Usage {
                usage: self.usage.clone(),
            },
            StreamChunk::Finish {
                reason,
                replay_state: Some(ReplayEnvelope {
                    response: json!({ "kind": "deepseek-messages", "version": 1, "model": self.model }),
                    blocks: Some(replay_blocks),
                }),
            },
        ];
        self.finished = true;
        Ok(EventOutput::terminal(chunks, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;
    use serde_json::json;

    fn frame(value: Value) -> String {
        format!("data: {}\n\n", value)
    }

    async fn collect(input: &[u8]) -> (Vec<StreamChunk>, Option<LlmError>) {
        let mut stream = translate_sse_stream(
            stream::iter(vec![Ok(Bytes::copy_from_slice(input))]),
            "deepseek-flash".into(),
            CancellationToken::new(),
            5_000,
        );
        let mut chunks = Vec::new();
        let mut error = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(chunk) => chunks.push(chunk),
                Err(value) => {
                    error = Some(value);
                    break;
                }
            }
        }
        (chunks, error)
    }

    fn start() -> String {
        frame(
            json!({ "type": "message_start", "message": { "usage": { "input_tokens": 12, "output_tokens": 1 } } }),
        )
    }

    fn end(reason: &str) -> String {
        format!(
            "{}{}",
            frame(
                json!({ "type": "message_delta", "delta": { "stop_reason": reason }, "usage": { "output_tokens": 5 } })
            ),
            frame(json!({ "type": "message_stop" }))
        )
    }

    #[tokio::test]
    async fn refusal_emits_usage_before_error() {
        let input = format!(
            "{}{}{}",
            start(),
            frame(
                json!({ "type": "message_delta", "delta": { "stop_reason": "refusal", "stop_details": { "explanation": "blocked image" } }, "usage": { "output_tokens": 5 } })
            ),
            frame(json!({ "type": "message_stop" }))
        );
        let (chunks, error) = collect(input.as_bytes()).await;
        assert_eq!(
            chunks.last().unwrap(),
            &StreamChunk::Usage {
                usage: TokenUsage {
                    input_tokens: 12,
                    output_tokens: 5,
                    total_tokens: Some(17),
                    ..TokenUsage::default()
                }
            }
        );
        assert_eq!(error.unwrap().code, "CONTENT_REFUSED");
    }

    #[tokio::test]
    async fn initial_tool_input_is_replaced_by_json_deltas() {
        let input = format!(
            "{}{}{}{}{}",
            start(),
            frame(
                json!({ "type": "content_block_start", "index": 4, "content_block": { "type": "tool_use", "id": "call-1", "name": "read", "input": { "initial": true } } })
            ),
            frame(
                json!({ "type": "content_block_delta", "index": 4, "delta": { "type": "input_json_delta", "partial_json": "{\"path\":\"a\"}" } })
            ),
            frame(json!({ "type": "content_block_stop", "index": 4 })),
            end("tool_use")
        );
        let (chunks, error) = collect(input.as_bytes()).await;
        assert!(error.is_none());
        let block = chunks
            .iter()
            .find_map(|chunk| match chunk {
                StreamChunk::BlockEnd { block, .. } => Some(block),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            block,
            &ContentBlock::ToolCall {
                id: ToolCallId::new("call-1"),
                name: "read".into(),
                arguments: "{\"path\":\"a\"}".into()
            }
        );
    }

    #[tokio::test]
    async fn rejects_missing_required_strings_and_invalid_usage() {
        let input = format!(
            "{}{}",
            start(),
            frame(
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": 2 } })
            )
        );
        assert_eq!(
            collect(input.as_bytes()).await.1.unwrap().code,
            "MALFORMED_RESPONSE"
        );
        let input = format!(
            "{}{}",
            start(),
            frame(json!({ "type": "message_delta", "delta": {}, "usage": { "input_tokens": -1 } }))
        );
        assert_eq!(
            collect(input.as_bytes()).await.1.unwrap().code,
            "MALFORMED_RESPONSE"
        );
    }

    #[tokio::test]
    async fn supports_bom_cr_only_and_multiline_data() {
        let input = "\u{feff}data: {\"type\":\"message_start\",\rdata: \"message\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\r\r";
        let (_, error) = collect(input.as_bytes()).await;
        assert_eq!(error.unwrap().code, "STREAM_CLOSED");
    }

    #[tokio::test]
    async fn in_band_quota_error_uses_shared_classifier() {
        let input =
            frame(json!({ "type": "error", "error": { "message": "insufficient balance" } }));
        assert_eq!(collect(input.as_bytes()).await.1.unwrap().code, "QUOTA");
    }

    #[tokio::test]
    async fn premature_eof_is_stream_closed() {
        let input = format!(
            "{}{}",
            start(),
            frame(
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "partial" } })
            )
        );
        assert_eq!(
            collect(input.as_bytes()).await.1.unwrap().code,
            "STREAM_CLOSED"
        );
    }

    #[tokio::test]
    async fn utf8_multibyte_split_across_chunks_and_crlf_delimiters() {
        let mut input = Vec::new();
        input.extend_from_slice(b": ping\r\n\r\n");
        input.extend_from_slice(start().as_bytes());
        let event = json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }).to_string();
        let delta = json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "好" } }).to_string();
        let bytes = format!("data: {}\r\n\r\ndata: {}\r\n\r\n", event, delta).into_bytes();
        let split = bytes
            .windows(2)
            .position(|window| window == b"\xe5\xa5")
            .unwrap()
            + 1;
        input.extend_from_slice(&bytes[..split]);
        let first_chunk = Bytes::from(input);
        let mut second_chunk = Vec::new();
        second_chunk.extend_from_slice(&bytes[split..]);
        second_chunk.extend_from_slice(
            format!(
                "data: {}\r\n\r\n{}",
                json!({ "type": "content_block_stop", "index": 0 }),
                end("end_turn")
            )
            .as_bytes(),
        );
        let stream = translate_sse_stream(
            stream::iter(vec![Ok(first_chunk), Ok(Bytes::from(second_chunk))]),
            "deepseek-flash".into(),
            CancellationToken::new(),
            5_000,
        );
        let chunks: Vec<StreamChunk> = stream.map(|item| item.unwrap()).collect().await;
        assert!(
            chunks
                .iter()
                .any(|chunk| matches!(chunk, StreamChunk::TextDelta { text, .. } if text == "好"))
        );
        assert!(chunks.iter().any(|chunk| matches!(
            chunk,
            StreamChunk::Finish {
                reason: FinishReason::Stop,
                ..
            }
        )));
    }
}
