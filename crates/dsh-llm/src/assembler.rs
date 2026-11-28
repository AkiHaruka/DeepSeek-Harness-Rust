//! Incremental chunk-to-message assembler aligned with `@deepseek-ai/dsh-llm/assembler`.

use std::collections::HashMap;

use dsh_util::ToolCallId;

use crate::message::{create_assistant_message, AssistantMessage};
use crate::types::{
    ContentBlock, ContentBlockType, FinishReason, ReplayEnvelope, StreamChunk, TokenUsage,
};

struct PartialBlock {
    block_type: ContentBlockType,
    text: String,
    tool_call_id: Option<ToolCallId>,
    tool_call_name: Option<String>,
    tool_call_arguments: String,
    block: Option<ContentBlock>,
}

pub struct BlockAssembler {
    partials: HashMap<usize, PartialBlock>,
    order: Vec<usize>,
    usage: Option<TokenUsage>,
    finish: Option<FinishReason>,
    replay_state: Option<ReplayEnvelope>,
}

impl Default for BlockAssembler {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockAssembler {
    pub fn new() -> Self {
        Self {
            partials: HashMap::new(),
            order: Vec::new(),
            usage: None,
            finish: None,
            replay_state: None,
        }
    }

    pub fn push(&mut self, chunk: &StreamChunk) {
        match chunk {
            StreamChunk::BlockStart { index, block_type } => {
                if !self.partials.contains_key(index) {
                    self.order.push(*index);
                    self.partials.insert(
                        *index,
                        PartialBlock {
                            block_type: *block_type,
                            text: String::new(),
                            tool_call_id: None,
                            tool_call_name: None,
                            tool_call_arguments: String::new(),
                            block: None,
                        },
                    );
                }
            }
            StreamChunk::TextDelta { index, text } => {
                let p = self.ensure(*index, ContentBlockType::Text);
                if p.block.is_none() {
                    p.text.push_str(text);
                }
            }
            StreamChunk::ReasoningDelta { index, text } => {
                let p = self.ensure(*index, ContentBlockType::Reasoning);
                if p.block.is_none() {
                    p.text.push_str(text);
                }
            }
            StreamChunk::ToolCallDelta {
                index,
                id,
                name,
                arguments_delta,
            } => {
                let p = self.ensure(*index, ContentBlockType::ToolCall);
                if p.block.is_none() {
                    p.tool_call_id = Some(id.clone());
                    if let Some(n) = name {
                        p.tool_call_name = Some(n.clone());
                    }
                    p.tool_call_arguments.push_str(arguments_delta);
                }
            }
            StreamChunk::BlockEnd { index, block } => {
                let bt = match block {
                    ContentBlock::Text { .. } => ContentBlockType::Text,
                    ContentBlock::Reasoning { .. } => ContentBlockType::Reasoning,
                    ContentBlock::ToolCall { .. } => ContentBlockType::ToolCall,
                    ContentBlock::ToolAddition { .. } => ContentBlockType::ToolAddition,
                    ContentBlock::ToolRemoval { .. } => ContentBlockType::ToolRemoval,
                    ContentBlock::Image { .. } => ContentBlockType::Image,
                    ContentBlock::File { .. } | ContentBlock::Other(_) => ContentBlockType::File,
                };
                let p = self.ensure(*index, bt);
                if p.block.is_none() {
                    p.block = Some(block.clone());
                }
            }
            StreamChunk::Usage { usage } => {
                self.usage = Some(usage.clone());
            }
            StreamChunk::Finish {
                reason,
                replay_state,
            } => {
                self.finish = Some(reason.clone());
                self.replay_state = replay_state.clone();
            }
        }
    }

    fn ensure(&mut self, index: usize, block_type: ContentBlockType) -> &mut PartialBlock {
        if !self.partials.contains_key(&index) {
            self.order.push(index);
            self.partials.insert(
                index,
                PartialBlock {
                    block_type,
                    text: String::new(),
                    tool_call_id: None,
                    tool_call_name: None,
                    tool_call_arguments: String::new(),
                    block: None,
                },
            );
        }
        self.partials.get_mut(&index).expect("inserted")
    }

    fn assemble(p: &PartialBlock, index: usize) -> Option<ContentBlock> {
        if let Some(ref b) = p.block {
            return Some(b.clone());
        }
        match p.block_type {
            ContentBlockType::Text => Some(ContentBlock::Text {
                text: p.text.clone(),
            }),
            ContentBlockType::Reasoning => Some(ContentBlock::Reasoning {
                text: p.text.clone(),
            }),
            ContentBlockType::ToolCall => Some(ContentBlock::ToolCall {
                id: p
                    .tool_call_id
                    .clone()
                    .unwrap_or_else(|| ToolCallId::new(format!("call-{index}"))),
                name: p.tool_call_name.clone().unwrap_or_default(),
                arguments: p.tool_call_arguments.clone(),
            }),
            _ => None,
        }
    }

    fn assembled(&self) -> (Vec<ContentBlock>, Option<ReplayEnvelope>) {
        let all: Vec<ContentBlock> = self
            .order
            .iter()
            .filter_map(|idx| self.partials.get(idx).and_then(|p| Self::assemble(p, *idx)))
            .collect();

        let is_max_tokens = matches!(self.finish, Some(FinishReason::MaxTokens));
        let mut blocks = Vec::with_capacity(all.len());
        let mut kept = Vec::with_capacity(all.len());
        for b in all {
            let keep = !is_max_tokens || !matches!(b, ContentBlock::ToolCall { .. });
            kept.push(keep);
            if keep {
                blocks.push(b);
            }
        }

        let replay = match &self.replay_state {
            None => None,
            Some(env) => match &env.blocks {
                None => Some(env.clone()),
                Some(rb) if rb.len() != kept.len() => None,
                Some(rb) => Some(ReplayEnvelope {
                    response: env.response.clone(),
                    blocks: Some(
                        rb.iter()
                            .zip(kept.iter())
                            .filter_map(|(v, &k)| if k { Some(v.clone()) } else { None })
                            .collect(),
                    ),
                }),
            },
        };

        (blocks, replay)
    }

    pub fn blocks(&self) -> Vec<ContentBlock> {
        self.assembled().0
    }

    pub fn interrupted_blocks(&self) -> Vec<ContentBlock> {
        self.order
            .iter()
            .filter_map(|idx| {
                let p = self.partials.get(idx)?;
                match p.block_type {
                    ContentBlockType::Text | ContentBlockType::Reasoning => {
                        let b = Self::assemble(p, *idx)?;
                        match &b {
                            ContentBlock::Text { text } | ContentBlock::Reasoning { text }
                                if !text.trim().is_empty() =>
                            {
                                Some(b)
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                }
            })
            .collect()
    }

    pub fn usage(&self) -> Option<&TokenUsage> {
        self.usage.as_ref()
    }

    pub fn finish(&self) -> FinishReason {
        self.finish.clone().unwrap_or(FinishReason::Stop)
    }

    pub fn message(&self, provider: &str, model: &str) -> AssistantMessage {
        let (blocks, replay) = self.assembled();
        let replay_val = replay.and_then(|r| serde_json::to_value(r).ok());
        create_assistant_message(blocks, provider, model, replay_val)
    }
}
