//! Lossless compact representation of one model-stream attempt
//! aligned with `@deepseek-ai/dsh-llm/assistant-stream`.

use dsh_util::ToolCallId;
use serde::{Deserialize, Serialize};

use crate::types::StreamChunk;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimedStreamChunk {
    pub time: u64,
    pub chunk: StreamChunk,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum AssistantStreamRecord {
    TextChunks {
        time0: u64,
        index: usize,
        dt: Vec<i64>,
        texts: Vec<String>,
    },
    ReasoningChunks {
        time0: u64,
        index: usize,
        dt: Vec<i64>,
        texts: Vec<String>,
    },
    ToolCallChunks {
        time0: u64,
        index: usize,
        dt: Vec<i64>,
        id: ToolCallId,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        args: Vec<String>,
    },
    Chunk {
        time: u64,
        chunk: StreamChunk,
    },
}

enum MutableRecord {
    Text {
        time0: u64,
        index: usize,
        dt: Vec<i64>,
        texts: Vec<String>,
        last_time: u64,
    },
    Reasoning {
        time0: u64,
        index: usize,
        dt: Vec<i64>,
        texts: Vec<String>,
        last_time: u64,
    },
    ToolCall {
        time0: u64,
        index: usize,
        dt: Vec<i64>,
        id: ToolCallId,
        name: Option<String>,
        args: Vec<String>,
        last_time: u64,
    },
    Raw {
        time: u64,
        chunk: StreamChunk,
    },
}

#[derive(Default)]
pub struct AssistantStreamAccumulator {
    records: Vec<MutableRecord>,
}

impl AssistantStreamAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, time: u64, chunk: StreamChunk) -> TimedStreamChunk {
        let timed = TimedStreamChunk {
            time,
            chunk: chunk.clone(),
        };
        match chunk {
            StreamChunk::TextDelta { index, text } => {
                if let Some(MutableRecord::Text {
                    index: prev_idx,
                    dt,
                    texts,
                    last_time,
                    ..
                }) = self.records.last_mut()
                    && *prev_idx == index {
                        dt.push(time as i64 - *last_time as i64);
                        texts.push(text);
                        *last_time = time;
                        return timed;
                    }
                self.records.push(MutableRecord::Text {
                    time0: time,
                    index,
                    dt: Vec::new(),
                    texts: vec![text],
                    last_time: time,
                });
            }
            StreamChunk::ReasoningDelta { index, text } => {
                if let Some(MutableRecord::Reasoning {
                    index: prev_idx,
                    dt,
                    texts,
                    last_time,
                    ..
                }) = self.records.last_mut()
                    && *prev_idx == index {
                        dt.push(time as i64 - *last_time as i64);
                        texts.push(text);
                        *last_time = time;
                        return timed;
                    }
                self.records.push(MutableRecord::Reasoning {
                    time0: time,
                    index,
                    dt: Vec::new(),
                    texts: vec![text],
                    last_time: time,
                });
            }
            StreamChunk::ToolCallDelta {
                index,
                id,
                name,
                arguments_delta,
            } => {
                if id.as_str().is_empty() || name.as_deref() == Some("") {
                    self.records.push(MutableRecord::Raw {
                        time,
                        chunk: StreamChunk::ToolCallDelta {
                            index,
                            id,
                            name,
                            arguments_delta,
                        },
                    });
                    return timed;
                }
                if let Some(MutableRecord::ToolCall {
                    index: prev_idx,
                    id: prev_id,
                    name: prev_name,
                    dt,
                    args,
                    last_time,
                    ..
                }) = self.records.last_mut()
                    && *prev_idx == index && *prev_id == id && *prev_name == name {
                        dt.push(time as i64 - *last_time as i64);
                        args.push(arguments_delta);
                        *last_time = time;
                        return timed;
                    }
                self.records.push(MutableRecord::ToolCall {
                    time0: time,
                    index,
                    dt: Vec::new(),
                    id,
                    name,
                    args: vec![arguments_delta],
                    last_time: time,
                });
            }
            other => {
                self.records.push(MutableRecord::Raw { time, chunk: other });
            }
        }
        timed
    }

    pub fn snapshot(&self) -> Vec<AssistantStreamRecord> {
        self.records
            .iter()
            .map(|r| match r {
                MutableRecord::Text {
                    time0,
                    index,
                    dt,
                    texts,
                    ..
                } => AssistantStreamRecord::TextChunks {
                    time0: *time0,
                    index: *index,
                    dt: dt.clone(),
                    texts: texts.clone(),
                },
                MutableRecord::Reasoning {
                    time0,
                    index,
                    dt,
                    texts,
                    ..
                } => AssistantStreamRecord::ReasoningChunks {
                    time0: *time0,
                    index: *index,
                    dt: dt.clone(),
                    texts: texts.clone(),
                },
                MutableRecord::ToolCall {
                    time0,
                    index,
                    dt,
                    id,
                    name,
                    args,
                    ..
                } => AssistantStreamRecord::ToolCallChunks {
                    time0: *time0,
                    index: *index,
                    dt: dt.clone(),
                    id: id.clone(),
                    name: name.clone(),
                    args: args.clone(),
                },
                MutableRecord::Raw { time, chunk } => AssistantStreamRecord::Chunk {
                    time: *time,
                    chunk: chunk.clone(),
                },
            })
            .collect()
    }
}
