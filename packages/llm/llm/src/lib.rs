//! Canonical provider-neutral LLM message, streaming, assembly, and adapter runtime
//! aligned with `@deepseek-ai/dsh-llm`.

pub mod assembler;
pub mod assistant_stream;
pub mod content;
pub mod error;
pub mod message;
pub mod runtime;
pub mod types;

pub use assembler::BlockAssembler;
pub use assistant_stream::{AssistantStreamAccumulator, AssistantStreamRecord, TimedStreamChunk};
pub use content::{ProjectedToolUpdates, project_tool_updates};
pub use message::{
    AssistantMessage, DeveloperMessage, Message, MessageSource, ModelMessageSource, SystemMessage,
    SystemPromptMessageSource, ToolMessageSource, ToolResultMessage, UserMessage,
    create_assistant_message, create_developer_message, create_system_message,
    create_tool_result_message, create_user_message, extract_text_content,
};
pub use runtime::{LlmAdapter, LlmRuntime, StreamResult};
pub use types::{
    ContentBlock, FinishReason, GenerateOptions, LlmCallConfig, LlmCallConfigAdapterDefaults,
    LlmCallControls, LlmError, LlmFailure, LlmModelContext, LlmModelInfo, LlmProviderInfo,
    LlmResolvedModelInfo, ReplayEnvelope, RequestMessage, RequestUserInput, ResolvedRetryPolicy,
    RetryMode, StreamChunk, SystemPromptUpdate, TokenUsage, ToolHistory, ToolHistoryUpdate,
    ToolSchema, ToolUpdate,
};
