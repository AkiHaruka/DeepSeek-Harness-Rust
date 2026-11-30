//! Event-sourced Session log, surface derivation, tail recovery, and `SessionStore`
//! (`ctx.sessions`) aligned with `@deepseek-ai/dsh-session` (`SESSION_FORMAT_VERSION = 4`).

pub mod known_events;
pub mod repair;
pub mod session;
pub mod store;
pub mod types;

pub use known_events::{
    is_known_session_event_type, is_surface_eligible_type, KNOWN_SESSION_EVENT_TYPES,
};
pub use repair::{
    open_turn_closers, OpenTurnCloseCause, ToolCallRecovery, TOOL_NOT_STARTED,
    TOOL_OUTCOME_UNKNOWN,
};
pub use session::{derive_messages_from_events, derive_tool_history_from_events, Session};
pub use store::{
    EvictOutcome, OpenedSession, PersistedSessionSnapshot, ResidencyConfig, SessionCreatedEvent,
    SessionDisposedEvent, SessionEventNotification, SessionPersistence, SessionPin, SessionPlugin,
    SessionStore,
};
pub use types::{
    decode_seq_ranges, encode_seq_ranges, validate_session_event_data, AgentCancelCause,
    CompactionSummaryData, EpochHeader, ImageOffloadTarget, InboxTargetKind,
    LlmRetryEventData, LlmRetryStartedEventData, ModelSelectionRecord, PresentedFileRecord,
    RequestContext, RequestHeaderReason, SeqRange,
    SessionEvent, SessionEventData, SessionHeader, SessionHeaderMeta, SurfaceOp,
    TurnEndCancelCause, TurnEndReason, SESSION_FORMAT_VERSION,
};
