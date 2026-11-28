//! Public contracts, filters, errors, and lineage types aligned with `@deepseek-ai/dsh-session-query`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use dsh_session::SessionHeader;
use dsh_session_format::FormatStatus;
use dsh_util::SessionId;

pub const SESSION_QUERY_READ_WINDOW_MAX: usize = 50;
pub const SESSION_QUERY_DEFAULT_LIMIT: usize = 20;
pub const SESSION_QUERY_MAX_LIMIT: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionQueryErrorCode {
    Aborted,
    CorruptSession,
    EventNotFound,
    IndexFailed,
    InvalidConfig,
    InvalidCursor,
    InvalidFilter,
    InvalidLimit,
    InvalidQuery,
    InvalidLineage,
    InvalidSurface,
    InvalidWindow,
    PersistenceFailed,
    SearchDisabled,
    SessionNotFound,
    StaleCursor,
    SourceConflict,
}

impl SessionQueryErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Aborted => "SESSION_QUERY_ABORTED",
            Self::CorruptSession => "SESSION_QUERY_CORRUPT_SESSION",
            Self::EventNotFound => "SESSION_QUERY_EVENT_NOT_FOUND",
            Self::IndexFailed => "SESSION_QUERY_INDEX_FAILED",
            Self::InvalidConfig => "SESSION_QUERY_INVALID_CONFIG",
            Self::InvalidCursor => "SESSION_QUERY_INVALID_CURSOR",
            Self::InvalidFilter => "SESSION_QUERY_INVALID_FILTER",
            Self::InvalidLimit => "SESSION_QUERY_INVALID_LIMIT",
            Self::InvalidQuery => "SESSION_QUERY_INVALID_QUERY",
            Self::InvalidLineage => "SESSION_QUERY_INVALID_LINEAGE",
            Self::InvalidSurface => "SESSION_QUERY_INVALID_SURFACE",
            Self::InvalidWindow => "SESSION_QUERY_INVALID_WINDOW",
            Self::PersistenceFailed => "SESSION_QUERY_PERSISTENCE_FAILED",
            Self::SearchDisabled => "SESSION_QUERY_SEARCH_DISABLED",
            Self::SessionNotFound => "SESSION_QUERY_SESSION_NOT_FOUND",
            Self::StaleCursor => "SESSION_QUERY_STALE_CURSOR",
            Self::SourceConflict => "SESSION_QUERY_SOURCE_CONFLICT",
        }
    }
}

#[derive(Debug, Error, Clone)]
#[error("{message}")]
pub struct SessionQueryError {
    pub code: SessionQueryErrorCode,
    pub message: String,
}

impl SessionQueryError {
    pub fn new(code: SessionQueryErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SessionEventSurface {
    Current,
    Shadowed,
    LogOnly,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionRecord {
    pub header: SessionHeader,
    pub live: bool,
    pub persisted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format_status: Option<FormatStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventRecord {
    pub session_id: SessionId,
    pub seq: u64,
    #[serde(rename = "type")]
    pub event_type: String,
    pub time: i64,
    pub surface: SessionEventSurface,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventSearchDocument {
    pub session_id: SessionId,
    pub seq: u64,
    #[serde(rename = "type")]
    pub event_type: String,
    pub time: i64,
    pub surface: SessionEventSurface,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLineageNode {
    pub session: SessionRecord,
    pub descendants: Vec<SessionLineageNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLineageTrace {
    pub target: SessionRecord,
    pub ancestors: Vec<SessionRecord>,
    pub lineage_depth: usize,
    pub descendants: Vec<SessionLineageNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventTrace {
    pub target: SessionEventRecord,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replaced_by: Option<u64>,
    pub replacement_chain: Vec<u64>,
    pub replaced_event_seqs: Vec<u64>,
    pub source_event_seqs: Vec<u64>,
    pub derived_event_seqs: Vec<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionListMetadata {
    pub blank: bool,
    pub last_prompt_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionAvailability {
    Live,
    Persisted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SessionResultFilter {
    Id { values: Vec<String> },
    Cwd { values: Vec<Option<String>> },
    CreatedAt { min: Option<u64>, max: Option<u64> },
    Parent { values: Vec<Option<String>> },
    Availability { values: Vec<SessionAvailability> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SessionEventResultFilter {
    Seq { min: Option<u64>, max: Option<u64> },
    Time { min: Option<i64>, max: Option<i64> },
    Type { values: Vec<String> },
    Surface { values: Vec<SessionEventSurface> },
    Text { text: String },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchRequest {
    pub query: String,
    #[serde(default)]
    pub session_filters: Vec<SessionResultFilter>,
    #[serde(default)]
    pub event_filters: Vec<SessionEventResultFilter>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventSearchRequest {
    pub session_id: String,
    pub query: String,
    #[serde(default)]
    pub filters: Vec<SessionEventResultFilter>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchHit {
    pub session: SessionRecord,
    pub best_event: SessionEventRecord,
    pub snippet: String,
    pub match_count: usize,
    pub score: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventSearchHit {
    pub event: SessionEventRecord,
    pub snippet: String,
    pub match_count: usize,
    pub score: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSearchPage {
    pub hits: Vec<SessionSearchHit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionEventSearchPage {
    pub hits: Vec<SessionEventSearchHit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}
