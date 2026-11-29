#![forbid(unsafe_code)]
//! Live-preferred Session query, lineage/event tracing, FTS corpus abstractions,
//! listing/search tools (`tool-session-list`, `tool-session-search`), and ZIP/Markdown
//! log export (`session-log-export`).

pub mod export;
pub mod extract;
pub mod render;
pub mod service;
pub mod tools;
pub mod types;

pub use export::{
    build_session_zip_bytes, collect_referenced_attachment_ids, flatten_descendant_ids,
    flush_live_session_for_export, format_session_markdown, serialize_session_log,
    session_log_zip_filename, DEFAULT_SESSION_LOG_COMPRESSION_LEVEL, SESSION_LOG_EXPORT_PATH,
    SESSION_MARKDOWN_EXPORT_PATH,
};
pub use extract::{
    build_event_records, build_search_documents, build_search_documents_from_tail,
    classify_surface, compute_session_list_metadata, extract_session_event_text, trace_event,
    trace_lineage,
};
pub use service::{
    collect_live_preferred_corpus, collect_live_preferred_infos,
    compute_session_list_metadata_from_engine, extract_event_window, get_query_engine,
    load_live_preferred_log, matches_event_filters, matches_session_filters,
    register_query_engine, BasicSessionQueryEngine, LivePreferredSessionInfo, SessionEventWindow,
    SessionLogSnapshot, SessionQueryEngine, SessionQueryHandle,
};
pub use tools::{SessionLogExportPlugin, ToolSessionListPlugin, ToolSessionSearchPlugin};
pub use types::{
    SessionAvailability, SessionEventRecord, SessionEventResultFilter,
    SessionEventSearchDocument, SessionEventSearchHit, SessionEventSearchPage,
    SessionEventSearchRequest, SessionEventSurface, SessionEventTrace, SessionLineageNode,
    SessionLineageTrace, SessionListMetadata, SessionQueryError, SessionQueryErrorCode,
    SessionRecord, SessionResultFilter, SessionSearchHit, SessionSearchPage, SessionSearchRequest,
    SESSION_QUERY_DEFAULT_LIMIT, SESSION_QUERY_MAX_LIMIT, SESSION_QUERY_READ_WINDOW_MAX,
};
