#![forbid(unsafe_code)]
//! Versioned physical Session log filenames, header inspection, strict validation,
//! and lossless adjacent migrations (`v0 -> v1 -> v2 -> v3 -> v4`) aligned with
//! `@deepseek-ai/dsh-session-format` and `@deepseek-ai/dsh-session-format-catalog`.

pub mod filename;
pub mod migrations;
pub mod types;

pub use filename::{
    parse_session_format_log_filename, session_format_log_filename,
    session_format_zstd_log_filename, ALL_KNOWN_FORMAT_VERSIONS,
};
pub use migrations::{
    assert_released_v4_header, assert_v4_tool_result_message, child_catalog_fact,
    child_catalog_source, lift_tool_result, migrate_header_to_current,
    migrate_raw_artifact_to_v4, migrate_v0_to_v1, migrate_v1_to_v2, migrate_v2_to_v3,
    migrate_v3_to_v4, restore_released_v4_artifact, CURRENT_SESSION_FORMAT_VERSION,
};
pub use types::{
    ChildCatalogSource, FormatStatus, HeaderReadResult, RawSessionArtifact, RawSessionEvent,
    SessionFormatError,
};
