//! Shared low-level utilities aligned with `@deepseek-ai/dsh-util-*` and `@deepseek-ai/dsh-brand`.

pub mod atomic_write;
pub mod error;
pub mod home_paths;
pub mod text;

use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

pub use error::HarnessError;
pub use home_paths::{
    DSH_HOME_DIR_NAME, DSH_HOME_ENV, default_dsh_home, dsh_home_path, resolve_dsh_home,
};

/// Current Unix epoch time in milliseconds.
pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Generate a fresh UUID v4 string.
pub fn random_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

macro_rules! branded_string {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_string())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

branded_string!(
    SessionId,
    "Identifies one session in the store and its persistence artifacts."
);
branded_string!(
    MessageId,
    "Stable identity preserved across conversation message representations."
);
branded_string!(ToolCallId, "Provider-issued id of a tool invocation.");
branded_string!(
    ProviderRequestId,
    "Opaque provider-issued request identifier for diagnostics."
);
branded_string!(LlmAttemptId, "Identifier for one LLM request attempt.");
branded_string!(
    ReasoningEffortId,
    "Opaque adapter-owned reasoning effort identifier."
);

/// Sequence number of one existing event in a Session log (non-negative integer).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionSeq(pub u64);

impl SessionSeq {
    pub fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SessionSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A Session log gap, prefix length, or read offset (may equal the event count).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionLogOffset(pub u64);

impl SessionLogOffset {
    pub fn as_u64(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn branded_ids_serialize_transparently() {
        let sid = SessionId::new("session-abc");
        assert_eq!(serde_json::to_string(&sid).unwrap(), "\"session-abc\"");
        let seq = SessionSeq(42);
        assert_eq!(serde_json::to_string(&seq).unwrap(), "42");
    }

    #[test]
    fn resolve_home_prefers_configured_path() {
        let p = resolve_dsh_home(Some(&PathBuf::from("/tmp/custom-dsh")));
        assert_eq!(p, PathBuf::from("/tmp/custom-dsh"));
    }

    #[test]
    fn atomic_write_roundtrip() {
        let dir = std::env::temp_dir().join(format!("dsh-util-test-{}", random_uuid()));
        let target = dir.join("nested").join("data.txt");
        atomic_write::atomic_write_bytes(&target, b"hello atomic").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"hello atomic");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
