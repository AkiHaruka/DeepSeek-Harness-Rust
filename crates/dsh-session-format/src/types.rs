//! Format validation, header inspection, and lossless JSON artifact envelopes.

use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

/// Errors raised when a physical Session artifact violates format invariants or lacks a supported migration.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SessionFormatError {
    #[error("{0}")]
    Malformed(String),
    #[error("{0}")]
    UnsupportedMigration(String),
}

/// Format status of an on-disk or logical Session header relative to the current build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FormatStatus {
    Current,
    MigrationRequired,
    Unsupported,
}

/// Result of inspecting an untrusted physical header JSON value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderReadResult {
    Current {
        stored_version: u32,
        target_version: u32,
        header: Map<String, Value>,
    },
    MigrationRequired {
        stored_version: u32,
        target_version: u32,
        header: Map<String, Value>,
    },
    Unsupported {
        stored_version: Option<u32>,
        target_version: u32,
        reason: String,
    },
}

/// Raw JSON representation of one Session event prior to/during adjacent migrations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawSessionEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub seq: u64,
    pub time: i64,
    pub data: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignorable: Option<bool>,
    #[serde(rename = "sourceEventSeqs", skip_serializing_if = "Option::is_none")]
    pub source_event_seqs: Option<Vec<u64>>,
    #[serde(rename = "surfaceOp", skip_serializing_if = "Option::is_none")]
    pub surface_op: Option<Value>,
}

impl RawSessionEvent {
    pub fn from_value(value: &Value, subject: &str) -> Result<Self, SessionFormatError> {
        let obj = value
            .as_object()
            .ok_or_else(|| SessionFormatError::Malformed(format!("{subject} must be a JSON object")))?;
        let event_type = obj
            .get("type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| SessionFormatError::Malformed(format!("{subject} type must be a string")))?
            .to_string();
        let seq = require_count(
            obj.get("seq"),
            &format!("{subject} seq"),
        )?;
        let time = obj
            .get("time")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| SessionFormatError::Malformed(format!("{subject} time must be a safe integer")))?;
        let data = obj
            .get("data")
            .cloned()
            .ok_or_else(|| SessionFormatError::Malformed(format!("{subject} missing required field data")))?;
        let ignorable = match obj.get("ignorable") {
            None => None,
            Some(Value::Bool(true)) => Some(true),
            Some(_) => {
                return Err(SessionFormatError::Malformed(format!(
                    "{subject} ignorable must be true when present"
                )));
            }
        };
        let source_event_seqs = match obj.get("sourceEventSeqs") {
            None => None,
            Some(Value::Array(arr)) => {
                let mut out = Vec::with_capacity(arr.len());
                for (i, v) in arr.iter().enumerate() {
                    out.push(require_count(Some(v), &format!("{subject}.sourceEventSeqs[{i}]"))?);
                }
                Some(out)
            }
            Some(_) => {
                return Err(SessionFormatError::Malformed(format!(
                    "{subject}.sourceEventSeqs must be an array"
                )));
            }
        };
        let surface_op = obj.get("surfaceOp").cloned();
        Ok(Self {
            event_type,
            seq,
            time,
            data,
            ignorable,
            source_event_seqs,
            surface_op,
        })
    }

    pub fn to_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("type".into(), Value::String(self.event_type.clone()));
        map.insert("seq".into(), Value::Number(self.seq.into()));
        map.insert("time".into(), Value::Number(self.time.into()));
        map.insert("data".into(), self.data.clone());
        if self.ignorable == Some(true) {
            map.insert("ignorable".into(), Value::Bool(true));
        }
        if let Some(ref seqs) = self.source_event_seqs {
            map.insert(
                "sourceEventSeqs".into(),
                Value::Array(seqs.iter().map(|s| Value::Number((*s).into())).collect()),
            );
        }
        if let Some(ref op) = self.surface_op {
            map.insert("surfaceOp".into(), op.clone());
        }
        Value::Object(map)
    }
}

/// Complete physical/logical artifact handed between migration stages.
#[derive(Debug, Clone, PartialEq)]
pub struct RawSessionArtifact {
    pub header: Map<String, Value>,
    pub inherited_event_count: u64,
    pub events: Vec<RawSessionEvent>,
}

/// Historical child descriptor evidence supplied to V3 -> V4 migration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildCatalogSource {
    pub child_id: String,
    pub child_created_at: u64,
    pub descriptor_count: u64,
    pub descriptor: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_path: Option<String>,
}

/// Validate that a JSON value is a non-negative integer and return it as `u64`.
pub fn require_count(val: Option<&Value>, label: &str) -> Result<u64, SessionFormatError> {
    let Some(v) = val else {
        return Err(SessionFormatError::Malformed(format!("{label} is required")));
    };
    v.as_u64()
        .ok_or_else(|| SessionFormatError::Malformed(format!("{label} must be a non-negative integer")))
}

/// Extract version from an untrusted header JSON object.
pub fn inspect_session_format_version(header: &Value) -> Result<u32, SessionFormatError> {
    let obj = header
        .as_object()
        .ok_or_else(|| SessionFormatError::Malformed("Session header must be a JSON object".into()))?;
    let ver = require_count(obj.get("version"), "Session format version")?;
    u32::try_from(ver)
        .map_err(|_| SessionFormatError::Malformed("Session format version out of u32 range".into()))
}

/// Validate a logical header object for a specific released version (`0..=4`).
pub fn assert_released_header(header: &Map<String, Value>, expected_version: u32) -> Result<(), SessionFormatError> {
    let ver = header
        .get("version")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| SessionFormatError::Malformed(format!("expected format v{expected_version} header")))?;
    if ver != u64::from(expected_version) {
        return Err(SessionFormatError::Malformed(format!(
            "expected format v{expected_version} header, got v{ver}"
        )));
    }
    const REQUIRED: &[&str] = &["version", "id", "createdAt", "isSeeded", "delegationDepth"];
    const OPTIONAL: &[&str] = &["cwd", "parentSession", "origin", "agentPreset"];
    for k in REQUIRED {
        if !header.contains_key(*k) {
            return Err(SessionFormatError::Malformed(format!(
                "format v{expected_version} header lacks required field {k}"
            )));
        }
    }
    for k in header.keys() {
        if !REQUIRED.contains(&k.as_str()) && !OPTIONAL.contains(&k.as_str()) && k != "type" {
            return Err(SessionFormatError::Malformed(format!(
                "format v{expected_version} header has unexpected field {k}"
            )));
        }
    }
    if header.get("id").and_then(|v| v.as_str()).is_none() {
        return Err(SessionFormatError::Malformed(format!(
            "format v{expected_version} header id must be a string"
        )));
    }
    require_count(
        header.get("createdAt"),
        &format!("format v{expected_version} header createdAt"),
    )?;
    require_count(
        header.get("delegationDepth"),
        &format!("format v{expected_version} header delegationDepth"),
    )?;
    if header.get("isSeeded").and_then(|v| v.as_bool()).is_none() {
        return Err(SessionFormatError::Malformed(format!(
            "format v{expected_version} header isSeeded must be boolean"
        )));
    }
    if let Some(cwd_val) = header.get("cwd") {
        let Some(cwd) = cwd_val.as_str() else {
            return Err(SessionFormatError::Malformed(format!(
                "format v{expected_version} header cwd must be a string"
            )));
        };
        if !Path::new(cwd).is_absolute() {
            return Err(SessionFormatError::Malformed(format!(
                "format v{expected_version} header cwd must be absolute"
            )));
        }
    }
    for k in ["parentSession", "agentPreset"] {
        if let Some(v) = header.get(k)
            && v.as_str().is_none()
        {
            return Err(SessionFormatError::Malformed(format!(
                "format v{expected_version} header {k} must be a string"
            )));
        }
    }
    if let Some(orig) = header.get("origin")
        && orig.as_str() != Some("subagent")
    {
        return Err(SessionFormatError::Malformed(format!(
            "format v{expected_version} header origin must be \"subagent\""
        )));
    }
    Ok(())
}
