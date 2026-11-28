//! Adjacent streaming Session format migrations (`v0 -> v1 -> v2 -> v3 -> v4`)
//! and strict validation aligned with `@deepseek-ai/dsh-session-format-*`.

use std::collections::{HashMap, HashSet};

use dsh_session::known_events::{is_known_session_event_type, is_surface_eligible_type};
use dsh_session::{SessionEvent, SessionHeader, SESSION_FORMAT_VERSION};
use serde_json::{json, Map, Value};

use crate::types::{
    assert_released_header, inspect_session_format_version, require_count, ChildCatalogSource,
    HeaderReadResult, RawSessionArtifact, RawSessionEvent, SessionFormatError,
};

pub const CURRENT_SESSION_FORMAT_VERSION: u32 = SESSION_FORMAT_VERSION;

const RELEASED_V3_EVENT_TYPES: &[&str] = &[
    "agent-preset/selected",
    "agent/inbox/spliced",
    "approval/asked",
    "approval/decided",
    "approval/policy",
    "assistant/attempt",
    "assistant/message",
    "command/done",
    "command/run",
    "compaction/end",
    "compaction/prune",
    "compaction/start",
    "compaction/summary",
    "deliverables/presented",
    "feedback/message-delete",
    "feedback/message-put",
    "feedback/record",
    "goal/change",
    "hook/invoked",
    "hook/result",
    "image/offload",
    "llm/retry",
    "llm/retry-started",
    "model/selection",
    "permission/preset",
    "plan/mode",
    "request/context",
    "request/header",
    "sandbox/mode",
    "schedule/change",
    "session-log-deepseek/delivery-accepted",
    "session/end-seed",
    "session/title",
    "session/title-llm-request",
    "step/end",
    "step/start",
    "subagent/catalog",
    "subagent/descriptor",
    "subagent/model-selection-policy",
    "system/message",
    "team/member",
    "team/message/delivered",
    "team/message/queued",
    "team/task",
    "todo/write",
    "tool-workflow/agent-end",
    "tool-workflow/agent-start",
    "tool-workflow/run-end",
    "tool-workflow/run-start",
    "tool/call",
    "tool/ptc-dispatch",
    "tool/ptc-dispatch-start",
    "tool/result",
    "turn/end",
    "turn/start",
    "user/message",
    "web/deepseek-search-llm-request",
    "workspace/changes",
];

const V3_BUILTIN_BLOCK_TYPES: &[&str] = &[
    "text",
    "reasoning",
    "image",
    "file",
    "tool-call",
    "tool-result",
];

/// Validate a logical V4 header object.
pub fn assert_released_v4_header(header: &Map<String, Value>) -> Result<(), SessionFormatError> {
    assert_released_header(header, CURRENT_SESSION_FORMAT_VERSION)
}

/// Inspect an untrusted header JSON value and migrate header metadata to current (`v4`).
pub fn migrate_header_to_current(header_value: &Value) -> HeaderReadResult {
    let stored = match inspect_session_format_version(header_value) {
        Ok(v) => v,
        Err(e) => {
            return HeaderReadResult::Unsupported {
                stored_version: None,
                target_version: CURRENT_SESSION_FORMAT_VERSION,
                reason: e.to_string(),
            }
        }
    };
    if stored > CURRENT_SESSION_FORMAT_VERSION {
        return HeaderReadResult::Unsupported {
            stored_version: Some(stored),
            target_version: CURRENT_SESSION_FORMAT_VERSION,
            reason: format!(
                "stored Session uses newer format v{stored}; this build writes v{CURRENT_SESSION_FORMAT_VERSION}"
            ),
        };
    }
    let obj = match header_value.as_object() {
        Some(o) => o,
        None => {
            return HeaderReadResult::Unsupported {
                stored_version: Some(stored),
                target_version: CURRENT_SESSION_FORMAT_VERSION,
                reason: "Session header must be a JSON object".into(),
            }
        }
    };
    let mut header = obj.clone();
    if let Err(e) = normalize_physical_header(&mut header)
        .and_then(|_| assert_released_header(&header, stored))
    {
        return HeaderReadResult::Unsupported {
            stored_version: Some(stored),
            target_version: CURRENT_SESSION_FORMAT_VERSION,
            reason: e.to_string(),
        };
    }
    header.remove("type");
    if stored <= 2 && header.get("agentPreset").and_then(|v| v.as_str()) == Some("code") {
        header.insert("agentPreset".into(), Value::String("ptc".into()));
    }
    header.insert(
        "version".into(),
        Value::Number(u64::from(CURRENT_SESSION_FORMAT_VERSION).into()),
    );
    if stored == CURRENT_SESSION_FORMAT_VERSION {
        HeaderReadResult::Current {
            stored_version: stored,
            target_version: CURRENT_SESSION_FORMAT_VERSION,
            header,
        }
    } else {
        HeaderReadResult::MigrationRequired {
            stored_version: stored,
            target_version: CURRENT_SESSION_FORMAT_VERSION,
            header,
        }
    }
}

fn ensure_dense(events: &[RawSessionEvent], label: &str) -> Result<(), SessionFormatError> {
    for (idx, ev) in events.iter().enumerate() {
        if ev.seq != idx as u64 {
            return Err(SessionFormatError::Malformed(format!(
                "{label} events must be dense: expected seq {idx}, got {}",
                ev.seq
            )));
        }
    }
    Ok(())
}

fn is_seeded(header: &Map<String, Value>) -> bool {
    header
        .get("isSeeded")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

fn header_created_at(header: &Map<String, Value>) -> i64 {
    header
        .get("createdAt")
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
}

fn remap_seq(val: Option<&Value>, max_src: u64, mapping: &[u64], label: &str) -> Result<u64, SessionFormatError> {
    let s = require_count(val, label)?;
    let idx = usize::try_from(s).map_err(|_| SessionFormatError::Malformed(format!("{label} out of usize")))?;
    if s >= max_src || idx >= mapping.len() {
        return Err(SessionFormatError::Malformed(format!(
            "{label} reference {s} must name an earlier source event"
        )));
    }
    Ok(mapping[idx])
}

fn remap_seq_array(val: Option<&Value>, max_src: u64, mapping: &[u64], label: &str) -> Result<Vec<u64>, SessionFormatError> {
    let Some(arr) = val.and_then(|v| v.as_array()) else {
        return Err(SessionFormatError::Malformed(format!("{label} must be an array")));
    };
    let mut out = Vec::with_capacity(arr.len());
    for entry in arr {
        if let Some(n) = entry.as_u64() {
            out.push(remap_seq(Some(&Value::Number(n.into())), max_src, mapping, label)?);
        } else if let Some(pair) = entry.as_array()
            && pair.len() == 2
        {
            let a = remap_seq(pair.first(), max_src, mapping, label)?;
            let b = remap_seq(pair.get(1), max_src, mapping, label)?;
            for x in a..=b {
                out.push(x);
            }
        } else {
            return Err(SessionFormatError::Malformed(format!(
                "{label} entry must be an integer or [start, end]"
            )));
        }
    }
    Ok(out)
}

fn remap_common_refs(
    ev: &mut RawSessionEvent,
    src_seq: u64,
    target_seq: u64,
    mapping: &[u64],
) -> Result<(), SessionFormatError> {
    if let Some(ref seqs) = ev.source_event_seqs {
        let mut mapped = Vec::with_capacity(seqs.len());
        for &s in seqs {
            let idx = usize::try_from(s).unwrap_or(usize::MAX);
            if s >= src_seq || idx >= mapping.len() {
                return Err(SessionFormatError::Malformed(format!(
                    "sourceEventSeqs ref {s} must precede source seq {src_seq}"
                )));
            }
            mapped.push(mapping[idx]);
        }
        ev.source_event_seqs = Some(mapped);
    }
    if let Some(op) = ev.surface_op.take() {
        let mapped_op = match op {
            Value::String(ref s) if s == "append" => Value::String("append".into()),
            Value::Object(mut map) => {
                if map.contains_key("startSeq") && map.contains_key("endSeq") {
                    let s = remap_seq(map.get("startSeq"), src_seq, mapping, "surfaceOp.startSeq")?;
                    let e = remap_seq(map.get("endSeq"), src_seq, mapping, "surfaceOp.endSeq")?;
                    map.insert("startSeq".into(), Value::Number(s.into()));
                    map.insert("endSeq".into(), Value::Number(e.into()));
                } else if map.contains_key("start") && map.contains_key("end") {
                    let s = remap_seq(map.get("start"), src_seq, mapping, "surfaceOp.start")?;
                    let e = remap_seq(map.get("end"), src_seq, mapping, "surfaceOp.end")?;
                    map.insert("op".into(), Value::String("replace".into()));
                    map.insert("startSeq".into(), Value::Number(s.into()));
                    map.insert("endSeq".into(), Value::Number(e.into()));
                    map.remove("start");
                    map.remove("end");
                }
                Value::Object(map)
            }
            other => other,
        };
        ev.surface_op = Some(mapped_op);
    }
    if let Some(obj) = ev.data.as_object_mut() {
        match ev.event_type.as_str() {
            "command/done" => {
                if let Some(src) = obj.get("sourceEventSeq").cloned() {
                    let m = remap_seq(Some(&src), src_seq, mapping, "command/done.sourceEventSeq")?;
                    obj.insert("sourceEventSeq".into(), Value::Number(m.into()));
                }
            }
            "compaction/summary" | "compaction/prune" => {
                if let Some(Value::Object(mut rng)) = obj.get("shadowedRange").cloned() {
                    let s = remap_seq(rng.get("start"), src_seq, mapping, "shadowedRange.start")?;
                    let e = remap_seq(rng.get("end"), src_seq, mapping, "shadowedRange.end")?;
                    rng.insert("start".into(), Value::Number(s.into()));
                    rng.insert("end".into(), Value::Number(e.into()));
                    obj.insert("shadowedRange".into(), Value::Object(rng));
                }
                if let Some(seqs_val) = obj.get("shadowedSeqs").cloned() {
                    let m = remap_seq_array(Some(&seqs_val), src_seq, mapping, "shadowedSeqs")?;
                    obj.insert(
                        "shadowedSeqs".into(),
                        Value::Array(m.into_iter().map(|n| Value::Number(n.into())).collect()),
                    );
                }
            }
            "session/title" | "session/title-llm-request" => {
                if let Some(seqs_val) = obj.get("messageSeqs").cloned() {
                    let m = remap_seq_array(Some(&seqs_val), src_seq, mapping, "messageSeqs")?;
                    obj.insert(
                        "messageSeqs".into(),
                        Value::Array(m.into_iter().map(|n| Value::Number(n.into())).collect()),
                    );
                }
            }
            "image/offload" => {
                if let Some(Value::Array(targets)) = obj.get("targets").cloned() {
                    let mut out = Vec::with_capacity(targets.len());
                    for t in targets {
                        if let Some(mut m) = t.as_object().cloned() {
                            let s = remap_seq(m.get("seq"), src_seq, mapping, "image/offload.target.seq")?;
                            m.insert("seq".into(), Value::Number(s.into()));
                            out.push(Value::Object(m));
                        } else {
                            out.push(t);
                        }
                    }
                    obj.insert("targets".into(), Value::Array(out));
                }
            }
            _ => {}
        }
    }
    ev.seq = target_seq;
    Ok(())
}

/// Migrate a released V0 artifact to V1 (retired event renaming & envelope normalization).
pub fn migrate_v0_to_v1(input: RawSessionArtifact) -> Result<RawSessionArtifact, SessionFormatError> {
    assert_released_header(&input.header, 0)?;
    ensure_dense(&input.events, "format v0")?;
    let mut header = input.header;
    header.insert("version".into(), Value::Number(1u64.into()));

    let mut events = Vec::with_capacity(input.events.len());
    let mut last_cmp_id: Option<String> = None;
    for mut ev in input.events {
        match ev.event_type.as_str() {
            "compact/start" => {
                ev.event_type = "compaction/start".into();
                if let Some(obj) = ev.data.as_object_mut() {
                    let cid = obj
                        .get("compactionId")
                        .and_then(|v| v.as_str())
                        .map(ToString::to_string)
                        .unwrap_or_else(|| format!("cmp_{}", ev.seq));
                    obj.insert("compactionId".into(), Value::String(cid.clone()));
                    last_cmp_id = Some(cid);
                }
            }
            "compact/summary" => ev.event_type = "compaction/summary".into(),
            "compact/end" => {
                ev.event_type = "compaction/end".into();
                if let Some(obj) = ev.data.as_object_mut()
                    && !obj.contains_key("compactionId")
                {
                    let cid = last_cmp_id
                        .take()
                        .unwrap_or_else(|| format!("cmp_{}", ev.seq));
                    obj.insert("compactionId".into(), Value::String(cid));
                }
            }
            "compact/prune" => ev.event_type = "compaction/prune".into(),
            "steering/message" => {
                ev.event_type = "user/message".into();
                if ev.surface_op.is_none() {
                    ev.surface_op = Some(Value::String("append".into()));
                }
            }
            _ => {}
        }
        events.push(ev);
    }

    Ok(RawSessionArtifact {
        header,
        inherited_event_count: input.inherited_event_count,
        events,
    })
}

/// Migrate a released V1 artifact to V2 (fold `assistant/chunk` runs into `assistant/attempt`/`assistant/message`).
pub fn migrate_v1_to_v2(input: RawSessionArtifact) -> Result<RawSessionArtifact, SessionFormatError> {
    assert_released_header(&input.header, 1)?;
    ensure_dense(&input.events, "format v1")?;
    let mut header = input.header;
    header.insert("version".into(), Value::Number(2u64.into()));

    let mut mapping: Vec<u64> = vec![0; input.events.len()];
    let mut out: Vec<RawSessionEvent> = Vec::with_capacity(input.events.len());
    let mut pending_chunks: Vec<RawSessionEvent> = Vec::new();
    let mut cut: u64 = if is_seeded(&header) { u64::MAX } else { 0 };

    let flush_chunks = |chunks: &mut Vec<RawSessionEvent>,
                        out: &mut Vec<RawSessionEvent>,
                        mapping: &mut [u64]| {
        if chunks.is_empty() {
            return;
        }
        let target_seq = out.len() as u64;
        let first = chunks[0].clone();
        let last = chunks.last().unwrap().clone();
        let turn = first.data.get("turn").and_then(|v| v.as_u64()).unwrap_or(1);
        let step = first.data.get("step").and_then(|v| v.as_u64()).unwrap_or(1);
        let mut stream = Vec::with_capacity(chunks.len());
        for c in chunks.drain(..) {
            mapping[c.seq as usize] = target_seq;
            if let Some(rec) = c.data.get("chunk").cloned() {
                stream.push(json!({ "type": "chunk", "time": c.time, "chunk": rec }));
            } else {
                stream.push(c.data);
            }
        }
        out.push(RawSessionEvent {
            event_type: "assistant/attempt".into(),
            seq: target_seq,
            time: last.time,
            data: json!({
                "turn": turn,
                "step": step,
                "stream": stream,
            }),
            ignorable: None,
            source_event_seqs: None,
            surface_op: None,
        });
    };

    for mut ev in input.events {
        let src_seq = ev.seq;
        if ev.event_type == "assistant/chunk" {
            pending_chunks.push(ev);
            continue;
        }
        if ev.event_type == "assistant/message" && !pending_chunks.is_empty() {
            // Merge accumulated chunk records into the message's `stream` array when empty.
            let mut stream = Vec::new();
            for c in pending_chunks.drain(..) {
                mapping[c.seq as usize] = out.len() as u64;
                if let Some(rec) = c.data.get("chunk").cloned() {
                    stream.push(json!({ "type": "chunk", "time": c.time, "chunk": rec }));
                }
            }
            if let Some(obj) = ev.data.as_object_mut()
                && obj
                    .get("stream")
                    .and_then(|v| v.as_array())
                    .map(|a| a.is_empty())
                    .unwrap_or(true)
                && !stream.is_empty()
            {
                obj.insert("stream".into(), Value::Array(stream));
            }
        } else {
            flush_chunks(&mut pending_chunks, &mut out, &mut mapping);
        }

        if ev.event_type == "session/end-seed"
            && ev.data.get("inherited").and_then(|v| v.as_bool()) == Some(true)
        {
            cut = out.len() as u64;
        }
        let target_seq = out.len() as u64;
        mapping[src_seq as usize] = target_seq;
        remap_common_refs(&mut ev, src_seq, target_seq, &mapping)?;
        out.push(ev);
    }
    flush_chunks(&mut pending_chunks, &mut out, &mut mapping);

    if cut == u64::MAX {
        cut = input.inherited_event_count;
    }

    Ok(RawSessionArtifact {
        header,
        inherited_event_count: cut,
        events: out,
    })
}

/// Migrate a released V2 artifact to V3 (`system/message` head promotion, canonical PTC tags).
pub fn migrate_v2_to_v3(input: RawSessionArtifact) -> Result<RawSessionArtifact, SessionFormatError> {
    assert_released_header(&input.header, 2)?;
    ensure_dense(&input.events, "format v2")?;

    let seeded = is_seeded(&input.header);
    let mut header = input.header;
    header.insert("version".into(), Value::Number(3u64.into()));
    if header.get("agentPreset").and_then(|v| v.as_str()) == Some("code") {
        header.insert("agentPreset".into(), Value::String("ptc".into()));
    }
    let session_id = header
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let mut out: Vec<RawSessionEvent> = Vec::with_capacity(input.events.len() + 2);
    let mut mapping: Vec<u64> = vec![0; input.events.len()];
    let mut step: Option<(u64, u64)> = None;
    let mut head: Option<u64> = None;
    let mut prompt = String::new();
    let mut source_cut: Option<u64> = if seeded { None } else { Some(0) };
    let mut target_cut: Option<u64> = if seeded { None } else { Some(0) };
    let mut last_foreign_delivery_seq: Option<u64> = None;

    let emit_system = |sys_prompt: &str,
                       at: &RawSessionEvent,
                       step: Option<(u64, u64)>,
                       head: &mut Option<u64>,
                       prompt: &mut String,
                       out: &mut Vec<RawSessionEvent>| {
        let Some((turn, step_no)) = step else {
            return;
        };
        let seq = out.len() as u64;
        let op = match *head {
            None => Value::String("append".into()),
            Some(prev) => json!({ "op": "replace", "startSeq": prev, "endSeq": prev }),
        };
        *head = Some(seq);
        *prompt = sys_prompt.to_string();
        out.push(RawSessionEvent {
            event_type: "system/message".into(),
            seq,
            time: at.time,
            data: json!({
                "turn": turn,
                "step": step_no,
                "message": {
                    "id": format!("sys_{seq}"),
                    "role": "system",
                    "source": { "kind": "system" },
                    "content": [{ "type": "text", "text": sys_prompt }],
                }
            }),
            ignorable: None,
            source_event_seqs: None,
            surface_op: Some(op),
        });
    };

    for mut ev in input.events {
        let src_seq = ev.seq;
        if matches!(
            ev.event_type.as_str(),
            "user/message" | "assistant/message" | "tool/result"
        ) && head.is_none()
        {
            return Err(SessionFormatError::UnsupportedMigration(
                "format v2 surface before first step cannot acquire a system head without changing chronology".into(),
            ));
        }
        if ev.event_type == "request/header" {
            let extracted_sys = ev
                .data
                .as_object_mut()
                .and_then(|d| d.get_mut("header"))
                .and_then(|h| h.as_object_mut())
                .and_then(|h| h.remove("system"))
                .and_then(|s| s.as_str().map(ToString::to_string));
            if let Some(sys) = extracted_sys
                && sys != prompt
                && step.is_some()
            {
                emit_system(&sys, &ev, step, &mut head, &mut prompt, &mut out);
            }
        }
        if ev.event_type == "session/end-seed"
            && ev.data.get("inherited").and_then(|v| v.as_bool()) == Some(true)
        {
            if !seeded {
                return Err(SessionFormatError::Malformed(
                    "format v2 unseeded Session contains an inherited end-seed marker".into(),
                ));
            }
            source_cut = Some(src_seq);
            target_cut = Some(out.len() as u64);
        }
        if ev.event_type == "session-log-deepseek/delivery-accepted" {
            let ver = ev.data.get("sessionFormatVersion").and_then(|v| v.as_u64());
            if ver == Some(3) {
                return Err(SessionFormatError::Malformed(
                    "format v2 delivery marker claims target format v3".into(),
                ));
            }
            if ver == Some(2)
                && ev.data.get("sessionId").and_then(|v| v.as_str()) != Some(session_id.as_str())
            {
                last_foreign_delivery_seq = Some(src_seq);
            }
        }
        if ev.event_type == "tool/code-dispatch-start" {
            ev.event_type = "tool/ptc-dispatch-start".into();
        } else if ev.event_type == "tool/code-dispatch" {
            ev.event_type = "tool/ptc-dispatch".into();
        }
        if matches!(
            ev.event_type.as_str(),
            "user/message" | "assistant/message" | "tool/result"
        ) && let Some(Value::Object(ref op)) = ev.surface_op
            && op.get("op").and_then(|v| v.as_str()) == Some("replace")
            && !op.contains_key("startSeq")
            && op.contains_key("start")
        {
            // Canonicalize `{ op: "replace", start, end }` -> `{ op: "replace", startSeq, endSeq }`.
            let start = op.get("start").cloned().unwrap_or(Value::Null);
            let end = op.get("end").cloned().unwrap_or(Value::Null);
            ev.surface_op = Some(json!({
                "op": "replace",
                "startSeq": start,
                "endSeq": end,
            }));
        }

        let target_seq = out.len() as u64;
        mapping[src_seq as usize] = target_seq;
        let is_step_start = ev.event_type == "step/start";
        let is_step_or_turn_end = ev.event_type == "step/end" || ev.event_type == "turn/end";
        let step_turn = ev.data.get("turn").and_then(|v| v.as_u64());
        let step_no = ev.data.get("step").and_then(|v| v.as_u64());
        let ev_time = ev.time;
        remap_common_refs(&mut ev, src_seq, target_seq, &mapping)?;
        out.push(ev);

        if is_step_start {
            if let (Some(t), Some(s)) = (step_turn, step_no) {
                step = Some((t, s));
                if head.is_none() {
                    let dummy = RawSessionEvent {
                        event_type: "step/start".into(),
                        seq: target_seq,
                        time: ev_time,
                        data: Value::Null,
                        ignorable: None,
                        source_event_seqs: None,
                        surface_op: None,
                    };
                    emit_system("", &dummy, step, &mut head, &mut prompt, &mut out);
                }
            }
        } else if is_step_or_turn_end {
            step = None;
        }
    }

    let cut = source_cut.ok_or_else(|| {
        SessionFormatError::Malformed("format v2 seeded Session missing inherited end-seed marker".into())
    })?;
    if let Some(foreign_seq) = last_foreign_delivery_seq
        && (!header.contains_key("parentSession") || foreign_seq >= cut)
    {
        return Err(SessionFormatError::Malformed(
            "current-generation delivery marker names the wrong Session".into(),
        ));
    }

    Ok(RawSessionArtifact {
        header,
        inherited_event_count: target_cut.unwrap_or(cut),
        events: out,
    })
}

/// Validate one historical child descriptor and derive a `subagent/catalog` v0 fact.
pub fn child_catalog_source(value: &Value) -> Result<ChildCatalogSource, SessionFormatError> {
    serde_json::from_value::<ChildCatalogSource>(value.clone()).map_err(|_| {
        SessionFormatError::UnsupportedMigration(
            "catalog migration requires historical child identity and descriptor evidence".into(),
        )
    })
}

/// Interpret discovery fields of a known historical `subagent/descriptor` into a catalog fact.
pub fn child_catalog_fact(source: &ChildCatalogSource) -> Result<Option<Value>, SessionFormatError> {
    if source.descriptor_count != 1 {
        return Ok(None);
    }
    let Some(ref desc) = source.descriptor else {
        return Ok(None);
    };
    let Some(obj) = desc.as_object() else {
        return Ok(None);
    };
    let ver = obj.get("version").and_then(|v| v.as_u64());
    if !matches!(ver, Some(1..=3)) {
        return Ok(None);
    }
    if obj.get("provider").and_then(|v| v.as_str()).is_none() {
        return Err(SessionFormatError::UnsupportedMigration(format!(
            "Session {} has an invalid subagent descriptor provider",
            source.child_id
        )));
    }
    let mode = if ver == Some(1) {
        "continuable"
    } else {
        let Some(m) = obj.get("mode").and_then(|v| v.as_str()) else {
            return Err(SessionFormatError::UnsupportedMigration(format!(
                "Session {} has an invalid subagent descriptor mode",
                source.child_id
            )));
        };
        if m != "continuable" && m != "one-shot" {
            return Err(SessionFormatError::UnsupportedMigration(format!(
                "Session {} has an invalid subagent descriptor mode",
                source.child_id
            )));
        }
        m
    };
    let mut fact = Map::new();
    fact.insert("version".into(), Value::Number(0u64.into()));
    fact.insert("childId".into(), Value::String(source.child_id.clone()));
    fact.insert(
        "childCreatedAt".into(),
        Value::Number(source.child_created_at.into()),
    );
    fact.insert("mode".into(), Value::String(mode.into()));
    if let Some(label) = obj.get("label") {
        fact.insert("label".into(), label.clone());
    }
    Ok(Some(Value::Object(fact)))
}

/// Lift one V3 wrapper `tool/result` (`role: "user"`) event into native V4 `role: "tool"`.
pub fn lift_tool_result(mut event: RawSessionEvent) -> Result<RawSessionEvent, SessionFormatError> {
    if event.event_type != "tool/result" {
        return Ok(event);
    }
    let subject = format!("format v3 {} at seq {}", event.event_type, event.seq);
    let Some(data) = event.data.as_object_mut() else {
        return Ok(event);
    };
    let Some(msg) = data.get("message").and_then(|v| v.as_object()).cloned() else {
        return Ok(event);
    };
    if msg.get("role").and_then(|v| v.as_str()) != Some("user") {
        return Ok(event);
    }
    let id = msg
        .get("id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            SessionFormatError::Malformed(format!(
                "{subject} requires exactly one tool-result wrapper matching its tool source"
            ))
        })?
        .to_string();
    let source = msg
        .get("source")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            SessionFormatError::Malformed(format!(
                "{subject} requires exactly one tool-result wrapper matching its tool source"
            ))
        })?;
    if source.get("kind").and_then(|v| v.as_str()) != Some("tool") {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} requires exactly one tool-result wrapper matching its tool source"
        )));
    }
    let call_id = source
        .get("callId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            SessionFormatError::Malformed(format!(
                "{subject} requires exactly one tool-result wrapper matching its tool source"
            ))
        })?;
    let content = msg
        .get("content")
        .and_then(|v| v.as_array())
        .filter(|a| a.len() == 1)
        .ok_or_else(|| {
            SessionFormatError::Malformed(format!(
                "{subject} requires exactly one tool-result wrapper matching its tool source"
            ))
        })?;
    let wrapper = content[0].as_object().ok_or_else(|| {
        SessionFormatError::Malformed(format!(
            "{subject} requires exactly one tool-result wrapper matching its tool source"
        ))
    })?;
    if wrapper.get("type").and_then(|v| v.as_str()) != Some("tool-result")
        || wrapper.get("toolCallId").and_then(|v| v.as_str()) != Some(call_id)
    {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} requires exactly one tool-result wrapper matching its tool source"
        )));
    }
    if let Some(err) = wrapper.get("isError")
        && !err.is_boolean()
    {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} tool-result isError must be boolean"
        )));
    }
    let inner_content = wrapper
        .get("content")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            SessionFormatError::Malformed(format!("{subject} tool-result content must be an array"))
        })?;
    for block in inner_content {
        if block.get("type").and_then(|v| v.as_str()) == Some("tool-result") {
            return Err(SessionFormatError::UnsupportedMigration(format!(
                "{subject} contains a nested tool-result unsupported by this converter"
            )));
        }
    }

    let mut target = Map::new();
    target.insert("role".into(), Value::String("tool".into()));
    target.insert("source".into(), Value::Object(source.clone()));
    target.insert("toolCallId".into(), Value::String(call_id.into()));
    target.insert("content".into(), Value::Array(inner_content.clone()));
    if let Some(is_error) = wrapper.get("isError") {
        target.insert("isError".into(), is_error.clone());
    }
    target.insert("id".into(), Value::String(id));

    for (k, v) in &msg {
        if !matches!(k.as_str(), "id" | "role" | "source" | "content") {
            target.insert(format!("plugin:message:{k}"), v.clone());
        }
    }
    for (k, v) in wrapper {
        if !matches!(k.as_str(), "type" | "toolCallId" | "content" | "isError") {
            target.insert(format!("plugin:result:{k}"), v.clone());
        }
    }
    data.insert("message".into(), Value::Object(target));
    Ok(event)
}

/// Assert native V4 first-class tool-role invariants on a `tool/result` event.
pub fn assert_v4_tool_result_message(event: &RawSessionEvent) -> Result<(), SessionFormatError> {
    if event.event_type != "tool/result" {
        return Ok(());
    }
    let subject = format!("format v4 {} at seq {}", event.event_type, event.seq);
    let data = event
        .data
        .as_object()
        .ok_or_else(|| SessionFormatError::Malformed(format!("{subject} data must be an object")))?;
    let msg = data
        .get("message")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            SessionFormatError::Malformed(format!("{subject} message must be an object"))
        })?;
    if msg
        .get("id")
        .and_then(|v| v.as_str())
        .map(|s| s.is_empty())
        .unwrap_or(true)
    {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} requires a first-class message with a string id"
        )));
    }
    if msg.get("role").and_then(|v| v.as_str()) != Some("tool") {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} requires a tool-role message"
        )));
    }
    let source = msg
        .get("source")
        .and_then(|v| v.as_object())
        .ok_or_else(|| SessionFormatError::Malformed(format!("{subject} requires a tool source")))?;
    if source.get("kind").and_then(|v| v.as_str()) != Some("tool") {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} requires a tool source"
        )));
    }
    let tool_call_id = msg.get("toolCallId").and_then(|v| v.as_str()).unwrap_or("");
    let source_call_id = source.get("callId").and_then(|v| v.as_str()).unwrap_or("");
    if tool_call_id.is_empty() || tool_call_id != source_call_id {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} requires toolCallId matching its tool source"
        )));
    }
    Ok(())
}

fn migrate_v3_content_blocks(val: &mut Value, subject: &str) -> Result<(), SessionFormatError> {
    let Some(arr) = val.as_array_mut() else {
        return Err(SessionFormatError::Malformed(format!(
            "{subject} content must be an array"
        )));
    };
    for (idx, block) in arr.iter_mut().enumerate() {
        let Some(obj) = block.as_object_mut() else {
            return Err(SessionFormatError::Malformed(format!(
                "{subject}[{idx}] requires content blocks with string type tags"
            )));
        };
        let Some(btype) = obj.get("type").and_then(|v| v.as_str()).map(ToString::to_string) else {
            return Err(SessionFormatError::Malformed(format!(
                "{subject}[{idx}] requires content blocks with string type tags"
            )));
        };
        if !V3_BUILTIN_BLOCK_TYPES.contains(&btype.as_str()) && !btype.starts_with("plugin:") {
            obj.insert("type".into(), Value::String(format!("plugin:{btype}")));
        }
    }
    Ok(())
}

fn migrate_v3_event_content(ev: &mut RawSessionEvent) -> Result<(), SessionFormatError> {
    let subject = format!("format v3 {} at seq {}", ev.event_type, ev.seq);
    let Some(data) = ev.data.as_object_mut() else {
        return Ok(());
    };
    match ev.event_type.as_str() {
        "user/message" => {
            if let Some(c) = data.get_mut("content") {
                migrate_v3_content_blocks(c, &subject)?;
            }
        }
        "assistant/message" | "tool/result" | "system/message" | "developer/message" => {
            if let Some(msg) = data.get_mut("message").and_then(|m| m.as_object_mut())
                && let Some(c) = msg.get_mut("content")
            {
                migrate_v3_content_blocks(c, &subject)?;
            }
        }
        "compaction/summary" => {
            if let Some(s) = data.get_mut("summary") {
                migrate_v3_content_blocks(s, &format!("{subject}.summary"))?;
            }
            if let Some(r) = data.get_mut("rawOutput") {
                migrate_v3_content_blocks(r, &format!("{subject}.rawOutput"))?;
            }
        }
        "tool/ptc-dispatch" => {
            if let Some(c) = data.get_mut("content") {
                migrate_v3_content_blocks(c, &format!("{subject}.content"))?;
            }
        }
        "team/message/queued" => {
            if let Some(msg) = data.get_mut("message").and_then(|m| m.as_object_mut())
                && let Some(c) = msg.get_mut("content")
            {
                migrate_v3_content_blocks(c, &subject)?;
            }
        }
        "request/header" => {
            if let Some(tools) = data
                .get("header")
                .and_then(|h| h.as_object())
                .and_then(|h| h.get("tools"))
                .and_then(|t| t.as_array())
            {
                for (idx, tool) in tools.iter().enumerate() {
                    if tool.as_object().is_some_and(|t| t.contains_key("deferLoading")) {
                        return Err(SessionFormatError::UnsupportedMigration(format!(
                            "{subject}.header.tools[{idx}] contains deferLoading, which is only defined in V4"
                        )));
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Migrate a released V3 artifact to V4, appending historical child catalog facts.
pub fn migrate_v3_to_v4(
    input: RawSessionArtifact,
    children: &[ChildCatalogSource],
) -> Result<RawSessionArtifact, SessionFormatError> {
    assert_released_header(&input.header, 3)?;
    ensure_dense(&input.events, "format v3")?;

    let mut header = input.header;
    header.insert("version".into(), Value::Number(4u64.into()));
    let seeded = is_seeded(&header);
    let session_id = header
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let mut candidates = children.to_vec();
    candidates.sort_by(|a, b| {
        a.child_created_at
            .cmp(&b.child_created_at)
            .then_with(|| a.child_id.cmp(&b.child_id))
    });

    let known_v3: HashSet<&str> = RELEASED_V3_EVENT_TYPES.iter().copied().collect();
    let mut out: Vec<RawSessionEvent> = Vec::with_capacity(input.events.len() + candidates.len());
    let mut mapping: Vec<u64> = vec![0; input.events.len()];
    let mut cut: Option<u64> = if seeded { None } else { Some(0) };
    let mut existing_catalog_ids: HashSet<String> = HashSet::new();
    let mut active_turn: Option<u64> = None;
    let mut step_open = false;
    let mut next_turn_spliced = false;
    let mut last_time = header_created_at(&header);

    for mut ev in input.events {
        let src_seq = ev.seq;
        last_time = ev.time;
        // Close interrupted open turns before restart boundaries matching upstream observeRestart.
        if (ev.event_type == "turn/start" || (ev.event_type == "agent/inbox/spliced" && next_turn_spliced))
            && let Some(prev_turn) = active_turn.take()
        {
            out.push(RawSessionEvent {
                event_type: "turn/end".into(),
                seq: out.len() as u64,
                time: ev.time,
                data: json!({ "turn": prev_turn, "reason": { "kind": "interrupted" } }),
                ignorable: None,
                source_event_seqs: None,
                surface_op: None,
            });
            step_open = false;
        }
        match ev.event_type.as_str() {
            "turn/start" => {
                active_turn = ev.data.get("turn").and_then(|v| v.as_u64());
                next_turn_spliced = false;
            }
            "turn/end" => {
                active_turn = None;
                step_open = false;
            }
            "step/start" => step_open = true,
            "step/end" => step_open = false,
            "agent/inbox/spliced"
                if !step_open
                    && ev.data.get("targetKind").and_then(|v| v.as_str()) == Some("next-turn") =>
            {
                next_turn_spliced = true;
            }
            _ => {}
        }

        if ev.event_type == "session/end-seed"
            && ev.data.get("inherited").and_then(|v| v.as_bool()) == Some(true)
        {
            if !seeded {
                return Err(SessionFormatError::Malformed(
                    "unseeded format v3 Session contains an inherited end-seed marker".into(),
                ));
            }
            cut = Some(out.len() as u64);
            existing_catalog_ids.clear();
        } else if ev.event_type == "subagent/catalog"
            && let Some(cid) = ev.data.get("childId").and_then(|v| v.as_str())
        {
            existing_catalog_ids.insert(cid.to_string());
        }

        if ev.event_type == "session-log-deepseek/delivery-accepted" {
            let ver = ev.data.get("sessionFormatVersion").and_then(|v| v.as_u64());
            if ver == Some(4) {
                return Err(SessionFormatError::UnsupportedMigration(
                    "format v3 delivery marker claims target format v4".into(),
                ));
            }
            if ver == Some(3)
                && ev.data.get("sessionId").and_then(|v| v.as_str()) != Some(session_id.as_str())
            {
                return Err(SessionFormatError::Malformed(
                    "format v3 delivery marker references wrong sessionId".into(),
                ));
            }
        }

        let target_seq = out.len() as u64;
        mapping[src_seq as usize] = target_seq;

        if !known_v3.contains(ev.event_type.as_str()) {
            if ev.ignorable == Some(true) {
                if !ev.event_type.starts_with("plugin:") {
                    ev.event_type = format!("plugin:{}", ev.event_type);
                }
                ev.seq = target_seq;
                out.push(ev);
                continue;
            }
            return Err(SessionFormatError::UnsupportedMigration(format!(
                "format v3 contains unknown event type {:?} at seq {src_seq}",
                ev.event_type
            )));
        }

        remap_common_refs(&mut ev, src_seq, target_seq, &mapping)?;
        ev = lift_tool_result(ev)?;
        migrate_v3_event_content(&mut ev)?;
        out.push(ev);
    }

    for child in &candidates {
        if existing_catalog_ids.contains(&child.child_id) {
            continue;
        }
        if let Some(fact) = child_catalog_fact(child)? {
            out.push(RawSessionEvent {
                event_type: "subagent/catalog".into(),
                seq: out.len() as u64,
                time: last_time,
                data: fact,
                ignorable: None,
                source_event_seqs: None,
                surface_op: None,
            });
        }
    }

    let final_cut = cut.unwrap_or(input.inherited_event_count);
    Ok(RawSessionArtifact {
        header,
        inherited_event_count: final_cut,
        events: out,
    })
}

/// Validate a native V4 artifact and deserialize into strongly-typed `SessionHeader` and `Vec<SessionEvent>`.
pub fn restore_released_v4_artifact(
    artifact: &RawSessionArtifact,
) -> Result<(SessionHeader, Vec<SessionEvent>), SessionFormatError> {
    assert_released_v4_header(&artifact.header)?;
    ensure_dense(&artifact.events, "format v4")?;
    if !is_seeded(&artifact.header) && artifact.inherited_event_count != 0 {
        return Err(SessionFormatError::Malformed(
            "unseeded format v4 Session has inherited events".into(),
        ));
    }
    if artifact.inherited_event_count > artifact.events.len() as u64 {
        return Err(SessionFormatError::Malformed(
            "format v4 inherited event count exceeds its events".into(),
        ));
    }
    for ev in &artifact.events {
        if !is_known_session_event_type(&ev.event_type)
            && !ev.event_type.starts_with("plugin:")
            && ev.ignorable != Some(true)
        {
            return Err(SessionFormatError::UnsupportedMigration(format!(
                "format v4 contains unknown event type {:?} at seq {}",
                ev.event_type, ev.seq
            )));
        }
        assert_v4_tool_result_message(ev)?;
        if is_surface_eligible_type(&ev.event_type) && ev.surface_op.is_none() {
            return Err(SessionFormatError::Malformed(format!(
                "format v4 surface event {} at seq {} missing surfaceOp",
                ev.event_type, ev.seq
            )));
        }
    }

    let mut hdr_map = artifact.header.clone();
    hdr_map.remove("type");
    let header: SessionHeader = serde_json::from_value(Value::Object(hdr_map)).map_err(|e| {
        SessionFormatError::Malformed(format!("invalid V4 SessionHeader: {e}"))
    })?;

    let mut typed_events = Vec::with_capacity(artifact.events.len());
    for raw in &artifact.events {
        let ev: SessionEvent = serde_json::from_value(raw.to_value()).map_err(|e| {
            SessionFormatError::Malformed(format!(
                "invalid V4 SessionEvent {} at seq {}: {e}",
                raw.event_type, raw.seq
            ))
        })?;
        typed_events.push(ev);
    }

    Ok((header, typed_events))
}

/// Migrate any released format (`v0..=v4`) across adjacent stages into V4 and validate into typed V4 values.
pub fn migrate_raw_artifact_to_v4(
    mut artifact: RawSessionArtifact,
    children: &[ChildCatalogSource],
) -> Result<(u32, SessionHeader, Vec<SessionEvent>), SessionFormatError> {
    let mut header_val = Value::Object(artifact.header.clone());
    let stored_version = inspect_session_format_version(&header_val)?;
    if stored_version > CURRENT_SESSION_FORMAT_VERSION {
        return Err(SessionFormatError::UnsupportedMigration(format!(
            "stored Session uses newer format v{stored_version}; this build writes v{CURRENT_SESSION_FORMAT_VERSION}"
        )));
    }
    if artifact.header.contains_key("type") {
        artifact.header.remove("type");
        header_val = Value::Object(artifact.header.clone());
    }
    let _ = &header_val;

    let mut version = stored_version;
    if version == 0 {
        artifact = migrate_v0_to_v1(artifact)?;
        version = 1;
    }
    if version == 1 {
        artifact = migrate_v1_to_v2(artifact)?;
        version = 2;
    }
    if version == 2 {
        artifact = migrate_v2_to_v3(artifact)?;
        version = 3;
    }
    if version == 3 {
        artifact = migrate_v3_to_v4(artifact, children)?;
    }

    let (header, events) = restore_released_v4_artifact(&artifact)?;
    Ok((stored_version, header, events))
}

/// Helper to build a map from raw header JSON string (handles JSONL line `"type":"session"`).
pub fn parse_raw_header_line(line: &str) -> Result<Map<String, Value>, SessionFormatError> {
    parse_raw_header_line_with_seed(line).map(|(header, _)| header)
}

/// Parse the logical header and separate the seed length encoded in v0 and v1.
pub fn parse_raw_header_line_with_seed(
    line: &str,
) -> Result<(Map<String, Value>, Option<u64>), SessionFormatError> {
    let v: Value = serde_json::from_str(line).map_err(|e| {
        SessionFormatError::Malformed(format!("header JSON parse failed: {e}"))
    })?;
    let mut obj = v
        .as_object()
        .ok_or_else(|| SessionFormatError::Malformed("header line must be JSON object".into()))?
        .clone();
    let seed = normalize_physical_header(&mut obj)?;
    obj.remove("type");
    Ok((obj, seed))
}

fn normalize_physical_header(
    header: &mut Map<String, Value>,
) -> Result<Option<u64>, SessionFormatError> {
    if header.get("type").and_then(Value::as_str) != Some("session")
        || !matches!(header.get("version").and_then(Value::as_u64), Some(0 | 1))
    {
        return Ok(None);
    }
    let seed = header
        .remove("seedLength")
        .map(|value| require_count(Some(&value), "legacy Session seedLength"))
        .transpose()?;
    if let Some(seeded) = header.get("isSeeded") {
        if seed.is_some() && seeded.as_bool() != Some(true) {
            return Err(SessionFormatError::Malformed(
                "legacy Session seedLength conflicts with isSeeded".into(),
            ));
        }
    } else {
        header.insert("isSeeded".into(), Value::Bool(seed.is_some()));
    }
    Ok(seed)
}

pub fn build_children_index(sources: &[ChildCatalogSource]) -> HashMap<String, ChildCatalogSource> {
    sources
        .iter()
        .map(|s| (s.child_id.clone(), s.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filename_parsing_and_v0_to_v4_chain_works() {
        use crate::filename::{parse_session_format_log_filename, session_format_zstd_log_filename};

        assert_eq!(parse_session_format_log_filename("session.jsonl").unwrap(), (0, false));
        assert_eq!(parse_session_format_log_filename(&session_format_zstd_log_filename(4)).unwrap(), (4, true));

        let cwd = std::env::temp_dir().to_string_lossy().into_owned();
        let hdr = json!({
            "type": "session",
            "version": 0,
            "id": "sess_mig_1",
            "createdAt": 1000,
            "cwd": cwd,
            "isSeeded": false,
            "delegationDepth": 0,
            "agentPreset": "code"
        })
        .as_object()
        .unwrap()
        .clone();

        let events = vec![
            RawSessionEvent {
                event_type: "turn/start".into(),
                seq: 0,
                time: 1001,
                data: json!({ "turn": 1 }),
                ignorable: None,
                source_event_seqs: None,
                surface_op: None,
            },
            RawSessionEvent {
                event_type: "step/start".into(),
                seq: 1,
                time: 1002,
                data: json!({ "turn": 1, "step": 1 }),
                ignorable: None,
                source_event_seqs: None,
                surface_op: None,
            },
            RawSessionEvent {
                event_type: "steering/message".into(),
                seq: 2,
                time: 1003,
                data: json!({
                    "id": "u_1",
                    "role": "user",
                    "source": { "kind": "user" },
                    "content": [{ "type": "text", "text": "hi" }]
                }),
                ignorable: None,
                source_event_seqs: None,
                surface_op: None,
            },
            RawSessionEvent {
                event_type: "tool/result".into(),
                seq: 3,
                time: 1004,
                data: json!({
                    "turn": 1,
                    "step": 1,
                    "message": {
                        "id": "tr_1",
                        "role": "user",
                        "source": { "kind": "tool", "callId": "call_1" },
                        "content": [{
                            "type": "tool-result",
                            "toolCallId": "call_1",
                            "content": [{ "type": "custom_widget", "ok": true }],
                            "isError": false
                        }]
                    }
                }),
                ignorable: None,
                source_event_seqs: None,
                surface_op: Some(json!("append")),
            },
            RawSessionEvent {
                event_type: "compact/start".into(),
                seq: 4,
                time: 1005,
                data: json!({ "reason": "manual" }),
                ignorable: None,
                source_event_seqs: None,
                surface_op: None,
            },
            RawSessionEvent {
                event_type: "vendor/custom".into(),
                seq: 5,
                time: 1006,
                data: json!({ "x": 1 }),
                ignorable: Some(true),
                source_event_seqs: None,
                surface_op: None,
            },
        ];

        let child = ChildCatalogSource {
            child_id: "child_1".into(),
            child_created_at: 1007,
            descriptor_count: 1,
            descriptor: Some(json!({ "version": 2, "provider": "subagent", "mode": "continuable", "label": "worker" })),
            source_path: None,
        };

        let (stored_ver, migrated_hdr, typed_events) = migrate_raw_artifact_to_v4(
            RawSessionArtifact {
                header: hdr,
                inherited_event_count: 0,
                events,
            },
            &[child],
        )
        .unwrap();

        assert_eq!(stored_ver, 0);
        assert_eq!(migrated_hdr.version, 4);
        assert_eq!(migrated_hdr.agent_preset.as_deref(), Some("ptc"));
        // Includes turn/start, step/start, injected system/message, user/message, lifted tool/result,
        // compaction/start, plugin:vendor/custom, appended subagent/catalog = 8 events.
        assert_eq!(typed_events.len(), 8);
        assert!(typed_events.iter().any(|e| e.event_type() == "system/message"));
        assert!(typed_events.iter().any(|e| e.event_type() == "compaction/start"));
        assert!(typed_events.iter().any(|e| e.event_type() == "subagent/catalog"));
    }
}
