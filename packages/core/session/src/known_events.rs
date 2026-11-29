//! Known `SessionEventMap` vocabulary from `packages/core/session/src/known-event-types.ts`.

pub const KNOWN_SESSION_EVENT_TYPES: &[&str] = &[
    "action-cards/decision",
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
    "developer/message",
    "feedback/message-delete",
    "feedback/message-put",
    "feedback/record",
    "goal/change",
    "hook/invoked",
    "hook/result",
    "image/offload",
    "job/registered",
    "job/settled",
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
    "team/mode",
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
    "working-directory/change",
    "workspace-root/change",
    "workspace/changes",
];


pub fn is_known_session_event_type(event_type: &str) -> bool {
    KNOWN_SESSION_EVENT_TYPES.contains(&event_type)
}

pub fn is_surface_eligible_type(event_type: &str) -> bool {
    matches!(
        event_type,
        "system/message" | "developer/message" | "user/message" | "assistant/message" | "tool/result"
    )
}

#[cfg(test)]
mod upstream_contract {
    use super::KNOWN_SESSION_EVENT_TYPES;

    /// The generated upstream vocabulary is the durable read gate: a missing or
    /// renamed member here would refuse (or misread) a log the harness wrote.
    const UPSTREAM: &str = include_str!(
        "../../../../../deepseek-harness/packages/core/session/src/known-event-types.ts"
    );
    fn upstream_types() -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        let bytes = UPSTREAM.as_bytes();
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] != b'\'' {
                index += 1;
                continue;
            }
            // Pair this quote with the next one only when the enclosed text is a
            // declared event name; a prose apostrophe must not desynchronize the scan.
            let mut end = index + 1;
            while end < bytes.len() && bytes[end] != b'\'' {
                end += 1;
            }
            if end >= bytes.len() {
                break;
            }
            let candidate = &UPSTREAM[index + 1..end];
            let shaped = candidate.contains('/')
                && candidate.chars().all(|ch| {
                    ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '/'
                });
            if shaped {
                out.insert(candidate.to_string());
                index = end + 1;
            } else {
                index += 1;
            }
        }
        out
    }

    #[test]
    fn known_session_event_types_match_the_generated_upstream_set() {
        let upstream = upstream_types();
        assert!(
            UPSTREAM.contains("action-cards/decision"),
            "include_str did not read the upstream list (len {})",
            UPSTREAM.len()
        );
        assert!(!upstream.is_empty(), "upstream event list was not parsed");
        let ours: std::collections::BTreeSet<String> = KNOWN_SESSION_EVENT_TYPES
            .iter()
            .map(|name| (*name).to_string())
            .collect();
        let missing: Vec<&String> = upstream.difference(&ours).collect();
        let extra: Vec<&String> = ours.difference(&upstream).collect();
        assert!(missing.is_empty(), "missing durable events: {missing:?}");
        assert!(
            extra.is_empty(),
            "events upstream does not declare: {extra:?}"
        );
    }
}
