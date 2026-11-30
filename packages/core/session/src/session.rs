//! In-memory append-only `Session` log and `derive_messages_from_events`.

use std::sync::Arc;

use dsh_cordis::Context;
use dsh_llm::{ContentBlock, Message, ToolHistory, ToolHistoryUpdate};
use dsh_util::{SessionId, SessionSeq, now_millis};
use parking_lot::RwLock;
use tokio::sync::Notify;

use crate::store::SessionEventNotification;
use crate::types::{
    EpochHeader, ModelSelectionRecord, RequestContext, SessionEvent, SessionEventData,
    SessionHeader, SurfaceOp, validate_session_event_data,
};

struct SurfaceNode {
    seq: SessionSeq,
    message: Message,
}

use std::sync::atomic::{AtomicU64, Ordering};

pub struct Session {
    header: SessionHeader,
    events: RwLock<Vec<SessionEvent>>,
    ctx: Option<Context>,
    seed_len: usize,
    publication: parking_lot::Mutex<Publication>,
    published: Notify,
    last_touched: AtomicU64,
}

struct Publication {
    next: usize,
    draining: bool,
    ready: bool,
}

impl Session {
    pub fn new(header: SessionHeader, seed: Vec<SessionEvent>, ctx: Option<Context>) -> Self {
        Self::new_with_publication(header, seed, ctx, true)
    }

    pub(crate) fn new_with_publication(
        header: SessionHeader,
        seed: Vec<SessionEvent>,
        ctx: Option<Context>,
        ready: bool,
    ) -> Self {
        let seed_len = seed.len();
        Self {
            header,
            events: RwLock::new(seed),
            ctx,
            seed_len,
            publication: parking_lot::Mutex::new(Publication {
                next: seed_len,
                draining: false,
                ready,
            }),
            published: Notify::new(),
            last_touched: AtomicU64::new(now_millis()),
        }
    }

    pub fn touch(&self) {
        self.last_touched.store(now_millis(), Ordering::Relaxed);
    }

    pub fn idle_ms(&self) -> u64 {
        now_millis().saturating_sub(self.last_touched.load(Ordering::Relaxed))
    }

    pub(crate) fn seed_events(&self) -> Vec<SessionEvent> {
        self.events.read()[..self.seed_len].to_vec()
    }

    pub fn id(&self) -> &SessionId {
        &self.header.id
    }

    pub fn header(&self) -> &SessionHeader {
        &self.header
    }

    pub fn seq(&self) -> u64 {
        self.events.read().len() as u64
    }

    pub fn last_event_meta(&self) -> Option<(SessionSeq, u64)> {
        self.events.read().last().map(|ev| (ev.seq, ev.time))
    }

    pub fn events_from(&self, start_seq: u64) -> Vec<SessionEvent> {
        let guard = self.events.read();
        let idx = usize::try_from(start_seq).unwrap_or(usize::MAX);
        guard.get(idx..).map(ToOwned::to_owned).unwrap_or_default()
    }

    pub fn event_at(&self, seq: SessionSeq) -> Option<SessionEvent> {
        self.events.read().get(seq.as_u64() as usize).cloned()
    }

    pub fn snapshot_events(&self) -> Vec<SessionEvent> {
        self.events.read().clone()
    }

    pub fn append(
        self: &Arc<Self>,
        payload: SessionEventData,
        surface_op: Option<SurfaceOp>,
        source_event_seqs: Option<Vec<SessionSeq>>,
    ) -> anyhow::Result<SessionEvent> {
        let event = {
            let mut guard = self.events.write();
            let seq = SessionSeq(guard.len() as u64);
            let ev = SessionEvent {
                payload,
                seq,
                time: now_millis(),
                ignorable: None,
                surface_op,
                source_event_seqs,
            };
            validate_session_event_data(&ev).map_err(|e| anyhow::anyhow!(e))?;
            guard.push(ev.clone());
            ev
        };

        self.touch();
        self.publish_events();
        Ok(event)
    }

    pub(crate) fn enable_publication(self: &Arc<Self>) {
        self.publication.lock().ready = true;
        self.publish_events();
    }

    fn publish_events(self: &Arc<Self>) {
        let Some(ctx) = &self.ctx else {
            return;
        };
        {
            let mut state = self.publication.lock();
            if !state.ready || state.draining {
                return;
            }
            state.draining = true;
        }
        // One drainer publishes the log in sequence. A reentrant append only
        // adds to the log, leaving the active drainer to notify it next.
        loop {
            let event = {
                let mut state = self.publication.lock();
                let Some(event) = self.events.read().get(state.next).cloned() else {
                    state.draining = false;
                    return;
                };
                event
            };
            ctx.emit(
                "session/event",
                &SessionEventNotification {
                    session: Arc::clone(self),
                    event,
                },
            );
            self.publication.lock().next += 1;
            self.published.notify_waiters();
        }
    }

    pub(crate) async fn wait_for_publication(&self, count: u64) {
        if self.ctx.is_none() {
            return;
        }
        loop {
            let notified = self.published.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.publication.lock().next as u64 >= count {
                return;
            }
            notified.await;
        }
    }

    pub fn derive_messages(&self) -> Vec<Message> {
        let guard = self.events.read();
        derive_messages_from_events(&guard)
    }

    pub fn latest_request_header(&self) -> Option<(SessionSeq, EpochHeader)> {
        let guard = self.events.read();
        for ev in guard.iter().rev() {
            if let SessionEventData::RequestHeader { header, .. } = &ev.payload {
                return Some((ev.seq, header.clone()));
            }
        }
        None
    }

    pub fn latest_request_context(&self) -> Option<RequestContext> {
        let guard = self.events.read();
        for ev in guard.iter().rev() {
            if let SessionEventData::RequestContext(ref rc) = ev.payload {
                return Some(rc.clone());
            }
        }
        None
    }

    pub fn derive_tool_history(&self) -> ToolHistory {
        derive_tool_history_from_events(&self.snapshot_events())
    }

    pub fn latest_model_selection(&self) -> Option<ModelSelectionRecord> {
        self.events
            .read()
            .iter()
            .rev()
            .find_map(|event| match &event.payload {
                SessionEventData::ModelSelection(selection) => Some(selection.clone()),
                _ => None,
            })
    }

    pub fn last_turn_number(&self) -> u64 {
        let guard = self.events.read();
        for ev in guard.iter().rev() {
            if let SessionEventData::TurnStart { turn } = &ev.payload {
                return *turn;
            }
        }
        0
    }
}

/// Derive the active tool-declaration baseline and in-history updates.
pub fn derive_tool_history_from_events(events: &[SessionEvent]) -> ToolHistory {
    let latest_header = events.iter().rev().find_map(|event| match &event.payload {
        SessionEventData::RequestHeader { header, .. } => Some(header),
        _ => None,
    });
    let baseline = latest_header
        .and_then(|header| header.tools.clone())
        .unwrap_or_default();
    let headers: std::collections::HashMap<SessionSeq, &EpochHeader> = events
        .iter()
        .filter_map(|event| match &event.payload {
            SessionEventData::RequestHeader { header, .. } => Some((event.seq, header)),
            _ => None,
        })
        .collect();
    let active_messages = derive_messages_from_events(events);
    let mut updates = Vec::new();
    for message in active_messages {
        let Message::Developer(developer) = message else {
            continue;
        };
        let has_update = developer.content.iter().any(|block| {
            matches!(
                block,
                ContentBlock::ToolAddition { .. } | ContentBlock::ToolRemoval { .. }
            )
        });
        if !has_update {
            continue;
        }
        let Some(event) = events.iter().find(|event| {
            matches!(
                &event.payload,
                SessionEventData::DeveloperMessage { message, .. } if message.id == developer.id
            )
        }) else {
            continue;
        };
        let SessionEventData::DeveloperMessage { header_seq, .. } = &event.payload else {
            continue;
        };
        let declarations = header_seq
            .and_then(|seq| headers.get(&seq))
            .and_then(|header| header.tools.as_deref())
            .or_else(|| latest_header.and_then(|header| header.tools.as_deref()))
            .unwrap_or(&[]);
        let additions = developer
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::ToolAddition { tool_name } => declarations
                    .iter()
                    .find(|tool| tool.name == *tool_name)
                    .cloned(),
                _ => None,
            })
            .collect();
        updates.push(ToolHistoryUpdate {
            message_id: developer.id,
            additions,
        });
    }
    ToolHistory {
        tools: baseline,
        updates,
    }
}

/// Fold `SessionEvent`s into the model-visible `Message` list, respecting `surfaceOp`
/// and omitting empty `system`/`developer`/`assistant` nodes (aligned with `surface.ts`).
pub fn derive_messages_from_events(events: &[SessionEvent]) -> Vec<Message> {
    let mut surface: Vec<Option<SurfaceNode>> = Vec::new();
    let mut index_by_seq = std::collections::HashMap::<SessionSeq, usize>::new();

    for ev in events {
        if let SessionEventData::ImageOffload { targets } = &ev.payload {
            for target in targets {
                if let Some(&pos) = index_by_seq.get(&target.seq)
                    && let Some(Some(snode)) = surface.get_mut(pos)
                {
                    offload_message_images(&mut snode.message, &target.image_indexes);
                }
            }
            continue;
        }
        let maybe_msg: Option<Message> = match &ev.payload {
            SessionEventData::SystemMessage { message, .. } => {
                (!message.content.is_empty()).then(|| Message::System(message.clone()))
            }
            SessionEventData::DeveloperMessage { message, .. } => {
                (!message.content.is_empty()).then(|| Message::Developer(message.clone()))
            }
            SessionEventData::UserMessage(m) => Some(Message::User(m.clone())),
            SessionEventData::AssistantMessage { message, .. } => {
                (!message.content.is_empty()).then(|| Message::Assistant(message.clone()))
            }
            SessionEventData::ToolResult { message, .. } => Some(Message::Tool(message.clone())),
            _ => continue,
        };

        // Surface position exists even if derived message is empty (e.g. empty system head).
        let node = maybe_msg.map(|message| SurfaceNode {
            seq: ev.seq,
            message,
        });

        match &ev.surface_op {
            Some(SurfaceOp::Replace {
                start_seq, end_seq, ..
            }) => {
                if let (Some(&s), Some(&e)) =
                    (index_by_seq.get(start_seq), index_by_seq.get(end_seq))
                    && s <= e
                {
                    for item in surface[s..=e].iter().flatten() {
                        index_by_seq.remove(&item.seq);
                    }
                    surface.splice(s..=e, std::iter::once(node));
                    // Rebuild index map after splice.
                    index_by_seq.clear();
                    for (idx, opt) in surface.iter().enumerate() {
                        if let Some(n) = opt {
                            index_by_seq.insert(n.seq, idx);
                        }
                    }
                    // Also track empty replaced node seq if needed.
                    if surface[s].is_none() {
                        index_by_seq.insert(ev.seq, s);
                    }
                    continue;
                }
                let pos = surface.len();
                surface.push(node);
                index_by_seq.insert(ev.seq, pos);
            }
            _ => {
                let pos = surface.len();
                surface.push(node);
                index_by_seq.insert(ev.seq, pos);
            }
        }
    }

    surface.into_iter().flatten().map(|n| n.message).collect()
}

fn offload_message_images(message: &mut Message, image_indexes: &[usize]) {
    let blocks = match message {
        Message::User(u) => &mut u.content,
        Message::Tool(t) => &mut t.content,
        _ => return,
    };
    let mut img_idx = 0usize;
    for block in blocks.iter_mut() {
        if let dsh_llm::ContentBlock::Image { offloaded, .. } = block {
            if image_indexes.binary_search(&img_idx).is_ok() {
                *offloaded = Some(true);
            }
            img_idx += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Upstream declares llm/retry as a discriminated union: `mode: "normal"`
    /// carries `maxRetries`, `mode: "always"` does not. A log that mixes them is
    /// not a shape the JS host can produce, so the durable gate rejects it.
    #[test]
    fn llm_retry_payload_matches_the_upstream_union() {
        const UPSTREAM: &str =
            include_str!("../../../../../deepseek-harness/packages/llm/llm-retry/src/types.ts");
        assert!(
            UPSTREAM.contains("mode: 'normal'") && UPSTREAM.contains("maxRetries: number"),
            "upstream normal-mode members changed"
        );
        assert!(
            UPSTREAM.contains("mode: 'always'"),
            "upstream always-mode declaration changed"
        );

        fn event(
            mode: &str,
            max_retries: Option<u32>,
        ) -> Result<crate::types::SessionEvent, serde_json::Error> {
            let mut data = serde_json::json!({
                "retryId": "r1",
                "turn": 1,
                "step": 1,
                "provider": "mock",
                "mode": mode,
                "policyKey": "k",
                "retry": 1,
                "delayMs": 500,
                "failure": { "message": "busy", "code": "SERVER" }
            });
            if let Some(value) = max_retries {
                data["maxRetries"] = serde_json::json!(value);
            }
            serde_json::from_value(serde_json::json!({
                "type": "llm/retry",
                "seq": 1,
                "time": 0,
                "data": data
            }))
        }

        // The durable read gate enforces the union, so a mixed shape cannot be parsed
        // back at all.
        event("normal", Some(2)).unwrap();
        event("always", None).unwrap();
        let missing = event("normal", None).unwrap_err();
        assert!(
            missing.to_string().contains("normal mode requires maxRetries"),
            "{missing}"
        );
        let extra = event("always", Some(2)).unwrap_err();
        assert!(
            extra.to_string().contains("always mode must omit maxRetries"),
            "{extra}"
        );
    }

    /// Upstream declares the durable failure identity as exactly
    /// `{ name: string; code: string; reason?: string }`, allowed only when the
    /// result message carries `isError: true`.
    #[test]
    fn tool_result_error_matches_the_upstream_shape() {
        const UPSTREAM: &str =
            include_str!("../../../../../deepseek-harness/packages/core/session/src/types.ts");
        assert!(
            UPSTREAM.contains("error?: { name: string; code: string; reason?: string }"),
            "upstream tool/result error declaration changed"
        );
        let accepted: crate::types::ToolResultError = serde_json::from_value(
            serde_json::json!({ "name": "ToolNotStartedError", "code": "TOOL_NOT_STARTED" }),
        )
        .unwrap();
        assert_eq!(accepted.code, "TOOL_NOT_STARTED");
        assert!(accepted.reason.is_none());

        let with_reason: crate::types::ToolResultError = serde_json::from_value(
            serde_json::json!({ "name": "N", "code": "C", "reason": "why" }),
        )
        .unwrap();
        assert_eq!(with_reason.reason.as_deref(), Some("why"));

        for invalid in [
            serde_json::json!({ "name": "N" }),
            serde_json::json!({ "code": "C" }),
            serde_json::json!({ "name": "N", "code": "C", "extra": true }),
        ] {
            assert!(
                serde_json::from_value::<crate::types::ToolResultError>(invalid.clone()).is_err(),
                "accepted a non-upstream error shape: {invalid}"
            );
        }
    }

    /// Upstream decides the model-visible surface by this exact type set; a
    /// different set here would admit or drop events the JS host treats otherwise.
    #[test]
    fn surface_eligible_types_match_the_upstream_set() {
        const UPSTREAM_SURFACE: &str =
            include_str!("../../../../../deepseek-harness/packages/core/session/src/surface.ts");
        for event_type in [
            "system/message",
            "developer/message",
            "user/message",
            "assistant/message",
            "tool/result",
        ] {
            assert!(
                UPSTREAM_SURFACE.contains(&format!("\'{event_type}\'")),
                "upstream surface set no longer declares {event_type}"
            );
            assert!(crate::known_events::is_surface_eligible_type(event_type));
        }
        for event_type in ["tool/call", "assistant/attempt", "compaction/summary"] {
            assert!(!crate::known_events::is_surface_eligible_type(event_type));
        }
    }

    /// Upstream declares compaction/start as exactly
    /// `{ compactionId, sourceCommandId?, turn: number | null }`. `turn` is always
    /// present; no other data key belongs on this durable event.
    #[test]
    fn compaction_start_matches_the_upstream_data_shape() {
        const UPSTREAM: &str = include_str!(
            "../../../../../deepseek-harness/packages/compaction/compaction/src/types.ts"
        );
        assert!(
                UPSTREAM.contains("'compaction/start': { compactionId: CompactionId; sourceCommandId?: CommandId; turn: number | null }"),
                "upstream compaction/start declaration changed"
            );

        fn data_of(payload: crate::types::SessionEventData) -> serde_json::Value {
            let event = crate::types::SessionEvent {
                payload,
                seq: dsh_util::SessionSeq(1),
                time: 0,
                ignorable: None,
                surface_op: None,
                source_event_seqs: None,
            };
            serde_json::to_value(&event).unwrap()["data"].clone()
        }

        let open = data_of(crate::types::SessionEventData::CompactionStart {
            compaction_id: "c1".into(),
            source_command_id: None,
            turn: None,
            extra: serde_json::json!({}),
        });
        let mut keys: Vec<&str> = open
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["compactionId", "turn"]);
        assert!(
            open["turn"].is_null(),
            "an absent turn must serialize as null"
        );

        let tracked = data_of(crate::types::SessionEventData::CompactionStart {
            compaction_id: "c1".into(),
            source_command_id: Some("cmd".into()),
            turn: Some(4),
            extra: serde_json::json!({}),
        });
        assert_eq!(tracked["turn"], 4);
        assert_eq!(tracked["sourceCommandId"], "cmd");
    }

    /// Upstream keeps plugin records out of the durable vocabulary and admits them
    /// only through the `plugin:` prefix (or `ignorable: true`). An unprefixed
    /// plugin-ish type must be refused so a Rust-written log stays readable by the
    /// JS host.
    #[test]
    fn unprefixed_plugin_records_are_refused_like_upstream() {
        let raw = r#"{"type":"worktree/created","seq":1,"time":0,"data":{"path":"/w"}}"#;
        let error = serde_json::from_str::<crate::types::SessionEvent>(raw).unwrap_err();
        assert!(
            error.to_string().contains("unsupported session event type"),
            "unexpected error: {error}"
        );

        let prefixed =
            r#"{"type":"plugin:worktree/created","seq":1,"time":0,"data":{"path":"/w"}}"#;
        let event = serde_json::from_str::<crate::types::SessionEvent>(prefixed).unwrap();
        assert_eq!(event.event_type(), "plugin:worktree/created");
    }
    use crate::repair::{
        OpenTurnCloseCause, TOOL_NOT_STARTED, TOOL_OUTCOME_UNKNOWN, open_turn_closers,
    };
    use crate::types::TurnEndReason;
    use dsh_llm::{
        ContentBlock, LlmCallConfig, LlmCallControls, MessageSource, ToolSchema,
        create_assistant_message, create_developer_message, create_system_message,
        create_user_message,
    };
    use dsh_util::ToolCallId;

    #[test]
    fn session_event_rejects_unknown_required_and_accepts_ignorable() {
        let unknown_required = serde_json::json!({
            "type": "future/required",
            "seq": 0,
            "time": 1000,
            "data": {}
        });
        assert!(serde_json::from_value::<SessionEvent>(unknown_required).is_err());

        let unknown_ignorable = serde_json::json!({
            "type": "future/info",
            "seq": 0,
            "time": 1000,
            "ignorable": true,
            "data": { "x": 1 }
        });
        let ev: SessionEvent = serde_json::from_value(unknown_ignorable).unwrap();
        assert_eq!(ev.event_type(), "future/info");
    }

    #[test]
    fn surface_replace_and_empty_system_derive_correctly() {
        let ctx = Context::root();
        let header = SessionHeader {
            version: crate::types::SESSION_FORMAT_VERSION,
            id: SessionId::new("s1"),
            created_at: 1,
            cwd: None,
            parent_session: None,
            is_seeded: false,
            origin: None,
            delegation_depth: Some(0),
            agent_preset: None,
        };
        let sess = Arc::new(Session::new(header, Vec::new(), Some(ctx)));

        // Empty system message produces no model message, keeps seq 0 slot.
        sess.append(
            SessionEventData::SystemMessage {
                turn: 1,
                step: 1,
                message: create_system_message(""),
            },
            Some(SurfaceOp::append()),
            None,
        )
        .unwrap();
        let e1 = sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "old1".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        let e2 = sess
            .append(
                SessionEventData::UserMessage(create_user_message(
                    vec![ContentBlock::Text {
                        text: "old2".into(),
                    }],
                    MessageSource::User,
                )),
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        sess.append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text {
                    text: "compacted".into(),
                }],
                MessageSource::User,
            )),
            Some(SurfaceOp::replace(e1.seq, e2.seq)),
            Some(vec![e1.seq, e2.seq]),
        )
        .unwrap();

        let msgs = sess.derive_messages();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].role(), "user");
        assert!(
            matches!(&msgs[0].content()[0], ContentBlock::Text { text } if text == "compacted")
        );
    }

    #[test]
    fn open_turn_closers_recovers_started_and_unstarted_calls() {
        let events = vec![
            SessionEvent {
                payload: SessionEventData::TurnStart { turn: 1 },
                seq: SessionSeq(0),
                time: 100,
                ignorable: None,
                surface_op: None,
                source_event_seqs: None,
            },
            SessionEvent {
                payload: SessionEventData::StepStart { turn: 1, step: 1 },
                seq: SessionSeq(1),
                time: 101,
                ignorable: None,
                surface_op: None,
                source_event_seqs: None,
            },
            SessionEvent {
                payload: SessionEventData::AssistantMessage {
                    turn: 1,
                    step: 1,
                    message: create_assistant_message(
                        vec![
                            ContentBlock::ToolCall {
                                id: ToolCallId::new("c1"),
                                name: "t1".into(),
                                arguments: "{}".into(),
                            },
                            ContentBlock::ToolCall {
                                id: ToolCallId::new("c2"),
                                name: "t2".into(),
                                arguments: "{}".into(),
                            },
                        ],
                        "deepseek-official",
                        "deepseek-flash",
                        None,
                    ),
                    stream: Vec::new(),
                    usage: None,
                    interrupted: None,
                },
                seq: SessionSeq(2),
                time: 102,
                ignorable: None,
                surface_op: Some(SurfaceOp::append()),
                source_event_seqs: None,
            },
            SessionEvent {
                payload: SessionEventData::ToolCall {
                    turn: 1,
                    step: 1,
                    call_id: ToolCallId::new("c1"),
                    name: "t1".into(),
                    arguments: "{}".into(),
                },
                seq: SessionSeq(3),
                time: 103,
                ignorable: None,
                surface_op: None,
                source_event_seqs: None,
            },
        ];

        let closers = open_turn_closers(&events, OpenTurnCloseCause::Interrupted);
        assert_eq!(closers.len(), 4);
        match &closers[0].payload {
            SessionEventData::ToolResult { error: Some(e), .. } => {
                assert_eq!(e.code, TOOL_OUTCOME_UNKNOWN);
            }
            other => panic!("unexpected closer[0]: {other:?}"),
        }
        match &closers[1].payload {
            SessionEventData::ToolResult { error: Some(e), .. } => {
                assert_eq!(e.code, TOOL_NOT_STARTED);
            }
            other => panic!("unexpected closer[1]: {other:?}"),
        }
        assert!(matches!(
            closers[2].payload,
            SessionEventData::StepEnd { turn: 1, step: 1 }
        ));
        assert!(matches!(
            closers[3].payload,
            SessionEventData::TurnEnd {
                turn: 1,
                reason: TurnEndReason::Interrupted
            }
        ));
    }

    #[test]
    fn tool_history_uses_active_surface_and_header_declarations() {
        fn tool(name: &str) -> ToolSchema {
            ToolSchema {
                output: None,
                defer_loading: None,
                name: name.into(),
                description: name.into(),
                parameters: serde_json::json!({ "type": "object" }),
            }
        }
        let ctx = Context::root();
        let store = crate::store::SessionStore::new(ctx);
        let session = store
            .create(
                SessionId::new("s_tool_history"),
                crate::types::SessionHeaderMeta::default(),
            )
            .unwrap();
        let config = LlmCallConfig {
            provider: "deepseek".into(),
            model: "deepseek-flash".into(),
            controls: LlmCallControls::default(),
        };
        session
            .append(
                SessionEventData::RequestHeader {
                    header: EpochHeader {
                        config: config.clone(),
                        adapter_defaults: None,
                        tools: Some(vec![tool("a")]),
                    },
                    reason: crate::types::RequestHeaderReason::Initial,
                    starts_series: None,
                },
                None,
                None,
            )
            .unwrap();
        let header = session
            .append(
                SessionEventData::RequestHeader {
                    header: EpochHeader {
                        config,
                        adapter_defaults: None,
                        tools: Some(vec![tool("a"), tool("b")]),
                    },
                    reason: crate::types::RequestHeaderReason::Change,
                    starts_series: None,
                },
                None,
                None,
            )
            .unwrap();
        let update = session
            .append(
                SessionEventData::DeveloperMessage {
                    turn: 1,
                    step: 1,
                    message: create_developer_message(
                        vec![ContentBlock::ToolAddition {
                            tool_name: "b".into(),
                        }],
                        MessageSource::Other(serde_json::json!({ "kind": "tool-registry" })),
                    ),
                    header_seq: Some(header.seq),
                },
                Some(SurfaceOp::append()),
                None,
            )
            .unwrap();
        let history = session.derive_tool_history();
        assert_eq!(history.tools.len(), 2);
        assert_eq!(history.updates.len(), 1);
        assert_eq!(history.updates[0].additions[0].name, "b");

        session
            .append(
                SessionEventData::SystemMessage {
                    turn: 1,
                    step: 1,
                    message: create_system_message(""),
                },
                Some(SurfaceOp::replace(update.seq, update.seq)),
                None,
            )
            .unwrap();
        assert!(session.derive_tool_history().updates.is_empty());
    }
}
