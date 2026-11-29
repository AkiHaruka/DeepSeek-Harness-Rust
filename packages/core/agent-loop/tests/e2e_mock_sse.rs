use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dsh_agent::{AgentPlugin, AgentRegistry, ModelSelection, PreStepDecision, PreStepInput};
use dsh_agent_loop::{AgentLoopPlugin, LlmRetryPlugin};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_llm::{
    ContentBlock, LlmRuntime, MessageSource, ToolSchema, create_user_message, extract_text_content,
};
use dsh_llm_deepseek::{DeepSeekAdapter, DeepSeekAdapterConfig};
use dsh_session::{
    AgentCancelCause, SessionEventData, SessionHeaderMeta, SessionPersistence, SessionPlugin,
    SessionStore, TurnEndReason,
};
use dsh_session_persistence_jsonl::{
    JsonlCompression, JsonlPersistenceConfig, JsonlSessionPersistence,
};
use dsh_system_prompt::{
    SystemPromptConfig, SystemPromptService, register_section_admission_projection,
};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{ReasoningEffortId, SessionId, random_uuid};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct AddTool;

impl ToolDefinition for AddTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "add_numbers".into(),
            description: "Add a and b".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "a": { "type": "integer" },
                    "b": { "type": "integer" }
                },
                "required": ["a", "b"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let a = exec
                .arguments
                .get("a")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let b = exec
                .arguments
                .get("b")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            ToolExecutionResult::ok_text(exec.call_id.clone(), format!("{}", a + b))
        })
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut content_length: Option<usize> = None;
    let mut header_end: Option<usize> = None;

    loop {
        let n = stream.read(&mut tmp).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            header_end = Some(pos + 4);
            let hdrs = String::from_utf8_lossy(&buf[..pos]);
            for line in hdrs.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_length = v.trim().parse().ok();
                }
            }
        }
        if let Some(he) = header_end {
            let need = content_length.unwrap_or(0);
            if buf.len() >= he + need {
                return String::from_utf8_lossy(&buf[he..he + need]).into_owned();
            }
        }
    }
    String::new()
}

fn sse_event(val: Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(&val).unwrap())
}

async fn setup_runtime(
    base_url: String,
    session_dir: std::path::PathBuf,
) -> (Context, Arc<SessionStore>, Arc<AgentRegistry>) {
    let ctx = Context::root();
    let llm = LlmRuntime::new(ctx.clone());
    llm.register_adapter(Arc::new(DeepSeekAdapter::from_config(
        DeepSeekAdapterConfig {
            provider: "deepseek-official".into(),
            base_url: Some(base_url),
            api_key: Some("test-key".into()),
            max_tokens: 4096,
            stream_idle_timeout_ms: 5_000,
            ..Default::default()
        },
    )))
    .unwrap();

    SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
    let sessions = ctx.get::<SessionStore>().unwrap();
    let jsonl = JsonlSessionPersistence::new(JsonlPersistenceConfig {
        root: Some(session_dir),
        compression: JsonlCompression::Zstd,
    });
    sessions.set_persistence(Arc::clone(&jsonl) as Arc<dyn SessionPersistence>);

    let jc = Arc::clone(&jsonl);
    ctx.on_emit(
        "session/created",
        move |ev: &dsh_session::SessionCreatedEvent| {
            jc.enqueue_create(ev.session.header().clone(), ev.session.snapshot_events());
        },
    );
    let je = Arc::clone(&jsonl);
    ctx.on_emit(
        "session/event",
        move |ev: &dsh_session::SessionEventNotification| {
            je.enqueue_append(
                ev.session.id().clone(),
                ev.session.header().cwd.clone(),
                ev.event.clone(),
            );
        },
    );

    dsh_session_projection::SessionProjectionRegistry::new(&ctx);
    register_section_admission_projection(&ctx).unwrap();
    SystemPromptService::new(
        ctx.clone(),
        SystemPromptConfig {
            persona_prefix: "Test {{model}}".into(),
            ..Default::default()
        },
    );
    let tools = ToolsService::new(ctx.clone());
    tools.register(Arc::new(AddTool));

    AgentPlugin.apply(&ctx, Value::Null).await.unwrap();
    AgentLoopPlugin.apply(&ctx, Value::Null).await.unwrap();
    LlmRetryPlugin.apply(&ctx, Value::Null).await.unwrap();

    let agents = ctx.get::<AgentRegistry>().unwrap();
    (ctx, sessions, agents)
}

#[tokio::test]
async fn e2e_tool_loop_signature_replay_and_jsonl_resume() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
    let bodies_srv = Arc::clone(&captured_bodies);
    let step_counter = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&step_counter);

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let body_str = read_http_request(&mut sock).await;
            let parsed: Value = serde_json::from_str(&body_str).unwrap_or(Value::Null);
            bodies_srv.lock().push(parsed);
            let call_num = sc.fetch_add(1, Ordering::SeqCst);

            if call_num == 0 {
                let mut sse = String::new();
                sse.push_str(&sse_event(json!({
                    "type": "message_start",
                    "message": { "usage": { "input_tokens": 10, "output_tokens": 0 } }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": { "type": "thinking", "thinking": "" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": { "type": "thinking_delta", "thinking": "compute 2+3" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": { "type": "signature_delta", "signature": "sig-step-1" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_stop",
                    "index": 0
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_start",
                    "index": 1,
                    "content_block": { "type": "tool_use", "id": "call_add_1", "name": "add_numbers", "input": {} }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_delta",
                    "index": 1,
                    "delta": { "type": "input_json_delta", "partial_json": "{\"a\":2,\"b\":3}" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_stop",
                    "index": 1
                })));
                sse.push_str(&sse_event(json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "tool_use" },
                    "usage": { "output_tokens": 12 }
                })));
                sse.push_str(&sse_event(json!({ "type": "message_stop" })));

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    sse.len(),
                    sse
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                let mut sse = String::new();
                sse.push_str(&sse_event(json!({
                    "type": "message_start",
                    "message": { "usage": { "input_tokens": 20, "output_tokens": 0 } }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": { "type": "text", "text": "" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": { "type": "text_delta", "text": "答案是 5" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_stop",
                    "index": 0
                })));
                sse.push_str(&sse_event(json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "end_turn" },
                    "usage": { "output_tokens": 8 }
                })));
                sse.push_str(&sse_event(json!({ "type": "message_stop" })));

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    sse.len(),
                    sse
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let dir = std::env::temp_dir().join(format!("dsh-e2e-{}", random_uuid()));
    let (ctx, sessions, agents) =
        setup_runtime(format!("http://{addr}/anthropic"), dir.clone()).await;

    let sid = SessionId::new(format!("session-{}", random_uuid()));
    let sess = sessions
        .create(sid.clone(), SessionHeaderMeta::default())
        .unwrap();
    let agent = agents
        .create(
            Arc::clone(&sess),
            ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: Some(ReasoningEffortId::new("high")),
            },
        )
        .await
        .unwrap();

    agent.followup(create_user_message(
        vec![ContentBlock::Text {
            text: "2+3=?".into(),
        }],
        MessageSource::User,
    ));
    let reason = agent.when_idle().await;
    assert_eq!(reason, Some(TurnEndReason::Completed));
    sessions.flush(&sid).await.unwrap();

    // Verify step 2 HTTP request carried replayed thinking signature & tool result.
    {
        let bodies = captured_bodies.lock();
        assert_eq!(bodies.len(), 2);
        let step2_msgs = bodies[1]["messages"].as_array().unwrap();
        assert_eq!(step2_msgs[1]["role"], "assistant");
        assert_eq!(step2_msgs[1]["content"][0]["signature"], "sig-step-1");
        assert_eq!(step2_msgs[2]["role"], "user");
        assert_eq!(step2_msgs[2]["content"][0]["type"], "tool_result");
        assert_eq!(step2_msgs[2]["content"][0]["content"][0]["text"], "5");
    }

    // Reopen session from fresh SessionStore to verify JSONL v4 disk round-trip.
    let ctx2 = Context::root();
    SessionPlugin.apply(&ctx2, Value::Null).await.unwrap();
    let sessions2 = ctx2.get::<SessionStore>().unwrap();
    let jsonl2 = JsonlSessionPersistence::new(JsonlPersistenceConfig {
        root: Some(dir.clone()),
        compression: JsonlCompression::Zstd,
    });
    sessions2.set_persistence(jsonl2 as Arc<dyn SessionPersistence>);
    let resumed = sessions2.resume(&sid, None).await.unwrap();
    let msgs = resumed.derive_messages();
    let last_text = extract_text_content(msgs.last().unwrap().content(), "", false);
    assert_eq!(last_text, "答案是 5");

    ctx.dispose();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn e2e_pre_step_reject_returns_blocked() {
    let dir = std::env::temp_dir().join(format!("dsh-e2e-blk-{}", random_uuid()));
    let (ctx, sessions, agents) =
        setup_runtime("http://127.0.0.1:9/anthropic".into(), dir.clone()).await;

    ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
        "agent/pre-step",
        EventOptions::default(),
        |_, _| Box::pin(async { PreStepDecision::Reject }),
    );

    let sid = SessionId::new(format!("session-{}", random_uuid()));
    let sess = sessions.create(sid, SessionHeaderMeta::default()).unwrap();
    let agent = agents
        .create(
            sess,
            ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();

    agent.followup(create_user_message(
        vec![ContentBlock::Text { text: "go".into() }],
        MessageSource::User,
    ));
    let reason = agent.when_idle().await;
    assert_eq!(reason, Some(TurnEndReason::Blocked));

    ctx.dispose();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn e2e_request_error_triggers_retry_and_recovers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let cnt = Arc::clone(&count);

    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let _ = read_http_request(&mut sock).await;
            let n = cnt.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                let err_body = r#"{"error":{"type":"api_error","message":"temporary 500"}}"#;
                let resp = format!(
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nRetry-After: 0.01\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    err_body.len(),
                    err_body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                let mut sse = String::new();
                sse.push_str(&sse_event(json!({
                    "type": "message_start",
                    "message": { "usage": { "input_tokens": 5, "output_tokens": 0 } }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_start",
                    "index": 0,
                    "content_block": { "type": "text", "text": "recovered" }
                })));
                sse.push_str(&sse_event(json!({
                    "type": "content_block_stop",
                    "index": 0
                })));
                sse.push_str(&sse_event(json!({
                    "type": "message_delta",
                    "delta": { "stop_reason": "end_turn" },
                    "usage": { "output_tokens": 2 }
                })));
                sse.push_str(&sse_event(json!({ "type": "message_stop" })));
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    sse.len(),
                    sse
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let dir = std::env::temp_dir().join(format!("dsh-e2e-retry-{}", random_uuid()));
    let (ctx, sessions, agents) =
        setup_runtime(format!("http://{addr}/anthropic"), dir.clone()).await;

    let sid = SessionId::new(format!("session-{}", random_uuid()));
    let sess = sessions.create(sid, SessionHeaderMeta::default()).unwrap();
    let agent = agents
        .create(
            Arc::clone(&sess),
            ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();

    agent.followup(create_user_message(
        vec![ContentBlock::Text { text: "hi".into() }],
        MessageSource::User,
    ));
    let reason = agent.when_idle().await;
    assert_eq!(reason, Some(TurnEndReason::Completed));
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let events = sess.snapshot_events();
    let retry = events
        .iter()
        .find_map(|event| match &event.payload {
            dsh_session::SessionEventData::LlmRetry(retry) => Some((event, retry)),
            _ => None,
        })
        .expect("retry decision must be durable before the wait");
    assert_eq!(retry.1.retry, 1);
    assert_eq!(retry.1.provider, "deepseek-official");
    assert_eq!(retry.1.delay_ms, 10.0);
    assert_eq!(retry.1.max_retries, Some(5));
    assert!(retry.0.surface_op.is_none());
    assert!(retry.0.source_event_seqs.is_none());
    let started = events
        .iter()
        .find_map(|event| match &event.payload {
            dsh_session::SessionEventData::LlmRetryStarted(started) => Some(started),
            _ => None,
        })
        .expect("completed retry wait must be durable before the next attempt");
    assert_eq!(started.retry_id, retry.1.retry_id);
    assert_eq!(started.retry, 1);
    let first_attempt = sess
        .snapshot_events()
        .into_iter()
        .find_map(|event| match event.payload {
            dsh_session::SessionEventData::AssistantAttempt { stream, .. } => Some(stream),
            _ => None,
        })
        .expect("pre-stream failure must persist an assistant attempt");
    assert!(first_attempt.iter().any(|record| matches!(
        record,
        dsh_llm::AssistantStreamRecord::Chunk {
            chunk: dsh_llm::StreamChunk::Finish {
                reason: dsh_llm::FinishReason::Error { .. },
                ..
            },
            ..
        }
    )));

    ctx.dispose();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn e2e_mid_stream_abort_persists_interrupted_prefix() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let _ = read_http_request(&mut sock).await;
            let mut head = String::new();
            head.push_str(&sse_event(json!({
                "type": "message_start",
                "message": { "usage": { "input_tokens": 5, "output_tokens": 0 } }
            })));
            head.push_str(&sse_event(json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": { "type": "text", "text": "" }
            })));
            head.push_str(&sse_event(json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": { "type": "text_delta", "text": "partial prefix" }
            })));
            let resp_hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:X}\r\n{}\r\n",
                head.len(),
                head
            );
            let _ = sock.write_all(resp_hdr.as_bytes()).await;
            let _ = sock.flush().await;
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        }
    });

    let dir = std::env::temp_dir().join(format!("dsh-e2e-abort-{}", random_uuid()));
    let (ctx, sessions, agents) =
        setup_runtime(format!("http://{addr}/anthropic"), dir.clone()).await;

    let sid = SessionId::new(format!("session-{}", random_uuid()));
    let sess = sessions.create(sid, SessionHeaderMeta::default()).unwrap();
    let agent = agents
        .create(
            Arc::clone(&sess),
            ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();

    agent.followup(create_user_message(
        vec![ContentBlock::Text { text: "hi".into() }],
        MessageSource::User,
    ));

    // Wait until partial text chunk arrives in stream, then abort.
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    agent.cancel(AgentCancelCause::User);
    let reason = agent.when_idle().await;
    assert!(matches!(reason, Some(TurnEndReason::Aborted { .. })));

    let has_interrupted_msg = sess.snapshot_events().iter().any(|ev| {
        matches!(
            &ev.payload,
            SessionEventData::AssistantMessage {
                interrupted: Some(true),
                message,
                ..
            } if extract_text_content(&message.content, "", false) == "partial prefix"
        )
    });
    assert!(
        has_interrupted_msg,
        "expected interrupted assistant/message persisted"
    );

    ctx.dispose();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn e2e_coding_tools_write_edit_read_and_shell_loop() {
    let dir = std::env::temp_dir().join(format!("dsh_e2e_coding_{}", random_uuid()));
    let ws = dir.join("ws");
    let sess_dir = dir.join("sessions");
    std::fs::create_dir_all(&ws).unwrap();
    let target_file = ws.join("note.txt");
    let target_str = target_file.to_string_lossy().into_owned();

    let call1 =
        serde_json::json!({ "file_path": target_str, "content": "alpha_value\n" }).to_string();
    let call2 = serde_json::json!({
        "file_path": target_str,
        "old_string": "alpha_value",
        "new_string": "beta_value"
    })
    .to_string();
    let call3 =
        serde_json::json!({ "file_path": target_str, "offset": 1, "limit": 10 }).to_string();

    let make_tool_sse = |id: &str, name: &str, args_json: &str| {
        let mut s = String::new();
        s.push_str(&sse_event(json!({
            "type": "message_start",
            "message": { "usage": { "input_tokens": 5, "output_tokens": 0 } }
        })));
        s.push_str(&sse_event(json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": { "type": "tool_use", "id": id, "name": name, "input": {} }
        })));
        s.push_str(&sse_event(json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "input_json_delta", "partial_json": args_json }
        })));
        s.push_str(&sse_event(
            json!({ "type": "content_block_stop", "index": 0 }),
        ));
        s.push_str(&sse_event(json!({
            "type": "message_delta",
            "delta": { "stop_reason": "tool_use" },
            "usage": { "output_tokens": 10 }
        })));
        s.push_str(&sse_event(json!({ "type": "message_stop" })));
        s
    };

    let mut sse4 = String::new();
    sse4.push_str(&sse_event(json!({
        "type": "message_start",
        "message": { "usage": { "input_tokens": 5, "output_tokens": 0 } }
    })));
    sse4.push_str(&sse_event(json!({
        "type": "content_block_start",
        "index": 0,
        "content_block": { "type": "text", "text": "" }
    })));
    sse4.push_str(&sse_event(json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": { "type": "text_delta", "text": "all tools verified" }
    })));
    sse4.push_str(&sse_event(
        json!({ "type": "content_block_stop", "index": 0 }),
    ));
    sse4.push_str(&sse_event(json!({
        "type": "message_delta",
        "delta": { "stop_reason": "end_turn" },
        "usage": { "output_tokens": 5 }
    })));
    sse4.push_str(&sse_event(json!({ "type": "message_stop" })));

    let responses = vec![
        make_tool_sse("t1", "write", &call1),
        make_tool_sse("t2", "edit", &call2),
        make_tool_sse("t3", "read", &call3),
        sse4,
    ];

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let idx = Arc::new(AtomicUsize::new(0));
    let idx_srv = Arc::clone(&idx);
    tokio::spawn(async move {
        for sse in responses {
            if let Ok((mut sock, _)) = listener.accept().await {
                let _ = read_http_request(&mut sock).await;
                idx_srv.fetch_add(1, Ordering::SeqCst);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{}",
                    sse.len(),
                    sse
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let (ctx, sessions, agents) = setup_runtime(format!("http://{addr}/anthropic"), sess_dir).await;
    dsh_sandbox::WorkingDirectoryPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_sandbox::SandboxPolicyPlugin
        .apply(
            &ctx,
            json!({
                "mode": "workspace-write",
                "workspaceRoot": ws.to_string_lossy()
            }),
        )
        .await
        .unwrap();
    dsh_fs::FsLocalPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_fs::ToolFsPlugin.apply(&ctx, Value::Null).await.unwrap();
    dsh_compaction::TimeoutPolicyPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_compaction::TokenMeterPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_compaction::SpillLocalPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_compaction::SpillPolicyPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_context::ToolTodoPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();

    let sid = SessionId::new(format!("session-{}", random_uuid()));
    let sess = sessions
        .create(
            sid,
            SessionHeaderMeta {
                cwd: Some(ws.to_string_lossy().into_owned()),
                ..Default::default()
            },
        )
        .unwrap();
    let agent = agents
        .create(
            Arc::clone(&sess),
            ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();

    agent.followup(create_user_message(
        vec![ContentBlock::Text {
            text: "write, edit and read note.txt".into(),
        }],
        MessageSource::User,
    ));
    let reason = agent.when_idle().await;
    assert!(matches!(reason, Some(TurnEndReason::Completed)));
    assert_eq!(
        std::fs::read_to_string(&target_file).unwrap(),
        "beta_value\n"
    );
    assert_eq!(idx.load(Ordering::SeqCst), 4);

    ctx.dispose();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn e2e_subagent_spawn_fork_and_send_message() {
    let dir = std::env::temp_dir().join(format!("dsh_e2e_sub_{}", random_uuid()));
    std::fs::create_dir_all(&dir).unwrap();

    let make_text_sse = |id: &str, text: &str| {
        let mut s = String::new();
        s.push_str(&sse_event(json!({
            "type": "message_start",
            "message": { "usage": { "input_tokens": 5, "output_tokens": 0 } }
        })));
        s.push_str(&sse_event(json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": { "type": "text", "text": "" }
        })));
        s.push_str(&sse_event(json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "text_delta", "text": text }
        })));
        s.push_str(&sse_event(
            json!({ "type": "content_block_stop", "index": 0 }),
        ));
        s.push_str(&sse_event(json!({
            "type": "message_delta",
            "delta": { "stop_reason": "end_turn" },
            "usage": { "output_tokens": 4 }
        })));
        s.push_str(&sse_event(json!({ "type": "message_stop", "id": id })));
        s
    };

    let make_tool_call_sse = |id: &str, name: &str, args: Value| {
        let mut s = String::new();
        s.push_str(&sse_event(json!({
            "type": "message_start",
            "message": { "usage": { "input_tokens": 5, "output_tokens": 0 } }
        })));
        s.push_str(&sse_event(json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": { "type": "tool_use", "id": id, "name": name, "input": {} }
        })));
        s.push_str(&sse_event(json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "input_json_delta", "partial_json": args.to_string() }
        })));
        s.push_str(&sse_event(json!({ "type": "content_block_stop", "index": 0 })));
        s.push_str(&sse_event(json!({
            "type": "message_delta",
            "delta": { "stop_reason": "tool_use" },
            "usage": { "output_tokens": 8 }
        })));
        s.push_str(&sse_event(json!({ "type": "message_stop" })));
        s
    };

    let subagent_call = make_tool_call_sse(
        "sub_1",
        "subagent",
        json!({ "description": "compute answer", "prompt": "compute answer" }),
    );
    let child_answer = make_text_sse("spawn_child", "child_answer_42");
    let wait_for_child = make_tool_call_sse(
        "wait_1",
        "wait_agent",
        json!({ "timeout_ms": 10_000 }),
    );
    let parent_final = make_text_sse("parent_final", "parent received child_answer_42");
    let fallback = make_text_sse("fallback", "continue");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let cap_srv = Arc::clone(&captured);
    tokio::spawn(async move {
        loop {
            if let Ok((mut sock, _)) = listener.accept().await {
                let req = read_http_request(&mut sock).await;
                let request = req.clone();
                cap_srv.lock().push(req);
                let sse = if request.contains("child_answer_42") {
                    parent_final.clone()
                } else if request.contains("compute answer")
                    && !request.contains("delegate to subagent")
                {
                    child_answer.clone()
                } else if request.contains("delegate to subagent")
                    && !request.contains("tool_result")
                {
                    subagent_call.clone()
                } else if request.contains("delegate to subagent")
                    && request.contains("tool_result")
                    && request.contains("wait_1")
                {
                    parent_final.clone()
                } else if request.contains("delegate to subagent")
                    && request.contains("tool_result")
                {
                    wait_for_child.clone()
                } else {
                    fallback.clone()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{}",
                    sse.len(),
                    sse
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let (ctx, sessions, agents) =
        setup_runtime(format!("http://{addr}/anthropic"), dir.clone()).await;
    dsh_agent_loop::SessionCheckpointPolicyPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_subagent::SubagentPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_subagent::SubagentSpawnInProcessPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_subagent::SubagentForkInProcessPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();
    dsh_subagent::ToolSubagentPlugin
        .apply(&ctx, json!({ "provider": "spawn", "toolName": "subagent" }))
        .await
        .unwrap();
    dsh_subagent::ToolSubagentPlugin
        .apply(
            &ctx,
            json!({ "provider": "fork", "toolName": "subagent_fork" }),
        )
        .await
        .unwrap();
    dsh_subagent::ToolSubagentControlPlugin
        .apply(&ctx, Value::Null)
        .await
        .unwrap();

    let sid = SessionId::new(format!("session-{}", random_uuid()));
    let sess = sessions.create(sid, SessionHeaderMeta::default()).unwrap();
    let tools = ctx.get::<ToolsService>().unwrap();
    let tool_names = tools
        .schemas_for_session(sess.id())
        .into_iter()
        .map(|schema| schema.name)
        .collect::<Vec<_>>();
    assert!(tool_names.iter().any(|name| name == "subagent"));
    assert!(tool_names.iter().any(|name| name == "subagent_fork"));
    let agent = agents
        .create(
            Arc::clone(&sess),
            ModelSelection {
                provider: "deepseek-official".into(),
                model: "deepseek-flash".into(),
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();

    agent.followup(create_user_message(
        vec![ContentBlock::Text {
            text: "delegate to subagent".into(),
        }],
        MessageSource::User,
    ));
    let reason = agent.when_idle().await;
    assert!(
        matches!(reason, Some(TurnEndReason::Completed)),
        "reason: {reason:?}; captured requests: {:#?}",
        captured.lock()
    );

    let reqs = captured.lock();
    assert!(
        reqs.iter().any(|req| req.contains("compute answer")),
        "no child request captured: {reqs:#?}"
    );
    let messages = sess.derive_messages();
    assert!(messages.iter().any(|message| {
        message.role() == "assistant"
            && extract_text_content(message.content(), "\n", true).contains("child_answer_42")
    }), "parent final message missing child answer; requests: {reqs:#?}; messages: {messages:#?}");

    ctx.dispose();
    let _ = std::fs::remove_dir_all(&dir);
}
