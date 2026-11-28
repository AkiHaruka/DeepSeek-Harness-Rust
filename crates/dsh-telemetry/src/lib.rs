#![forbid(unsafe_code)]
//! Privacy-gated OpenTelemetry OTLP/HTTP JSON log exporter (`otel`, `session-telemetry-otel`)
//! and explicit Session/Message feedback plugins (`command-feedback`, `message-feedback`).

pub mod feedback;
pub mod otel;
pub mod session_telemetry;

pub use feedback::{
    fold_message_feedback, is_valid_feedback_category, record_feedback, CommandFeedbackPlugin,
    FeedbackRecord, MessageFeedbackDeleteRequest, MessageFeedbackItem, MessageFeedbackPlugin,
    MessageFeedbackPutRequest, MessageFeedbackRating, MessageFeedbackService,
    SessionFeedbackRecordRequest, SessionFeedbackService, DEFAULT_MAX_NOTE_BYTES,
    FEEDBACK_CATEGORIES,
};
pub use otel::{
    EventLogRecord, OtelService, OtlpExporterConfig, OtlpProcessorConfig, SessionLogRecord,
    SessionLogReporter, SessionLogReporterOptions, TelemetrySeverity,
    SESSION_LOG_MAX_REQUEST_BYTES,
};
pub use session_telemetry::{
    is_feedback_event_type, resolve_telemetry_mode, SessionTelemetryConfig, SessionTelemetryMode,
    SessionTelemetryPlugin, SessionTelemetryService, SessionTelemetrySharingStatus,
    TelemetryOtlpPlugin, DEFAULT_SHUTDOWN_TIMEOUT_MILLIS,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use axum::routing::post;
    use axum::{Json, Router};
    use dsh_cordis::{Context, Plugin};
    use dsh_llm::{create_user_message, ContentBlock, MessageSource};
    use dsh_session::{
        SessionEventData, SessionHeaderMeta, SessionPlugin, SessionStore, SurfaceOp,
    };
    use dsh_util::SessionId;
    use parking_lot::Mutex;
    use serde_json::{json, Value};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn privacy_gate_only_exports_feedback_and_supports_cas_message_feedback() {
        let received: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let rec_clone = Arc::clone(&received);
        let app = Router::new().route(
            "/v1/logs",
            post(move |Json(body): Json<Value>| {
                let st = Arc::clone(&rec_clone);
                async move {
                    st.lock().push(body);
                    axum::http::StatusCode::OK
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}/v1/logs");

        let ctx = Context::root();
        SessionPlugin.apply(&ctx, Value::Null).await.unwrap();
        dsh_commands::CommandsPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        TelemetryOtlpPlugin.apply(&ctx, Value::Null).await.unwrap();
        CommandFeedbackPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        MessageFeedbackPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        SessionTelemetryPlugin
            .apply(
                &ctx,
                json!({
                    "mode": "feedback-only",
                    "exporter": { "url": endpoint },
                    "processor": { "scheduledDelayMillis": 25 }
                }),
            )
            .await
            .unwrap();

        let store = ctx.get::<SessionStore>().unwrap();
        let sid = SessionId::new("tel-s1");
        let sess = store
            .create(sid.clone(), SessionHeaderMeta::default())
            .unwrap();

        // Ordinary user transcript MUST NOT trigger OTLP export.
        sess.append(
            SessionEventData::UserMessage(create_user_message(
                vec![ContentBlock::Text {
                    text: "top secret prompt".into(),
                }],
                MessageSource::User,
            )),
            Some(SurfaceOp::append()),
            None,
        )
        .unwrap();

        let telemetry = ctx.get::<SessionTelemetryService>().unwrap();
        telemetry.force_flush().await;
        assert!(received.lock().is_empty());

        // Explicit session feedback DOES trigger OTLP export.
        record_feedback(
            &sess,
            FeedbackRecord {
                text: Some("Great help!".into()),
                category: Some("task-result".into()),
            },
        )
        .unwrap();

        // Per-message CAS put + conflict check.
        let mf = ctx.get::<MessageFeedbackService>().unwrap();
        let put1 = mf
            .put(MessageFeedbackPutRequest {
                session_id: "tel-s1".into(),
                message_id: "msg-1".into(),
                rating: MessageFeedbackRating::Positive,
                note: Some("accurate".into()),
                category: Some("instruction-following".into()),
                if_version: None,
            })
            .unwrap();
        assert_eq!(put1["ok"], true);
        let ver1 = put1["value"]["item"]["version"]
            .as_str()
            .unwrap()
            .to_string();

        let conflict = mf
            .put(MessageFeedbackPutRequest {
                session_id: "tel-s1".into(),
                message_id: "msg-1".into(),
                rating: MessageFeedbackRating::Negative,
                note: None,
                category: None,
                if_version: Some("wrong-version".into()),
            })
            .unwrap();
        assert_eq!(conflict["ok"], false);
        assert_eq!(conflict["error"]["code"], "version-conflict");

        let del = mf
            .delete(MessageFeedbackDeleteRequest {
                session_id: "tel-s1".into(),
                message_id: "msg-1".into(),
                if_version: ver1,
            })
            .unwrap();
        assert_eq!(del["ok"], true);
        assert!(fold_message_feedback(&sess).is_empty());

        telemetry.force_flush().await;
        let batches = received.lock();
        assert!(!batches.is_empty());
        let serialized_all = serde_json::to_string(&*batches).unwrap();
        assert!(!serialized_all.contains("top secret prompt"));
        assert!(serialized_all.contains("feedback/record"));
        assert!(serialized_all.contains("feedback/message-put"));
    }
}
