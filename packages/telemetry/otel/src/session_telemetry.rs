//! Privacy-gated Session telemetry (`ctx.sessionTelemetry`) aligned with
//! `@deepseek-ai/dsh-session-telemetry-otel`.
//!
//! Only explicit feedback mutations (`feedback/record`, `feedback/message-put`,
//! `feedback/message-delete`) enqueue OTLP records; normal conversation events
//! are never exported during normal operation.

use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_session::SessionEventNotification;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::otel::{
    OtelService, OtlpExporterConfig, OtlpProcessorConfig, SessionLogRecord, SessionLogReporter,
    SessionLogReporterOptions, TelemetrySeverity, SESSION_LOG_MAX_REQUEST_BYTES,
};

pub const DEFAULT_SHUTDOWN_TIMEOUT_MILLIS: u64 = 3_000;
const DISABLED_FEEDBACK_WARNING: &str =
    "session-telemetry-otel: telemetry is disabled (DSH_TELEMETRY_DISABLED=1); recorded feedback stays local";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum SessionTelemetryMode {
    #[default]
    #[serde(alias = "FEEDBACK_ONLY")]
    FeedbackOnly,
    #[serde(alias = "DISABLED")]
    Disabled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionTelemetrySharingStatus {
    pub enabled: bool,
    pub mode: SessionTelemetryMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SessionTelemetryConfig {
    #[serde(default)]
    pub mode: SessionTelemetryMode,
    #[serde(default)]
    pub exporter: OtlpExporterConfig,
    #[serde(default)]
    pub processor: OtlpProcessorConfig,
    pub shutdown_timeout_millis: Option<u64>,
    pub max_request_bytes: Option<usize>,
}

pub fn resolve_telemetry_mode(configured: SessionTelemetryMode) -> SessionTelemetryMode {
    if std::env::var("DSH_TELEMETRY_DISABLED").ok().as_deref() == Some("1") {
        return SessionTelemetryMode::Disabled;
    }
    configured
}

pub fn is_feedback_event_type(event_type: &str) -> bool {
    matches!(
        event_type,
        "feedback/record" | "feedback/message-put" | "feedback/message-delete"
    )
}

/// Sanitize a feedback event envelope for OTLP export without dumping unrelated transcript messages.
fn sanitize_feedback_envelope(ev: &dsh_session::SessionEvent) -> Value {
    let val = serde_json::to_value(ev).unwrap_or(Value::Null);
    let data = val.get("data").cloned().unwrap_or(Value::Null);
    json!({
        "type": ev.event_type(),
        "seq": ev.seq.as_u64(),
        "time": ev.time,
        "data": data,
    })
}

pub struct SessionTelemetryService {
    pub sharing: SessionTelemetrySharingStatus,
    reporter: Option<Arc<SessionLogReporter>>,
    shutdown_timeout_millis: u64,
}

impl SessionTelemetryService {
    pub fn reporter(&self) -> Option<&Arc<SessionLogReporter>> {
        self.reporter.as_ref()
    }

    pub async fn force_flush(&self) {
        if let Some(ref rep) = self.reporter {
            rep.force_flush(self.shutdown_timeout_millis).await;
        }
    }

    pub async fn shutdown(&self) {
        if let Some(ref rep) = self.reporter {
            rep.shutdown(self.shutdown_timeout_millis).await;
        }
    }
}

pub struct TelemetryOtlpPlugin;

impl Plugin for TelemetryOtlpPlugin {
    fn name(&self) -> &'static str {
        "otel"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            OtelService::new(ctx);
            Ok(())
        })
    }
}

pub struct SessionTelemetryPlugin;

impl Plugin for SessionTelemetryPlugin {
    fn name(&self) -> &'static str {
        "session-telemetry-otel"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["sessions", "otel"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SessionTelemetryConfig = if config.is_null() {
                SessionTelemetryConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let mode = resolve_telemetry_mode(cfg.mode);
            let shutdown_timeout_millis = cfg
                .shutdown_timeout_millis
                .unwrap_or(DEFAULT_SHUTDOWN_TIMEOUT_MILLIS);
            if shutdown_timeout_millis == 0 || shutdown_timeout_millis > i32::MAX as u64 {
                anyhow::bail!("session-telemetry-otel: invalid shutdownTimeoutMillis");
            }

            if mode == SessionTelemetryMode::Disabled {
                let svc = Arc::new(SessionTelemetryService {
                    sharing: SessionTelemetrySharingStatus {
                        enabled: false,
                        mode,
                        endpoint: None,
                    },
                    reporter: None,
                    shutdown_timeout_millis,
                });
                ctx.provide_named("sessionTelemetry", Arc::clone(&svc));
                let disp = ctx.on_emit("session/event", |notif: &SessionEventNotification| {
                    if is_feedback_event_type(notif.event.event_type()) {
                        tracing::warn!(
                            session_id = notif.session.id().as_str(),
                            "{DISABLED_FEEDBACK_WARNING}"
                        );
                    }
                });
                ctx.fiber().add_disposer(disp);
                return Ok(());
            }

            let otel = ctx
                .get::<OtelService>()
                .ok_or_else(|| anyhow::anyhow!("otel service not available"))?;

            if let Some(ref u) = cfg.exporter.url
                && u.trim().is_empty()
            {
                anyhow::bail!("session-telemetry-otel: exporter.url must not be blank");
            }

            let max_request_bytes = cfg
                .max_request_bytes
                .unwrap_or(SESSION_LOG_MAX_REQUEST_BYTES);
            let anon_id = resolve_anonymous_user_id();
            let mut resource = Map::new();
            resource.insert("service.name".into(), Value::String("deepseek-harness-rs".into()));
            resource.insert(
                "service.version".into(),
                Value::String(env!("CARGO_PKG_VERSION").into()),
            );
            resource.insert("dsh.anonymous_user_id".into(), Value::String(anon_id));

            let reporter = otel.create_session_log_reporter(SessionLogReporterOptions {
                exporter: cfg.exporter.clone(),
                processor: cfg.processor.clone(),
                max_request_bytes,
                scope_name: "@deepseek-ai/dsh-session-telemetry-otel".into(),
                scope_version: Some(env!("CARGO_PKG_VERSION").into()),
                resource_attributes: resource,
                capture_sink: None,
            })?;

            let endpoint = cfg.exporter.url.clone();
            let svc = Arc::new(SessionTelemetryService {
                sharing: SessionTelemetrySharingStatus {
                    enabled: true,
                    mode,
                    endpoint,
                },
                reporter: Some(Arc::clone(&reporter)),
                shutdown_timeout_millis,
            });
            ctx.provide_named("sessionTelemetry", Arc::clone(&svc));

            let rep_ev = Arc::clone(&reporter);
            let listener_disp = ctx.on_emit("session/event", move |notif: &SessionEventNotification| {
                let ev_type = notif.event.event_type();
                if !is_feedback_event_type(ev_type) {
                    return;
                }
                let mut attrs = Map::new();
                attrs.insert(
                    "dsh.telemetry.mode".into(),
                    Value::String("feedback-only".into()),
                );
                attrs.insert(
                    "dsh.event.count".into(),
                    json!(notif.session.snapshot_events().len()),
                );
                let _ = rep_ev.emit_session_log(&SessionLogRecord {
                    session_id: notif.session.id().clone(),
                    event_seq: notif.event.seq.as_u64(),
                    event_time_ms: notif.event.time,
                    event_type: ev_type.to_string(),
                    redacted_event: sanitize_feedback_envelope(&notif.event),
                    attributes: attrs,
                    severity: TelemetrySeverity::Info,
                });
            });
            ctx.fiber().add_disposer(listener_disp);

            let rep_drop = Arc::clone(&reporter);
            ctx.fiber().add_disposer(Disposer::new(move || {
                let r = Arc::clone(&rep_drop);
                let timeout = shutdown_timeout_millis;
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        r.shutdown(timeout).await;
                    });
                }
            }));

            Ok(())
        })
    }
}

fn resolve_anonymous_user_id() -> String {
    let path = dsh_util::dsh_home_path(&[".anonymous-user-id"]);
    if let Ok(raw) = std::fs::read_to_string(&path) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    dsh_util::random_uuid()
}
