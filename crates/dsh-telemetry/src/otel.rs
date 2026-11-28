//! Lightweight OTLP/HTTP JSON log & span exporter adapted from
//! `opencode-rune/crates/otlp-lite` and aligned with
//! `@deepseek-ai/dsh-telemetry-otel`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dsh_util::SessionId;
use parking_lot::{Mutex, RwLock};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::sync::{mpsc, oneshot};

/// Collector request ceiling in uncompressed UTF-8 bytes, including the OTLP envelope.
pub const SESSION_LOG_MAX_REQUEST_BYTES: usize = 4_000_000;
pub const DEFAULT_MAX_QUEUE_SIZE: usize = 2048;
pub const DEFAULT_MAX_EXPORT_BATCH_SIZE: usize = 512;
pub const DEFAULT_SCHEDULED_DELAY_MS: u64 = 1000;
pub const DEFAULT_EXPORT_TIMEOUT_MS: u64 = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TelemetrySeverity {
    #[default]
    Info,
    Warn,
    Error,
}

impl TelemetrySeverity {
    pub fn severity_number(self) -> u8 {
        match self {
            Self::Info => 9,
            Self::Warn => 13,
            Self::Error => 17,
        }
    }

    pub fn severity_text(self) -> &'static str {
        match self {
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OtlpExporterConfig {
    pub url: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub timeout_millis: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OtlpProcessorConfig {
    pub max_queue_size: Option<usize>,
    pub max_export_batch_size: Option<usize>,
    pub scheduled_delay_millis: Option<u64>,
    pub export_timeout_millis: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct SessionLogReporterOptions {
    pub exporter: OtlpExporterConfig,
    pub processor: OtlpProcessorConfig,
    pub max_request_bytes: usize,
    pub scope_name: String,
    pub scope_version: Option<String>,
    pub resource_attributes: Map<String, Value>,
    pub capture_sink: Option<Arc<Mutex<Vec<Value>>>>,
}

impl SessionLogReporterOptions {
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.max_request_bytes == 0 || self.max_request_bytes > SESSION_LOG_MAX_REQUEST_BYTES {
            anyhow::bail!(
                "session log maxRequestBytes must be an integer between 1 and {SESSION_LOG_MAX_REQUEST_BYTES}"
            );
        }
        let max_q = self.processor.max_queue_size.unwrap_or(DEFAULT_MAX_QUEUE_SIZE);
        let max_b = self
            .processor
            .max_export_batch_size
            .unwrap_or(DEFAULT_MAX_EXPORT_BATCH_SIZE);
        if max_q == 0 || max_b == 0 {
            anyhow::bail!("session log queue and batch sizes must be >= 1");
        }
        if max_b > max_q {
            anyhow::bail!("session log maxExportBatchSize must not exceed maxQueueSize");
        }
        if let Some(ref url) = self.exporter.url {
            let parsed = url::Url::parse(url)
                .map_err(|e| anyhow::anyhow!("invalid OTLP URL {url:?}: {e}"))?;
            if parsed.scheme() != "http" && parsed.scheme() != "https" {
                anyhow::bail!("OTLP exporter URL must be http or https, got {}", parsed.scheme());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct SessionLogRecord {
    pub session_id: SessionId,
    pub event_seq: u64,
    pub event_time_ms: u64,
    pub event_type: String,
    pub redacted_event: Value,
    pub attributes: Map<String, Value>,
    pub severity: TelemetrySeverity,
}

#[derive(Debug, Clone)]
pub struct EventLogRecord {
    pub body: String,
    pub attributes: Map<String, Value>,
    pub severity: TelemetrySeverity,
    pub time_ms: u64,
}

enum WorkerCommand {
    Enqueue { bytes: usize, record: Value },
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

/// Asynchronous byte-bounded OTLP HTTP/JSON log exporter channel.
pub struct SessionLogReporter {
    tx: mpsc::Sender<WorkerCommand>,
    stopped: Arc<AtomicBool>,
    max_request_bytes: usize,
    reported_rejected: Arc<Mutex<HashSet<String>>>,
}

impl SessionLogReporter {
    pub fn start(options: SessionLogReporterOptions) -> anyhow::Result<Arc<Self>> {
        options.validate()?;
        let max_q = options.processor.max_queue_size.unwrap_or(DEFAULT_MAX_QUEUE_SIZE);
        let max_batch = options
            .processor
            .max_export_batch_size
            .unwrap_or(DEFAULT_MAX_EXPORT_BATCH_SIZE);
        let delay_ms = options
            .processor
            .scheduled_delay_millis
            .unwrap_or(DEFAULT_SCHEDULED_DELAY_MS)
            .max(10);
        let export_timeout_ms = options
            .processor
            .export_timeout_millis
            .or(options.exporter.timeout_millis)
            .unwrap_or(DEFAULT_EXPORT_TIMEOUT_MS);

        let (tx, rx) = mpsc::channel(max_q.max(8));
        let stopped = Arc::new(AtomicBool::new(false));
        let max_request_bytes = options.max_request_bytes;
        let endpoint = options.exporter.url.clone();
        let headers_map = options.exporter.headers.clone();
        let scope_name = options.scope_name.clone();
        let scope_version = options.scope_version.clone();
        let resource_attrs = options.resource_attributes.clone();
        let capture_sink = options.capture_sink.clone();

        tokio::spawn(run_export_worker(
            rx,
            endpoint,
            headers_map,
            scope_name,
            scope_version,
            resource_attrs,
            max_batch,
            max_request_bytes,
            delay_ms,
            export_timeout_ms,
            capture_sink,
        ));

        Ok(Arc::new(Self {
            tx,
            stopped,
            max_request_bytes,
            reported_rejected: Arc::new(Mutex::new(HashSet::new())),
        }))
    }

    pub fn emit_session_log(&self, rec: &SessionLogRecord) -> bool {
        if self.stopped.load(Ordering::Acquire) {
            return false;
        }
        let body_str = match serde_json::to_string(&rec.redacted_event) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(%err, "telemetry: failed to serialize redacted session log record");
                return false;
            }
        };
        let mut attrs = Vec::with_capacity(rec.attributes.len() + 2);
        attrs.push(otlp_kv("dsh.session.id", Value::String(rec.session_id.as_str().to_string())));
        attrs.push(otlp_kv("dsh.event.seq", json!(rec.event_seq)));
        attrs.push(otlp_kv("dsh.event.type", Value::String(rec.event_type.clone())));
        for (k, v) in &rec.attributes {
            attrs.push(otlp_kv(k, v.clone()));
        }

        let nanos = u128::from(rec.event_time_ms).saturating_mul(1_000_000);
        let record_json = json!({
            "timeUnixNano": nanos.to_string(),
            "observedTimeUnixNano": now_nanos().to_string(),
            "severityNumber": rec.severity.severity_number(),
            "severityText": rec.severity.severity_text(),
            "body": { "stringValue": body_str },
            "attributes": attrs,
        });
        let encoded_len = serde_json::to_vec(&record_json).map(|v| v.len()).unwrap_or(usize::MAX);
        if encoded_len > self.max_request_bytes {
            let key = format!("{}:{}", rec.session_id.as_str(), rec.event_seq);
            if self.reported_rejected.lock().insert(key) {
                tracing::warn!(
                    session_id = rec.session_id.as_str(),
                    seq = rec.event_seq,
                    bytes = encoded_len,
                    limit = self.max_request_bytes,
                    "telemetry: session log record exceeds maxRequestBytes ceiling; dropped"
                );
            }
            return false;
        }
        match self.tx.try_send(WorkerCommand::Enqueue {
            bytes: encoded_len,
            record: record_json,
        }) {
            Ok(()) => true,
            Err(_) => {
                tracing::warn!("telemetry: session log queue full or closed; record dropped");
                false
            }
        }
    }

    pub fn emit_event(&self, rec: &EventLogRecord) -> bool {
        if self.stopped.load(Ordering::Acquire) {
            return false;
        }
        let attrs: Vec<Value> = rec
            .attributes
            .iter()
            .map(|(k, v)| otlp_kv(k, v.clone()))
            .collect();
        let nanos = u128::from(rec.time_ms).saturating_mul(1_000_000);
        let record_json = json!({
            "timeUnixNano": nanos.to_string(),
            "observedTimeUnixNano": now_nanos().to_string(),
            "severityNumber": rec.severity.severity_number(),
            "severityText": rec.severity.severity_text(),
            "body": { "stringValue": rec.body },
            "attributes": attrs,
        });
        let encoded_len = serde_json::to_vec(&record_json).map(|v| v.len()).unwrap_or(usize::MAX);
        self.tx
            .try_send(WorkerCommand::Enqueue {
                bytes: encoded_len,
                record: record_json,
            })
            .is_ok()
    }

    pub async fn force_flush(&self, timeout_ms: u64) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(WorkerCommand::Flush(tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await;
        }
    }

    pub async fn shutdown(&self, timeout_ms: u64) {
        self.stopped.store(true, Ordering::Release);
        let (tx, rx) = oneshot::channel();
        if self.tx.send(WorkerCommand::Shutdown(tx)).await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_export_worker(
    mut rx: mpsc::Receiver<WorkerCommand>,
    endpoint: Option<String>,
    headers_map: HashMap<String, String>,
    scope_name: String,
    scope_version: Option<String>,
    resource_attrs: Map<String, Value>,
    max_batch: usize,
    max_request_bytes: usize,
    delay_ms: u64,
    export_timeout_ms: u64,
    capture_sink: Option<Arc<Mutex<Vec<Value>>>>,
) {
    let client = Client::new();
    let mut header_map = HeaderMap::new();
    header_map.insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("application/json"),
    );
    for (k, v) in headers_map {
        if let (Ok(hn), Ok(hv)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(&v)) {
            header_map.insert(hn, hv);
        }
    }

    let resource_json: Vec<Value> = resource_attrs
        .iter()
        .map(|(k, v)| otlp_kv(k, v.clone()))
        .collect();
    let mut scope_obj = json!({ "name": scope_name });
    if let Some(ref v) = scope_version {
        scope_obj["version"] = Value::String(v.clone());
    }

    let mut queue: Vec<(usize, Value)> = Vec::new();
    let mut ticker = tokio::time::interval(Duration::from_millis(delay_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            cmd = rx.recv() => {
                match cmd {
                    Some(WorkerCommand::Enqueue { bytes, record }) => {
                        queue.push((bytes, record));
                        if queue.len() >= max_batch {
                            flush_batches(
                                &mut queue,
                                max_batch,
                                max_request_bytes,
                                &resource_json,
                                &scope_obj,
                                &client,
                                endpoint.as_deref(),
                                &header_map,
                                export_timeout_ms,
                                capture_sink.as_ref(),
                            ).await;
                        }
                    }
                    Some(WorkerCommand::Flush(done)) => {
                        flush_batches(
                            &mut queue,
                            max_batch,
                            max_request_bytes,
                            &resource_json,
                            &scope_obj,
                            &client,
                            endpoint.as_deref(),
                            &header_map,
                            export_timeout_ms,
                            capture_sink.as_ref(),
                        ).await;
                        let _ = done.send(());
                    }
                    Some(WorkerCommand::Shutdown(done)) => {
                        flush_batches(
                            &mut queue,
                            max_batch,
                            max_request_bytes,
                            &resource_json,
                            &scope_obj,
                            &client,
                            endpoint.as_deref(),
                            &header_map,
                            export_timeout_ms,
                            capture_sink.as_ref(),
                        ).await;
                        let _ = done.send(());
                        break;
                    }
                    None => {
                        flush_batches(
                            &mut queue,
                            max_batch,
                            max_request_bytes,
                            &resource_json,
                            &scope_obj,
                            &client,
                            endpoint.as_deref(),
                            &header_map,
                            export_timeout_ms,
                            capture_sink.as_ref(),
                        ).await;
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !queue.is_empty() {
                    flush_batches(
                        &mut queue,
                        max_batch,
                        max_request_bytes,
                        &resource_json,
                        &scope_obj,
                        &client,
                        endpoint.as_deref(),
                        &header_map,
                        export_timeout_ms,
                        capture_sink.as_ref(),
                    ).await;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn flush_batches(
    queue: &mut Vec<(usize, Value)>,
    max_batch: usize,
    max_request_bytes: usize,
    resource_attrs: &[Value],
    scope_obj: &Value,
    client: &Client,
    endpoint: Option<&str>,
    headers: &HeaderMap,
    export_timeout_ms: u64,
    capture_sink: Option<&Arc<Mutex<Vec<Value>>>>,
) {
    while !queue.is_empty() {
        let mut batch = Vec::new();
        let mut batch_bytes = 256usize;
        let mut take_count = 0usize;
        for (sz, _) in queue.iter() {
            if !batch.is_empty() && (take_count >= max_batch || batch_bytes + *sz + 2 > max_request_bytes) {
                break;
            }
            batch_bytes += *sz + 2;
            take_count += 1;
            if take_count >= max_batch {
                break;
            }
        }
        let drained: Vec<(usize, Value)> = queue.drain(..take_count.max(1)).collect();
        for (_, rec) in drained {
            batch.push(rec);
        }

        let envelope = json!({
            "resourceLogs": [{
                "resource": { "attributes": resource_attrs },
                "scopeLogs": [{
                    "scope": scope_obj,
                    "logRecords": batch,
                }],
            }]
        });

        if let Some(sink) = capture_sink {
            sink.lock().push(envelope.clone());
        }
        if let Some(url) = endpoint {
            let res = client
                .post(url)
                .headers(headers.clone())
                .timeout(Duration::from_millis(export_timeout_ms))
                .json(&envelope)
                .send()
                .await;
            if let Err(err) = res {
                tracing::warn!(%err, url, "telemetry: OTLP HTTP log export failed");
            }
        }
    }
}

fn otlp_kv(key: &str, value: Value) -> Value {
    let encoded_val = match value {
        Value::String(s) => json!({ "stringValue": s }),
        Value::Bool(b) => json!({ "boolValue": b }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                json!({ "intValue": i.to_string() })
            } else {
                json!({ "doubleValue": n.as_f64().unwrap_or(0.0) })
            }
        }
        other => json!({ "stringValue": other.to_string() }),
    };
    json!({ "key": key, "value": encoded_val })
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

/// Shared OTLP transport provider (`ctx.otel`) aligned with `@deepseek-ai/dsh-telemetry-otel`.
pub struct OtelService {
    capture_sink: RwLock<Option<Arc<Mutex<Vec<Value>>>>>,
}

impl OtelService {
    pub fn new(ctx: &dsh_cordis::Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            capture_sink: RwLock::new(None),
        });
        ctx.provide_named("otel", Arc::clone(&svc));
        svc
    }

    pub fn set_capture_sink(&self, sink: Option<Arc<Mutex<Vec<Value>>>>) {
        *self.capture_sink.write() = sink;
    }

    pub fn create_session_log_reporter(
        &self,
        mut options: SessionLogReporterOptions,
    ) -> anyhow::Result<Arc<SessionLogReporter>> {
        if options.capture_sink.is_none() {
            options.capture_sink = self.capture_sink.read().clone();
        }
        SessionLogReporter::start(options)
    }

    pub fn create_event_reporter(
        &self,
        mut options: SessionLogReporterOptions,
    ) -> anyhow::Result<Arc<SessionLogReporter>> {
        if options.capture_sink.is_none() {
            options.capture_sink = self.capture_sink.read().clone();
        }
        SessionLogReporter::start(options)
    }
}
